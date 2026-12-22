from __future__ import annotations

import json
from pathlib import Path

from collection.phase9.authorized_drop_worker import DropWorker


def _csv(path: Path, rows: list[dict]):
    import csv
    keys = ["external_id", "title", "content", "post_date", "reply", "reply_date", "dept", "province", "city", "ctype_raw"]
    with open(path, "w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=keys)
        w.writeheader()
        for r in rows:
            w.writerow({k: r.get(k, "") for k in keys})


def _auth(path: Path, ok=True):
    path.write_text(json.dumps({"authorized": ok, "authorization_ref": "PEOPLE-WRITTEN-LICENSE-2026-001" if ok else "PENDING"}), encoding="utf-8")


def test_drop_worker_auth_gate_idempotency_and_reply_version(tmp_path):
    w = DropWorker(tmp_path / "worker_root")
    try:
        drop = w.drop_dir
        # 1 missing sidecar -> rejected, zero rows ingested
        f1 = drop / "batch1.csv"
        _csv(f1, [{"external_id": "40000001", "title": "小区路灯维修", "content": "小区北门路灯坏了一个月没人修，晚上出行很不方便，请督促解决。", "post_date": "2026-12-01", "province": "山东省", "city": "潍坊市"}])
        r = w.run_once()
        assert r[0]["status"] == "REJECTED"
        assert w.store.conn.execute("SELECT COUNT(*) FROM current_rows").fetchone()[0] == 0

        # 2 invalid placeholder auth -> rejected
        f2 = drop / "batch_bad.csv"
        _csv(f2, [{"external_id": "40000002", "content": "测试正文内容超过十字以上用于负面测试"}])
        _auth(Path(str(f2) + ".authorization.json"), ok=False)
        r2 = [x for x in w.run_once() if x["file"] == "batch_bad.csv"][0]
        assert r2["status"] == "REJECTED"

        # 3 valid auth sidecar -> ingested with masked PII & snapshot READY
        _csv(f1, [{"external_id": "40000001", "title": "小区路灯维修", "content": "小区北门路灯坏了一个月没人修，联系电话13812345678，请督促解决。", "post_date": "2026-12-01", "province": "山东省", "city": "潍坊市"}])
        _auth(Path(str(f1) + ".authorization.json"), ok=True)
        r3 = [x for x in w.run_once() if x["file"] == "batch1.csv"][0]
        assert r3["status"] == "INGESTED" and r3["snapshot_validation"] == "READY"
        cr = w.store.conn.execute("SELECT row_json FROM current_rows WHERE tid='40000001'").fetchone()[0]
        assert "13812345678" not in cr

        # 4 identical file replay -> NOOP idempotent, row count unchanged
        r4 = [x for x in w.run_once() if x["file"] == "batch1.csv"][0]
        assert r4.get("noop_replay") is True
        assert w.store.conn.execute("SELECT COUNT(*) FROM current_rows").fetchone()[0] == 1
        assert w.store.conn.execute("SELECT version_no FROM current_rows WHERE tid='40000001'").fetchone()[0] == 1

        # 5 reply refresh in new authorized file -> version_no increments to 2, reply date updated
        f3 = drop / "batch2_reply.csv"
        _csv(f3, [{"external_id": "40000001", "title": "小区路灯维修", "content": "小区北门路灯坏了一个月没人修，联系电话13812345678，请督促解决。", "post_date": "2026-12-01", "reply": "经核查已安排市政维修队更换灯泡并恢复照明。", "reply_date": "2026-12-05", "dept": "市政维护中心", "province": "山东省", "city": "潍坊市"}])
        _auth(Path(str(f3) + ".authorization.json"), ok=True)
        r5 = [x for x in w.run_once() if x["file"] == "batch2_reply.csv"][0]
        assert r5["status"] == "INGESTED" and r5["rows_committed"]["new_versions"] == 1
        v_row = w.store.conn.execute("SELECT version_no, row_json FROM current_rows WHERE tid='40000001'").fetchone()
        assert v_row[0] == 2 and "2026-12-05" in v_row[1]
        assert w.store.conn.execute("SELECT COUNT(*) FROM row_history WHERE tid='40000001'").fetchone()[0] == 2
    finally:
        w.close()
