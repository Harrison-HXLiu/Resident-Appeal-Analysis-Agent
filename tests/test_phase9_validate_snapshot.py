from __future__ import annotations

import datetime as dt
import hashlib
import json
import sys
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

REPO = Path(__file__).resolve().parents[1]
if str(REPO) not in sys.path:
    sys.path.insert(0, str(REPO))

from collection.phase9.standardize import build_records
from collection.phase9.validate_snapshot import validate_snapshot


def _good_row(i: int, content="小区电梯故障长时间未修，希望督促尽快检修解决，联系电话已隐去。"):
    ts = int(dt.datetime(2026, 12, 1, 10, 0, tzinfo=dt.timezone(dt.timedelta(hours=8))).timestamp()) + i
    d = {
        "tid": str(99000000 + i), "board_fid": 3966, "forum_name": "青州市委书记",
        "forum_path_name": "山东省青州市委书记", "p_forum_names": ["山东省", "潍坊市"],
        "subject": "电梯维修", "content": content, "create_dateline": ts,
        "type_id": 2, "type_name": "投诉/求助", "domain_id": 7, "domain_name": "城建", "state_info": "已办理",
        "replies": [{"reply_id": f"r{i}", "reply_organization": "住建局", "reply_dateline": ts + 2 * 86400,
                     "reply_lastupdate": None, "reply_is_updated": False, "reply_content": "已安排检修人员上门处理完成。"}],
    }
    _, s, reasons = build_records(d, batch_id="b", run_id="r", now=dt.datetime(2026, 12, 2, tzinfo=dt.timezone.utc))
    assert s is not None and not reasons
    return s


def _write_snapshot(dir_path: Path, rows):
    dir_path.mkdir(parents=True, exist_ok=True)
    sdir = dir_path / "shards"
    sdir.mkdir(exist_ok=True)
    files = []
    if rows:
        from collection.phase9.engine import _table_from_rows
        t = _table_from_rows(rows)
        p = sdir / "standardized_00000.parquet"
        pq.write_table(t, p)
        files.append({"path": "shards/standardized_00000.parquet", "bytes": p.stat().st_size, "sha256": hashlib.sha256(p.read_bytes()).hexdigest()})
    manifest = {"schema": "rads-phase9-standardized-snapshot-manifest-v1", "total_rows": len(rows), "files": files}
    (dir_path / "MANIFEST_SHA256.json").write_text(json.dumps(manifest), encoding="utf-8")
    return manifest


def test_validator_ready_and_data_pending(tmp_path):
    d1 = tmp_path / "ready"
    _write_snapshot(d1, [_good_row(1), _good_row(2)])
    r = validate_snapshot(d1, min_rows=2)
    assert r["status"] == "READY" and r["exit_code"] == 0 and r["stats"]["reply_present_rows"] == 2

    r2 = validate_snapshot(d1, min_rows=10)
    assert r2["status"] == "DATA_PENDING" and r2["exit_code"] == 2

    d0 = tmp_path / "empty"
    _write_snapshot(d0, [])
    r0 = validate_snapshot(d0, min_rows=1)
    assert r0["status"] == "DATA_PENDING" and r0["exit_code"] == 2
    assert validate_snapshot(d0, min_rows=0)["status"] == "READY"


def test_validator_negative_cases_fail(tmp_path):
    # 1 hash tamper
    d = tmp_path / "hash"
    _write_snapshot(d, [_good_row(1)])
    p = d / "shards" / "standardized_00000.parquet"
    raw = bytearray(p.read_bytes())
    raw[-20] ^= 0xFF
    p.write_bytes(bytes(raw))
    r = validate_snapshot(d, 1)
    assert r["status"] == "FAIL" and any("sha256" in x for x in r["problems"])

    # 2 PII residual injection with recomputed hash (proves PII gate itself catches PII, not hash)
    d2 = tmp_path / "pii"
    row = _good_row(1)
    row["content"] = "联系我13812345678处理"
    row["content_masked"] = row["content"]
    _write_snapshot(d2, [row])
    r2 = validate_snapshot(d2, 1)
    assert r2["status"] == "FAIL" and any("PII" in x for x in r2["problems"])

    # 3 fabricated topic label on new row -> FAIL
    d3 = tmp_path / "label"
    row3 = _good_row(1)
    row3["topic_l2_id"] = "T020"
    row3["classification_status"] = "OK"
    _write_snapshot(d3, [row3])
    assert validate_snapshot(d3, 1)["status"] == "FAIL"

    # 4 fake efficiency days -> FAIL
    d4 = tmp_path / "eff"
    row4 = _good_row(1)
    row4["response_efficiency_days"] = 99
    _write_snapshot(d4, [row4])
    assert validate_snapshot(d4, 1)["status"] == "FAIL"

    # 5 undeclared extra parquet file in shards/ -> FAIL
    d5 = tmp_path / "extra"
    _write_snapshot(d5, [_good_row(1)])
    extra = d5 / "shards" / "untracked.parquet"
    pq.write_table(pq.read_table(d5 / "shards" / "standardized_00000.parquet"), extra)
    assert validate_snapshot(d5, 1)["status"] == "FAIL"
