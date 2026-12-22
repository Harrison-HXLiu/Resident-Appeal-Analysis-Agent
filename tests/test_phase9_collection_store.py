from __future__ import annotations

import datetime as dt
import sys
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[1]
if str(REPO) not in sys.path:
    sys.path.insert(0, str(REPO))

from collection.phase9.standardize import build_records
from collection.phase9.store import BronzeStore, StateStore, iso_plus


def make_detail(tid="30000001", body="我们小区电梯故障已经两周，物业一直没有维修，请领导督促处理解决。"):
    now_ts = int(dt.datetime(2026, 12, 1, 12, 0, tzinfo=dt.timezone(dt.timedelta(hours=8))).timestamp())
    return {
        "ok": True, "unavailable": False, "tid": tid, "board_fid": 3966,
        "forum_name": "青州市委书记", "forum_path_name": "山东省青州市委书记",
        "p_forum_names": ["山东省", "潍坊市"], "subject": "电梯维修问题反映",
        "content": body, "create_dateline": now_ts, "type_id": 2, "type_name": "投诉/求助",
        "domain_id": 7, "domain_name": "城建", "state_info": "已办理" if body else None,
        "replies": [{
            "reply_id": "r1", "reply_organization": "青州市住房和城乡建设局",
            "reply_dateline": now_ts + 3 * 86400, "reply_lastupdate": None, "reply_is_updated": False,
            "reply_content": "已现场核查并联系维保单位完成电梯检修。",
        }] if body else [],
    }


def make_list_items(tids, base_ts=1797400000):
    return [{
        "tid": str(t), "leaf_fid": 3966, "forum_name": "青州市委书记", "forum_path_name": "山东省青州市委书记",
        "p_forum_names": ["山东省", "潍坊市"], "type_id": 2, "type_name": "投诉/求助",
        "domain_id": 7, "domain_name": "城建", "state_info": "已办理", "process_state": 0,
        "create_dateline": base_ts + i * 60, "last_answer_time": base_ts + i * 60 + 3600,
    } for i, t in enumerate(tids)]


def _item_from_detail(tid, body, part_rel, row_idx, now_iso, refresh_s=3600):
    d = make_detail(str(tid), body)
    b, s, reasons = build_records(d, batch_id="b1", run_id="r1", now=dt.datetime.fromisoformat(now_iso))
    return b, {
        "tid": str(tid), "bronze_relpath": part_rel, "bronze_row_index": row_idx,
        "bronze_row": b, "silver_row": s, "reasons": reasons,
        "status": "QUARANTINED" if reasons else ("UNAVAILABLE" if d.get("unavailable") else "OK"),
        "version_signature": b["version_signature"],
        "next_refresh_iso": iso_plus(now_iso, refresh_s) if s is not None else None,
        "next_attempt_iso": "",
    }


def test_bronze_atomic_write_and_orphan_recovery(tmp_path):
    st = StateStore(tmp_path / "s.sqlite")
    bs = BronzeStore(tmp_path / "ds")
    rel, sha, idx = bs.write_part([{"tid": "1", "content": "正文", "nested": None}], tag="ok")
    rec = bs.recover_orphans(st.conn)
    assert rec["orphan_parts_quarantined"] == 1
    assert not (tmp_path / "ds" / rel).exists()
    assert (tmp_path / "ds" / "bronze" / "orphan_quarantine" / Path(rel).name).exists()

    rel2, sha2, _ = bs.write_part([{"tid": "2", "content": "正文二", "reply_count": 0}], tag="reg")
    with st.transaction() as c:
        st.register_bronze_part(c, rel2, sha2, 1)
    rec2 = bs.recover_orphans(st.conn)
    assert rec2["orphan_parts_quarantined"] == 0
    assert (tmp_path / "ds" / rel2).exists()
    # None columns / empty dict must not cause pyarrow struct<> failure
    rel3, _, _ = bs.write_part([{"tid": "3", "nullable_field": None}], tag="nulls")
    with st.transaction() as c:
        st.register_bronze_part(c, rel3, "0" * 64, 1)
    assert len(bs.write_part([{"tid": "4", "nullable_field": None}, {"tid": "5", "nullable_field": "x"}], tag="mixed")[2]) == 2
    st.close()


def test_list_cursor_atomic_rollback_resume_and_incremental(tmp_path):
    st = StateStore(tmp_path / "s.sqlite")
    st.seed_streams({"local_streams": [{"query_fid": "3966", "name": "青州", "scope": "LOCAL_PROVINCE", "endpoint": "/v1/threads/list/df", "position": 0, "priority": 10}], "ministry_streams": []})
    now_iso = "2026-12-22T12:00:00+00:00"
    now_ts = dt.datetime.fromisoformat(now_iso).timestamp()
    task = st.next_list_task(now_iso, now_ts)
    page = {"items": make_list_items(range(1000, 1010)), "raw_count": 10, "cursor_next": "cursor-10"}
    with pytest.raises(RuntimeError):
        st.commit_list_page(task, page, now_iso=now_iso, now_ts=now_ts, fail_before_commit=True)
    assert st.counts_summary()["thread_state_total_unique_tids"] == 0
    assert st.conn.execute("SELECT backfill_cursor FROM streams WHERE query_fid='3966'").fetchone()[0] == ""

    r1 = st.commit_list_page(task, page, now_iso=now_iso, now_ts=now_ts)
    assert r1["new_tids"] == 10 and not r1["finished_stream_pass"]
    r2 = st.commit_list_page(task, page, now_iso=now_iso, now_ts=now_ts)
    assert r2["new_tids"] == 0
    assert st.counts_summary()["thread_state_total_unique_tids"] == 10

    task2 = st.next_list_task(now_iso, now_ts)
    assert task2["last_item"] == "cursor-10"
    r3 = st.commit_list_page(task2, {"items": make_list_items([2000, 2001], base_ts=1797000000), "raw_count": 2, "cursor_next": "x"}, now_iso=now_iso, now_ts=now_ts)
    assert r3["finished_stream_pass"] and r3["new_tids"] == 2

    now_ts2 = now_ts + 3600
    now_iso2 = iso_plus(now_iso, 3600)
    inc_task = st.next_list_task(now_iso2, now_ts2, incremental_overlap_seconds=7 * 86400)
    assert inc_task["mode"] == "incremental" and inc_task["last_item"] == ""
    old_base = int(now_ts2 - 20 * 86400)
    ri = st.commit_list_page(inc_task, {"items": make_list_items(range(5000, 5010), base_ts=old_base), "raw_count": 10, "cursor_next": "inc-cur"}, now_iso=now_iso2, now_ts=now_ts2)
    assert ri["finished_stream_pass"] and ri["stop_reason"] == "OVERLAP_CUTOFF_REACHED"
    row = st.conn.execute("SELECT inc_done, inc_cursor FROM streams WHERE query_fid='3966'").fetchone()
    assert row["inc_done"] == 1 and row["inc_cursor"] == ""
    st.close()


def test_incremental_page_cap_preserves_cursor(tmp_path):
    st = StateStore(tmp_path / "s.sqlite")
    st.seed_streams({"local_streams": [{"query_fid": "12", "name": "上海", "scope": "LOCAL_PROVINCE", "endpoint": "/v1/threads/list/df", "position": 0, "priority": 10}], "ministry_streams": []})
    st.conn.execute("UPDATE streams SET backfill_done=1, next_run_at='' WHERE query_fid='12'")
    st.conn.commit()
    now_ts = dt.datetime(2026, 12, 22, 12, tzinfo=dt.timezone.utc).timestamp()
    now_iso = dt.datetime.fromtimestamp(now_ts, tz=dt.timezone.utc).isoformat()
    t1 = st.next_list_task(now_iso, now_ts)
    recent_ts = int(now_ts - 3600)
    r1 = st.commit_list_page(t1, {"items": make_list_items(range(1, 11), base_ts=recent_ts), "raw_count": 10, "cursor_next": "cur-A"}, now_iso=now_iso, now_ts=now_ts, max_incremental_pages_per_sweep=1)
    assert not r1["finished_stream_pass"] and r1["stop_reason"] == "PAGE_CAP_CONTINUE_NEXT_VISIT"
    t2 = st.next_list_task(now_iso, now_ts)
    assert t2["mode"] == "incremental" and t2["last_item"] == "cur-A"
    st.close()


def test_detail_atomic_part_commit_versions_and_retry(tmp_path):
    st = StateStore(tmp_path / "s.sqlite")
    bs = BronzeStore(tmp_path / "ds")
    now_iso = "2026-12-22T12:00:00+00:00"
    now_ts = dt.datetime.fromisoformat(now_iso).timestamp()
    st.seed_streams({"local_streams": [], "ministry_streams": []})
    task = {"query_fid": "3966", "mode": "backfill", "last_item": "", "cutoff_ts": 0, "pages_so_far": 0}
    st.commit_list_page(task, {"items": make_list_items(["30000001", "30000002"]), "raw_count": 2, "cursor_next": "c1"}, now_iso=now_iso, now_ts=now_ts)

    assert len(st.claim_details(10, now_iso=now_iso, now_ts=now_ts)) == 2
    assert st.claim_details(10, now_iso=now_iso, now_ts=now_ts) == []
    assert len(st.claim_details(10, now_iso=now_iso, now_ts=now_ts + 700)) == 2

    # Fault-injected batch: registry + current_rows + quarantine must all roll back, part becomes orphan
    part_rel, part_sha, _ = bs.write_part([{"tid": "30000001", "content": "c"}], tag="fault")
    b1, it1 = _item_from_detail("30000001", "电梯维修正常文本内容三十字以上测试数据用于提交。", part_rel, 0, now_iso)
    b_bad, it_bad = _item_from_detail("30000002", "", part_rel, 1, now_iso)
    assert "13812345678" not in it1["silver_row"]["content"]
    with pytest.raises(RuntimeError):
        st.commit_detail_batch([it1, it_bad], now_iso=now_iso, bronze_part=(part_rel, part_sha), fail_before_commit=True)
    assert st.conn.execute("SELECT COUNT(*) FROM bronze_parts").fetchone()[0] == 0
    assert st.conn.execute("SELECT COUNT(*) FROM current_rows").fetchone()[0] == 0
    assert st.conn.execute("SELECT COUNT(*) FROM quarantine").fetchone()[0] == 0
    assert bs.recover_orphans(st.conn)["orphan_parts_quarantined"] == 1

    # Successful commit on part3
    part3, sha3, _ = bs.write_part([it1["bronze_row"], it_bad["bronze_row"]], tag="good")
    it1["bronze_relpath"], it_bad["bronze_relpath"] = part3, part3
    it_bad["bronze_row_index"] = 1
    r = st.commit_detail_batch([it1, it_bad], now_iso=now_iso, bronze_part=(part3, sha3))
    assert r["new_versions"] == 1 and r["quarantined"] == 1
    cr1 = st.conn.execute("SELECT version_no, row_json FROM current_rows").fetchone()
    assert cr1["version_no"] == 1
    assert "内容" in cr1["row_json"]

    # Unchanged refresh keeps version_no=1; changed reply increments to 2 with history row preserved
    same_item = _item_from_detail("30000001", "电梯维修正常文本内容三十字以上测试数据用于提交。", None, None, now_iso)[1]
    r_same = st.commit_detail_batch([same_item], now_iso=now_iso)
    assert r_same["unchanged"] == 1 and r_same["new_versions"] == 0
    assert st.conn.execute("SELECT version_no FROM current_rows WHERE tid='30000001'").fetchone()[0] == 1

    changed_body = "物业已经联系我们维修电梯，但是维修之后故障再次出现，现在仍然无法正常使用，请督促彻底解决。"
    ch_item = _item_from_detail("30000001", changed_body, None, None, now_iso)[1]
    r_ch = st.commit_detail_batch([ch_item], now_iso=now_iso)
    assert r_ch["new_versions"] == 1
    assert st.conn.execute("SELECT version_no FROM current_rows WHERE tid='30000001'").fetchone()[0] == 2
    assert st.conn.execute("SELECT COUNT(*) FROM row_history WHERE tid='30000001'").fetchone()[0] == 2

    # Finite retry -> FAILED_RETRYABLE after max_retries, never silently dropped
    st.conn.execute("UPDATE thread_state SET detail_status='RETRY', detail_retry=4 WHERE tid='30000002'")
    st.conn.commit()
    st.record_detail_error(["30000002"], "network timeout", now_iso=now_iso, base_delay_s=60, daily_delay_s=86400, max_retries=5)
    row = st.conn.execute("SELECT detail_status, next_attempt_at FROM thread_state WHERE tid='30000002'").fetchone()
    assert row["detail_status"] == "FAILED_RETRYABLE"
    assert row["next_attempt_at"] == iso_plus(now_iso, 86400)
    # one transient retry (retry count 1 < 5) sets exponential delay 60s and RETRY status
    st.conn.execute("UPDATE thread_state SET detail_status='PENDING', detail_retry=0 WHERE tid='30000002'")
    st.conn.commit()
    st.record_detail_error(["30000002"], "network timeout", now_iso=now_iso, base_delay_s=60, max_retries=5)
    row2 = st.conn.execute("SELECT detail_status, next_attempt_at FROM thread_state WHERE tid='30000002'").fetchone()
    assert row2["detail_status"] == "RETRY" and row2["next_attempt_at"] == iso_plus(now_iso, 60)
    st.close()


def test_silver_pii_residual_blocks_unsafe_text(monkeypatch):
    # Force redact_and_check to fail once (positive test of fail-closed PII gate)
    from collection.phase9 import standardize as std_mod
    orig = std_mod.redact_and_check

    def fake_redact(text):
        masked, meta = orig(text)
        if "残留测试标记" in (text or ""):
            meta = dict(meta)
            meta["pass"] = False
        return masked, meta

    monkeypatch.setattr(std_mod, "redact_and_check", fake_redact)
    _, s, reasons = build_records(make_detail("30000009", body="这是包含敏感残留测试标记的正文，应当被拦截入隔离区"), batch_id="b", run_id="r")
    assert s is None and "RESIDUAL_PII_AFTER_REDACTION" in reasons
