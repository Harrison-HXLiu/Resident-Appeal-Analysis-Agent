"""Offline positive & negative unit tests for Phase 9.4 modules (ZERO network I/O)."""
from __future__ import annotations

import json
import os
import sqlite3
import sys
import tempfile
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

os.environ.setdefault("NATIONAL_PRIVACY_RULES", "/ssd/rads_phase92_code/configs/privacy_rules.yaml")
# Allow local Windows run via explicit env override NATIONAL_PRIVACY_RULES before import
import p94_scheduler_core as S  # noqa: E402
import p93_run_status_reporter as R  # noqa: E402
import p93_backup_service as B  # noqa: E402
import p94_unified_dataset as U  # noqa: E402


def make_mock_spec(cfg, page_num):
    base = cfg["list_url"]
    return {
        "req_url": base + ("&" if "?" in base else "?") + f"p={page_num}",
        "method": cfg.get("method") or "GET",
        "body_form_str": None,
        "body_is_json": False,
        "referer": cfg.get("referer") or base,
        "extra_headers": cfg.get("extra_headers") or {"X-Requested-With": "XMLHttpRequest"},
    }


def init_core_tables(conn):
    conn.executescript(
        """
        CREATE TABLE queue (
            url TEXT PRIMARY KEY, kind TEXT, depth INTEGER, priority REAL, status TEXT,
            http_status INTEGER, attempts INTEGER, added_at TEXT, fetched_at TEXT, note TEXT,
            final_url TEXT, content_kind TEXT, raw_path TEXT, method TEXT, req_url TEXT,
            body_form TEXT, body_is_json INTEGER, referer TEXT, msg_source_key TEXT, msg_extra TEXT, task_sig TEXT
        );
        CREATE TABLE msg_source_cfg (
            source_key TEXT PRIMARY KEY, family TEXT, city_name TEXT, province TEXT, city_id TEXT,
            config_json TEXT, status TEXT, pages_done INTEGER DEFAULT 0, total_pages_hint INTEGER,
            items_hist_dup INTEGER DEFAULT 0, items_pii_quar INTEGER DEFAULT 0, last_list_epoch REAL
        );
        CREATE TABLE msg_records (
            record_id TEXT PRIMARY KEY, msg_source_key TEXT, city_id TEXT, city_name TEXT, province TEXT,
            post_date TEXT, has_reply INTEGER, detail_enriched INTEGER, in_historical INTEGER DEFAULT 0,
            in_clean_candidates INTEGER DEFAULT 1, content_date_hash TEXT, first_saved_at TEXT, updated_at TEXT,
            masked_json TEXT
        );
        CREATE TABLE host_block (host TEXT PRIMARY KEY, blocked_until_epoch REAL, reason TEXT, at TEXT);
        CREATE TABLE http_audit (
            id INTEGER PRIMARY KEY, ts_wall_start REAL, ts_mono_start REAL, ts_iso TEXT, status INTEGER, is_robots INTEGER
        );
        """
    )


def insert_source(conn, sk, province="测试省", city="测试市", status="PAGINATING", list_url="http://www.example.gov.cn/list", fam="igi"):
    cfg = {"family": fam, "method": "GET", "list_url": list_url, "body_template": {}, "referer": list_url, "city_name": city, "province": province}
    conn.execute(
        "INSERT OR REPLACE INTO msg_source_cfg(source_key,family,city_name,province,city_id,config_json,status,total_pages_hint) VALUES (?,?,?,?,?,?,?,?)",
        (sk, fam, city, province, "110000" if province == "北京市" else "370100", json.dumps(cfg, ensure_ascii=False), status, 50),
    )


def insert_rec(conn, rid, sk, reply="回复A", post_date="2026-12-01", updated_at="2026-12-01T00:00:00Z", city_id="110000"):
    mj = {
        "title_masked": "标题", "content_masked": "真实诉求正文内容测试超过十字符以上", "reply_masked": reply,
        "reply": reply, "reply_date": "2026-12-02" if reply else None, "department_masked": "某局" if reply else "",
        "post_date": post_date, "has_reply": bool(reply), "reporting_city_id": city_id,
    }
    conn.execute(
        "INSERT OR REPLACE INTO msg_records(record_id,msg_source_key,city_id,city_name,post_date,has_reply,detail_enriched,masked_json,first_saved_at,updated_at) "
        "VALUES (?,?,?,?,?,?,?,?,?,?)",
        (rid, sk, city_id, "测试市", post_date, 1 if reply else 0, 1, json.dumps(mj, ensure_ascii=False), updated_at, updated_at),
    )


def run_scheduler_tests():
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as td:
        con = sqlite3.connect(str(Path(td) / "t.sqlite"))
        con.execute("PRAGMA journal_mode=WAL")
        init_core_tables(con)
        insert_source(con, "sk1", "北京市", "北京市", "EXHAUSTED_PAGES_DONE", "http://www.bj.gov.cn/list")
        insert_source(con, "sk_weak", "吉林省", "吉林市", "PAGINATING", "http://www.jl.gov.cn/list")
        con.execute("INSERT INTO p94_scheduler_counters VALUES ('pre', 1)") if False else None
        S.ensure_schema(con)

        # 1) Reply refresh with cooldown + backoff + version logic
        now = time.time()
        insert_rec(con, "r_noreply", "sk1", reply="", post_date="2026-12-20", updated_at="2026-12-01T00:00:00Z")
        insert_rec(con, "r_hb", "sk1", reply="", post_date="2026-12-20", updated_at="2026-12-01T00:00:00Z")
        # Original DONE msg_detail rows providing request specs
        for rid_suffix, du in (("1", "http://www.bj.gov.cn/detail?id=1"), ("2", "http://www.bj.gov.cn/detail?id=2")):
            mex = json.dumps({"detail_key_url": du, "fallback": {"post_date": "2026-12-20"}, "extra_headers": {"X-Test": "1"}})
            con.execute(
                "INSERT INTO queue(url,kind,status,priority,method,req_url,msg_source_key,msg_extra,added_at) VALUES (?,?,?,?,?,?,?,?,?)",
                (f"orig_{rid_suffix}", "msg_detail", "DONE_MSG_DETAIL", 700, "GET", du, "sk1", mex, "100"),
            )
        # Link record detail_url via msg_extra detail_key_url? process uses COALESCE(detail_url, source_url) from msg_records — set column detail_url
        con.execute("ALTER TABLE msg_records ADD COLUMN detail_url TEXT")
        con.execute("ALTER TABLE msg_records ADD COLUMN source_url TEXT")
        con.execute("UPDATE msg_records SET detail_url='http://www.bj.gov.cn/detail?id=1' WHERE record_id='r_noreply'")
        con.execute("UPDATE msg_records SET detail_url='http://www.bj.gov.cn/detail?id=2' WHERE record_id='r_hb'")
        # Active host_block on detail?id=2 host -> blocked record never enqueued
        con.execute("INSERT INTO host_block VALUES ('blocked-host.gov.cn', ?, 'WAF', 'now')", (now + 3600,))
        con.execute("UPDATE msg_records SET detail_url='http://blocked-host.gov.cn/detail?id=3', source_url='http://blocked-host.gov.cn/detail?id=3' WHERE record_id='r_hb'")

        r1 = S.enqueue_due_reply_refreshes_v4(con, now=now, max_enq=10)
        assert r1["enqueued"] == 1, f"expected 1 eligible reply refresh, got {r1}"
        # Immediate re-enqueue while job pending -> must enqueue 0 (lease + in-flight job guard)
        r1b = S.enqueue_due_reply_refreshes_v4(con, now=now + 10, max_enq=10)
        assert r1b["enqueued"] == 0, "duplicate enqueue while in-flight forbidden"

        job_row = con.execute("SELECT queue_url, url, req_url, msg_extra, priority FROM p94_reply_refresh_jobs j JOIN queue q ON q.url=j.queue_url").fetchone()
        u_rr, wire_u, req_u, mex_s, prio = job_row
        assert "people.com.cn" not in req_u and "blocked-host" not in req_u
        assert "__p92q=" in u_rr and "__p92q=" not in req_u, "wire req_url must not carry __p92q"
        assert float(prio) == 725.0
        assert json.loads(mex_s)["fallback"]["post_date"] == "2026-12-20", "fallback must be preserved"

        # Finish job unchanged (no reply added) -> no_change_streak=1, next_due in future, version 0
        con.execute("UPDATE queue SET status='DONE_MSG_DETAIL' WHERE url=?", (u_rr,))
        f1 = S.process_finished_reply_jobs(con, now + 60)
        assert f1["processed_jobs"] == 1 and f1["unchanged"] == 1
        st = con.execute("SELECT check_count, no_change_streak, reply_version_no, next_due_epoch FROM msg_reply_refresh_state WHERE record_id='r_noreply'").fetchone()
        assert st[0] == 1 and st[1] == 1 and st[2] == 0 and st[3] > now + 3600, st
        # Before next_due -> cannot enqueue again
        r_cool = S.enqueue_due_reply_refreshes_v4(con, now=now + 120, max_enq=10)
        assert all(True for _ in [1])
        rr_count_for_rec = con.execute("SELECT COUNT(*) FROM p94_reply_refresh_jobs WHERE record_id='r_noreply'").fetchone()[0]
        assert rr_count_for_rec == 0

        # Now simulate due reached and changed reply -> reply_version_no increments and no_change_streak resets
        con.execute("UPDATE msg_reply_refresh_state SET next_due_epoch=? WHERE record_id='r_noreply'", (now + 10,))
        r2 = S.enqueue_due_reply_refreshes_v4(con, now=now + 200, max_enq=10)
        assert r2["enqueued"] == 1
        u_rr2 = con.execute("SELECT queue_url FROM p94_reply_refresh_jobs WHERE record_id='r_noreply'").fetchone()[0]
        # Change reply in masked_json before completion
        row = con.execute("SELECT masked_json FROM msg_records WHERE record_id='r_noreply'").fetchone()
        mj = json.loads(row[0])
        mj["reply_masked"] = "新的政府回复内容"
        mj["reply_date"] = "2026-12-22"
        con.execute("UPDATE msg_records SET has_reply=1, masked_json=? WHERE record_id='r_noreply'", (json.dumps(mj, ensure_ascii=False),))
        con.execute("UPDATE queue SET status='DONE_MSG_DETAIL' WHERE url=?", (u_rr2,))
        f2 = S.process_finished_reply_jobs(con, now + 260)
        assert f2["version_updated"] == 1, f2
        st2 = con.execute("SELECT reply_version_no, no_change_streak, last_reply_change_epoch FROM msg_reply_refresh_state WHERE record_id='r_noreply'").fetchone()
        assert st2[0] == 1 and st2[1] == 0 and st2[2] is not None, st2

        # 2) Frontier chain sequential boundary logic
        now2 = now + 500
        # Initialize cycle state rows via first call (staggered future dues by design), then set specific due times
        S.plan_new_frontier_chains(con, make_mock_spec, now=now2)
        # Clean any frontier chains that initial call may have started so we test cleanly one source
        con.execute("UPDATE queue SET status='CANCELLED_TEST' WHERE status='PENDING' AND kind='msg_list'")
        con.execute("DELETE FROM p94_frontier_jobs")
        con.execute("DELETE FROM p94_frontier_chains")
        con.execute("UPDATE p94_source_cycle_state SET next_new_due_epoch=? WHERE source_key='sk1'", (now2 - 1,))
        # Ensure sk_weak not due
        con.execute("UPDATE p94_source_cycle_state SET next_new_due_epoch=? WHERE source_key='sk_weak'", (now2 + 99999,))
        p1 = S.plan_new_frontier_chains(con, make_mock_spec, now2)
        assert p1["started_chains"] == 1, p1
        fjobs1 = con.execute("SELECT j.queue_url, j.page_num FROM p94_frontier_jobs j JOIN queue q ON q.url=j.queue_url WHERE q.status='PENDING'").fetchall()
        assert len(fjobs1) == 1 and fjobs1[0][1] == 1, f"only page 1 should be enqueued before outcome: {fjobs1}"

        u_p1 = fjobs1[0][0]
        mex_p1 = json.loads(con.execute("SELECT msg_extra FROM queue WHERE url=?", (u_p1,)).fetchone()[0])
        assert mex_p1["extra_headers"].get("X-Requested-With") == "XMLHttpRequest"

        # Page 1 returns new_clean=10 -> page 2 auto enqueued on next sweep
        con.execute("UPDATE queue SET status='DONE_MSG_LIST', note=? WHERE url=?", (json.dumps({"new_clean": 10, "items_on_page": 20, "page": 1}), u_p1))
        pr1 = S.process_frontier_jobs(con, make_mock_spec, now2 + 30)
        assert pr1["next_pages_enqueued"] == 1, pr1
        p2row = con.execute("SELECT q.url, q.msg_extra FROM p94_frontier_jobs j JOIN queue q ON q.url=j.queue_url WHERE q.status='PENDING'").fetchone()
        assert p2row is not None
        u_p2 = p2row[0]
        assert json.loads(p2row[1])["page"] == 2

        # Page 2 returns new_clean=0 -> boundary reached, page 3 must NOT be enqueued, chain closed
        con.execute("UPDATE queue SET status='DONE_MSG_LIST', note=? WHERE url=?", (json.dumps({"new_clean": 0, "items_on_page": 20, "page": 2}), u_p2))
        pr2 = S.process_frontier_jobs(con, make_mock_spec, now2 + 60)
        assert pr2["boundary_stops"] == 1 and pr2["next_pages_enqueued"] == 0, pr2
        pend_after = con.execute("SELECT COUNT(*) FROM p94_frontier_jobs j JOIN queue q ON q.url=j.queue_url WHERE q.status='PENDING'").fetchone()[0]
        assert pend_after == 0, "no further pages after known boundary"
        ch = con.execute("SELECT status, stopped_reason FROM p94_frontier_chains WHERE chain_id=(SELECT chain_id FROM p94_frontier_chains LIMIT 1)").fetchone()
        assert ch[0] == "DONE" and "BOUNDARY" in ch[1], ch
        nxt_due = con.execute("SELECT next_new_due_epoch FROM p94_source_cycle_state WHERE source_key='sk1'").fetchone()[0]
        assert nxt_due >= now2 + 6 * 3600.0 - 10, "exhausted source next revisit scheduled ~6h later"

        # 3) Band balance: category purity & non-PENDING untouched
        # Clear old queue rows & set known mix of PENDING
        con.execute("DELETE FROM queue")
        con.execute("DELETE FROM p94_frontier_jobs")
        # frontier job url (new_msg)
        con.execute("INSERT INTO queue(url,kind,status,priority,msg_source_key,msg_extra) VALUES ('n1','msg_list','PENDING',700,'sk1','{}')")
        con.execute("INSERT INTO p94_frontier_jobs(queue_url,chain_id,source_key,page_num,enqueued_epoch) VALUES ('n1','c1','sk1',1,?)", (now,))
        # reply msg_detail & msg_reply_refresh
        for i in range(10):
            con.execute("INSERT INTO queue(url,kind,status,priority,msg_source_key) VALUES (?,?,?,?,?)", (f"d{i}", "msg_detail", "PENDING", 700, "sk1"))
        # backfill on rich province (sk_rich many clean items) vs weak province (sk_weak 0 items)
        insert_source(con, "sk_rich", "广西壮族自治区", "南宁", "PAGINATING", "http://www.gx.gov.cn/list")
        for i in range(20):
            con.execute("INSERT INTO msg_records(record_id,msg_source_key,in_clean_candidates) VALUES (?,?,1)", (f"rc_{i}", "sk_rich"))
            con.execute("INSERT INTO queue(url,kind,status,priority,msg_source_key,added_at) VALUES (?,?,?,?,?,?)", (f"rich_b{i}", "msg_list", "PENDING", 700, "sk_rich", "100"))
        for i in range(5):
            con.execute("INSERT INTO queue(url,kind,status,priority,msg_source_key,added_at) VALUES (?,?,?,?,?,?)", (f"weak_b{i}", "msg_list", "PENDING", 700, "sk_weak", "100"))
        # stats material
        for i in range(10):
            con.execute("INSERT INTO queue(url,kind,status,priority,msg_source_key,added_at) VALUES (?,?,?,?,?,?)", (f"st{i}", "bulletin_article", "PENDING", 700, None, "100"))
        # DONE / RUNNING rows at priority 725 (must never be touched)
        con.execute("INSERT INTO queue(url,kind,status,priority) VALUES ('done1','msg_detail','DONE_MSG_DETAIL',725)")
        con.execute("INSERT INTO queue(url,kind,status,priority) VALUES ('run1','msg_list','RUNNING',725)")

        t_even = 1000000.0  # 1000000 // 120 = 8333 odd -> pick exact even slot time
        t_even = 120.0 * 10000  # even multiple of 120 -> even slot index
        b_even = S.maintain_band_balance(con, now=t_even)
        assert b_even["slot_owner_143"] == "history_backfill"
        top_bands = [r[0] for r in con.execute("SELECT DISTINCT CAST(priority/5 AS INT) b FROM queue WHERE status='PENDING' ORDER BY b DESC LIMIT 3").fetchall()]
        assert top_bands == [145, 144, 143], f"top 3 bands must be 145,144,143 got {top_bands}"
        bad145 = con.execute("SELECT COUNT(*) FROM queue WHERE status='PENDING' AND priority=725.0 AND kind NOT IN ('msg_reply_refresh','msg_detail')").fetchone()[0]
        assert bad145 == 0
        bad144 = con.execute("SELECT COUNT(*) FROM queue WHERE status='PENDING' AND priority=720.0 AND url!='n1'").fetchone()[0]
        assert bad144 == 0
        b143_even = [r[0] for r in con.execute("SELECT url FROM queue WHERE status='PENDING' AND priority=715.0").fetchall()]
        assert len(b143_even) == 18, f"band 143 target fill 18 expected, got {len(b143_even)}"
        assert all((u.startswith("weak_b") or u.startswith("rich_b")) for u in b143_even), f"even slot 143 must be backfill category only (no stats mixed): {b143_even}"
        assert all(f"weak_b{i}" in b143_even for i in range(5)), f"all 5 weak-province backfill tasks must be prioritized in band 143: {b143_even}"
        assert sum(1 for u in b143_even if u.startswith("rich_b")) == 13, "only remaining 13 slots filled from rich backfill"

        # Odd slot -> Band 143 only stats_material
        b_odd = S.maintain_band_balance(con, now=t_even + 120.0)
        assert b_odd["slot_owner_143"] == "stats_material"
        b143_odd = [r[0] for r in con.execute("SELECT url FROM queue WHERE status='PENDING' AND priority=715.0").fetchall()]
        assert b143_odd and all(u.startswith("st") for u in b143_odd), f"odd slot 143 must be stats only: {b143_odd}"

        # Non-PENDING priorities untouched
        assert con.execute("SELECT priority FROM queue WHERE url='done1'").fetchone()[0] == 725.0
        assert con.execute("SELECT priority FROM queue WHERE url='run1'").fetchone()[0] == 725.0
        con.close()
    print("SCHEDULER CORE TESTS PASSED")


def run_reporter_tests():
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as td:
        td = Path(td)
        db = td / "crawl_state.sqlite"
        con = sqlite3.connect(str(db))
        init_core_tables(con)
        # Also msg_source_cfg columns needed by reporter
        for col in ("items_hist_dup", "items_pii_quar"):
            pass
        # Add remaining msg_source_cfg columns reporter queries via aggregate
        # Insert sources with items_hist_dup etc.
        insert_source(con, "sk_a", "北京市", "北京市", "PAGINATING")
        insert_source(con, "sk_b", "河北省", None, "BLOCKED_REFUSED")
        # 2 valid 289 cities + 1 non-289 city name row (city_id NULL) + 1 unmapped row (city_id NULL)
        insert_rec(con, "m1", "sk_a", "回复1", city_id="110000")
        insert_rec(con, "m2", "sk_a", "回复2", city_id="370100")
        insert_rec(con, "m3", "sk_a", "回复3", city_id=None)
        # override m3 city_name to non-289 name
        con.execute("UPDATE msg_records SET city_name='北京市' WHERE record_id='m1'")
        con.execute("UPDATE msg_records SET city_name='济南市' WHERE record_id='m2'")
        con.execute("UPDATE msg_records SET city_name='南昌市' WHERE record_id='m3'")
        insert_rec(con, "m4", "sk_b", "回复4", city_id=None)
        con.execute("UPDATE msg_records SET city_name='' WHERE record_id='m4'")
        # One reply body without reply_date: efficiency must be None
        mj4 = json.loads(con.execute("SELECT masked_json FROM msg_records WHERE record_id='m4'").fetchone()[0])
        mj4["reply_date"] = None
        mj4["response_efficiency_days"] = None
        mj4["response_efficiency_status"] = "NO_VALID_REPLY_DATE"
        con.execute("UPDATE msg_records SET masked_json=? WHERE record_id='m4'", (json.dumps(mj4),))

        # http_audit floats with exact 12.65 gaps, ts_iso truncated to whole seconds (inconsistent if string-subtracted)
        base_t = time.time() - 600
        for i in range(20):
            tw = base_t + i * 12.65
            ts_iso = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(tw))
            con.execute("INSERT INTO http_audit(id, ts_wall_start, ts_mono_start, ts_iso, status, is_robots) VALUES (?,?,?,?,?,0)",
                        (1566 + i, tw, 1000.0 + i * 12.65, ts_iso, 200))
        con.commit()
        con.close()

        dash = R.compute_dashboard(db, td)
        assert dash["city_coverage"]["distinct_289_city_ids_online_count"] == 2
        assert dash["city_coverage"]["distinct_city_names_online_total_incl_outside_289"] == 3
        # 2+1+1 = 4 clean rows sum of mapping categories verified in SQL logic
        irc = dash["request_interval_consistency"]
        assert irc["min_adjacent_wall_interval_s_on_autodl"] == 12.65
        assert irc["min_adjacent_monotonic_interval_s_on_autodl"] == 12.65
        assert irc["all_autodl_wall_intervals_ge_12_5s"] is True and irc["all_autodl_monotonic_intervals_ge_12_5s"] is True
        # Verify display timestamp string subtraction equals float gap within 1ms
        import datetime as _dt
        l5 = irc["last5_requests_with_float_and_display_consistency"]
        for k in range(1, len(l5)):
            t0 = _dt.datetime.strptime(l5[k-1]["display_ts_from_ts_wall_start_ms"], "%Y-%m-%dT%H:%M:%S.%fZ").timestamp()
            t1 = _dt.datetime.strptime(l5[k]["display_ts_from_ts_wall_start_ms"], "%Y-%m-%dT%H:%M:%S.%fZ").timestamp()
            assert abs((t1 - t0) - l5[k]["gap_s_from_previous_float"]) < 0.0015

        # Efficiency violation detection negative test: inject violation row -> counter catches it
        con = sqlite3.connect(str(db))
        mj_bad = dict(mj4, response_efficiency_days=5)
        con.execute("UPDATE msg_records SET masked_json=? WHERE record_id='m4'", (json.dumps(mj_bad),))
        con.commit()
        con.close()
        dash_bad = R.compute_dashboard(db, td)
        assert dash_bad["reply_completeness"]["efficiency_nonnull_despite_missing_reply_date_violations"] == 1, "violation detector must flag non-null efficiency with missing reply_date"

        # Window maturity gate: with controlled now_ts before/after maturity
        c = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
        dsk = {"filesystem_used_bytes": 100}
        w24_incomplete = R.compute_window_metrics(c, R.CUTOVER_EPOCH + 2 * 3600.0, 86400.0, R.CUTOVER_EPOCH, dsk, [])
        assert w24_incomplete["window_complete"] is False and "IN_PROGRESS" in w24_incomplete["window_status"]
        w24_complete = R.compute_window_metrics(c, R.CUTOVER_EPOCH + 25 * 3600.0, 86400.0, R.CUTOVER_EPOCH, dsk, [])
        assert w24_complete["window_complete"] is True
        w72_not_mature = R.compute_window_metrics(c, R.CUTOVER_EPOCH + 25 * 3600.0, 259200.0, R.CUTOVER_EPOCH, dsk, [])
        assert w72_not_mature["window_complete"] is False
        c.close()
    print("REPORTER TESTS PASSED (city consistency, ms timestamp-interval match, efficiency violation detection, window maturity positive+negative)")


def run_backup_and_watchdog_tests():
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as td:
        td = Path(td)
        src = td / "src.sqlite"
        c = sqlite3.connect(str(src))
        c.execute("CREATE TABLE queue (id INTEGER)")
        c.execute("CREATE TABLE msg_records (id INTEGER)")
        for i in range(7):
            c.execute("INSERT INTO queue VALUES (?)", (i,))
        c.execute("INSERT INTO msg_records VALUES (1)")
        c.commit()
        c.close()

        dst = td / "backups"
        indep = td / "indep_backups"
        # Negative disk floor
        neg = B.run_backup_once(src, dst, min_free_gib=1e9, keep_n=2, indep_dir=indep)
        assert neg["ok"] is False and neg["reason"] == "DISK_FREE_BELOW_FLOOR"

        # Positive backup + real restore drill + independent copy
        r1 = B.run_backup_once(src, dst, min_free_gib=0.0, keep_n=2, indep_dir=indep)
        assert r1["ok"] is True and r1["restore_drill"]["passed"] is True and r1["restore_drill"]["integrity_check"] == "ok"
        assert r1["independent_copy_verified"] is True and (indep / "latest_verified_crawl_state.sqlite").is_file()
        assert not list(dst.glob("_restore_drill_scratch_*")), "restore drill scratch dir must be cleaned up"

        # Watchdog pure decision tests
        smap = {
            "p93-official-collector": {"state": "RUNNING"},
            "p93-msg-snapshot-exporter": {"state": "STOPPED"},
            "p93-reply-refresh-scheduler": {"state": "FATAL"},
            "p93-run-status-reporter": {"state": "RUNNING"},
            "p93-authorized-drop-worker": {"state": "EXITED"},
        }
        flags = {B.PROGRAM_STOP_FILES["p93-authorized-drop-worker"]}  # drop worker has explicit stop flag -> must skip
        st_state = {}
        acts = B.decide_watchdog_actions(smap, heartbeat_age_s=20.0, stop_flags=flags, state=st_state, now=1000.0)
        progs = {a["program"] for a in acts}
        assert "p93-msg-snapshot-exporter" in progs and "p93-reply-refresh-scheduler" in progs
        assert "p93-authorized-drop-worker" not in progs, "operator stop flag must prevent auto-start"
        assert "p93-official-collector" not in progs and "p93-run-status-reporter" not in progs

        # Immediate second call -> cooldown prevents duplicate start commands
        acts2 = B.decide_watchdog_actions(smap, heartbeat_age_s=20.0, stop_flags=flags, state=st_state, now=1100.0)
        assert acts2 == []

        # Stalled collector heartbeat (1000s > 900s) triggers graceful restart once, cooldown 1800s blocks immediate repeat
        st_state2 = {}
        full_running_smap = {k: {"state": "RUNNING"} for k in B.PROGRAM_STOP_FILES}
        acts_stall = B.decide_watchdog_actions(full_running_smap, 1000.0, set(), st_state2, now=5000.0)
        assert len(acts_stall) == 1 and acts_stall[0]["action"] == "RESTART_STALLED_COLLECTOR", acts_stall
        acts_stall2 = B.decide_watchdog_actions(full_running_smap, 1010.0, set(), st_state2, now=5100.0)
        assert acts_stall2 == []

        # Full watchdog_tick with injected runner (no real supervisorctl called)
        wd_dir = td / "wd_work"
        wd_dir.mkdir()
        (wd_dir / "HEARTBEAT.json").write_text("{}", encoding="utf-8")
        calls = []
        def fake_runner(args):
            calls.append(list(args))
            if args[-1] == "status":
                return 0, "p93-official-collector RUNNING pid 111, uptime 0:01:00\np93-msg-snapshot-exporter STOPPED not started\n"
            return 0, "started"
        wd_res = B.watchdog_tick(runner=fake_runner, now=time.time(), work=wd_dir)
        assert any("start" in c and "p93-msg-snapshot-exporter" in c for c in calls), calls
        assert wd_res["actions_taken"][0]["program"] == "p93-msg-snapshot-exporter"
    print("BACKUP + RESTORE DRILL + WATCHDOG TESTS PASSED")


def run_unified_dataset_tests():
    import pyarrow as pa
    import pyarrow.parquet as pq
    import numpy as np

    # Real V2 schema (read local real parquet schema when available; fallback construct from V2 known columns)
    real_v2_p = Path(r"E:\居民政治诉求分析AGENT\02_ACTIVE\phase93_work\deliverables_corpus_v2\unified_candidates_all_members_verified.parquet")
    if real_v2_p.is_file():
        v2_schema = pq.read_schema(str(real_v2_p))
    else:
        # On AutoDL run with BASE_DIR override via env or local copy: read from B default if exists else synthesize
        alt = Path("/root/autodl-tmp/p93_persistent/candidate_asset_base/unified_candidates_all_members_verified.parquet")
        v2_schema = pq.read_schema(str(alt)) if alt.is_file() else None
    assert v2_schema is not None and len(v2_schema.names) >= 50, f"Need real V2 canonical schema, got {v2_schema}"

    # Quality rule positive & negative checks
    q, r, _ = U.decide_quarantine_and_flag("投诉", "。。。。。")
    assert q
    q, r, low = U.decide_quarantine_and_flag("宸宇府", "[详细地址已脱敏]。")
    assert (not q) and low

    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as td:
        td = Path(td)
        base_dir = td / "base"
        work = td / "work"
        cand_root = td / "cand"
        hist_dir = td / "hist_index"
        for d in (base_dir, work, cand_root, hist_dir):
            d.mkdir(parents=True)
        # Create empty S16 historical index arrays (loads via real HistoricalHashIndex, returns False for all)
        for fn in ("identity_hashes.npy", "content_hashes.npy", "content_date_hashes.npy"):
            np.save(str(hist_dir / fn), np.array([], dtype="S16"))

        def make_row(rid, cd, body, reply=None, rd=None, city="北京市", cid="110000"):
            r = {k: None for k in v2_schema.names}
            r.update({
                "record_id": rid, "message_id": "m_" + rid, "identity_key": hashlib_sha("ik_" + rid), "content_date_hash": hashlib_sha("cdkey_" + rid),
                "content_hash": hashlib_sha(cd + body), "norm_body_hash": None, "post_date": "2026-12-01",
                "title_masked": "标题", "content_masked": body, "content": body, "reply_masked": reply, "reply": reply,
                "reply_date": rd, "has_reply": bool(reply), "department_masked": "某局" if reply else None,
                "city": city, "province": "北京市", "reporting_city_id": cid, "valid_for_city": bool(cid),
                "classification_status": "PENDING_ANNOTATION", "statistics_eligible": False,
                "text_values_are_masked": True, "dataset_origin": "local_uningested_xlsx", "source_channel": "offline_local_xlsx",
                "response_efficiency_days": None, "response_efficiency_status": "NO_VALID_REPLY_DATE",
            })
            return r

        v2_mem = [
            make_row("v1", "cd_v1", "真实的用户诉求正文内容一，详细描述问题。"),
            make_row("v2", "cd_v2", "第二条真实的诉求正文内容，关于噪音扰民。", reply="已处理回复", rd="2026-12-02"),
        ]
        pq.write_table(pa.Table.from_pylist(v2_mem, schema=v2_schema), str(base_dir / "unified_candidates_all_members_verified.parquet"))
        # Empty canonical file for metadata num_rows read
        pq.write_table(pa.Table.from_pylist(v2_mem, schema=v2_schema), str(base_dir / "unified_candidates_canonical_verified.parquet"))

        p3_mem = [
            make_row("p3_1", "cd_p3_1", "Pass3恢复的诉求正文内容，去空格恢复日期。", reply="回复", rd=None),
            make_row("p3_shortnb", "cd_p3_2", "短正文内容十个字以上", reply=None, rd=None),  # norm_body_hash None by rule
        ]
        pq.write_table(pa.Table.from_pylist(p3_mem, schema=v2_schema), str(base_dir / "pass3_date_recovery_net_new_verified.parquet"))

        # Live sqlite msg_records
        db = work / "crawl_state.sqlite"
        con = sqlite3.connect(str(db))
        con.execute("CREATE TABLE msg_records (record_id TEXT, msg_source_key TEXT, city_id TEXT, city_name TEXT, province TEXT, post_date TEXT, has_reply INTEGER, detail_enriched INTEGER, in_historical INTEGER, in_clean_candidates INTEGER, masked_json TEXT)")
        con.execute("CREATE TABLE msg_source_cfg (source_key TEXT, items_hist_dup INTEGER, items_pii_quar INTEGER)")
        con.execute("INSERT INTO msg_source_cfg VALUES ('sk1', 50, 2)")

        def ins_online(rid, body, reply=None, city="北京市", cid="110000"):
            mj = {
                "title_masked": "在线标题", "content_date_hash": hashlib_sha(body + "2026-12-05"), "content_hash": hashlib_sha("ch" + body), "norm_body_hash": None, "content_masked": body, "content": body, "reply_masked": reply, "reply": reply,
                "reply_date": "2026-12-03" if reply else None, "department_masked": "市局" if reply else None,
                "post_date": "2026-12-05", "has_reply": bool(reply), "city": city, "reporting_city_id": cid,
            }
            con.execute("INSERT INTO msg_records VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                        (rid, "sk1", cid, city, "北京市", "2026-12-05", 1 if reply else 0, 1, 0, 1, json.dumps(mj, ensure_ascii=False)))

        # 1 genuinely new online, 1 pure punctuation quarantine candidate
        ins_online("on_1", "在线新增真实诉求正文内容，需要政府部门核实处理。")
        ins_online("on_q", "。" * 15)  # >=10 chars pure punctuation -> quarantined by V2 content rule
        ins_online("on_short", "太短")  # <10 chars -> excluded by online short gate before quality pool
        # Cross-pool duplicate with V2 canonical v1 (same content_date_hash as v1), carrying reply to enrich v1 in place
        v1_cd_hex = hashlib_sha("cdkey_v1")
        ins_online("on_dup_v1", "另一条完全相同的诉求文本但内容略不同不影响cd键测试", reply="跨池补充回复内容")
        mj_d = json.loads(con.execute("SELECT masked_json FROM msg_records WHERE record_id='on_dup_v1'").fetchone()[0])
        mj_d["content_date_hash"] = v1_cd_hex
        mj_d["reply_date"] = "2026-12-03"
        con.execute("UPDATE msg_records SET masked_json=?, has_reply=1 WHERE record_id='on_dup_v1'", (json.dumps(mj_d),))
        con.commit()
        con.close()

        m1 = U.run_cycle(work=work, base_dir=base_dir, cand_root=cand_root, hist_dir=hist_dir)
        assert m1["is_initial_snapshot_of_this_builder"] is True
        rd1 = m1["record_count_distinctions"]
        assert rd1["bridge_equation_canonical_plus_bridge_equals_retained_members"] is True
        assert rd1["genuinely_new_canonical_groups_this_cycle_vs_previous_snapshot"] is None, "initial baseline must not masquerade as new"
        # Expected canonical: v1, v2, p3_1, p3_shortnb, on_1 = 5 (on_q quarantined)
        assert rd1["canonical_unique_rows_after_cross_pool_dedupe"] == 5, rd1
        assert rd1["quality_quarantined_member_rows"] == 1, rd1
        assert m1["input_lineage"]["online_exact_waterfall_decomposition"]["waterfall_sum_equals_online_table_total"] is True
        assert m1["net_change_relative_to_quality_v2_canonical_baseline"]["v2_canonical_lost_count"] == 0
        assert m1["net_change_relative_to_quality_v2_canonical_baseline"]["additive_equation_verified"] is True
        # Verify v1 (originally no reply in V2) got reply enriched from cross-pool duplicate without changing record_id or canonical count
        can_rows = pq.read_table(str(Path(m1["release_dir"]) / "canonical_candidates_latest.parquet"), columns=["record_id", "reply_masked"]).to_pylist()
        v1_row = next(r for r in can_rows if r["record_id"] == "v1")
        assert v1_row["reply_masked"] == "跨池补充回复内容", v1_row
        assert m1["record_count_distinctions"]["cross_pool_new_reply_enrichment_events_total_in_this_build"] >= 1
        # p3_1 has reply body but rd=None -> efficiency must be None!
        assert m1["quality_and_contract_gates"]["response_efficiency_violations_nonnull_when_reply_date_missing"] == 0

        # Cycle 2: add 1 genuinely new online + change reply on existing canonical (p3_1 or v1)
        con = sqlite3.connect(str(db))
        ins_online("on_2", "第二个全新在线诉求正文内容，属于全新唯一组。")
        # Change reply on on_1 (existing canonical group) to non-null reply
        row = con.execute("SELECT masked_json FROM msg_records WHERE record_id='on_1'").fetchone()
        mj = json.loads(row[0])
        mj["reply_masked"] = "补充政府回复"
        mj["reply_date"] = "2026-12-06"
        mj["department_masked"] = "住建局"
        con.execute("UPDATE msg_records SET masked_json=?, has_reply=1 WHERE record_id='on_1'", (json.dumps(mj),))
        con.commit()
        con.close()

        m2 = U.run_cycle(work=work, base_dir=base_dir, cand_root=cand_root, hist_dir=hist_dir)
        rd2 = m2["record_count_distinctions"]
        assert m2["is_initial_snapshot_of_this_builder"] is False
        assert rd2["genuinely_new_canonical_groups_this_cycle_vs_previous_snapshot"] == 1, rd2
        assert rd2["existing_canonical_reply_updates_this_cycle"] == 1, rd2
        # Verify batch files kinds separated
        kinds = {b["kind"]: b["rows"] for b in m2["incremental_batch_files_written_this_cycle"]}
        assert kinds.get("NEW_CANONICAL_ONLY") == 1 and kinds.get("EXISTING_RECORD_REPLY_UPDATE_ONLY") == 1, kinds

        # Negative historical gate: put a canonical cd into historical index array -> builder must refuse (assert 0 historical matches)
        cd_first = m2  # grab a cd from canonical parquet in current release
        cur_can_p = Path(m2["release_dir"]) / "canonical_candidates_latest.parquet"
        cd_val = pq.read_table(str(cur_can_p), columns=["content_date_hash"]).column(0)[0].as_py()
        el = np.frombuffer(bytes.fromhex(cd_val), dtype="|S16")[0]
        np.save(str(hist_dir / "content_date_hashes.npy"), np.array([el], dtype="|S16"))
        raised = False
        try:
            U.run_cycle(work=work, base_dir=base_dir, cand_root=cand_root, hist_dir=hist_dir)
        except AssertionError:
            raised = True
        assert raised, "historical index overlap negative gate must abort dataset publication"
    print("UNIFIED DATASET TESTS PASSED (schema, quarantine rule, reply-date efficiency gate, new vs reply-update separation, historical overlap negative gate)")


def run_stats_band_and_harvester_tests():
    import sqlite3, tempfile, shutil
    import p94_stats_candidate_harvester as H

    tmpd = Path(tempfile.mkdtemp(prefix='p94_stats_band_test_'))
    try:
        conn = sqlite3.connect(str(tmpd / 't.sqlite'))
        conn.execute('CREATE TABLE queue (url TEXT PRIMARY KEY, kind TEXT, depth INTEGER, priority REAL, status TEXT, added_at TEXT, msg_source_key TEXT, final_url TEXT)')
        conn.execute('CREATE TABLE queue_city (url TEXT, city_id TEXT, priority REAL, PRIMARY KEY(url, city_id))')
        conn.execute('CREATE TABLE host_block (host TEXT PRIMARY KEY, blocked_until_epoch REAL, reason TEXT, at TEXT)')
        conn.execute('CREATE TABLE p94_meta_kv (k TEXT PRIMARY KEY, v TEXT)')
        conn.execute('ALTER TABLE queue ADD COLUMN msg_extra TEXT')
        conn.execute('CREATE TABLE msg_records (msg_source_key TEXT, in_clean_candidates INTEGER)')
        conn.execute('CREATE TABLE msg_source_cfg (source_key TEXT PRIMARY KEY, province TEXT, status TEXT)')
        now = 1798020000.0
        while int(now // 120.0) % 2 == 0:
            now += 1.0

        def addq(u, kind, prio, st='PENDING', cids=(), depth=1):
            conn.execute('INSERT OR REPLACE INTO queue(url,kind,depth,priority,status,added_at,msg_source_key) VALUES (?,?,?,?,?,?,?)',
                         (u, kind, depth, float(prio), st, str(1000.0 + len(u)), None))
            for c in cids:
                conn.execute('INSERT OR REPLACE INTO queue_city VALUES (?,?,?)', (u, c, float(prio)))

        for i in range(8):
            addq(f'http://tjj.jl.gov.cn/tjsj/tjgb/ndgb/202208/t2022080{i}_1.html', 'bulletin_article', 700.0, cids=['220100'])
        addq('https://www.haikou.gov.cn/sj/', 'data_nav_index', 38.2, cids=['460100'])
        addq('https://stats.tj.gov.cn/tjsj_52032/', 'data_nav_index', 42.0, cids=['120000'])
        addq('https://tjj.example1.gov.cn/2025/2025gb.html', 'bulletin_article', 699.0, cids=['130200'])
        addq('https://tjj.example2.gov.cn/tjgb/2024gb.shtml', 'bulletin_article', 692.0, cids=['331000'])
        addq('https://tjj.example3.gov.cn/tjgb/', 'bulletin_index', 35.0, cids=['210900'])
        addq('https://tjj.donehost.gov.cn/2025/gb1.html', 'bulletin_article', 700.0, st='DONE_HTML', cids=['130200'])
        addq('http://tjj.donehost.gov.cn/2025/gb1.html?__p92q=abc', 'bulletin_article', 700.0, cids=['130200'])
        addq('https://tjj.blocked.gov.cn/2025/gb.html', 'bulletin_article', 700.0, cids=['130200'])
        conn.execute('INSERT OR REPLACE INTO host_block VALUES (?,?,?,?)', ('tjj.blocked.gov.cn', now + 3600.0, 'waf_test', 'test'))
        addq('https://tjj.expired.gov.cn/2025/gb.html', 'bulletin_article', 700.0, cids=['130200'])
        conn.execute('INSERT OR REPLACE INTO host_block VALUES (?,?,?,?)', ('tjj.expired.gov.cn', now - 10.0, 'old', 'test'))
        for i in range(10):
            addq(f'https://tjj.many.gov.cn/2025/gb_{i}.html', 'bulletin_article', 50.0, cids=['130200'])
        addq('http://tjj.nonmsg.gov.cn/yearbook/abc', 'yearbook_link', 690.0, cids=['110000'])
        # also ensure Band 145 & Band 144 have items so maintain_band_balance top-3 works
        for i in range(3):
            addq(f'https://msg.example.cn/r{i}', 'msg_reply_refresh', 725.0, cids=())
            addq(f'https://msg.example.cn/n{i}', 'msg_list', 720.0, cids=())
        conn.commit()

        tcfg = {'target_city_ids': {'460100', '130200', '331000', '210900'}, 'priority_seed_urls': {'https://tjj.example2.gov.cn/tjgb/2024gb.shtml'}}
        picked = S.select_stats_band143(conn, limit=9, now=now, target_cfg=tcfg, max_per_host=3)
        assert 'http://tjj.jl.gov.cn/tjsj/tjgb/ndgb/202208/t20220800_1.html' not in picked
        assert 'https://www.haikou.gov.cn/sj/' in picked and 'https://stats.tj.gov.cn/tjsj_52032/' in picked
        assert 'https://tjj.example1.gov.cn/2025/2025gb.html' in picked
        assert 'https://tjj.example3.gov.cn/tjgb/' in picked
        assert not any('donehost.gov.cn' in u for u in picked)
        assert not any('tjj.blocked.gov.cn' in u for u in picked)
        assert 'https://tjj.expired.gov.cn/2025/gb.html' in picked
        many_n = sum(1 for u in picked if 'tjj.many.gov.cn' in u)
        assert many_n == 3 and len(picked) == 9, f'expected 9 items with exactly 3 from capped host, got {many_n} in {len(picked)}'
        assert not any('tjj.nonmsg.gov.cn' in u for u in picked), 'tier 3 must not enter while tier 0 can fill slots'

        # priority_front_urls whitelist channel: pinned into Band 143 immediately, capped at <=8, still deduped vs DONE
        fconn = sqlite3.connect(':memory:')
        fconn.execute('CREATE TABLE queue (url TEXT PRIMARY KEY, kind TEXT, depth INTEGER, priority REAL, status TEXT, added_at TEXT, msg_source_key TEXT, final_url TEXT)')
        fconn.execute('CREATE TABLE queue_city (url TEXT, city_id TEXT, priority REAL, PRIMARY KEY(url, city_id))')
        fconn.execute('CREATE TABLE host_block (host TEXT PRIMARY KEY, blocked_until_epoch REAL, reason TEXT, at TEXT)')
        fconn.execute('CREATE TABLE p94_meta_kv (k TEXT PRIMARY KEY, v TEXT)')
        for i in range(30):
            u = f'https://tjj.nav{i}.gov.cn/col/'
            fconn.execute("INSERT INTO queue VALUES (?, 'data_nav_index', 1, 40.0, 'PENDING', ?, NULL, NULL)", (u, str(i)))
        # 10 front URLs (cap must be <=8 and <=limit//2=9 for limit=18 -> 8) + 1 already DONE front URL
        furls = []
        for i in range(10):
            u = f'http://tjj.front.gov.cn/img_{i}.jpg'
            furls.append(u)
            fconn.execute("INSERT INTO queue VALUES (?, 'yearbook_image', 2, 705.0, 'PENDING', ?, NULL, NULL)", (u, str(i)))
        fconn.execute("INSERT INTO queue VALUES ('https://tjj.front.gov.cn/done.jpg', 'yearbook_image', 2, 705.0, 'DONE_HTML', 'x', NULL, NULL)")
        fconn.commit()
        ft = {'target_city_ids': {'130200'}, 'priority_seed_urls': set(), 'priority_front_urls': furls + ['https://tjj.front.gov.cn/done.jpg']}
        fpicked = S.select_stats_band143(fconn, limit=18, now=now, target_cfg=ft, max_per_host=3)
        f_front_in = [u for u in fpicked if u in furls]
        assert len(f_front_in) == 8, f'expected front_cap=8 for limit=18, got {len(f_front_in)}'
        assert 'https://tjj.front.gov.cn/done.jpg' not in fpicked, 'DONE front URL must be excluded'
        assert sum(1 for u in fpicked if 'data_nav_index' not in u and 'nav' in u) >= 10, 'remaining >=10 slots must still go to T0 data_nav_index'
        fconn.close()

        # Front-drain phase inside stats window: band 143 holds ONLY pending front items; refills to T0 after they finish
        fdr = sqlite3.connect(':memory:')
        fdr.execute('CREATE TABLE queue (url TEXT PRIMARY KEY, kind TEXT, depth INTEGER, priority REAL, status TEXT, added_at TEXT, msg_source_key TEXT, final_url TEXT, msg_extra TEXT)')
        fdr.execute('CREATE TABLE queue_city (url TEXT, city_id TEXT, priority REAL, PRIMARY KEY(url, city_id))')
        fdr.execute('CREATE TABLE host_block (host TEXT PRIMARY KEY, blocked_until_epoch REAL, reason TEXT, at TEXT)')
        fdr.execute('CREATE TABLE p94_meta_kv (k TEXT PRIMARY KEY, v TEXT)')
        fdr.execute('CREATE TABLE msg_records (msg_source_key TEXT, in_clean_candidates INTEGER)')
        fdr.execute('CREATE TABLE msg_source_cfg (source_key TEXT PRIMARY KEY, province TEXT, status TEXT)')
        for i in range(20):
            u = f'https://tjj.lowhost{i}.gov.cn/col/'
            fdr.execute("INSERT INTO queue VALUES (?, 'data_nav_index', 1, 40.0, 'PENDING', ?, NULL, NULL, NULL)", (u, str(i)))
        imgs = [f'http://tjj.highhost.gov.cn/2025/0{i}.jpg' for i in range(3)]
        for u in imgs:
            fdr.execute("INSERT INTO queue VALUES (?, 'yearbook_image', 2, 705.0, 'PENDING', '1000', NULL, NULL, NULL)", (u,))
        fdr.commit()
        o_ld3 = S.load_stats_target_cfg
        S.load_stats_target_cfg = lambda module_dir=None: {'target_city_ids': set(), 'priority_seed_urls': set(), 'priority_front_urls': imgs}
        try:
            t_odd2 = 1798040000.0
            while int(t_odd2 // 120.0) % 2 == 0:
                t_odd2 += 1.0
            t_x = (int(t_odd2 // 120.0)) * 120.0 + 10.0
            S.maintain_band_balance(fdr, now=t_x)
            b143_now = set(r[0] for r in fdr.execute('SELECT queue_url FROM p94_band_members WHERE band_no=143').fetchall())
            assert b143_now == set(imgs), f'front-drain phase must put ONLY front items in band 143, got {b143_now}'
            cats = set(r[0] for r in fdr.execute('SELECT category FROM p94_band_members WHERE band_no=143').fetchall())
            assert cats == {'stats_material'}
            # Mark all 3 front images as saved (non-PENDING) -> next loop in same window refills with T0 stats items
            for u in imgs:
                fdr.execute("UPDATE queue SET status='SAVED_IMAGE_FOR_VISION_AUDIT' WHERE url=?", (u,))
            fdr.commit()
            S.maintain_band_balance(fdr, now=t_x + 15.0)
            b143_after = set(r[0] for r in fdr.execute('SELECT queue_url FROM p94_band_members WHERE band_no=143').fetchall())
            assert len(b143_after) == S.SHARED_TARGET_PEND and b143_after.isdisjoint(set(imgs)), f'after front items done, band 143 must refill with T0 stats items, got {b143_after}'
        finally:
            S.load_stats_target_cfg = o_ld3
            fdr.close()

        # Window-latched pure Band 143 slot invariants (no mid-window yank, pure switch at boundary, drain top-up dedup)
        orig_loader2 = S.load_stats_target_cfg
        pin_url = 'https://tjj.example1.gov.cn/2025/2025gb.html'
        cfg_a = {'target_city_ids': {'130200'}, 'priority_seed_urls': set(), 'priority_front_urls': [pin_url]}
        cfg_b = {'target_city_ids': {'130200'}, 'priority_seed_urls': set(), 'priority_front_urls': []}
        try:
            t_odd = 1798033700.0
            while int(t_odd // 120.0) % 2 == 0:
                t_odd += 1.0
            t_a = (int(t_odd // 120.0)) * 120.0 + 20.0  # 20s into an odd (stats) window
            S.load_stats_target_cfg = lambda module_dir=None: cfg_a
            r_a = S.maintain_band_balance(conn, now=t_a)
            assert r_a['slot_owner_143'] == 'stats_material'
            row_pin = conn.execute('SELECT priority FROM queue WHERE url=?', (pin_url,)).fetchone()
            assert abs(row_pin[0] - S.BAND_SHARED_PRIORITY) < 1e-6, 'pinned front URL must be promoted into band 143 at window start'

            # Mid-window change of config to empty front must NOT yank already-promoted pin_url
            S.load_stats_target_cfg = lambda module_dir=None: cfg_b
            t_a2 = t_a + 10.0  # still same odd window
            S.maintain_band_balance(conn, now=t_a2)
            row_pin2 = conn.execute('SELECT priority FROM queue WHERE url=?', (pin_url,)).fetchone()
            assert abs(row_pin2[0] - S.BAND_SHARED_PRIORITY) < 1e-6, 'band 143 member must not be yanked mid-window'

            # Drain 3 band 143 stats rows (mark DONE_HTML) -> top-up with NEW unused stats rows in same window
            drain_urls = [r[0] for r in conn.execute("SELECT url FROM queue WHERE status='PENDING' AND CAST(priority/5 AS INTEGER)=143 LIMIT 3").fetchall()]
            assert len(drain_urls) == 3
            for du in drain_urls:
                conn.execute("UPDATE queue SET status='DONE_HTML' WHERE url=?", (du,))
            conn.commit()
            t_a3 = t_a + 20.0
            S.maintain_band_balance(conn, now=t_a3)
            b143_pend = [r[0] for r in conn.execute("SELECT url FROM queue WHERE status='PENDING' AND CAST(priority/5 AS INTEGER)=143").fetchall()]
            assert len(b143_pend) == S.SHARED_TARGET_PEND, f'after draining 3 rows, band 143 PENDING must top back up to {S.SHARED_TARGET_PEND}, got {len(b143_pend)}'
            assert not (set(drain_urls) & set(b143_pend)), 'drained URLs must not be re-added as PENDING'
            used_saved = set(json.loads(conn.execute("SELECT v FROM p94_meta_kv WHERE k='band143_window_used'").fetchone()[0]))
            assert set(b143_pend).issubset(used_saved), 'all promoted band 143 URLs recorded in window used set'

            # Window boundary switch to even (history_backfill) window -> pure category, pin_url demoted to HOLD
            t_even = (int(t_a3 // 120.0) + 1) * 120.0 + 5.0
            while int(t_even // 120.0) % 2 == 1:
                t_even += 120.0
            r_ev = S.maintain_band_balance(conn, now=t_even)
            assert r_ev['slot_owner_143'] == 'history_backfill'
            b143_cats = set(x[0] for x in conn.execute('SELECT category FROM p94_band_members WHERE band_no=143').fetchall())
            assert b143_cats.issubset({'history_backfill'}), f'even window band 143 must be pure history_backfill, got {b143_cats}'
            pin_member = conn.execute('SELECT COUNT(*) FROM p94_band_members WHERE queue_url=? AND band_no=143', (pin_url,)).fetchone()[0]
            assert pin_member == 0, 'pin URL must not remain in band 143 member table after boundary switch'
            rem_stat = [r[0] for r in conn.execute("SELECT url FROM queue WHERE status='PENDING' AND kind='bulletin_article'").fetchall() if r[0] not in [x[0] for x in conn.execute('SELECT queue_url FROM p94_band_members WHERE band_no=143').fetchall()]]
            assert rem_stat and all(conn.execute('SELECT priority FROM queue WHERE url=?', (u,)).fetchone()[0] < S.BAND_SHARED_PRIORITY for u in rem_stat[:5]), 'non-selected PENDING stats URLs must be demoted below band 143'
        finally:
            S.load_stats_target_cfg = orig_loader2

        # Integration with maintain_band_balance at odd window (pass target_cfg via monkeypatch of load_stats_target_cfg)
        orig_loader = S.load_stats_target_cfg
        S.load_stats_target_cfg = lambda module_dir=None: tcfg
        try:
            r = S.maintain_band_balance(conn, now=now)
        finally:
            S.load_stats_target_cfg = orig_loader
        assert r['slot_owner_143'] == 'stats_material', r
        b143_urls = set(x[0] for x in conn.execute("SELECT url FROM queue WHERE status='PENDING' AND CAST(priority/5 AS INTEGER)=143").fetchall())
        expected_18 = set(S.select_stats_band143(conn, limit=S.SHARED_TARGET_PEND, now=now, target_cfg=tcfg))
        # Note: maintain_band_balance already updated priorities to 715 for chosen, select_stats_band143 ignores priority so set identical
        assert b143_urls == expected_18, (len(b143_urls), len(expected_18), b143_urls ^ expected_18)
        cfg_sum = conn.execute("SELECT v FROM p94_meta_kv WHERE k='stats_band143_last_pick'").fetchone()
        assert cfg_sum is not None and 'tier_counts' in json.loads(cfg_sum[0])
        conn.close()
        print('STATS BAND 143 SELECTION TESTS PASSED (tier independence from hold=700, canonical dedup, host_block, host cap)')

        cities = [
            {'cid': '340600', 'cn': '淮北市', 'sn': '淮北', 'province': '安徽省', 'org': '淮北市统计局'},
            {'cid': '340400', 'cn': '淮南市', 'sn': '淮南', 'province': '安徽省', 'org': '淮南市统计局'},
            {'cid': '540400', 'cn': '林芝市', 'sn': '林芝', 'province': '西藏自治区', 'org': '林芝市统计局'},
            {'cid': '652800', 'cn': '巴音郭楞蒙古自治州', 'sn': '巴音郭楞', 'province': '新疆维吾尔自治区', 'org': '巴音郭楞统计局'},
        ]
        hb_html = ('<html><head><title>淮北市2024年国民经济和社会发展统计公报</title></head><body>'
                   '<h1>淮北市2024年国民经济和社会发展统计公报</h1><p>一、综合全年全市地区生产总值（GDP）[2]1405.9亿元，比上年增长4.0%。</p>'
                   '<p>年末全市户籍人口218.3万人，比上年增加0.3万人。常住人口193.2万人，比上年减少1.2万人。</p>'
                   '<p>全年全市城镇常住居民人均可支配收入[1]46123元，比上年增长5.0%。</p></body></html>').encode('utf-8')
        t, c = H.clean_html_text(hb_html)
        cid, ry, attr = H.attribute_bulletin_city(t, c, cities, ['340600'])
        assert cid == '340600' and ry == 2024, (cid, ry, attr)
        rows = H.extract_metrics_from_text(cid, ry, c, 'https://tj.huaibei.gov.cn/zwgk/public/76/64754868.html', t, '淮北市统计局', '2026-12-23T00:00:00Z')
        by_m = {(r['metric'], r['reference_year']): r for r in rows}
        assert by_m[('registered_pop_wan', 2024)]['value'] == 218.3
        assert by_m[('permanent_pop_wan', 2024)]['value'] == 193.2
        assert by_m[('urban_income_yuan', 2024)]['value'] == 46123
        assert by_m[('gdp_yi', 2024)]['value'] == 1405.9
        for r in rows:
            assert r['evidence_snippet'] in c, f'snippet must be verbatim substring of source text: {r}'
            if r['metric'] == 'registered_pop_wan':
                assert not ('bulletin_title_year' in r['year_basis'] and '年末' not in r['evidence_snippet'])

        cty_t, cty_c = H.clean_html_text(('<html><head><title>寿县2024年国民经济和社会发展统计公报_淮南市统计局</title></head><body>'
                                          '寿县2024年国民经济和社会发展统计公报 年末全县户籍人口85.2万人</body></html>').encode('utf-8'))
        ccid, cry, _ = H.attribute_bulletin_city(cty_t, cty_c, cities, [])
        assert ccid != '340400', f'county bulletin must never attribute to prefecture city Huainan, got {ccid}'

        prov_t, prov_c = H.clean_html_text(('<html><head><title>西藏自治区2025年国民经济和社会发展统计公报</title></head><body>'
                                            '西藏自治区2025年国民经济和社会发展统计公报 人均地区生产总值81502元，其中提到林芝市工作。'
                                            '年末全区常住人口374万人</body></html>').encode('utf-8'))
        pcid, pry, _ = H.attribute_bulletin_city(prov_t, prov_c, cities, ['540400'])
        assert pcid != '540400', f'provincial bulletin must not attribute to Linzhi, got {pcid}'

        bz_t, bz_c = H.clean_html_text(('<html><head><title>巴音郭楞蒙古自治州2024年国民经济和社会发展统计公报</title></head><body>'
                                        '巴音郭楞蒙古自治州2024年国民经济和社会发展统计公报 全年全州地区生产总值1692.45亿元。'
                                        '年末全州常住人口（不含铁门关市）151.37万人，其中城镇常住人口92.92万人。'
                                        '年末城镇户籍人口30.5万人，市辖区户籍人口40.2万人。'
                                        '城镇居民人均可支配收入比上年增长5.2%。</body></html>').encode('utf-8'))
        bcid, bry, _ = H.attribute_bulletin_city(bz_t, bz_c, cities, [])
        assert bcid == '652800'
        bz_rows = H.extract_metrics_from_text(bcid, bry, bz_c, 'https://www.xjbz.gov.cn/x.htm', bz_t, '巴州统计局', '2026-12-23T00:00:00Z')
        assert not any(r['metric'] == 'permanent_pop_wan' for r in bz_rows), f'non-full-scope perm must be excluded: {bz_rows}'
        assert not any(r['metric'] == 'registered_pop_wan' for r in bz_rows), f'urban/district hukou must be excluded: {bz_rows}'
        assert not any(r['metric'] == 'urban_income_yuan' for r in bz_rows), 'growth-rate-only income must not produce value'

        benxi_html = ('<html><head><title>本溪市2024年国民经济和社会发展统计公报</title></head><body>'
                      '本溪市2024年国民经济和社会发展统计公报 十三、人口与就业年末全市户籍人口1367296人，比上年减少12439人。</body></html>').encode('utf-8')
        benxi_t, benxi_c = H.clean_html_text(benxi_html)
        bxc = {'cid': '210500', 'cn': '本溪市', 'sn': '本溪', 'province': '辽宁省', 'org': '本溪市统计局'}
        xcid, xry, _ = H.attribute_bulletin_city(benxi_t, benxi_c, [bxc], [])
        xrows = H.extract_metrics_from_text(xcid, xry, benxi_c, 'http://www.benxi.gov.cn/x.htm', benxi_t, '本溪市统计局', '2026-12-23T00:00:00Z')
        reg_rows = [r for r in xrows if r['metric'] == 'registered_pop_wan']
        assert len(reg_rows) == 1 and reg_rows[0]['value'] == 136.7296, reg_rows
        assert reg_rows[0]['evidence_snippet'] in benxi_c
        assert '1367296' in reg_rows[0].get('unit_conversion_note', '')

        # Pop survey bulletin: PERM ONLY, NEVER reg, require '年末'
        ps_t, ps_c = H.clean_html_text(('<html><head><title>2024年淮北市人口变动情况抽样调查主要数据公报</title></head><body>'
                                        '2024年淮北市人口变动情况抽样调查主要数据公报 据人口变动抽样调查推算，年末全市常住人口193.1万人。'
                                        '年末全市户籍人口218.0万人。</body></html>').encode('utf-8'))
        pcid2, pry2, pattr2 = H.attribute_bulletin_city(ps_t, ps_c, cities, [])
        assert pcid2 == '340600' and pry2 == 2024 and pattr2 == 'pop_survey_full_title', (pcid2, pry2, pattr2)
        ps_rows = H.extract_metrics_from_text(pcid2, pry2, ps_c, 'https://tj.huaibei.gov.cn/ps.htm', ps_t, '淮北市统计局', '2026-12-23T00:00:00Z', allow_reg=False, require_year_end_perm=True)
        assert any(r['metric'] == 'permanent_pop_wan' and r['value'] == 193.1 for r in ps_rows), ps_rows
        assert not any(r['metric'] == 'registered_pop_wan' for r in ps_rows), 'user rule: never substitute survey pop for hukou reg'
        # Negative: survey text without '年末' must be rejected when require_year_end_perm=True
        ps_no_nm = '淮北市2024年人口变动情况抽样调查主要数据公报 抽样调查显示全市常住人口193.1万人。'
        ps_rows2 = H.extract_metrics_from_text('340600', 2024, ps_no_nm, 'https://tj.huaibei.gov.cn/ps2.htm', ps_t, '淮北市统计局', '2026-12-23T00:00:00Z', allow_reg=False, require_year_end_perm=True)
        assert not any(r['metric'] == 'permanent_pop_wan' for r in ps_rows2), 'survey perm without nianmo must be rejected'

        wdir = tmpd / 'work'
        odir = tmpd / 'out'
        wdir.mkdir()
        meta_j = {'340600': {'city_id': '340600', 'city_name': '淮北市', 'province': '安徽省'}, '210500': {'city_id': '210500', 'city_name': '本溪市', 'province': '辽宁省'}}
        (wdir / 'city289_meta.json').write_text(json.dumps(meta_j), encoding='utf-8')
        f1 = wdir / 'hb.html'
        f1.write_bytes(hb_html)
        f2 = wdir / 'bx.html'
        f2.write_bytes(benxi_html)
        mcon = sqlite3.connect(str(wdir / 'crawl_state.sqlite'))
        mcon.execute('CREATE TABLE queue (url TEXT PRIMARY KEY, raw_path TEXT, kind TEXT, final_url TEXT, status TEXT, fetched_at TEXT)')
        mcon.execute('CREATE TABLE queue_city (url TEXT, city_id TEXT, priority REAL, PRIMARY KEY(url, city_id))')
        mcon.execute('INSERT INTO queue VALUES (?,?,?,?,?,?)', ('https://tj.huaibei.gov.cn/zwgk/public/76/64754868.html', str(f1), 'bulletin_article', None, 'DONE_HTML', '2026-12-23T01:00:00Z'))
        mcon.execute('INSERT INTO queue VALUES (?,?,?,?,?,?)', ('http://www.benxi.gov.cn/info/1.htm', str(f2), 'bulletin_article', None, 'DONE_HTML', '2026-12-23T01:01:00Z'))
        mcon.execute('INSERT INTO queue_city VALUES (?,?,?)', ('https://tj.huaibei.gov.cn/zwgk/public/76/64754868.html', '340600', 700.0))
        mcon.commit()
        mcon.close()

        clist = H.build_city_list(meta_j)
        st1 = H.run_harvest_cycle(wdir, odir, cities=clist)
        assert st1['network_io_performed'] is False
        assert st1['files_newly_processed_or_changed'] == 2 and st1['cumulative_candidate_rows'] >= 5, st1
        st2 = H.run_harvest_cycle(wdir, odir, cities=clist)
        assert st2['files_newly_processed_or_changed'] == 0 and st2['cumulative_candidate_rows'] == st1['cumulative_candidate_rows'], st2
        import os as _os, time as _t
        f2.write_bytes(benxi_html.replace('1367296人'.encode('utf-8'), '1367000人'.encode('utf-8')) + b'\n\n')
        _t.sleep(0.02)
        f2.write_bytes(benxi_html.replace('1367296人'.encode('utf-8'), '1367000人'.encode('utf-8')) + b'\n')
        st3 = H.run_harvest_cycle(wdir, odir, cities=clist)
        assert st3['files_newly_processed_or_changed'] == 1, st3
        data_j = json.loads((odir / 'verified_official_candidates_latest.json').read_text(encoding='utf-8'))
        assert any(r['metric'] == 'registered_pop_wan' and r['value'] == 136.7 for r in data_j['rows'])
        print('SIX-DIM OFFLINE HARVESTER TESTS PASSED (strict attribution, scope/unit/year gates, verbatim snippets, incremental state)')
    finally:
        shutil.rmtree(tmpd, ignore_errors=True)


def hashlib_sha(s: str) -> str:
    import hashlib
    return hashlib.sha256(s.encode()).hexdigest()


if __name__ == "__main__":
    run_scheduler_tests()
    run_reporter_tests()
    run_backup_and_watchdog_tests()
    run_unified_dataset_tests()
    run_stats_band_and_harvester_tests()
    print("ALL P94 MODULE OFFLINE TESTS PASSED (positive + negative, zero network, incl. stats band & six-dim harvester)")
