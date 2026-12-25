# -*- coding: utf-8 -*-
"""Offline tests for Phase 10 Band 145 detail precision fixes (ZERO network I/O)."""
import json
import sqlite3
import sys
import tempfile
import time
import types
from pathlib import Path

HERE = Path(__file__).resolve().parent
if str(HERE) not in sys.path:
    sys.path.insert(0, str(HERE))

import official_global_collector_lab as GC  # noqa: E402
import p94_scheduler_core as S  # noqa: E402
import p10_priority_flag_keeper as FK  # noqa: E402


def _make_sched_db(td, name):
    con = sqlite3.connect(str(Path(td) / name))
    con.execute("CREATE TABLE queue(url TEXT PRIMARY KEY, kind TEXT, depth INTEGER, priority REAL, status TEXT, added_at TEXT, msg_source_key TEXT, req_url TEXT, msg_extra TEXT, final_url TEXT, method TEXT, body_form TEXT, body_is_json INTEGER, referer TEXT, task_sig TEXT, attempts INTEGER, http_status INTEGER, note TEXT, fetched_at TEXT, content_kind TEXT, raw_path TEXT)")
    S.ensure_schema(con)
    con.execute("CREATE TABLE msg_source_cfg(source_key TEXT PRIMARY KEY, family TEXT, city_name TEXT, province TEXT, city_id TEXT, config_json TEXT, status TEXT)")
    con.execute("CREATE TABLE msg_records(record_id TEXT PRIMARY KEY, msg_source_key TEXT, city_id TEXT, city_name TEXT, province TEXT, in_clean_candidates INTEGER, in_historical INTEGER, post_date TEXT, detail_url TEXT, has_reply INTEGER, masked_json TEXT, first_saved_at TEXT)")
    import p95_source_expansion as _SX
    _SX.ensure_expansion_tables(con)
    return con


def test_prio_fifo_beats_shared_portal_host_done():
    assert GC.MIN_INTERVAL_S == 12.65, GC.MIN_INTERVAL_S
    con = sqlite3.connect(":memory:")
    con.row_factory = sqlite3.Row
    con.execute("CREATE TABLE queue(url TEXT PRIMARY KEY, kind TEXT, priority REAL, status TEXT, added_at TEXT, msg_source_key TEXT)")
    con.execute("CREATE TABLE p94_band_members(queue_url TEXT PRIMARY KEY, band_no INTEGER, category TEXT, assigned_epoch REAL)")
    # Beijing shared portal has 300 DONE non-message pages -> host_done=300; Chongqing host_done=250
    for i in range(300):
        con.execute("INSERT INTO queue VALUES (?,?,?,?,?,?)", (f"https://www.beijing.gov.cn/stats/{i}", "bulletin_article", 700.0, "DONE_HTML", f"{i}", None))
    for i in range(250):
        con.execute("INSERT INTO queue VALUES (?,?,?,?,?,?)", (f"https://www.cq.gov.cn/stats/{i}", "bulletin_article", 700.0, "DONE_HTML", f"{i}", None))
    # Band 145: Beijing detail (host_done 300, added_at 100), Chongqing detail (host_done 250, added_at 120), Changzhou subdomain (host_done 1, added_at 130)
    u_bj = "https://www.beijing.gov.cn/hudong/d1"
    u_cq = "https://www.cq.gov.cn/hdjl/d1"
    u_cz = "https://kjj.changzhou.gov.cn/index.php?a=show&id=1"
    for u, ad in ((u_bj, "100"), (u_cq, "120"), (u_cz, "130")):
        con.execute("INSERT INTO queue VALUES (?,?,?,?,?,?)", (u, "msg_detail", 725.0, "PENDING", ad, "sk"))
        con.execute("INSERT INTO p94_band_members VALUES (?,145,'prio_2026_detail',1.0)", (u,))
    # also non-prio band 145 rows with low host_done
    for i in range(40):
        con.execute("INSERT INTO queue VALUES (?,?,?,?,?,?)", (f"https://www.otherhost{i}.gov.cn/d", "msg_detail", 725.0, "PENDING", f"5{i}", None))
    con.commit()
    fake = types.SimpleNamespace(db=types.SimpleNamespace(con=con), _sched_turn=0, _band_last_picked={}, https_hosts=set())
    picked_prio_seq = []
    for _ in range(60):
        r = GC._next_task_row if hasattr(GC, "_next_task_row") else GC.GlobalCollector._next_task_row
        row = r(fake)
        con.execute("UPDATE queue SET status='DONE_MSG_DETAIL' WHERE url=?", (row["url"],))
        con.commit()
        if row["url"] in (u_bj, u_cq, u_cz):
            picked_prio_seq.append(row["url"])
        if len(picked_prio_seq) >= 3:
            break
    assert picked_prio_seq[:3] == [u_bj, u_cq, u_cz], f"expected FIFO [BJ,CQ,CZ], got {picked_prio_seq[:3]}"
    print("test_prio_fifo_beats_shared_portal_host_done PASSED")


def test_band145_excludes_dead_sources_and_complete_tier4():
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as td:
        con = _make_sched_db(td, "b.sqlite")
        # stopped parser mismatch source (detail 404s in real life) with 5000 PENDING details, early added_at
        con.execute("INSERT INTO msg_source_cfg(source_key,status,province,config_json) VALUES ('dead_src','STOPPED_PARSER_MISMATCH','广西壮族自治区','{}')")
        for i in range(5000):
            con.execute("INSERT INTO queue(url,kind,depth,priority,status,added_at,msg_source_key,req_url,msg_extra) VALUES (?,?,?,?,?,?,?,?,?)",
                        (f"https://www.fcgs.gov.cn/d{i}", "msg_detail", 0, 700.0, "PENDING", f"179800{i:07.0f}", "dead_src", f"https://www.fcgs.gov.cn/d{i}", "{}"))
        # complete clean rows with reply body AND reply_date (tier 4) -> should NOT be promoted while unfetched exists
        con.execute("INSERT INTO msg_source_cfg(source_key,status,province,config_json) VALUES ('complete_src','PAGINATING','江苏省','{}')")
        for i in range(500):
            du = f"https://www.complete.gov.cn/d{i}"
            con.execute("INSERT INTO msg_records(record_id,msg_source_key,city_id,in_clean_candidates,in_historical,detail_url,has_reply,masked_json) VALUES (?,?,?,?,?,?,?,?)",
                        (f"c{i}", "complete_src", "320100", 1, 0, du, 1, json.dumps({"reply_date": "2026-12-01"})))
            con.execute("INSERT INTO queue(url,kind,depth,priority,status,added_at,msg_source_key,req_url,msg_extra) VALUES (?,?,?,?,?,?,?,?,?)",
                        (f"https://q.complete/{i}", "msg_detail", 0, 700.0, "PENDING", f"179801{i:07.0f}", "complete_src", du, "{}"))
        # priority sources BJ / CQ / TJ unfetched details
        for sk in ("p10_bj_xjxd", "p10_cq_lyxd", "p10_tj_publicList"):
            con.execute("INSERT INTO msg_source_cfg(source_key,status,province,config_json) VALUES (?,?,?,?)", (sk, "PAGINATING", "北京市", json.dumps({"priority_2026_source": True})))
            for i in range(80):
                con.execute("INSERT INTO queue(url,kind,depth,priority,status,added_at,msg_source_key,req_url,msg_extra) VALUES (?,?,?,?,?,?,?,?,?)",
                            (f"https://q.{sk}/{i}", "msg_detail", 0, 700.0, "PENDING", f"179810{i:07.0f}", sk, f"https://q.{sk}/{i}", "{}"))
        con.commit()
        S.maintain_band_balance(con, time.time())
        dead_in_145 = con.execute("SELECT COUNT(*) FROM queue q JOIN p94_band_members b ON b.queue_url=q.url WHERE q.msg_source_key='dead_src' AND b.band_no=145").fetchone()[0]
        dead_high = con.execute("SELECT COUNT(*) FROM queue WHERE msg_source_key='dead_src' AND priority>=715.0").fetchone()[0]
        unfetched_in_145 = con.execute("SELECT COUNT(*) FROM queue q JOIN p94_band_members b ON b.queue_url=q.url WHERE q.msg_source_key IN ('p10_bj_xjxd','p10_cq_lyxd','p10_tj_publicList') AND b.band_no=145").fetchone()[0]
        assert dead_in_145 == 0 and dead_high == 0, f"dead source rows leaked into Band 145/high priority: b145={dead_in_145} high={dead_high}"
        assert unfetched_in_145 == 240, f"expected all 240 unfetched details in Band 145 before any tier-4 fill, got {unfetched_in_145}"
        for sk in ("p10_bj_xjxd", "p10_cq_lyxd", "p10_tj_publicList"):
            n = con.execute("SELECT COUNT(*) FROM queue q JOIN p94_band_members b ON b.queue_url=q.url WHERE q.msg_source_key=? AND b.band_no=145 AND b.category='prio_2026_detail'", (sk,)).fetchone()[0]
            assert n >= 15, f"{sk} expected >=15 prio_2026_detail slots, got {n}"
        con.close()
    print("test_band145_excludes_dead_sources_and_complete_tier4 PASSED")


def test_flag_keeper_fixed_unflag_and_negative_gates():
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as td:
        dbp = str(Path(td) / "fk.sqlite")
        lp = Path(td) / "fk.log"
        con = sqlite3.connect(dbp)
        con.execute("CREATE TABLE msg_source_cfg(source_key TEXT PRIMARY KEY, family TEXT, status TEXT, config_json TEXT)")
        con.execute("CREATE TABLE p95_source_candidates(source_key TEXT PRIMARY KEY, status TEXT)")
        con.execute("CREATE TABLE msg_records(msg_source_key TEXT, in_clean_candidates INTEGER, in_historical INTEGER)")
        rows = [
            ("p10_bj_xjxd", "beijing_hdjl", "PAGINATING", {}, None),
            ("p10_cq_lyxd", "html_mapped", "EXHAUSTED_PAGES_DONE", {}, None),
            ("p10_tj_publicList", "json_mapped", "PAGINATING", {}, None),
            ("p10_tj_wmfkxd", "html_mapped", "CANDIDATE_REJECTED", {"priority_2026_source": True}, None),
            ("p95_changzhou_v2", "html_mapped", "PAGINATING", {"priority_2026_source": True}, "VERIFIED_ENROLLED"),
            ("p10_x_small", "html_mapped", "PAGINATING", {}, "VERIFIED_ENROLLED"),
            ("p10_x_big", "html_mapped", "PAGINATING", {}, "VERIFIED_ENROLLED"),
        ]
        for sk, fam, st, cfg, cst in rows:
            con.execute("INSERT INTO msg_source_cfg VALUES (?,?,?,?)", (sk, fam, st, json.dumps(cfg)))
            if cst:
                con.execute("INSERT INTO p95_source_candidates VALUES (?,?)", (sk, cst))
        for i in range(2):
            con.execute("INSERT INTO msg_records VALUES ('p10_x_small',1,0)")
        for i in range(120):
            con.execute("INSERT INTO msg_records VALUES ('p10_x_big',1,0)")
        con.commit()
        con.close()

        r1 = FK.tick(dbp, lp)
        assert set(r1["desired"]) == {"p10_bj_xjxd", "p10_cq_lyxd", "p10_tj_publicList", "p10_x_small"}, r1
        assert set(r1["unmarked"]) == {"p10_tj_wmfkxd", "p95_changzhou_v2"}, r1

        # NEGATIVE: even if rejected source is manually set to True, next tick unflags it; blocked fixed source not flagged
        con = sqlite3.connect(dbp)
        con.execute("UPDATE msg_source_cfg SET config_json=? WHERE source_key='p10_tj_wmfkxd'", (json.dumps({"priority_2026_source": True}),))
        con.execute("UPDATE msg_source_cfg SET status='BLOCKED_REFUSED' WHERE source_key='p10_cq_lyxd'")
        con.commit()
        con.close()
        r2 = FK.tick(dbp, lp)
        assert "p10_cq_lyxd" not in r2["desired"] and "p10_cq_lyxd" in r2["unmarked"], r2
        assert "p10_tj_wmfkxd" in r2["unmarked"], r2
    print("test_flag_keeper_fixed_unflag_and_negative_gates PASSED")


def test_probe_pool_p10_priority_and_interleave():
    import p95_source_expansion as SX
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as td:
        con = _make_sched_db(td, "pp.sqlite")
        # older non-p10 queued candidate enqueued 1 hour earlier
        con.execute("INSERT INTO msg_source_cfg(source_key,status,config_json) VALUES ('old_cand','CANDIDATE_PROBE','{}')")
        con.execute("INSERT INTO p95_source_candidates(source_key,config_json,status,first_enqueued_epoch) VALUES ('old_cand','{}','CANDIDATE_QUEUED',1000.0)")
        con.execute("INSERT INTO queue(url,kind,depth,priority,status,added_at,msg_source_key) VALUES ('u_old_list','msg_list',0,700.0,'PENDING','1','old_cand')")
        # 4 newer p10 queued candidates
        for i in range(4):
            sk = f"p10_cand{i}"
            con.execute("INSERT INTO msg_source_cfg(source_key,status,config_json) VALUES (?,?, '{}')", (sk, 'CANDIDATE_PROBE'))
            con.execute("INSERT INTO p95_source_candidates(source_key,config_json,status,first_enqueued_epoch,clean_rows) VALUES (?,'{}','CANDIDATE_QUEUED',?,0)", (sk, 50000.0 + i))
            con.execute("INSERT INTO queue(url,kind,depth,priority,status,added_at,msg_source_key) VALUES (?,?,?,?,?,?,?)", (f"u_p10_list{i}", "msg_list", 0, 700.0, "PENDING", str(i), sk))
        # 2 p10 detail-probe candidates each with 5 pending details (second candidate has more clean_rows so comes first)
        for k, cl in (("p10_dpA", 1), ("p10_dpB", 2)):
            con.execute("INSERT INTO msg_source_cfg(source_key,status,config_json) VALUES (?,?,'{}')", (k, 'CANDIDATE_PROBE'))
            con.execute("INSERT INTO p95_source_candidates(source_key,config_json,status,first_enqueued_epoch,clean_rows) VALUES (?,'{}','CANDIDATE_DETAIL_PROBE',?,?)", (k, 40000.0, cl))
            for j in range(5):
                con.execute("INSERT INTO queue(url,kind,depth,priority,status,added_at,msg_source_key) VALUES (?,?,?,?,?,?,?)", (f"u_{k}_d{j}", "msg_detail", 0, 700.0, "PENDING", str(j), k))
        con.commit()
        pool = SX.get_probe_pool_urls(con, limit=12, now=60000.0)
        assert pool[0] != "u_old_list", pool
        assert pool[1] == "u_p10_dpB_d0", f"expected detail probe of higher-clean p10_dpB second, got {pool[:4]}"
        # no candidate's details hog consecutive slots: detail URLs in first 6 must come from different sources
        det_first6 = [u for u in pool[:6] if "_d" in u]
        assert len(det_first6) >= 2 and len(set(det_first6)) == len(det_first6), pool[:8]
        assert "u_old_list" not in pool[:8], f"p10 probes must precede older non-p10 candidates, got {pool[:10]}"
        con.close()
    print("test_probe_pool_p10_priority_and_interleave PASSED")


if __name__ == "__main__":
    test_prio_fifo_beats_shared_portal_host_done()
    test_band145_excludes_dead_sources_and_complete_tier4()
    test_flag_keeper_fixed_unflag_and_negative_gates()
    test_probe_pool_p10_priority_and_interleave()
    print("ALL P10 BAND145 PRECISION TESTS PASSED")
