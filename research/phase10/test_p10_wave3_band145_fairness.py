# -*- coding: utf-8 -*-
"""Wave-3 offline tests: Band 145 fresh-detail fairness, detail-yield source tiers, sliding host rotation (ZERO network)."""
import json
import sqlite3
import time
import types
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
if str(HERE) not in sys.path:
    sys.path.insert(0, str(HERE))

import official_global_collector_lab as GC  # noqa: E402
import p94_scheduler_core as S  # noqa: E402


def _make_db():
    con = sqlite3.connect(":memory:")
    con.row_factory = sqlite3.Row
    con.execute("CREATE TABLE host_block(host TEXT PRIMARY KEY, blocked_until_epoch REAL, reason TEXT, created_at TEXT)")
    con.execute(
        "CREATE TABLE queue(url TEXT PRIMARY KEY, kind TEXT, depth INTEGER DEFAULT 0, priority REAL DEFAULT 700, status TEXT, "
        "added_at TEXT, msg_source_key TEXT, req_url TEXT, msg_extra TEXT, final_url TEXT, method TEXT, body_form TEXT, "
        "body_is_json INTEGER DEFAULT 0, referer TEXT, task_sig TEXT, attempts INTEGER DEFAULT 0, http_status INTEGER, "
        "note TEXT, fetched_at TEXT, content_kind TEXT, raw_path TEXT)"
    )
    S.ensure_schema(con)
    con.execute("CREATE TABLE msg_source_cfg(source_key TEXT PRIMARY KEY, family TEXT, city_name TEXT, province TEXT, city_id TEXT, config_json TEXT, status TEXT)")
    con.execute("CREATE TABLE msg_records(record_id TEXT PRIMARY KEY, msg_source_key TEXT, city_id TEXT, city_name TEXT, province TEXT, in_clean_candidates INTEGER, in_historical INTEGER, post_date TEXT, detail_url TEXT, has_reply INTEGER, masked_json TEXT, first_saved_at TEXT)")
    return con


def test_band145_excludes_already_saved_rows_and_demotes_zero_detail_yield_sources():
    assert GC.MIN_INTERVAL_S == 12.65
    con = _make_db()
    # 3 sources with high detail new_clean over 24h (20 tasks each, 18 nc = 90%) -> tier 0
    good_sks = ["sk_good_a", "sk_good_b", "sk_good_c"]
    now_s = time.time()
    iso_now = S.utc_iso(now_s - 3600.0)
    for sk in good_sks:
        con.execute("INSERT INTO msg_source_cfg(source_key,family,config_json,status) VALUES (?,?,?,?)", (sk, "json_mapped", "{}", "PAGINATING"))
        for i in range(20):
            u_done = f"https://done.{sk}.gov.cn/{i}"
            con.execute(
                "INSERT INTO queue(url,kind,status,priority,added_at,msg_source_key,req_url,note,fetched_at) VALUES (?,?,?,?,?,?,?,?,?)",
                (u_done, "msg_detail", "DONE_MSG_DETAIL", 725.0, str(1000 + i), sk, u_done, json.dumps({"new_clean": 1 if i < 18 else 0}), iso_now),
            )
        # each good source has 150 fresh H2 details not in msg_records (total 450 > pool target 390)
        for i in range(150):
            u = f"https://fresh.{sk}.gov.cn/{i}"
            ex = json.dumps({"fallback": {"post_date": f"2026-11-{(i % 28) + 1:02d}"}, "detail_key_url": u})
            con.execute("INSERT INTO queue(url,kind,status,priority,added_at,msg_source_key,req_url,msg_extra) VALUES (?,'msg_detail',?,700.0,?,?,?,?)",
                        (u, "PENDING", f"g{i}", sk, u, ex))
        # also 10 ALREADY SAVED clean nonhist rows in queue PENDING (must NOT enter Band 145 detail pool!)
        for i in range(10):
            u = f"https://fresh.{sk}.gov.cn/saved_{i}"
            con.execute(
                "INSERT INTO msg_records(record_id,msg_source_key,in_clean_candidates,in_historical,post_date,detail_url,has_reply,masked_json) VALUES (?,?,1,0,?,?,0,?)",
                (f"mr_{sk}_{i}", sk, "2026-11-01", u, json.dumps({"reply_date": None})),
            )
            ex = json.dumps({"fallback": {"post_date": "2026-11-01"}, "detail_key_url": u})
            con.execute("INSERT INTO queue(url,kind,status,priority,added_at,msg_source_key,req_url,msg_extra) VALUES (?,'msg_detail',?,700.0,?,?,?,?)",
                        (u, "PENDING", f"sv{i}", sk, u, ex))

    # zero-yield source (20 detail tasks, 0 new_clean in last 24h) with 30 fresh H2 details pending
    con.execute("INSERT INTO msg_source_cfg(source_key,family,config_json,status) VALUES ('sk_zero','json_mapped','{}','PAGINATING')")
    for i in range(20):
        u_done = f"https://zdone.gov.cn/{i}"
        con.execute("INSERT INTO queue(url,kind,status,priority,added_at,msg_source_key,req_url,note,fetched_at) VALUES (?,?,?,?,?,?,?,?,?)",
                    (u_done, "msg_detail", "DONE_MSG_DETAIL", 725.0, str(2000 + i), "sk_zero", u_done, json.dumps({"new_clean": 0, "updated_existing": 1}), iso_now))
    for i in range(30):
        u = f"https://zpend.gov.cn/{i}"
        ex = json.dumps({"fallback": {"post_date": "2026-12-05"}, "detail_key_url": u})
        con.execute("INSERT INTO queue(url,kind,status,priority,added_at,msg_source_key,req_url,msg_extra) VALUES (?,'msg_detail',?,700.0,?,?,?,?)",
                    (u, "PENDING", f"z{i}", "sk_zero", u, ex))
    con.commit()

    S.maintain_band_balance(con, now_s)
    b145_det_urls = [r[0] for r in con.execute("SELECT q.url FROM queue q JOIN p94_band_members m ON m.queue_url=q.url WHERE m.band_no=145 AND q.kind='msg_detail' AND q.status='PENDING'").fetchall()]
    assert b145_det_urls, "band145 detail pool empty"
    assert not any("/saved_" in u for u in b145_det_urls), "already-saved msg_records rows must not enter fresh band145 detail pool while fresh supply suffices"

    # Band 145 detail pool (390 slots) must be 100% good fresh details (zero saved rows, zero proven zero-yield source)
    good_in = [u for u in b145_det_urls if "/fresh.sk_good_" in u and "/saved_" not in u]
    assert len(good_in) == 390, f"expected all 390 band145 detail slots filled by good fresh details, got {len(good_in)} (total {len(b145_det_urls)})"
    assert len(b145_det_urls) == 390, f"unexpected band145 detail count {len(b145_det_urls)}"
    # Source diversity in prio_2026_detail tag: all 3 good sources represented
    tag_urls = [r[0] for r in con.execute("SELECT queue_url FROM p94_band_members WHERE band_no=145 AND category='prio_2026_detail'").fetchall()]
    for sk in good_sks:
        cnt_sk = sum(1 for u in tag_urls if f"fresh.{sk}.gov.cn" in u)
        assert cnt_sk >= 5, f"{sk} underrepresented in prio_2026_detail tag pool: {cnt_sk}"
    con.close()


def test_collector_band145_no_starvation_of_high_lifetime_host_and_no_consecutive_host_hammering():
    assert GC.MIN_INTERVAL_S == 12.65
    con = sqlite3.connect(":memory:")
    con.row_factory = sqlite3.Row
    con.execute("CREATE TABLE queue(url TEXT PRIMARY KEY, kind TEXT, priority REAL, status TEXT, added_at TEXT, msg_source_key TEXT)")
    con.execute("CREATE TABLE p94_band_members(queue_url TEXT PRIMARY KEY, band_no INTEGER, category TEXT, assigned_epoch REAL)")
    # High lifetime host_done host (enshi-like: 1500 DONE rows) with 20 fresh details in prio_2026_detail
    for i in range(1500):
        con.execute("INSERT INTO queue VALUES (?,?,?,?,?,?)", (f"http://www.enshi.gov.cn/old/{i}", "bulletin_article", 700.0, "DONE_HTML", f"0{i}", None))
    enshi_urls = []
    for i in range(20):
        u = f"http://www.enshi.gov.cn/new/{i}"
        enshi_urls.append(u)
        con.execute("INSERT INTO queue VALUES (?,?,?,?,?,?)", (u, "msg_detail", 725.0, "PENDING", f"100{i:03d}", "enshi"))
        con.execute("INSERT INTO p94_band_members VALUES (?,145,'prio_2026_detail',1.0)", (u,))
    # Low lifetime host_done host (xianyang-like: 20 DONE rows) with 40 prio_2026_detail details
    for i in range(20):
        con.execute("INSERT INTO queue VALUES (?,?,?,?,?,?)", (f"https://www.xianyang.gov.cn/old/{i}", "bulletin_article", 700.0, "DONE_HTML", f"1{i}", None))
    for i in range(40):
        u = f"https://www.xianyang.gov.cn/new/{i}"
        con.execute("INSERT INTO queue VALUES (?,?,?,?,?,?)", (u, "msg_detail", 725.0, "PENDING", f"000{i:03d}", "xy"))
        con.execute("INSERT INTO p94_band_members VALUES (?,145,'prio_2026_detail',1.0)", (u,))
    con.commit()

    fake = types.SimpleNamespace(db=types.SimpleNamespace(con=con), _sched_turn=0, _band_last_picked={}, https_hosts=set())
    picked = []
    for _ in range(400):
        r = GC.GlobalCollector._next_task_row(fake)
        u = r["url"]
        if "enshi.gov.cn/new/" in u or "xianyang.gov.cn/new/" in u:
            picked.append(u)
            con.execute("UPDATE queue SET status='DONE_MSG_DETAIL' WHERE url=?", (u,))
            con.commit()
        if len(picked) >= 20:
            break

    assert len(picked) == 20
    # Enshi MUST appear within first 20 picks (old lifetime host_done=1500 logic gave Enshi 0/40!)
    assert any("enshi.gov.cn/new/" in u for u in picked[:20]), f"high lifetime host_done starved: {picked}"
    # Never hammer same host on consecutive picks while both hosts have candidates
    hosts_seq = ["enshi" if "enshi" in u else "xy" for u in picked]
    same_adj = sum(1 for a, b in zip(hosts_seq, hosts_seq[1:]) if a == b)
    assert same_adj == 0, f"consecutive same-host hammering observed: {hosts_seq}"
    con.close()


def test_band144_noninline_zero_inline_lists_stay_out_and_details_fed_via_band145():
    con = _make_db()
    # non-inline source with 20 detail tasks and 18 new_clean (proven detail yield!) but list inline new_clean=0:
    # its non-inline list pages must NOT hog Band 144 fast lane, while its fresh details DO get Band 145 slots.
    con.execute("INSERT INTO msg_source_cfg(source_key,family,city_name,config_json,status) VALUES ('ni_src','json_mapped','宁源','{}','PAGINATING')")
    iso_now = S.utc_iso(time.time() - 1800.0)
    for i in range(20):
        u = f"https://ni.gov.cn/dd/{i}"
        con.execute("INSERT INTO queue(url,kind,status,priority,added_at,msg_source_key,req_url,note,fetched_at) VALUES (?,?,?,?,?,?,?,?,?)",
                    (u, "msg_detail", "DONE_MSG_DETAIL", 725.0, str(i), "ni_src", u, json.dumps({"new_clean": 1 if i < 18 else 0}), iso_now))
    for i in range(4):
        u = f"https://ni.gov.cn/done_list/{i}"
        con.execute("INSERT INTO queue(url,kind,status,priority,added_at,msg_source_key,note,fetched_at) VALUES (?,?, 'DONE_MSG_LIST',700.0,?,?,?,?)",
                    (u, "msg_list", str(i), "ni_src", json.dumps({"new_clean": 0, "page": i + 1, "detail_enqueued": 10}), iso_now))
    det_urls = []
    for i in range(20):
        du = f"https://ni.gov.cn/fresh/{i}"
        det_urls.append(du)
        ex = json.dumps({"fallback": {"post_date": "2026-11-15"}, "detail_key_url": du})
        con.execute("INSERT INTO queue(url,kind,status,priority,added_at,msg_source_key,msg_extra,req_url) VALUES (?,'msg_detail','PENDING',700.0,?,?,?,?)",
                    (du, f"d{i}", "ni_src", ex, du))
    list_urls = []
    for i in range(4):
        u = f"https://ni.gov.cn/pl/{i}"
        list_urls.append(u)
        con.execute("INSERT INTO queue(url,kind,status,priority,added_at,msg_source_key,msg_extra,req_url) VALUES (?, 'msg_list','PENDING',700.0,?,?,?,?)",
                    (u, f"p{i}", "ni_src", json.dumps({"page": i + 20}), u))
    con.commit()
    S.maintain_band_balance(con, time.time())
    for u in list_urls:
        r = con.execute("SELECT q.priority, m.category FROM queue q LEFT JOIN p94_band_members m ON m.queue_url=q.url WHERE q.url=?", (u,)).fetchone()
        assert r is not None and r[1] != "prio_2026_list" and float(r[0]) not in (722.0, 723.0, 724.0), f"non-inline zero-inline list leaked into fast 722 lane: {u} {r}"
    b145_urls = {r[0] for r in con.execute("SELECT queue_url FROM p94_band_members WHERE band_no=145").fetchall()}
    assert all(u in b145_urls for u in det_urls), "fresh non-inline details missing from Band 145 direct supply pool"
    con.close()


def test_band144_noninline_new_detail_discovery_721_backfill_rule():
    # Source that still inserts >=2 new detail tasks per list page (detail_enqueued=15) gets 721 backfill;
    # source with detail_enqueued=0 stays excluded from fast list tiers.
    con = _make_db()
    for sk, de_val in (("disc_src", 15), ("dead_disc_src", 0)):
        con.execute("INSERT INTO msg_source_cfg(source_key,family,city_name,config_json,status) VALUES (?, 'json_mapped', '市', '{}', 'PAGINATING')", (sk,))
        for i in range(12):
            con.execute("INSERT INTO msg_records(record_id,msg_source_key,in_clean_candidates,in_historical,post_date) VALUES (?,?,1,0,?)",
                        (f"r_{sk}_{i}", sk, "2026-11-01"))
        for i in range(4):
            u_done = f"https://{sk}.gov.cn/done_list/{i}"
            con.execute("INSERT INTO queue(url,kind,status,priority,added_at,msg_source_key,note,fetched_at) VALUES (?, 'msg_list', 'DONE_MSG_LIST', 700.0, ?, ?, ?, ?)",
                        (u_done, f"{i}", sk, json.dumps({"new_clean": 0, "detail_enqueued": de_val, "page": i + 1}), f"2026-12-26T05:0{i}:00Z"))
    u_live_721 = "https://disc_src.gov.cn/live_list"
    u_live_0 = "https://dead_disc_src.gov.cn/live_list"
    con.execute("INSERT INTO queue(url,kind,status,priority,added_at,msg_source_key,msg_extra,req_url) VALUES (?, 'msg_list', 'PENDING', 700.0, 'L1', 'disc_src', '{}', ?)", (u_live_721, u_live_721))
    con.execute("INSERT INTO queue(url,kind,status,priority,added_at,msg_source_key,msg_extra,req_url) VALUES (?, 'msg_list', 'PENDING', 700.0, 'L2', 'dead_disc_src', '{}', ?)", (u_live_0, u_live_0))
    con.commit()
    S.maintain_band_balance(con, time.time())
    r721 = con.execute("SELECT q.priority, m.category FROM queue q LEFT JOIN p94_band_members m ON m.queue_url=q.url WHERE q.url=?", (u_live_721,)).fetchone()
    r0 = con.execute("SELECT q.priority, m.category FROM queue q LEFT JOIN p94_band_members m ON m.queue_url=q.url WHERE q.url=?", (u_live_0,)).fetchone()
    assert float(r721[0]) == 721.0 and r721[1] == "prio_2026_list", f"expected 721 prio_2026_list backfill tier for active detail-discovery list: {r721}"
    assert r0[1] != "prio_2026_list" and float(r0[0]) not in (721.0, 722.0, 723.0, 724.0), f"zero detail-enqueue list should not enter fast lane: {r0}"
    con.close()


def test_collector_band145_multi_subdomain_source_does_not_crowd_single_domain_sources():
    # Regression: Changzhou has many department subdomains while Enshi/Jiujiang/Guangzhou/Lianyungang use 1 domain each.
    # Source-level recent fairness must give each of the 5 equal-supplied sources a balanced share.
    con = sqlite3.connect(":memory:")
    con.row_factory = sqlite3.Row
    con.execute("CREATE TABLE queue(url TEXT PRIMARY KEY, kind TEXT, priority REAL, status TEXT, added_at TEXT, msg_source_key TEXT)")
    con.execute("CREATE TABLE p94_band_members(queue_url TEXT PRIMARY KEY, band_no INTEGER, category TEXT, assigned_epoch REAL)")
    srcs = ["cz", "enshi", "jiujiang", "gz", "lyg"]
    for si, sk in enumerate(srcs):
        for i in range(30):
            if sk == "cz":
                u = f"https://sub{i % 15}.changzhou.gov.cn/d/{i}"
            else:
                u = f"https://www.{sk}.gov.cn/d/{i}"
            con.execute("INSERT INTO queue VALUES (?,?,?,?,?,?)", (u, "msg_detail", 725.0, "PENDING", f"{si}{i:04d}", sk))
            con.execute("INSERT INTO p94_band_members VALUES (?,145,'prio_2026_detail',1.0)", (u,))
    con.commit()
    fake = types.SimpleNamespace(db=types.SimpleNamespace(con=con), _sched_turn=2, _band_last_picked={}, https_hosts=set())
    got = {s: 0 for s in srcs}
    hosts_seq = []
    n_b145 = 0
    for _ in range(300):
        r = GC.GlobalCollector._next_task_row(fake)
        if int(float(r["priority"]) // 5.0) != 145:
            continue
        sk = r["msg_source_key"]
        got[sk] += 1
        hosts_seq.append(r["url"].split("/")[2])
        n_b145 += 1
        if n_b145 >= 25:
            break
    assert n_b145 == 25
    for sk in srcs:
        assert 3 <= got[sk] <= 8, f"source {sk} share out of fair range [3,8] out of 25: {got}"
    assert all(a != b for a, b in zip(hosts_seq, hosts_seq[1:])), f"adjacent identical hostnames: {hosts_seq[:12]}"
    con.close()


def test_band145_untested_new_sources_get_exploration_slots_despite_huge_tier0_backlog():
    # Two untested tier-1 sources with 12 fresh details each must not be starved out by 3000+ tier-0 backlog rows.
    con = _make_db()
    iso_now = S.utc_iso(time.time() - 1800.0)
    for sk in ("t0_a", "t0_b"):
        con.execute("INSERT INTO msg_source_cfg(source_key,family,config_json,status) VALUES (?,?,?,?)", (sk, "json_mapped", "{}", "PAGINATING"))
        for i in range(10):
            u_done = f"https://done.{sk}.gov.cn/{i}"
            con.execute("INSERT INTO queue(url,kind,status,priority,added_at,msg_source_key,req_url,note,fetched_at) VALUES (?,?,?,?,?,?,?,?,?)",
                        (u_done, "msg_detail", "DONE_MSG_DETAIL", 725.0, str(100 + i), sk, u_done, json.dumps({"new_clean": 1}), iso_now))
        for i in range(800):
            u = f"https://fresh.{sk}.gov.cn/{i}"
            ex = json.dumps({"fallback": {"post_date": "2026-11-10"}, "detail_key_url": u})
            con.execute("INSERT INTO queue(url,kind,status,priority,added_at,msg_source_key,req_url,msg_extra) VALUES (?,'msg_detail','PENDING',700.0,?,?,?,?)",
                        (u, f"0{i:04d}", sk, u, ex))
    for sk in ("new_t1_a", "new_t1_b"):
        con.execute("INSERT INTO msg_source_cfg(source_key,family,config_json,status) VALUES (?,?,?,?)", (sk, "json_mapped", "{}", "PAGINATING"))
        for i in range(12):
            u = f"https://fresh.{sk}.gov.cn/{i}"
            ex = json.dumps({"fallback": {"post_date": "2026-12-05"}, "detail_key_url": u})
            con.execute("INSERT INTO queue(url,kind,status,priority,added_at,msg_source_key,req_url,msg_extra) VALUES (?,'msg_detail','PENDING',700.0,?,?,?,?)",
                        (u, f"n{i:04d}", sk, u, ex))
    con.commit()
    S.maintain_band_balance(con, time.time())
    b145_det = {r[0] for r in con.execute("SELECT q.url FROM queue q JOIN p94_band_members m ON m.queue_url=q.url WHERE m.band_no=145 AND q.kind='msg_detail' AND q.status='PENDING'").fetchall()}
    tags = {r[0] for r in con.execute("SELECT queue_url FROM p94_band_members WHERE band_no=145 AND category='prio_2026_detail'").fetchall()}
    for sk in ("new_t1_a", "new_t1_b"):
        in_b145 = sum(1 for u in b145_det if f"fresh.{sk}.gov.cn" in u)
        in_tags = sum(1 for u in tags if f"fresh.{sk}.gov.cn" in u)
        assert in_b145 >= 8, f"{sk} starved from band145 by tier0 backlog: only {in_b145}/12"
        assert in_tags >= 4, f"{sk} starved from prio_2026_detail tag pool: only {in_tags}"
    con.close()


if __name__ == "__main__":
    test_band145_excludes_already_saved_rows_and_demotes_zero_detail_yield_sources()
    print("PASS test_band145_excludes_already_saved_rows_and_demotes_zero_detail_yield_sources")
    test_collector_band145_no_starvation_of_high_lifetime_host_and_no_consecutive_host_hammering()
    print("PASS test_collector_band145_no_starvation_of_high_lifetime_host_and_no_consecutive_host_hammering")
    test_band144_noninline_zero_inline_lists_stay_out_and_details_fed_via_band145()
    print("PASS test_band144_noninline_zero_inline_lists_stay_out_and_details_fed_via_band145")
    test_collector_band145_multi_subdomain_source_does_not_crowd_single_domain_sources()
    print("PASS test_collector_band145_multi_subdomain_source_does_not_crowd_single_domain_sources")
    print("ALL WAVE3 TESTS PASSED")
