# -*- coding: utf-8 -*-
"""Offline tests for Band 145 known-2026 backlog priority, stale-tag clearing, tag-respecting rotation and pre-fetch guard. ZERO network."""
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

import p92_message_collector as M  # noqa: E402
import p94_scheduler_core as S  # noqa: E402
import official_global_collector_lab as GC  # noqa: E402


def _make_db():
    con = sqlite3.connect(":memory:")
    con.row_factory = sqlite3.Row
    con.execute("CREATE TABLE host_block(host TEXT PRIMARY KEY, blocked_until_epoch REAL, reason TEXT, created_at TEXT)")
    con.execute("CREATE TABLE queue(url TEXT PRIMARY KEY, kind TEXT, depth INTEGER DEFAULT 0, priority REAL DEFAULT 700, status TEXT, added_at TEXT, msg_source_key TEXT, req_url TEXT, msg_extra TEXT, final_url TEXT, method TEXT, body_form TEXT, body_is_json INTEGER DEFAULT 0, referer TEXT, task_sig TEXT, attempts INTEGER DEFAULT 0, http_status INTEGER, note TEXT, fetched_at TEXT, content_kind TEXT, raw_path TEXT)")
    S.ensure_schema(con)
    con.execute("CREATE TABLE msg_source_cfg(source_key TEXT PRIMARY KEY, family TEXT, city_name TEXT, province TEXT, city_id TEXT, config_json TEXT, status TEXT)")
    con.execute("CREATE TABLE msg_records(record_id TEXT PRIMARY KEY, msg_source_key TEXT, city_id TEXT, city_name TEXT, province TEXT, in_clean_candidates INTEGER, in_historical INTEGER, post_date TEXT, detail_url TEXT, source_url TEXT, has_reply INTEGER, detail_enriched INTEGER DEFAULT 1, masked_json TEXT, first_saved_at TEXT)")
    return con


def test_known2026_backlog_promoted_and_dead_and_saved_excluded_from_tags():
    con = _make_db()
    now_ts = time.time()
    now_iso = S.utc_iso(now_ts)

    def add_src(sk, status="PAGINATING"):
        con.execute("INSERT INTO msg_source_cfg(source_key,family,city_name,province,city_id,config_json,status) VALUES (?,?,?,?,?,?,?)",
                    (sk, "html_mapped", sk, "某省", "100010", "{}", status))

    for sk in ("src_t2_dead", "src_h2_a", "src_h2_b", "src_unk", "saved_src"):
        add_src(sk)

    # Tier-2 dead source: >=10 DONE_MSG_DETAIL in last 24h with new_clean=0
    for i in range(12):
        u = f"https://dead.gov.cn/done/{i}"
        con.execute("INSERT INTO queue(url,kind,priority,status,added_at,fetched_at,msg_source_key,req_url,note) VALUES (?,?,?,?,?,?,?,?,?)",
                    (u, "msg_detail", 700.0, "DONE_MSG_DETAIL", now_iso, now_iso, "src_t2_dead", u, json.dumps({"new_clean": 0, "hist_dup": 1})))
    for i in range(60):
        u = f"https://dead.gov.cn/pend/{i}"
        con.execute("INSERT INTO queue(url,kind,priority,status,added_at,msg_source_key,req_url,msg_extra) VALUES (?,?,?,?,?,?,?,?)",
                    (u, "msg_detail", 700.0, "PENDING", f"0000{i:04d}", "src_t2_dead", u, json.dumps({"detail_key_url": u, "fallback": {"post_date": "2026-10-10"}})))

    # Fresh known H2 backlog from two sources (mimic jiujiang/guangzhou)
    h2_urls = set()
    for sk, host, n in (("src_h2_a", "a.gov.cn", 400), ("src_h2_b", "b.gov.cn", 400)):
        for i in range(n):
            u = f"https://{host}/d/{i}"
            h2_urls.add(u)
            con.execute("INSERT INTO queue(url,kind,priority,status,added_at,msg_source_key,req_url,msg_extra) VALUES (?,?,?,?,?,?,?,?)",
                        (u, "msg_detail", 700.0, "PENDING", f"2026-12-25T00:{i//60:02d}:{i%60:02d}", sk, u, json.dumps({"detail_key_url": u, "fallback": {"post_date": "2026-10-15"}})))

    # Unknown-date exploration backlog
    unk_urls = set()
    for i in range(120):
        u = f"https://unk.gov.cn/d/{i}"
        unk_urls.add(u)
        con.execute("INSERT INTO queue(url,kind,priority,status,added_at,msg_source_key,req_url,msg_extra) VALUES (?,?,?,?,?,?,?,?)",
                    (u, "msg_detail", 700.0, "PENDING", f"2026-12-25T01:{i//60:02d}:{i%60:02d}", "src_unk", u, "{}"))

    # Already-saved details (present in msg_records.detail_url and req_url) -> saved_drows
    saved_urls = set()
    for i in range(60):
        u = f"https://saved.gov.cn/d/{i}"
        saved_urls.add(u)
        con.execute("INSERT INTO msg_records(record_id,msg_source_key,in_clean_candidates,in_historical,post_date,detail_url,source_url,has_reply,detail_enriched,masked_json) VALUES (?,?,1,0,?,?,?,1,1,?)",
                    (f"r{i}", "saved_src", "2026-10-15", u, u, json.dumps({"reply_date": "2026-10-16"})))
        con.execute("INSERT INTO queue(url,kind,priority,status,added_at,msg_source_key,req_url,msg_extra) VALUES (?,?,?,?,?,?,?,?)",
                    (u, "msg_detail", 700.0, "PENDING", f"2026-12-24T00:{i//60:02d}:{i%60:02d}", "saved_src", u, json.dumps({"detail_key_url": u, "fallback": {"post_date": "2026-10-15"}})))
    con.commit()

    S.maintain_band_balance(con, now=now_ts)

    tag_rows = con.execute("SELECT queue_url FROM p94_band_members WHERE band_no=145 AND category='prio_2026_detail'").fetchall()
    tags = {r[0] for r in tag_rows}
    assert tags, "tag pool must not be empty"
    assert not (tags & saved_urls), f"saved_drows leaked into prio_2026_detail tags: {len(tags & saved_urls)}"
    assert all(not u.startswith("https://dead.gov.cn/pend/") for u in tags), "tier-2 dead source details leaked into tags"

    b145_urls = {r[0] for r in con.execute("SELECT queue_url FROM p94_band_members WHERE band_no=145").fetchall()}
    assert not any(u.startswith("https://dead.gov.cn/pend/") for u in b145_urls), "tier-2 dead source promoted into Band 145 pool"

    h2_in_tags = len(tags & h2_urls)
    unk_in_tags = len(tags & unk_urls)
    assert h2_in_tags >= 200, f"expected abundant known-H2 tagged slots for high-yield backlog, got {h2_in_tags} (tags={len(tags)})"
    assert h2_in_tags >= 3 * max(1, unk_in_tags), f"explicit-2026 should dominate unknown-date exploration: h2={h2_in_tags} unk={unk_in_tags}"

    # Simulate stale manual tag on a non-selected saved URL and verify it is cleared
    stale_u = sorted(saved_urls)[0]
    con.execute("INSERT OR REPLACE INTO p94_band_members(queue_url,band_no,category,assigned_epoch) VALUES (?,145,'prio_2026_detail',1.0)", (stale_u,))
    con.commit()
    S.maintain_band_balance(con, now=now_ts + 5)
    row_st = con.execute("SELECT category FROM p94_band_members WHERE queue_url=?", (stale_u,)).fetchone()
    assert row_st is None or row_st[0] != "prio_2026_detail", "stale prio_2026_detail tag survived next tick"


def test_collector_band145_host_rotation_respects_tag_pool():
    con = sqlite3.connect(":memory:")
    con.row_factory = sqlite3.Row
    con.execute("CREATE TABLE queue(url TEXT PRIMARY KEY, kind TEXT, priority REAL, status TEXT, added_at TEXT, msg_source_key TEXT)")
    con.execute("CREATE TABLE p94_band_members(queue_url TEXT PRIMARY KEY, band_no INTEGER, category TEXT, assigned_epoch REAL)")
    con.execute("INSERT INTO queue VALUES ('https://d.gov.cn/tag', 'msg_detail', 725.0, 'PENDING', '1', 'sk_tag')")
    con.execute("INSERT INTO queue VALUES ('https://other.gov.cn/untag', 'msg_detail', 725.0, 'PENDING', '0', 'sk_untag')")
    con.execute("INSERT INTO p94_band_members VALUES ('https://d.gov.cn/tag', 145, 'prio_2026_detail', 1.0)")
    con.execute("INSERT INTO p94_band_members VALUES ('https://other.gov.cn/untag', 145, 'reply_enrich', 1.0)")
    con.commit()

    fake = types.SimpleNamespace(db=types.SimpleNamespace(con=con), _sched_turn=8, _band_last_picked={145: 0}, https_hosts=set(), _recent_pick_hosts=[], _recent_pick_srcs=[])
    # _sched_turn becomes 9 -> host rotation branch
    picked = GC.GlobalCollector._next_task_row(fake)
    assert fake._sched_turn == 9, fake._sched_turn
    assert picked["url"] == "https://d.gov.cn/tag", f"host rotation picked untagged Band 145 detail: {picked['url']}"

    # Normal band 145 turns must also pick tag pool URL
    for t in range(9, 25):
        p = GC.GlobalCollector._next_task_row(fake)
        if p is not None:
            assert p["url"] != "https://other.gov.cn/untag", f"untagged Band 145 detail picked on turn {fake._sched_turn}"
    con.close()


def _make_fake_me(con):
    me = M.MessageExtension.__new__(M.MessageExtension)
    me.con = con
    me.save_source_cfg = lambda sk, cfg: None
    return me


def test_prefetch_guard_skips_already_enriched_clean_zero_network():
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as td:
        con = _make_db()
        sk = "src_x"
        con.execute("INSERT INTO msg_source_cfg(source_key,family,city_name,province,city_id,config_json,status) VALUES (?,?,?,?,?,?,?)",
                    (sk, "html_mapped", "某市", "某省", "100010", "{}", "PAGINATING"))
        clean_url = "https://x.gov.cn/view?id=clean"
        con.execute("INSERT INTO msg_records(record_id,msg_source_key,in_clean_candidates,in_historical,post_date,detail_url,source_url,has_reply,detail_enriched,masked_json) VALUES ('r1',?,1,0,'2026-10-01',?,?,1,1,'{}')",
                    (sk, clean_url, clean_url))
        part_url = "https://x.gov.cn/view?id=partial"
        con.execute("INSERT INTO msg_records(record_id,msg_source_key,in_clean_candidates,in_historical,post_date,detail_url,source_url,has_reply,detail_enriched,masked_json) VALUES ('r2',?,1,0,'2026-10-01',?,?,0,0,'{}')",
                    (sk, part_url, part_url))

        calls = {"wire": 0, "robots": 0}

        def fake_robots(u):
            calls["robots"] += 1
            return False, "test_stop_after_guard"

        def fake_wire(u, **kw):
            calls["wire"] += 1
            raise AssertionError("wire must not be called")

        gc = types.SimpleNamespace(db=types.SimpleNamespace(con=con), heartbeat=lambda *a, **k: None, check_robots_allowed=fake_robots, get_with_redirects=fake_wire)

        def mk_row(u, kind="msg_detail", mex_extra=None):
            mex = {"detail_key_url": u, "fallback": {"post_date": "2026-10-01"}}
            if mex_extra:
                mex.update(mex_extra)
            return {"url": u + ("&__p92q=rand" if "?" in u else "?__p92q=rand"), "req_url": u, "kind": kind, "msg_source_key": sk,
                    "method": "GET", "body_form": None, "body_is_json": 0, "referer": None, "msg_extra": json.dumps(mex), "priority": 725.0}

        me = _make_fake_me(con)
        # 1. Already enriched clean row -> skipped at zero wire AND zero robots calls
        row1 = mk_row(clean_url)
        con.execute("INSERT INTO queue(url,kind,status,priority,msg_source_key,req_url,msg_extra) VALUES (?,?, 'PENDING',725,?,?,?)",
                    (row1["url"], "msg_detail", sk, row1["req_url"], row1["msg_extra"]))
        ok = M.MessageExtension.run_task(me, gc, row1)
        assert ok is True
        qst = con.execute("SELECT status, note, http_status FROM queue WHERE url=?", (row1["url"],)).fetchone()
        assert qst[0] == "DONE_MSG_DETAIL" and qst[2] is None, qst
        assert json.loads(qst[1]).get("skipped_already_enriched_clean") == 1, qst
        assert calls == {"wire": 0, "robots": 0}, calls

        # 2. detail_enriched=0 -> NOT skipped by guard (falls through to robots which stops test safely)
        row2 = mk_row(part_url)
        con.execute("INSERT INTO queue(url,kind,status,priority,msg_source_key,req_url,msg_extra) VALUES (?,?, 'PENDING',725,?,?,?)",
                    (row2["url"], "msg_detail", sk, row2["req_url"], row2["msg_extra"]))
        M.MessageExtension.run_task(me, gc, row2)
        assert calls["robots"] >= 1 and calls["wire"] == 0, calls

        # 3. msg_reply_refresh on clean_url -> exempt from guard
        calls["robots"] = 0
        con.execute("DELETE FROM queue WHERE url=?", (row2["url"],))
        row3 = mk_row(clean_url, kind="msg_reply_refresh")
        con.execute("DELETE FROM queue WHERE url=?", (row3["url"],))
        con.execute("INSERT INTO queue(url,kind,status,priority,msg_source_key,req_url,msg_extra) VALUES (?,?, 'PENDING',725,?,?,?)",
                    (row3["url"], "msg_reply_refresh", sk, row3["req_url"], row3["msg_extra"]))
        M.MessageExtension.run_task(me, gc, row3)
        assert calls["robots"] >= 1 and calls["wire"] == 0, calls
        con.close()


def test_explicit_2026_not_excluded_by_polluted_tier2_and_balanced_tags():
    con = _make_db()
    now_ts = time.time()
    now_iso = S.utc_iso(now_ts)

    # Source polluted by prior saved_drows re-fetches (12 DONE new_clean=0 -> base tier 2) but has 40 FRESH explicit-2026 details
    sk_pol = "src_polluted_igi"
    con.execute("INSERT INTO msg_source_cfg(source_key,family,city_name,province,city_id,config_json,status) VALUES (?,?,?,?,?,?,?)",
                (sk_pol, "igi", "某IGI市", "某省", "100020", "{}", "EXHAUSTED_PAGES_DONE"))
    for i in range(12):
        u = f"https://pol.gov.cn/done/{i}"
        con.execute("INSERT INTO queue(url,kind,priority,status,added_at,fetched_at,msg_source_key,req_url,note) VALUES (?,?,?,?,?,?,?,?,?)",
                    (u, "msg_detail", 700.0, "DONE_MSG_DETAIL", now_iso, now_iso, sk_pol, u, json.dumps({"new_clean": 0, "updated_existing": 1})))
    pol_fresh_urls = set()
    for i in range(40):
        u = f"https://pol.gov.cn/fresh/{i}"
        pol_fresh_urls.add(u)
        con.execute("INSERT INTO queue(url,kind,priority,status,added_at,msg_source_key,req_url,msg_extra) VALUES (?,?,?,?,?,?,?,?)",
                    (u, "msg_detail", 700.0, "PENDING", f"2026-12-25T02:{i:02d}:00", sk_pol, u, json.dumps({"detail_key_url": u, "fallback": {"post_date": "2026-09-15"}})))

    # 7 other productive sources with 60 fresh H2 details each to test tag round-robin balance
    for s in range(7):
        sk = f"src_big_{s}"
        con.execute("INSERT INTO msg_source_cfg(source_key,family,city_name,province,city_id,config_json,status) VALUES (?,?,?,?,?,?,?)",
                    (sk, "json_mapped", sk, "某省", "100010", "{}", "PAGINATING"))
        for i in range(12):
            u = f"https://big{s}.gov.cn/done/{i}"
            con.execute("INSERT INTO queue(url,kind,priority,status,added_at,fetched_at,msg_source_key,req_url,note) VALUES (?,?,?,?,?,?,?,?,?)",
                        (u, "msg_detail", 700.0, "DONE_MSG_DETAIL", now_iso, now_iso, sk, u, json.dumps({"new_clean": 1})))
        for i in range(60):
            u = f"https://big{s}.gov.cn/fresh/{i}"
            con.execute("INSERT INTO queue(url,kind,priority,status,added_at,msg_source_key,req_url,msg_extra) VALUES (?,?,?,?,?,?,?,?)",
                        (u, "msg_detail", 700.0, "PENDING", f"2026-12-25T03:{i:02d}:00", sk, u, json.dumps({"detail_key_url": u, "fallback": {"post_date": "2026-10-20"}})))
    con.commit()

    S.maintain_band_balance(con, now=now_ts)
    tags = [r[0] for r in con.execute("SELECT queue_url FROM p94_band_members WHERE band_no=145 AND category='prio_2026_detail'").fetchall()]
    tag_set = set(tags)
    n_pol_tagged = len(tag_set & pol_fresh_urls)
    assert n_pol_tagged >= 10, f"polluted tier-2 source with fresh explicit-2026 rows got too few tags: {n_pol_tagged}"

    per_src = {}
    for u in tag_set:
        sk_q = con.execute("SELECT msg_source_key FROM queue WHERE url=?", (u,)).fetchone()[0]
        per_src[sk_q] = per_src.get(sk_q, 0) + 1
    vals = list(per_src.values())
    assert min(per_src.get(f"src_big_{s}", 0) for s in range(7)) >= 15, f"some sources crowded out of tags: {per_src}"
    assert max(vals) / max(1, min(vals)) <= 2.5, f"tags too unbalanced across sources: {per_src}"
    con.close()
