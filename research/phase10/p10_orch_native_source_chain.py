#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Native unified-queue unfetched pagination continuation feeder (0 direct HTTP requests by itself).

Only inserts msg_list tasks into native `queue` table using M.build_list_task_spec (exact proven
p10_parallel_boost_inject.py schema, band 144 new_msg). All fetching is then executed by the
existing 16 native workers under native per-host rate limits, robots rules, host_block and pre-2026
boundary guards. Never modifies rate limits, never bypasses refusals/WAF/robots.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import sqlite3
import sys
import time
import urllib.parse
from collections import Counter
from pathlib import Path

sys.path.insert(0, "/ssd/rads_phase91/deep_code")
sys.path.insert(0, "/ssd/rads_phase91/work_433_remediation")
sys.path.insert(0, "/home/ubuntu/rads_phase90_code_v2/data-pipeline/src")

import p92_message_collector as M  # noqa: E402
import p95_source_expansion as SX  # noqa: E402

DB = "/ssd/rads_phase91/online_crawl/crawl_state.sqlite"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out-json", required=True)
    ap.add_argument("--max-tasks", type=int, default=120)
    ap.add_argument("--max-pages-per-source", type=int, default=3)
    ap.add_argument("--target-city-ids", default="")
    args = ap.parse_args()
    t0 = time.time()
    max_tasks = max(1, min(int(args.max_tasks), 300))
    max_per_src = max(1, min(int(args.max_pages_per_source), 10))
    now_ep = time.time()
    target_set = {x.strip() for x in str(args.target_city_ids or "").split(",") if x.strip().isdigit() and len(x.strip())==6}

    con_ro = sqlite3.connect(f"file:{DB}?mode=ro", uri=True, timeout=60)
    con_ro.execute("PRAGMA query_only=ON")
    off289 = {str(r[0]) for r in con_ro.execute("SELECT DISTINCT official_reporting_city_id FROM p10_excel_source_registry WHERE official_reporting_city_id IS NOT NULL")}
    import pyarrow.parquet as pq
    off289 = {str(x) for x in pq.read_table("/root/autodl-tmp/rads/outputs/phase83/taxonomy_update/full_build_attr_v2/package/statistics/city.parquet", columns=["reporting_city_id"]).to_pandas()["reporting_city_id"]}

    hb_active = set()
    for h, bu in con_ro.execute("SELECT host, blocked_until_epoch FROM host_block"):
        if h and (bu is None or float(bu) > now_ep):
            hb_active.add(str(h).lower().replace("www.", ""))
    robots_host_pol = {}
    for sh, pol in con_ro.execute("SELECT scheme_host, policy FROM robots"):
        h = urllib.parse.urlparse(sh if str(sh).startswith("http") else "https://" + str(sh)).hostname or str(sh)
        robots_host_pol[h.lower().replace("www.", "")] = pol

    city_clean_y26 = Counter()
    for cid, cnt in con_ro.execute(
        "SELECT city_id, COUNT(*) FROM msg_records WHERE in_clean_candidates=1 AND in_historical=0 AND post_date>='2026-01-01' AND city_id IS NOT NULL GROUP BY city_id"
    ):
        city_clean_y26[str(cid)] = int(cnt)

    srcs = con_ro.execute(
        "SELECT source_key, family, city_id, status, config_json FROM msg_source_cfg WHERE status IN ('PAGINATING','EXHAUSTED_PAGES_DONE')"
    ).fetchall()
    candidates = []
    for sk, fam, cid, st, cj in srcs:
        if st in ("BLOCKED_REFUSED", "SKIPPED_ROBOTS", "STOPPED_HTTP_403", "STOPPED_HTTP_412", "STOPPED_HTTP_429", "STOPPED_HTTP_552"):
            continue
        try:
            cfg = json.loads(cj or "{}")
        except Exception:
            continue
        lu = cfg.get("list_url") or ""
        h = (urllib.parse.urlparse(lu).hostname or "").lower().replace("www.", "")
        if not h or h in hb_active or robots_host_pol.get(h) in ("disallow_host_blocked", "fail_closed_robots_html_waf"):
            continue
        ok_u, _ = SX.policy_url_allowed(lu)
        if not ok_u:
            continue
        if fam == "sz_hdjlpt" and (h.endswith("gz.gov.cn") and h != "www.gz.gov.cn"):
            continue
        y26_n = con_ro.execute("SELECT COUNT(*) FROM msg_records WHERE msg_source_key=? AND in_clean_candidates=1 AND in_historical=0 AND post_date>='2026-01-01'", (sk,)).fetchone()[0]
        if int(y26_n) < 5:
            continue
        cid_s = str(cid or cfg.get("city_id") or "")
        # Low city-coverage priority first, then proven source yield
        if target_set:
            prio = (0 if cid_s in target_set else 1, 0 if cid_s in off289 and city_clean_y26[cid_s] < 200 else 1, city_clean_y26[cid_s], -int(y26_n), sk)
        else:
            prio = (0, 0 if cid_s in off289 and city_clean_y26[cid_s] < 200 else (1 if cid_s in off289 else 2), city_clean_y26[cid_s], -int(y26_n), sk)
        candidates.append((prio, sk, fam, cid_s, cfg))

    candidates.sort(key=lambda x: x[0])
    # Fetch DONE/PENDING/RUNNING page numbers and req_url+body for candidate sources in one pass
    all_cand_sks = [c[1] for c in candidates]
    fetched_pages = {}
    fetched_bodies = {}
    pend_pages = {}
    for sk in all_cand_sks:
        fetched_pages[sk] = set()
        fetched_bodies[sk] = set()
        pend_pages[sk] = set()
    if all_cand_sks:
        # Limit to relevant sources (top 400 by priority)
        keep_sks = set(all_cand_sks[:400])
        for sk, st, rp_req, bf, mex in con_ro.execute("SELECT msg_source_key, status, req_url, body_form, msg_extra FROM queue WHERE kind='msg_list'"):
            if sk not in keep_sks:
                continue
            pg = None
            try:
                mex_d = json.loads(mex or "{}")
                pg = int(mex_d.get("page") or 0)
            except Exception:
                pg = 0
            if st.startswith("DONE"):
                if pg:
                    fetched_pages[sk].add(pg)
                fetched_bodies[sk].add((str(rp_req or ""), str(bf or "")))
            elif st in ("PENDING", "RUNNING"):
                if pg:
                    pend_pages[sk].add(pg)
                fetched_bodies[sk].add((str(rp_req or ""), str(bf or "")))
    con_ro.close()

    plan = []
    stats_skip = Counter()
    for prio, sk, fam, cid_s, cfg in candidates[:400]:
        if len(plan) >= max_tasks:
            break
        fp_set = fetched_pages[sk]
        pp_set = pend_pages[sk]
        mx = max(fp_set | pp_set) if (fp_set or pp_set) else 1
        # Unfetched pages strictly beyond already reached page range window (mx+1 .. mx+25) so we push frontier forward, never repeat page 1
        added_src = 0
        for p in range(mx + 1, min(mx + 25, 250) + 1):
            if added_src >= max_per_src or len(plan) >= max_tasks:
                break
            if p in fp_set or p in pp_set:
                stats_skip["page_already_fetched_or_pending"] += 1
                continue
            spec = M.build_list_task_spec(cfg, p)
            req_url = spec["req_url"]
            bf_s = spec.get("body_form_str")
            if (str(req_url or ""), str(bf_s or "")) in fetched_bodies[sk]:
                stats_skip["exact_req_url_and_body_already_fetched"] += 1
                continue
            plan.append((sk, fam, cid_s, cfg, p, spec, prio))
            added_src += 1

    con_rw = sqlite3.connect(DB, timeout=90, isolation_level=None)
    con_rw.execute("PRAGMA busy_timeout=60000")
    con_rw.execute("BEGIN IMMEDIATE")
    inserted_rows, already_pending = [], 0
    per_city, per_src = Counter(), Counter()
    try:
        for sk, fam, cid_s, cfg, p, spec, prio in plan:
            # Re-check source still allowed inside transaction
            st_now = con_rw.execute("SELECT status FROM msg_source_cfg WHERE source_key=?", (sk,)).fetchone()
            if not st_now or st_now[0] in ("BLOCKED_REFUSED", "SKIPPED_ROBOTS", "STOPPED_HTTP_403", "STOPPED_HTTP_412", "STOPPED_HTTP_429", "STOPPED_HTTP_552"):
                continue
            req_url = spec["req_url"]
            bf_s = spec.get("body_form_str")
            pend_n = con_rw.execute(
                "SELECT COUNT(*) FROM queue WHERE msg_source_key=? AND kind='msg_list' AND status IN ('PENDING','RUNNING') "
                "AND CAST(COALESCE(json_extract(msg_extra,'$.page'),0) AS INTEGER)=?", (sk, int(p))
            ).fetchone()[0]
            if pend_n:
                already_pending += 1
                continue
            done_exact = con_rw.execute(
                "SELECT COUNT(*) FROM queue WHERE msg_source_key=? AND kind='msg_list' AND status LIKE 'DONE%' AND req_url=? AND COALESCE(body_form,'')=?",
                (sk, req_url, str(bf_s or ""))
            ).fetchone()[0]
            if done_exact:
                stats_skip["exact_done_recheck_in_tx"] += 1
                continue

            task_sig = hashlib.sha256(f"p10orch|{sk}|{p}|{now_ep:.6f}|{len(inserted_rows)}".encode()).hexdigest()
            u_q = f"{req_url}{'&' if '?' in req_url else '?'}__p92q={task_sig[:24]}"
            mex = {"page": int(p), "cycle_tag": f"p10orch_{int(now_ep)}", "extra_headers": spec.get("extra_headers") or {}, "p94_cat": "new_msg"}
            cur = con_rw.execute(
                "INSERT OR IGNORE INTO queue(url,kind,depth,priority,status,http_status,attempts,added_at,method,req_url,body_form,body_is_json,referer,msg_source_key,msg_extra,task_sig) "
                "VALUES (?, 'msg_list', 0, 724.3, 'PENDING', NULL, 0, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (u_q, f"{now_ep:.6f}", (spec.get("method") or "GET").upper(), req_url, bf_s, 1 if spec.get("body_is_json") else 0,
                 spec.get("referer") or cfg.get("list_url"), sk, json.dumps(mex, ensure_ascii=False), task_sig),
            )
            if cur.rowcount:
                inserted_rows.append(u_q)
                con_rw.execute("INSERT OR REPLACE INTO p94_band_members(queue_url, band_no, category, assigned_epoch) VALUES (?, 144, 'new_msg', ?)", (u_q, now_ep))
                con_rw.execute("INSERT OR REPLACE INTO p94_task_category(queue_url, category, assigned_epoch) VALUES (?, 'new_msg', ?)", (u_q, now_ep))
                per_city[cid_s] += 1
                per_src[sk] += 1
        con_rw.execute("COMMIT")
    except Exception:
        con_rw.execute("ROLLBACK")
        con_rw.close()
        raise
    con_rw.close()

    out = {
        "task_kind": "NATIVE_UNFETCHED_PAGE_ENQUEUE",
        "generated_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "runtime_sec": round(time.time() - t0, 1),
        "tasks_inserted": len(inserted_rows),
        "skipped_already_pending_in_tx": already_pending,
        "preinsert_skip_stats": dict(stats_skip),
        "distinct_sources_given_tasks": len(per_src),
        "distinct_official_cities_given_tasks": len(per_city),
        "top_cities_enqueued": per_city.most_common(25),
        "inserted_queue_urls": inserted_rows,
        "rate_limits_or_robots_modified": False,
        "direct_http_requests_by_this_task": 0,
        "native_fetch_by_16_workers_only": True,
    }
    outp = Path(args.out_json)
    outp.parent.mkdir(parents=True, exist_ok=True)
    outp.write_text(json.dumps(out, ensure_ascii=False, indent=2), encoding="utf-8")
    print("NATIVE_SOURCE_CHAIN_OK " + json.dumps({k: out[k] for k in ("tasks_inserted", "distinct_sources_given_tasks", "distinct_official_cities_given_tasks", "skipped_already_pending_in_tx")}, ensure_ascii=False), flush=True)


if __name__ == "__main__":
    main()
