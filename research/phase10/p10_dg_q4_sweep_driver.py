"""Bounded 4h pure-SQLite explicit Q4 catch-up driver for Dongguan pages 1..90 (ZERO network modules).

Feeds explicit pages 1,2,...,90 in strict order under the meta pause_list_promotion_<sk> hysteresis thermostat:
- Backlog (PENDING DG msg_detail) >= 200: meta pause flag='1' (scheduler _list_tier_priority=0), cancel PENDING DG list rows, defer frontier chains.
- Backlog < 100: clear meta pause flag, cancel any PENDING DG list rows not matching next planned page, insert the next planned page from pages 1..90 (persistent state JSON page_index so restart-resumable, never skips pages).
- Lifts all PENDING DG msg_detail to priority 726.0 and tags into Band 145 prio_2026_detail so detail fetches dominate host 2.5s slot.
- Exits when all 90 planned pages have been fed and pending list count is 0 AND backlog drains below 150 (or max 4.0h hard cap, or source becomes CANDIDATE_REJECTED / BLOCKED_REFUSED).
"""
import hashlib
import json
import os
import sqlite3
import sys
import time
from pathlib import Path

sys.path.insert(0, "/ssd/rads_phase91/deep_code")
import p92_message_collector as M  # noqa: E402

DB = "/ssd/rads_phase91/online_crawl/crawl_state.sqlite"
STATE_P = Path("/tmp/dg_q4_sweep_state.json")
STATUS_P = Path("/tmp/dg_q4_sweep_status.json")
MAX_LIFETIME_S = 4.0 * 3600.0
DG_SK = "p10_x_942380b4cf"
PAUSE_KEY = f"pause_list_promotion_{DG_SK}"

pages_plan = list(range(1, 91))
if STATE_P.exists():
    st = json.loads(STATE_P.read_text(encoding="utf-8"))
    idx = int(st.get("page_idx") or 0)
else:
    idx = 0

t0 = time.time()
tick = 0
pushed_pages = []

while time.time() - t0 < MAX_LIFETIME_S:
    tick += 1
    try:
        con = sqlite3.connect(DB, timeout=30)
        con.execute("PRAGMA busy_timeout=30000")
        now = time.time()

        st_row = con.execute("SELECT status, config_json FROM msg_source_cfg WHERE source_key=?", (DG_SK,)).fetchone()
        if not st_row:
            con.close()
            break
        src_st = st_row[0]
        if src_st in ("CANDIDATE_REJECTED", "BLOCKED_REFUSED") or src_st.startswith("STOPPED"):
            con.close()
            STATUS_P.write_text(json.dumps({"state": f"EXITED_SOURCE_STATUS_{src_st}", "tick": tick, "ts": time.time(), "page_idx": idx, "pushed_pages": pushed_pages[-20:]}), encoding="utf-8")
            break

        # Keep 2026 DG details top priority & tagged for Band 145
        lifted = con.execute("UPDATE queue SET priority=726.0 WHERE msg_source_key=? AND kind='msg_detail' AND status='PENDING' AND priority<>726.0", (DG_SK,)).rowcount
        con.execute(
            "INSERT OR REPLACE INTO p94_band_members(queue_url, band_no, category, assigned_epoch) "
            "SELECT url, 145, 'prio_2026_detail', ? FROM queue WHERE msg_source_key=? AND kind='msg_detail' AND status='PENDING' LIMIT 900",
            (now, DG_SK),
        )

        pend_d = con.execute("SELECT COUNT(*) FROM queue WHERE msg_source_key=? AND kind='msg_detail' AND status='PENDING'", (DG_SK,)).fetchone()[0]
        pend_l = con.execute("SELECT COUNT(*) FROM queue WHERE msg_source_key=? AND kind='msg_list' AND status IN ('PENDING','RUNNING')", (DG_SK,)).fetchone()[0]

        if idx >= len(pages_plan):
            # All planned pages fed; drain remaining backlog a bit then complete cleanly
            if pend_l == 0 and pend_d < 150:
                con.commit()
                con.close()
                STATUS_P.write_text(json.dumps({"state": "COMPLETED_ALL_Q4_PAGES_1_TO_90", "tick": tick, "ts_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(now)), "page_idx": idx, "dg_pend_details": pend_d, "dg_status": src_st, "pushed_pages_count": len(pushed_pages)}), encoding="utf-8")
                break
            # drain mode: keep lists paused and mark pre2026_stop_at_page to block self-heal cursor top-ups
            con.execute("INSERT OR REPLACE INTO meta(k, v) VALUES (?, '1')", (PAUSE_KEY,))
            cfg_p = json.loads(st_row[1] or "{}")
            if not cfg_p.get("pre2026_stop_at_page"):
                cfg_p["pre2026_stop_at_page"] = True
                con.execute("UPDATE msg_source_cfg SET config_json=? WHERE source_key=?", (json.dumps(cfg_p, ensure_ascii=False), DG_SK))
            con.execute("UPDATE queue SET status='CANCELLED_DG_Q4_REORDER' WHERE msg_source_key=? AND kind='msg_list' AND status='PENDING'", (DG_SK,))
            con.commit()
            con.close()
            STATUS_P.write_text(json.dumps({"state": "DRAINING_AFTER_Q4_PAGES", "tick": tick, "dg_pend_details": pend_d, "page_idx": idx, "ts_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(now))}), encoding="utf-8")
            time.sleep(8.0)
            continue

        paused_now = False
        pushed_this_page = None
        if pend_d >= 90:
            con.execute("INSERT OR REPLACE INTO meta(k, v) VALUES (?, '1')", (PAUSE_KEY,))
            cfg_p = json.loads(st_row[1] or "{}")
            if not cfg_p.get("pre2026_stop_at_page"):
                cfg_p["pre2026_stop_at_page"] = True
                con.execute("UPDATE msg_source_cfg SET config_json=? WHERE source_key=?", (json.dumps(cfg_p, ensure_ascii=False), DG_SK))
            con.execute("UPDATE queue SET status='CANCELLED_DG_Q4_REORDER', note='dg_q4_thermostat_pause' WHERE msg_source_key=? AND kind='msg_list' AND status='PENDING'", (DG_SK,))
            paused_now = True
            con.execute("INSERT INTO p94_source_cycle_state(source_key, next_new_due_epoch, net_error_streak, cycles_completed) VALUES (?, ?, 0, 0) ON CONFLICT(source_key) DO UPDATE SET next_new_due_epoch=excluded.next_new_due_epoch", (DG_SK, now + 1800.0))
        elif pend_d < 60:
            con.execute("DELETE FROM meta WHERE k=?", (PAUSE_KEY,))
            cfg_p = json.loads(st_row[1] or "{}")
            if "pre2026_stop_at_page" in cfg_p:
                cfg_p.pop("pre2026_stop_at_page", None)
                con.execute("UPDATE msg_source_cfg SET config_json=? WHERE source_key=?", (json.dumps(cfg_p, ensure_ascii=False), DG_SK))
            # Ensure strict sequential page order: cancel any pending list rows not matching planned page
            nxt_p = pages_plan[idx]
            con.execute("UPDATE queue SET status='CANCELLED_DG_Q4_REORDER' WHERE msg_source_key=? AND kind='msg_list' AND status='PENDING' AND COALESCE(CAST(json_extract(msg_extra,'$.page'),0) AS INTEGER) != ?", (DG_SK, nxt_p))
            # check if this planned page is already PENDING or RUNNING
            already = con.execute("SELECT COUNT(*) FROM queue WHERE msg_source_key=? AND kind='msg_list' AND status IN ('PENDING','RUNNING') AND CAST(json_extract(msg_extra,'$.page') AS INTEGER)=? AND note IS NULL OR (msg_source_key=? AND kind='msg_list' AND status='PENDING' AND CAST(json_extract(msg_extra,'$.page') AS INTEGER)=?)", (DG_SK, nxt_p, DG_SK, nxt_p)).fetchone()[0] if False else con.execute("SELECT COUNT(*) FROM queue WHERE msg_source_key=? AND kind='msg_list' AND status IN ('PENDING','RUNNING') AND CAST(json_extract(msg_extra,'$.page') AS INTEGER)=? AND COALESCE(json_extract(msg_extra,'$.dg_q4_sweep'),0)=1", (DG_SK, nxt_p)).fetchone()[0]
            if already == 0 and pend_l <= 1:
                # ensure source status PAGINATING so run_task doesn't reject (EXHAUSTED_PAGES_DONE allowed in run_task? run_task doesn't reject EXHAUSTED, keep as-is unless stopped)
                cfg = json.loads(st_row[1] or "{}")
                spec = M.build_list_task_spec(cfg, nxt_p)
                tsig = hashlib.sha256(f"dgq4|{nxt_p}|{now:.6f}".encode()).hexdigest()
                u_q = f"{spec['req_url']}{'&' if '?' in spec['req_url'] else '?'}__p92q={tsig[:24]}"
                mex = {"page": nxt_p, "cycle_tag": f"dgq4_{int(now)}", "extra_headers": spec.get("extra_headers") or {}, "p94_cat": "prio_2026_list", "dg_q4_sweep": True}
                con.execute(
                    "INSERT OR IGNORE INTO queue(url,kind,depth,priority,status,added_at,msg_source_key,req_url,method,body_form,body_is_json,referer,msg_extra,task_sig) VALUES (?,?,?,?, 'PENDING', ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    (u_q, "msg_list", 0, 723.0, f"{now:.6f}", DG_SK, spec["req_url"], spec["method"], spec["body_form_str"], 1 if spec.get("body_is_json") else 0, spec.get("referer") or cfg["list_url"], json.dumps(mex, ensure_ascii=False), tsig),
                )
                con.execute("INSERT OR REPLACE INTO p94_band_members(queue_url, band_no, category, assigned_epoch) VALUES (?, 144, 'prio_2026_list', ?)", (u_q, now))
                idx += 1
                pushed_this_page = nxt_p
                pushed_pages.append(nxt_p)
                STATE_P.write_text(json.dumps({"page_idx": idx, "last_pushed_page": nxt_p, "ts": now}), encoding="utf-8")
        else:
            # 60 <= pend_d < 90: hold zone — keep meta pause active and cancel stray PENDING lists (incl. self-heal pushed ones)
            con.execute("INSERT OR REPLACE INTO meta(k, v) VALUES (?, '1')", (PAUSE_KEY,))
            con.execute("UPDATE queue SET status='CANCELLED_DG_Q4_HOLD' WHERE msg_source_key=? AND kind='msg_list' AND status='PENDING'", (DG_SK,))
            cfg_p = json.loads(st_row[1] or "{}")
            if not cfg_p.get("pre2026_stop_at_page"):
                cfg_p["pre2026_stop_at_page"] = True
                con.execute("UPDATE msg_source_cfg SET config_json=? WHERE source_key=?", (json.dumps(cfg_p, ensure_ascii=False), DG_SK))

        con.commit()
        con.close()
        STATUS_P.write_text(json.dumps({
            "state": "RUNNING", "tick": tick, "ts_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(now)),
            "page_idx_next": idx, "total_planned_pages": len(pages_plan), "pushed_this_tick_page": pushed_this_page,
            "dg_pend_details": pend_d, "dg_pend_lists": pend_l, "paused_lists_active": paused_now,
            "lifted_details_this_tick": lifted, "pushed_pages_count": len(pushed_pages), "dg_status": src_st,
        }), encoding="utf-8")
    except Exception as e:
        STATUS_P.write_text(json.dumps({"state": "TICK_ERR", "err": f"{type(e).__name__}:{str(e)[:140]}", "ts": time.time(), "page_idx": idx}), encoding="utf-8")
    time.sleep(8.0)

if STATE_P.exists() and STATUS_P.exists():
    try:
        d = json.loads(STATUS_P.read_text(encoding="utf-8"))
        if d.get("state") in ("RUNNING", "DRAINING_AFTER_Q4_PAGES"):
            d["state"] = "EXITED_4H_BOUNDED"
            d["page_idx_reached"] = idx
            STATUS_P.write_text(json.dumps(d), encoding="utf-8")
    except Exception:
        pass
