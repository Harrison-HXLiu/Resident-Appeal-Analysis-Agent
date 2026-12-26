"""Bounded 4h pure-SQLite explicit Q4 catch-up driver for Dongguan pages 1..90 (ZERO network, ZERO tag-table writes).

Uses autocommit per statement (isolation_level=None) so no multi-statement write transaction is ever held.
Native scheduler Band 145 handles prio_2026_detail tagging after _is_fresh_q bare-req_url fix.

Hysteresis band (60/90) on PENDING DG msg_detail backlog via meta pause_list_promotion_<sk> (scheduler reads natively)
plus config_json.pre2026_stop_at_page (self-heal cursor top-up guard, written only on transitions):
- backlog >= 90: pause ON (meta='1', pre2026_stop_at_page=True), cancel PENDING DG list rows, defer frontier next_new_due.
- backlog < 60: pause OFF (delete meta key, remove pre2026_stop_at_page), push next planned page from pages 1..90 (strict order, resumable via STATE_P).
- 60..90 hold: keep pause ON & cancel stray PENDING lists so backlog drains down to <60 smoothly.
Exits after all 90 pages fed & backlog <120 & pend_l==0, or 4h hard cap, or source status CANDIDATE_REJECTED / BLOCKED_REFUSED / STOPPED*.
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
idx = int(json.loads(STATE_P.read_text(encoding="utf-8")).get("page_idx") or 0) if STATE_P.exists() else 0

t0 = time.time()
tick = 0
pushed_pages = []
paused_cached = None


def write_status(obj):
    tmp = str(STATUS_P) + ".tmp"
    Path(tmp).write_text(json.dumps(obj, ensure_ascii=False), encoding="utf-8")
    os.replace(tmp, STATUS_P)


def set_pause_state(desired_pause: bool):
    global paused_cached
    if paused_cached == desired_pause:
        return
    if desired_pause:
        con.execute("INSERT OR REPLACE INTO meta(k, v) VALUES (?, '1')", (PAUSE_KEY,))
        row = con.execute("SELECT config_json FROM msg_source_cfg WHERE source_key=?", (DG_SK,)).fetchone()
        if row:
            cfg_p = json.loads(row[0] or "{}")
            if not cfg_p.get("pre2026_stop_at_page"):
                cfg_p["pre2026_stop_at_page"] = True
                con.execute("UPDATE msg_source_cfg SET config_json=? WHERE source_key=?", (json.dumps(cfg_p, ensure_ascii=False), DG_SK))
        con.execute("UPDATE p94_source_cycle_state SET next_new_due_epoch=? WHERE source_key=?", (time.time() + 1800.0, DG_SK))
    else:
        con.execute("DELETE FROM meta WHERE k=?", (PAUSE_KEY,))
        row = con.execute("SELECT config_json FROM msg_source_cfg WHERE source_key=?", (DG_SK,)).fetchone()
        if row:
            cfg_p = json.loads(row[0] or "{}")
            if "pre2026_stop_at_page" in cfg_p:
                cfg_p.pop("pre2026_stop_at_page", None)
                con.execute("UPDATE msg_source_cfg SET config_json=? WHERE source_key=?", (json.dumps(cfg_p, ensure_ascii=False), DG_SK))
    paused_cached = desired_pause


while time.time() - t0 < MAX_LIFETIME_S:
    tick += 1
    con = None
    try:
        con = sqlite3.connect(DB, timeout=60, isolation_level=None)
        con.execute("PRAGMA busy_timeout=60000")

        now = time.time()
        st_row = con.execute("SELECT status, config_json FROM msg_source_cfg WHERE source_key=?", (DG_SK,)).fetchone()
        if not st_row:
            break
        src_st = st_row[0]
        if src_st in ("CANDIDATE_REJECTED", "BLOCKED_REFUSED") or src_st.startswith("STOPPED"):
            write_status({"state": f"EXITED_SOURCE_STATUS_{src_st}", "tick": tick, "ts": time.time(), "page_idx": idx, "pushed_pages_count": len(pushed_pages)})
            break

        # Only lift priorities when any PENDING DG details have priority != 726.0 (0 writes on steady ticks)
        need_lift = con.execute("SELECT COUNT(*) FROM queue WHERE msg_source_key=? AND kind='msg_detail' AND status='PENDING' AND priority<>726.0 LIMIT 1", (DG_SK,)).fetchone()[0]
        lifted = 0
        if need_lift:
            lifted = con.execute("UPDATE queue SET priority=726.0 WHERE msg_source_key=? AND kind='msg_detail' AND status='PENDING' AND priority<>726.0", (DG_SK,)).rowcount

        pend_d = con.execute("SELECT COUNT(*) FROM queue WHERE msg_source_key=? AND kind='msg_detail' AND status='PENDING'", (DG_SK,)).fetchone()[0]
        pend_l = con.execute("SELECT COUNT(*) FROM queue WHERE msg_source_key=? AND kind='msg_list' AND status IN ('PENDING','RUNNING')", (DG_SK,)).fetchone()[0]

        if idx >= len(pages_plan):
            if pend_l == 0 and pend_d < 120:
                write_status({"state": "COMPLETED_ALL_Q4_PAGES_1_TO_90", "tick": tick, "ts_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(now)), "page_idx": idx, "dg_pend_details": pend_d, "dg_status": src_st, "pushed_pages_count": len(pushed_pages)})
                break
            set_pause_state(True)
            con.execute("UPDATE queue SET status='CANCELLED_DG_Q4_DRAIN' WHERE msg_source_key=? AND kind='msg_list' AND status='PENDING'", (DG_SK,))
            write_status({"state": "DRAINING_AFTER_Q4_PAGES", "tick": tick, "dg_pend_details": pend_d, "page_idx": idx, "ts_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(now))})
            con.close()
            time.sleep(10.0)
            continue

        pushed_this = None
        if pend_d >= 90:
            set_pause_state(True)
            con.execute("UPDATE queue SET status='CANCELLED_DG_Q4_PAUSE' WHERE msg_source_key=? AND kind='msg_list' AND status='PENDING'", (DG_SK,))
        elif pend_d < 60:
            set_pause_state(False)
            nxt_p = pages_plan[idx]
            # cancel pending lists that are NOT our planned page
            con.execute("UPDATE queue SET status='CANCELLED_DG_Q4_REORDER' WHERE msg_source_key=? AND kind='msg_list' AND status='PENDING' AND CAST(COALESCE(json_extract(msg_extra,'$.page'),0) AS INTEGER) != ?", (DG_SK, nxt_p))
            already = con.execute("SELECT COUNT(*) FROM queue WHERE msg_source_key=? AND kind='msg_list' AND status IN ('PENDING','RUNNING') AND CAST(json_extract(msg_extra,'$.page') AS INTEGER)=? AND COALESCE(json_extract(msg_extra,'$.dg_q4_sweep'),0)=1", (DG_SK, nxt_p)).fetchone()[0]
            if already == 0:
                # build spec outside any transaction (pure python)
                cfg = json.loads(st_row[1] or "{}")
                spec = M.build_list_task_spec(cfg, nxt_p)
                tsig = hashlib.sha256(f"dgq4|{nxt_p}|{now:.6f}".encode()).hexdigest()
                u_q = f"{spec['req_url']}{'&' if '?' in spec['req_url'] else '?'}__p92q={tsig[:24]}"
                mex = {"page": nxt_p, "cycle_tag": f"dgq4_{int(now)}", "extra_headers": spec.get("extra_headers") or {}, "p94_cat": "prio_2026_list", "dg_q4_sweep": True}
                con.execute(
                    "INSERT OR IGNORE INTO queue(url,kind,depth,priority,status,added_at,msg_source_key,req_url,method,body_form,body_is_json,referer,msg_extra,task_sig) VALUES (?,?,?,?, 'PENDING', ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    (u_q, "msg_list", 0, 722.0, f"{now:.6f}", DG_SK, spec["req_url"], spec["method"], spec["body_form_str"], 1 if spec.get("body_is_json") else 0, spec.get("referer") or cfg["list_url"], json.dumps(mex, ensure_ascii=False), tsig),
                )
                idx += 1
                pushed_this = nxt_p
                pushed_pages.append(nxt_p)
                STATE_P.write_text(json.dumps({"page_idx": idx, "last_pushed_page": nxt_p, "ts": now}), encoding="utf-8")
        else:
            # 60 <= pend_d < 90 hold zone: keep pause ON and cancel stray PENDING lists so backlog drains to <60
            set_pause_state(True)
            con.execute("UPDATE queue SET status='CANCELLED_DG_Q4_HOLD' WHERE msg_source_key=? AND kind='msg_list' AND status='PENDING'", (DG_SK,))

        write_status({
            "state": "RUNNING", "tick": tick, "ts_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(now)),
            "page_idx_next": idx, "total_planned_pages": len(pages_plan), "pushed_this_tick_page": pushed_this,
            "dg_pend_details": pend_d, "dg_pend_lists": pend_l, "paused_lists_active": paused_cached,
            "lifted_details_this_tick": lifted, "pushed_pages_count": len(pushed_pages), "dg_status": src_st,
        })
    except Exception as e:
        write_status({"state": "TICK_ERR", "err": f"{type(e).__name__}:{str(e)[:140]}", "ts": time.time(), "page_idx": idx})
    finally:
        if con is not None:
            try:
                con.close()
            except Exception:
                pass
    time.sleep(10.0)
