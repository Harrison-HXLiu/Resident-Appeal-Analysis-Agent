"""Bounded 6h pure-SQLite hysteresis detail thermostat for detail-driven 2026 sources (ZERO network modules).

Thermostat on Dongguan pending detail backlog (100..200 band) via meta KV 'pause_list_promotion_<sk>' (never overwritten by collector save_source_cfg):
- backlog >= 200: set meta pause flag='1' (scheduler _list_tier_priority returns 0 -> no Band 144 list promotion), cancel PENDING list tasks, push frontier next_new_due far future.
- backlog < 100: clear meta pause flag and insert ONE fresh sequential list page (if none PENDING/RUNNING) at priority 722.0.
- Always keep pending 2026 details of DG at priority 726.0 and tagged prio_2026_detail so they dominate host's 2.5s per-host wire slot budget.
- Exits immediately if DG msg_source_cfg.status != 'PAGINATING' (native pre-2026 boundary hit) or after 6.0h hard cap.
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
STATUS_P = Path("/tmp/dg_thermostat_driver_status.json")
MAX_LIFETIME_S = 6.0 * 3600.0
DG_SK = "p10_x_942380b4cf"
PAUSE_KEY = f"pause_list_promotion_{DG_SK}"

t0 = time.time()
tick = 0
pushed_lists_total = 0
cancels_total = 0

while time.time() - t0 < MAX_LIFETIME_S:
    tick += 1
    try:
        con = sqlite3.connect(DB, timeout=30)
        con.execute("PRAGMA busy_timeout=30000")
        now = time.time()

        st_row = con.execute("SELECT status, config_json FROM msg_source_cfg WHERE source_key=?", (DG_SK,)).fetchone()
        if not st_row or st_row[0] != "PAGINATING":
            st_now = st_row[0] if st_row else "MISSING"
            con.close()
            STATUS_P.write_text(json.dumps({"state": f"EXITED_SOURCE_STATUS_{st_now}", "tick": tick, "ts": time.time(), "pushed_lists_total": pushed_lists_total}), encoding="utf-8")
            break

        lifted = con.execute("UPDATE queue SET priority=726.0 WHERE msg_source_key=? AND kind='msg_detail' AND status='PENDING' AND priority<>726.0", (DG_SK,)).rowcount
        con.execute(
            "INSERT OR REPLACE INTO p94_band_members(queue_url, band_no, category, assigned_epoch) "
            "SELECT url, 145, 'prio_2026_detail', ? FROM queue WHERE msg_source_key=? AND kind='msg_detail' AND status='PENDING' LIMIT 900",
            (now, DG_SK),
        )

        pend_d = con.execute("SELECT COUNT(*) FROM queue WHERE msg_source_key=? AND kind='msg_detail' AND status='PENDING'", (DG_SK,)).fetchone()[0]
        pend_l = con.execute("SELECT COUNT(*) FROM queue WHERE msg_source_key=? AND kind='msg_list' AND status IN ('PENDING','RUNNING')", (DG_SK,)).fetchone()[0]
        paused_now = False
        pushed_this = 0
        cancelled_this = 0

        if pend_d >= 200:
            con.execute("INSERT OR REPLACE INTO meta(k, v) VALUES (?, '1')", (PAUSE_KEY,))
            paused_now = True
            cc = con.execute("UPDATE queue SET status='CANCELLED_DG_BACKLOG_HYSTERESIS', note='dg_backlog_thermostat_pause_lists' WHERE msg_source_key=? AND kind='msg_list' AND status='PENDING'", (DG_SK,))
            cancelled_this = cc.rowcount
            cancels_total += cancelled_this
            con.execute("INSERT INTO p94_source_cycle_state(source_key, next_new_due_epoch, net_error_streak, cycles_completed) VALUES (?, ?, 0, 0) ON CONFLICT(source_key) DO UPDATE SET next_new_due_epoch=excluded.next_new_due_epoch", (DG_SK, now + 1800.0))
        elif pend_d < 100:
            con.execute("DELETE FROM meta WHERE k=?", (PAUSE_KEY,))
            if pend_l == 0:
                mx = con.execute("SELECT COALESCE(MAX(CAST(COALESCE(json_extract(msg_extra,'$.page'),1) AS INTEGER)),1) FROM queue WHERE msg_source_key=? AND kind='msg_list' AND status NOT LIKE 'CANCELLED%'", (DG_SK,)).fetchone()[0]
                nxt_p = int(mx or 1) + 1
                cfg = json.loads(st_row[1] or "{}")
                spec = M.build_list_task_spec(cfg, nxt_p)
                tsig = hashlib.sha256(f"dgthermo|{nxt_p}|{now:.6f}".encode()).hexdigest()
                u_q = f"{spec['req_url']}{'&' if '?' in spec['req_url'] else '?'}__p92q={tsig[:24]}"
                mex = {"page": nxt_p, "cycle_tag": f"dgthermo_{int(now)}", "extra_headers": spec.get("extra_headers") or {}, "p94_cat": "prio_2026_list"}
                con.execute(
                    "INSERT OR IGNORE INTO queue(url,kind,depth,priority,status,added_at,msg_source_key,req_url,method,body_form,body_is_json,referer,msg_extra,task_sig) VALUES (?,?,?,?, 'PENDING', ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    (u_q, "msg_list", 0, 722.0, f"{now:.6f}", DG_SK, spec["req_url"], spec["method"], spec["body_form_str"], 1 if spec.get("body_is_json") else 0, spec.get("referer") or cfg["list_url"], json.dumps(mex, ensure_ascii=False), tsig),
                )
                pushed_this = 1
                pushed_lists_total += 1

        con.commit()
        con.close()
        STATUS_P.write_text(json.dumps({
            "state": "RUNNING", "tick": tick, "ts_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(now)),
            "dg_status": st_row[0], "dg_pend_details": pend_d, "dg_pend_lists": pend_l,
            "paused_lists_active": paused_now, "cancelled_lists_this_tick": cancelled_this, "cancels_total": cancels_total,
            "pushed_list_this_tick": pushed_this, "lifted_details_this_tick": lifted, "pushed_lists_total": pushed_lists_total,
        }), encoding="utf-8")
    except Exception as e:
        STATUS_P.write_text(json.dumps({"state": "TICK_ERR", "err": f"{type(e).__name__}:{str(e)[:120]}", "ts": time.time()}), encoding="utf-8")
    time.sleep(8.0)

if STATUS_P.exists():
    try:
        d = json.loads(STATUS_P.read_text(encoding="utf-8"))
        if d.get("state") == "RUNNING":
            d["state"] = "EXITED_6H_BOUNDED"
            STATUS_P.write_text(json.dumps(d), encoding="utf-8")
    except Exception:
        pass
