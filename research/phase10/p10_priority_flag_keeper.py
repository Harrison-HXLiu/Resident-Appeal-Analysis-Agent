"""Offline SQLite flag keeper for Phase 10 priority 2026 detail quota (ZERO network I/O).

Marks msg_source_cfg.config_json['priority_2026_source']=True only for:
- active Phase 10 fixed priority sources: Beijing xjxd, Chongqing lyxd, Tianjin publicList (tjsj submit date);
- active p10_* VERIFIED_ENROLLED non-inline-body sources with <50 clean nonhist rows so far.
Removes stale priority_2026_source flags from sources outside this set (e.g. rejected wmfkxd or sources already well covered).
Runs every 60s; pure SQLite write via WAL busy_timeout; never changes priority numbers or network rate limits directly.
"""
import json
import sqlite3
import time
from pathlib import Path

DB = "/ssd/rads_phase91/online_crawl/crawl_state.sqlite"
LOCK_P = "/tmp/p10_priority_flag_keeper.lock"
LOG_P = Path("/root/autodl-tmp/p93_persistent/phase10_metrics/p10_flag_keeper.log")
FIXED = ("p10_bj_xjxd", "p10_cq_lyxd", "p10_tj_publicList")


def tick(db_path=DB, log_path=LOG_P):
    conn = sqlite3.connect(db_path, timeout=30)
    conn.execute("PRAGMA busy_timeout=30000")
    desired = set(FIXED)
    q = (
        "SELECT s.source_key, s.config_json FROM msg_source_cfg s "
        "LEFT JOIN p95_source_candidates c ON s.source_key=c.source_key "
        "WHERE s.status IN ('PAGINATING','EXHAUSTED_PAGES_DONE') AND ("
        "  s.source_key IN (?,?,?) "
        "  OR (s.source_key LIKE 'p10_%' AND c.status='VERIFIED_ENROLLED' AND s.family IN ('html_mapped','beijing_hdjl') "
        "      AND (SELECT COUNT(*) FROM msg_records m WHERE m.msg_source_key=s.source_key AND m.in_clean_candidates=1 AND m.in_historical=0) < 50)"
        ")"
    )
    desired = {r[0] for r in conn.execute(q, FIXED).fetchall()}

    marks, unmarks = {}, {}
    for sk, cj, st in conn.execute("SELECT source_key, config_json, status FROM msg_source_cfg").fetchall():
        try:
            cfg = json.loads(cj)
        except Exception:
            continue
        cur = cfg.get("priority_2026_source") is True
        want = sk in desired
        if want and not cur:
            cfg["priority_2026_source"] = True
            marks[sk] = st
            conn.execute("UPDATE msg_source_cfg SET config_json=? WHERE source_key=?", (json.dumps(cfg, ensure_ascii=False), sk))
        elif not want and cur:
            cfg["priority_2026_source"] = False
            unmarks[sk] = st
            conn.execute("UPDATE msg_source_cfg SET config_json=? WHERE source_key=?", (json.dumps(cfg, ensure_ascii=False), sk))
    if marks or unmarks:
        conn.commit()
    conn.close()
    if marks or unmarks:
        lp = Path(log_path)
        lp.parent.mkdir(parents=True, exist_ok=True)
        with lp.open("a", encoding="utf-8") as f:
            f.write(json.dumps({"ts": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "newly_flagged": marks, "unflagged": unmarks}, ensure_ascii=False) + "\n")
    return {"desired": sorted(desired), "marked": marks, "unmarked": unmarks}


def main():
    import fcntl
    f = open(LOCK_P, "w")
    try:
        fcntl.flock(f.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        return
    while True:
        try:
            tick()
        except Exception as e:
            with LOG_P.open("a", encoding="utf-8") as out_f:
                out_f.write(f"ERR {time.time()} {type(e).__name__}: {e}\n")
        time.sleep(60.0)


if __name__ == "__main__":
    main()
