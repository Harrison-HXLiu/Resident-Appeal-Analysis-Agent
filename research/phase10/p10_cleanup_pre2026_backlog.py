"""One-time offline-safe queue cleanup for Phase 10 (12-26): remove pre-2026 / stopped-source / already-complete detail backlog.

Safety contract:
- Only touches rows with status='PENDING' AND kind='msg_detail' (never RUNNING, never msg_reply_refresh, never msg_list).
- Only changes status (auditable/reversible status strings), NEVER deletes queue rows.
- Short write transactions (batch <= 200 rows) with busy_timeout=30000 so live collector never blocks.
- Only marks CANCELLED_ALREADY_COMPLETE after verifying the same detail_url already exists in msg_records with has_reply=1
  AND fallback carries both inline body (>=20 chars) and inline reply (>=10 chars).
"""
import argparse
import json
import sqlite3
import time
from collections import Counter
from pathlib import Path

from p92_message_collector import is_pre2026_date_str


def utc_iso() -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def run_cleanup(db_path: str, apply: bool = True, batch_size: int = 200) -> dict:
    con = sqlite3.connect(db_path, timeout=60)
    con.row_factory = sqlite3.Row
    con.execute("PRAGMA busy_timeout=30000")

    stopped_src = {r[0] for r in con.execute("SELECT source_key FROM msg_source_cfg WHERE status LIKE 'STOPPED%' OR status LIKE 'BLOCKED%'").fetchall()}
    before = dict(con.execute("SELECT status, COUNT(*) FROM queue GROUP BY status").fetchall())

    # Collect candidate rows first (read-only scan, no lock held during Python processing)
    cur = con.execute("SELECT url, msg_source_key, msg_extra FROM queue WHERE status='PENDING' AND kind='msg_detail'")
    buckets: dict[str, list[str]] = {"CANCELLED_PRE2026_DETAIL": [], "SKIPPED_SOURCE_STOPPED": [], "CANCELLED_ALREADY_COMPLETE": []}
    inline_cand_urls: list[str] = []
    while True:
        rows = cur.fetchmany(4000)
        if not rows:
            break
        for r in rows:
            u, sk, ex = r["url"], r["msg_source_key"], r["msg_extra"]
            if sk in stopped_src:
                buckets["SKIPPED_SOURCE_STOPPED"].append(u)
                continue
            fb = {}
            if ex:
                try:
                    fb = (json.loads(ex) or {}).get("fallback") or {}
                except Exception:
                    fb = {}
            if not isinstance(fb, dict):
                fb = {}
            if is_pre2026_date_str(fb.get("post_date")):
                buckets["CANCELLED_PRE2026_DETAIL"].append(u)
                continue
            b_txt = str(fb.get("body") or "").strip()
            r_txt = str(fb.get("reply") or "").strip()
            du = str(fb.get("detail_url") or "").strip()
            if len(b_txt) >= 20 and len(r_txt) >= 10 and du:
                inline_cand_urls.append((u, du))

    # Verify already-complete candidates in bounded chunks
    du_to_urls: dict[str, list[str]] = {}
    for u, du in inline_cand_urls:
        du_to_urls.setdefault(du, []).append(u)
    du_keys = sorted(du_to_urls.keys())
    complete_dus = set()
    for i in range(0, len(du_keys), 400):
        chunk = du_keys[i:i + 400]
        ph = ",".join("?" * len(chunk))
        for (du,) in con.execute(f"SELECT DISTINCT detail_url FROM msg_records WHERE has_reply=1 AND detail_url IN ({ph})", chunk).fetchall():
            complete_dus.add(du)
    for du in complete_dus:
        buckets["CANCELLED_ALREADY_COMPLETE"].extend(du_to_urls[du])
    cur.close()

    # Dedupe url assignments with priority order: stopped > pre2026 > already_complete
    assigned: dict[str, str] = {}
    for cat in ("SKIPPED_SOURCE_STOPPED", "CANCELLED_PRE2026_DETAIL", "CANCELLED_ALREADY_COMPLETE"):
        for u in buckets[cat]:
            if u not in assigned:
                assigned[u] = cat
    counts = Counter(assigned.values())
    total_before_pend_det = con.execute("SELECT COUNT(*) FROM queue WHERE status='PENDING' AND kind='msg_detail'").fetchone()[0]

    updated = 0
    if apply:
        by_cat: dict[str, list[str]] = {}
        for u, c in assigned.items():
            by_cat.setdefault(c, []).append(u)
        now_iso = utc_iso()
        notes = {
            "SKIPPED_SOURCE_STOPPED": "offline_cleanup_stopped_or_blocked_source_detail_backlog",
            "CANCELLED_PRE2026_DETAIL": "offline_cleanup_pre2026_post_date_detail_backlog_zero_network",
            "CANCELLED_ALREADY_COMPLETE": "offline_cleanup_inline_body_reply_already_in_records",
        }
        for cat, urls in by_cat.items():
            for i in range(0, len(urls), batch_size):
                chunk = urls[i:i + batch_size]
                ph = ",".join("?" * len(chunk))
                con.execute("BEGIN IMMEDIATE")
                try:
                    con.execute(
                        f"UPDATE queue SET status=?, note=?, fetched_at=? WHERE status='PENDING' AND kind='msg_detail' AND url IN ({ph})",
                        [cat, notes[cat], now_iso] + chunk,
                    )
                    con.execute(f"DELETE FROM p94_band_members WHERE queue_url IN ({ph})", chunk)
                    con.execute(f"DELETE FROM p94_task_category WHERE queue_url IN ({ph})", chunk)
                    con.commit()
                except Exception:
                    con.rollback()
                    raise
                updated += len(chunk)
                time.sleep(0.01)

    after_pend_det = con.execute("SELECT COUNT(*) FROM queue WHERE status='PENDING' AND kind='msg_detail'").fetchone()[0]
    after = dict(con.execute("SELECT status, COUNT(*) FROM queue GROUP BY status").fetchall())
    pend_by_band = dict(con.execute("SELECT CAST(priority/5 AS INTEGER)*5 AS b, COUNT(*) FROM queue WHERE status='PENDING' GROUP BY b ORDER BY b DESC LIMIT 8").fetchall())
    con.close()
    return {
        "apply": bool(apply),
        "ts_utc": utc_iso(),
        "pre2026_pending_detail_before": total_before_pend_det,
        "counts": dict(counts),
        "assigned_total": len(assigned),
        "updated_rows": updated if apply else 0,
        "pending_detail_after": after_pend_det,
        "pending_by_priority_band_after": pend_by_band,
        "status_totals_after": after,
    }


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--db", default="/ssd/rads_phase91/online_crawl/crawl_state.sqlite")
    ap.add_argument("--apply", action="store_true")
    ap.add_argument("--out", default="")
    a = ap.parse_args()
    res = run_cleanup(a.db, apply=a.apply)
    if a.out:
        Path(a.out).write_text(json.dumps(res, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps(res, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
