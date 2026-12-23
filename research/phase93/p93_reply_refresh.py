"""Periodic reply-refresh task scheduler (pure local SQLite queue writer, ZERO network I/O).

Only selects clean non-historical records whose detail was already fetched (detail_enriched=1) and still has no
reply (has_reply=0), at least min_interval_s since last detail update/refresh. Enqueues low-rate refresh tasks
that the single global collector executes inside its 12.65s global rate gate.
Merging reuses the detail pipeline's same-record_id in-place update (never adds new candidate rows or inflates
new-clean counters, guarded by msg_event_once('enrich:<rid>')).
"""
from __future__ import annotations

import datetime as dt
import hashlib
import json
import time

PRIORITY_REPLY_REFRESH = 700.0  # band 140 shared fairly with list/detail; tiny volume cap keeps new fetches ahead


def utc_iso() -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def ensure_table(conn) -> None:
    conn.execute("CREATE TABLE IF NOT EXISTS msg_reply_refresh_state (record_id TEXT PRIMARY KEY, last_refresh_epoch REAL NOT NULL)")


def _iso_to_epoch(s: str | None) -> float:
    if not s:
        return 0.0
    try:
        return dt.datetime.fromisoformat(str(s).replace("Z", "+00:00")).timestamp()
    except Exception:
        return 0.0


def enqueue_due_reply_refreshes(conn, now: float | None = None, max_enq: int = 10,
                                min_interval_s: float = 24 * 3600.0,
                                max_pending_refresh: int = 60,
                                max_global_pending: int = 25000) -> dict:
    now = float(now if now is not None else time.time())
    ensure_table(conn)
    conn.execute("PRAGMA busy_timeout=30000")

    gpend = conn.execute("SELECT COUNT(*) FROM queue WHERE status IN ('PENDING','RUNNING')").fetchone()[0]
    pend_rr = conn.execute("SELECT COUNT(*) FROM queue WHERE kind='msg_reply_refresh' AND status IN ('PENDING','RUNNING')").fetchone()[0]
    if gpend >= max_global_pending or pend_rr >= max_pending_refresh:
        return {"gpend_skipped": gpend, "pending_refresh_skipped": pend_rr, "enqueued": 0}

    # Build map of latest DONE original msg_detail request keyed by detail_key_url (and req_url fallback)
    detail_map = {}
    qrows = conn.execute(
        "SELECT req_url, method, body_form, body_is_json, referer, msg_extra FROM queue WHERE kind='msg_detail' AND status LIKE 'DONE%' ORDER BY rowid DESC LIMIT 12000"
    ).fetchall()
    for req_url, method, body_form, body_is_json, referer, mj in qrows:
        dkey = req_url or ""
        if mj:
            try:
                d = json.loads(mj)
                dkey = d.get("detail_key_url") or dkey
            except Exception:
                pass
        if dkey and dkey not in detail_map:
            detail_map[dkey] = (req_url, method, body_form, body_is_json, referer, mj)

    recs = conn.execute(
        "SELECT record_id, msg_source_key, detail_url, updated_at FROM msg_records "
        "WHERE in_clean_candidates=1 AND in_historical=0 AND has_reply=0 AND detail_enriched=1 ORDER BY updated_at ASC LIMIT 2000"
    ).fetchall()
    src_status = {r[0]: r[1] for r in conn.execute("SELECT source_key, status FROM msg_source_cfg").fetchall()}
    state_last = {r[0]: float(r[1]) for r in conn.execute("SELECT record_id, last_refresh_epoch FROM msg_reply_refresh_state").fetchall()}

    eligible = 0
    enq = 0
    ct_tag = f"rr{int(now // 3600)}"
    for rid, sk, du, up_iso in recs:
        if enq >= max_enq:
            break
        if src_status.get(sk) in (None, "BLOCKED_REFUSED", "STOPPED_PARSER_MISMATCH", "STOPPED_HTTP_301", "STOPPED_NETWORK_ERROR"):
            continue
        last_ep = state_last.get(rid)
        if last_ep is None:
            last_ep = _iso_to_epoch(up_iso)
        if (now - last_ep) < min_interval_s:
            continue
        req = detail_map.get(du or "") or detail_map.get(du or "")
        if req is None:
            # fallback try matching req_url by detail_url
            req = detail_map.get(du or "")
        if req is None:
            continue
        eligible += 1
        req_url, method, body_form, body_is_json, referer, mj_orig = req
        task_sig = hashlib.sha256(f"rr_task|{rid}|{int(now // min_interval_s)}".encode()).hexdigest()
        u_q = f"{req_url}{'&' if '?' in req_url else '?'}__p92q={task_sig[:24]}"
        ex_new = {}
        if mj_orig:
            try:
                ex_new = dict(json.loads(mj_orig))
            except Exception:
                ex_new = {}
        ex_new["cycle_tag"] = ct_tag
        ex_new["reply_refresh"] = True
        ex_json = json.dumps(ex_new, ensure_ascii=False)
        try:
            cur = conn.execute(
                "INSERT OR IGNORE INTO queue(url,kind,depth,priority,status,http_status,attempts,added_at,method,req_url,body_form,body_is_json,referer,msg_source_key,msg_extra,task_sig) "
                "VALUES (?, 'msg_reply_refresh', 0, ?, 'PENDING', NULL, 0, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (u_q, PRIORITY_REPLY_REFRESH, f"{time.time():.6f}", (method or "GET").upper(), req_url, body_form,
                 1 if body_is_json else 0, referer, sk, ex_json, task_sig),
            )
            if cur.rowcount == 1:
                conn.execute("INSERT OR REPLACE INTO msg_reply_refresh_state(record_id, last_refresh_epoch) VALUES (?, ?)", (rid, now))
                enq += 1
        except Exception:
            continue
    conn.commit()
    return {"eligible": eligible, "enqueued": enq, "pending_refresh_before": pend_rr, "at": utc_iso()}
