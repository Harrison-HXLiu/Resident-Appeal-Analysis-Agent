"""Phase 9.4 fair 4-category scheduler + boundary-aware forward incremental chains + reply refresh state machine.

Pure SQLite queue/state writer. ZERO network I/O and ZERO requests performed by this module itself.
All wire requests are executed by the already-running single collector process under its own robots,
url_allowed, TLS verify=True and >=12.65s global rate gate. Designed to never require restarting the collector.
"""
from __future__ import annotations

import hashlib
import json
import math
import re
import time
import urllib.parse
from pathlib import Path
from collections import Counter, defaultdict

# Priority bands (band = int(priority // 5)) -> top-3 non-empty bands rotated 1/3 each by running collector.
BAND_REPLY_PRIORITY = 725.0   # band 145: msg_reply_refresh + promoted initial msg_detail completion
BAND_NEW_PRIORITY = 720.0     # band 144: forward incremental msg_list frontier pages (new_msg)
BAND_SHARED_PRIORITY = 715.0  # band 143: 120s time-sliced between history_backfill and stats_material
HOLD_PRIORITY = 700.0         # band 140: collector native PRIORITY_LIST holding pool (outside top-3 bands 143-145)

REPLY_TARGET_PEND = 70
NEW_TARGET_PEND = 200
SHARED_TARGET_PEND = 18
BAND145_POOL_PEND_TARGET = 1600  # deep pool sized for 16 concurrent workers (user max-speed instruction)
MAX_ACTIVE_FRONTEND_CHAINS = 120
MAX_PAGES_PER_CHAIN = 24

INTERVAL_NORMAL_NEW_S = 1 * 3600.0
INTERVAL_WEAK_NEW_S = 2 * 3600.0
INTERVAL_EXHAUSTED_NEW_S = 4 * 3600.0
INTERVAL_EMPTY_NO_DATA_S = 24 * 3600.0
INTERVAL_NET_ERR_BASE_S = 24 * 3600.0

WEAK_PROVINCE_CLEAN_THRESHOLD = 30  # provinces with < this many online clean items get faster new-message revisit


def utc_iso(ts: float | None = None) -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(ts if ts is not None else time.time()))


def sha256_hex(s: str) -> str:
    return hashlib.sha256(s.encode("utf-8")).hexdigest()


def parse_date_loose_ymd_s(val) -> str:
    """Parse YYYY-MM-DD from ISO-like strings or 10/13-digit epoch values; '' when not confidently parseable."""
    if val is None or isinstance(val, bool):
        return ""
    if isinstance(val, (int, float)):
        fv = float(val)
        if 946684800.0 <= fv < 4102444800.0:
            return time.strftime("%Y-%m-%d", time.gmtime(fv + 8 * 3600))
        if 946684800000.0 <= fv < 4102444800000.0:
            return time.strftime("%Y-%m-%d", time.gmtime(fv / 1000.0 + 8 * 3600))
        return ""
    s = str(val).strip()
    if not s:
        return ""
    if re.fullmatch(r"\d{10}(\.\d+)?", s):
        fv = float(s)
        if 946684800.0 <= fv < 4102444800.0:
            return time.strftime("%Y-%m-%d", time.gmtime(fv + 8 * 3600))
        return ""
    if re.fullmatch(r"\d{13}", s):
        fv = float(s) / 1000.0
        if 946684800.0 <= fv < 4102444800.0:
            return time.strftime("%Y-%m-%d", time.gmtime(fv + 8 * 3600))
        return ""
    if re.fullmatch(r"(?:19|20)\d{6}", s):
        y, mo, d = int(s[:4]), int(s[4:6]), int(s[6:8])
        if 1 <= mo <= 12 and 1 <= d <= 31:
            import datetime as _dt
            try:
                _dt.date(y, mo, d)
                return f"{y:04d}-{mo:02d}-{d:02d}"
            except ValueError:
                return ""
    m = re.match(r"^(\d{4})[-/.年](\d{1,2})[-/.月](\d{1,2})", s)
    if m:
        y, mo, d = int(m.group(1)), int(m.group(2)), int(m.group(3))
        if 1990 <= y <= 2100 and 1 <= mo <= 12 and 1 <= d <= 31:
            import datetime as _dt
            try:
                _dt.date(y, mo, d)
                return f"{y:04d}-{mo:02d}-{d:02d}"
            except ValueError:
                return ""
    return ""


def is_pre2026_date_str_s(val) -> bool:
    d = parse_date_loose_ymd_s(val)
    return bool(d and d < "2026-01-01")


def _detail_2026_sql_clause(col_expr: str = "q.msg_extra") -> str:
    """SQL predicate excluding fallback.post_date strings with explicit YYYY[-/年] year in 1900..2025.

    Leaves empty/epoch timestamps/unknown formats for Python-side verification so we never false-positive on non-dates.
    """
    pd = f"COALESCE(json_extract({col_expr},'$.fallback.post_date'),'')"
    return (
        f"AND NOT ("
        f"(length({pd}) >= 7 AND substr({pd},5,1) IN ('-','/','年') "
        f"AND substr({pd},1,4) GLOB '[0-9][0-9][0-9][0-9]' "
        f"AND CAST(substr({pd},1,4) AS INTEGER) BETWEEN 1900 AND 2025)"
        f" OR (length({pd}) = 8 AND {pd} GLOB '[0-9][0-9][0-9][0-9][0-9][0-9][0-9][0-9]' "
        f"AND CAST(substr({pd},1,4) AS INTEGER) BETWEEN 1900 AND 2025)"
        f")"
    )


def _row_post_date_from_extra(msg_extra_s) -> str:
    if not msg_extra_s:
        return ""
    try:
        fb = (json.loads(msg_extra_s) or {}).get("fallback") or {}
        return parse_date_loose_ymd_s(fb.get("post_date")) if isinstance(fb, dict) else ""
    except Exception:
        return ""


def _row_date_rank(row) -> int:
    """4 = Dec 2026, 3 = Q4 2026 Oct-Nov, 2 = H2 2026 Jul-Sep, 1 = H1 2026, 0 = unknown/non-2026. All explicit-2026 ranks >= 1."""
    pd = _row_post_date_from_extra(row[4] if len(row) > 4 else None)
    if pd >= "2026-12-01":
        return 4
    if pd >= "2026-10-01":
        return 3
    if pd >= "2026-07-01":
        return 2
    if pd >= "2026-01-01":
        return 1
    return 0


def _list_priority_from_signals(fam_l: str, cfg_l: dict, paused: bool, fs45: tuple, rec_nc_len: int, rec_nc_sum4: int, rec_de_sum4: int, status_l: str) -> float:
    """Band 144 list promotion priority: prefer proven 12月 > Q4 > H2 recent producers; downweight H1-only producers."""
    if paused:
        return 0.0
    if fam_l == "sz_hdjlpt":
        return 724.0
    n26, npre, nh2, nq4, ndec = (tuple(fs45) + (0, 0, 0, 0, 0))[:5]
    if n26 + npre >= 15 and n26 * 10 < (n26 + npre):
        return 0.0
    if ndec >= 2:
        return 724.8
    if nq4 >= 4:
        return 724.5
    if nh2 >= 4:
        return 723.5
    if cfg_l.get("priority_new_msg") is True:
        return 724.0
    if n26 >= 4 and n26 * 2 >= npre and nh2 >= 1:
        return 723.0
    if rec_nc_len >= 2 and rec_nc_sum4 == 0:
        if rec_de_sum4 >= 8 and status_l in ("PAGINATING", "EXHAUSTED_PAGES_DONE"):
            return 721.0
        return 0.0
    if n26 >= 8 and nh2 == 0:
        return 721.5
    return 722.0


def _keep_detail_row_2026(row) -> bool:
    pd = _row_post_date_from_extra(row[4] if len(row) > 4 else None)
    if pd and pd < "2026-01-01":
        return False
    return True


def _add_column_if_missing(conn, table: str, col: str, decl: str) -> None:
    cols = {r[1] for r in conn.execute(f"PRAGMA table_info({table})").fetchall()}
    if col not in cols:
        conn.execute(f"ALTER TABLE {table} ADD COLUMN {col} {decl}")


def ensure_schema(conn) -> None:
    conn.execute("CREATE TABLE IF NOT EXISTS msg_reply_refresh_state (record_id TEXT PRIMARY KEY, last_refresh_epoch REAL NOT NULL)")
    for col, decl in (
        ("last_check_epoch", "REAL"),
        ("next_due_epoch", "REAL"),
        ("check_count", "INTEGER DEFAULT 0"),
        ("fail_count", "INTEGER DEFAULT 0"),
        ("no_change_streak", "INTEGER DEFAULT 0"),
        ("reply_version_no", "INTEGER DEFAULT 0"),
        ("last_reply_sig", "TEXT"),
        ("last_reply_change_epoch", "REAL"),
        ("last_queue_url", "TEXT"),
    ):
        _add_column_if_missing(conn, "msg_reply_refresh_state", col, decl)

    conn.execute(
        "CREATE TABLE IF NOT EXISTS p94_reply_refresh_jobs ("
        "queue_url TEXT PRIMARY KEY, record_id TEXT NOT NULL, enqueued_epoch REAL NOT NULL, "
        "reply_sig_before TEXT, base_cooldown_s REAL NOT NULL, reason TEXT)"
    )
    conn.execute(
        "CREATE TABLE IF NOT EXISTS p94_frontier_chains ("
        "chain_id TEXT PRIMARY KEY, source_key TEXT NOT NULL, started_epoch REAL NOT NULL, "
        "next_page_to_enqueue INTEGER NOT NULL DEFAULT 1, pages_enqueued INTEGER NOT NULL DEFAULT 0, "
        "pages_completed INTEGER NOT NULL DEFAULT 0, total_new_clean INTEGER NOT NULL DEFAULT 0, "
        "status TEXT NOT NULL DEFAULT 'RUNNING', stopped_reason TEXT, finished_epoch REAL)"
    )
    conn.execute(
        "CREATE TABLE IF NOT EXISTS p94_frontier_jobs ("
        "queue_url TEXT PRIMARY KEY, chain_id TEXT NOT NULL, source_key TEXT NOT NULL, "
        "page_num INTEGER NOT NULL, enqueued_epoch REAL NOT NULL)"
    )
    conn.execute("CREATE INDEX IF NOT EXISTS idx_p94_fjobs_chain ON p94_frontier_jobs(chain_id)")
    _add_column_if_missing(conn, "p94_frontier_chains", "start_page", "INTEGER DEFAULT 1")
    _add_column_if_missing(conn, "p94_frontier_chains", "last_page_done", "INTEGER DEFAULT 0")
    _add_column_if_missing(conn, "p94_frontier_chains", "uncertain_streak", "INTEGER DEFAULT 0")
    conn.execute(
        "CREATE TABLE IF NOT EXISTS p95_frontier_resume_cursor ("
        "source_key TEXT PRIMARY KEY, resume_page INTEGER NOT NULL, saved_epoch REAL NOT NULL, "
        "reason TEXT, streak_count INTEGER DEFAULT 0)"
    )
    conn.execute(
        "CREATE TABLE IF NOT EXISTS p94_source_cycle_state ("
        "source_key TEXT PRIMARY KEY, next_new_due_epoch REAL, last_new_cycle_finished_epoch REAL, "
        "net_error_streak INTEGER DEFAULT 0, cycles_completed INTEGER DEFAULT 0)"
    )
    conn.execute(
        "CREATE TABLE IF NOT EXISTS p94_band_members ("
        "queue_url TEXT PRIMARY KEY, band_no INTEGER NOT NULL, category TEXT NOT NULL, assigned_epoch REAL NOT NULL)"
    )
    conn.execute(
        "CREATE TABLE IF NOT EXISTS p94_task_category ("
        "queue_url TEXT PRIMARY KEY, category TEXT NOT NULL, assigned_epoch REAL NOT NULL)"
    )
    conn.execute(
        "CREATE TABLE IF NOT EXISTS p94_meta_kv ("
        "k TEXT PRIMARY KEY, v TEXT NOT NULL)"
    )
    conn.execute(
        "CREATE TABLE IF NOT EXISTS p94_scheduler_counters ("
        "k TEXT PRIMARY KEY, v INTEGER NOT NULL DEFAULT 0)"
    )
    conn.execute(
        "CREATE TABLE IF NOT EXISTS p94_frontier_history ("
        "chain_id TEXT PRIMARY KEY, source_key TEXT, finished_epoch REAL, pages_completed INTEGER, "
        "pages_enqueued INTEGER, total_new_clean INTEGER, stopped_reason TEXT)"
    )
    conn.execute(
        "CREATE TABLE IF NOT EXISTS p94_oneoff_probes ("
        "queue_url TEXT PRIMARY KEY, source_key TEXT NOT NULL, kind_probe TEXT NOT NULL, "
        "enqueued_epoch REAL NOT NULL, handled INTEGER NOT NULL DEFAULT 0)"
    )


def bump_counter(conn, key: str, n: int = 1) -> None:
    if not n:
        return
    conn.execute(
        "INSERT INTO p94_scheduler_counters(k, v) VALUES (?, ?) "
        "ON CONFLICT(k) DO UPDATE SET v = v + excluded.v",
        (key, int(n)),
    )


def get_counter(conn, key: str) -> int:
    r = conn.execute("SELECT v FROM p94_scheduler_counters WHERE k=?", (key,)).fetchone()
    return int(r[0]) if r else 0


def set_meta(conn, k: str, v: str) -> None:
    conn.execute("INSERT OR REPLACE INTO p94_meta_kv(k, v) VALUES (?, ?)", (k, str(v)))


def get_meta(conn, k: str) -> str | None:
    r = conn.execute("SELECT v FROM p94_meta_kv WHERE k=?", (k,)).fetchone()
    return r[0] if r else None


def get_active_host_blocks(conn, now: float) -> set[str]:
    rows = conn.execute("SELECT host, blocked_until_epoch FROM host_block").fetchall()
    return {str(h).lower() for (h, until) in rows if until is not None and float(until) > now}


def url_host(u: str | None) -> str:
    if not u:
        return ""
    m = u.split("://", 1)[-1].split("/", 1)[0]
    return m.split("@")[-1].split(":")[0].lower()


def record_reply_sig(conn, record_id: str) -> str:
    r = conn.execute("SELECT masked_json, has_reply FROM msg_records WHERE record_id=?", (record_id,)).fetchone()
    if not r:
        return "MISSING"
    mj = json.loads(r[0])
    rm = mj.get("reply_masked") or mj.get("reply") or ""
    rd = mj.get("reply_date") or mj.get("first_reply_date") or ""
    dp = mj.get("department_masked") or mj.get("dept") or mj.get("reply_unit") or ""
    return sha256_hex(f"{rm}|{rd}|{dp}|has={1 if r[1] else 0}")


def reply_cooldown_after_result(has_reply: bool, post_date_iso: str | None, no_change_streak: int, now: float) -> float:
    """Compute cooldown seconds after an unchanged (no new reply) check with age-aware backoff."""
    # base cooldown: unreplied threads 12h, already-replied threads 48h (do not hammer already answered threads)
    base = 12 * 3600.0 if not has_reply else 48 * 3600.0
    mult = 2 ** min(max(0, int(no_change_streak)), 5)
    cd = min(base * mult, 14 * 86400.0)
    # Old threads (post_date > 365 days ago) with >=3 unchanged checks back off to 30-day cadence
    if post_date_iso:
        try:
            p_ts = dt_from_iso(post_date_iso)
            if p_ts and (now - p_ts) > 365 * 86400 and no_change_streak >= 3:
                cd = max(cd, 30 * 86400.0)
            elif p_ts and (now - p_ts) > 180 * 86400 and no_change_streak >= 2:
                cd = max(cd, 14 * 86400.0)
        except Exception:
            pass
    return cd


def dt_from_iso(s: str) -> float | None:
    import datetime as dt
    try:
        return dt.datetime.fromisoformat(str(s)[:19].replace("Z", "+00:00")).replace(tzinfo=dt.timezone.utc).timestamp()
    except Exception:
        return None


def process_finished_reply_jobs(conn, now: float) -> dict:
    ensure_schema(conn)
    rows = conn.execute(
        "SELECT j.queue_url, j.record_id, j.reply_sig_before, q.status "
        "FROM p94_reply_refresh_jobs j JOIN queue q ON q.url = j.queue_url "
        "WHERE q.status NOT IN ('PENDING', 'RUNNING') LIMIT 500"
    ).fetchall()
    n_ok = n_ver = n_unch = n_fail = 0
    for u_q, rid, sig_before, qst in rows:
        st_row = conn.execute(
            "SELECT COALESCE(check_count,0), COALESCE(fail_count,0), COALESCE(no_change_streak,0), COALESCE(reply_version_no,0) "
            "FROM msg_reply_refresh_state WHERE record_id=?",
            (rid,),
        ).fetchone()
        cc, fc, ncs, vno = st_row if st_row else (0, 0, 0, 0)
        rinfo = conn.execute("SELECT has_reply, post_date FROM msg_records WHERE record_id=?", (rid,)).fetchone()
        has_reply = bool(rinfo[0]) if rinfo else False
        post_date = rinfo[1] if rinfo else None
        sig_after = record_reply_sig(conn, rid)

        if qst == "DONE_MSG_DETAIL":
            cc += 1
            fc = 0
            last_change = None
            if sig_after != sig_before and has_reply:
                # Genuine reply content/date/dept change -> bump explicit reply version and shorten follow-up cooldown
                vno += 1
                ncs = 0
                cd = 12 * 3600.0
                n_ver += 1
                bump_counter(conn, "reply_version_updates_total", 1)
                last_change = now
            else:
                ncs += 1
                cd = reply_cooldown_after_result(has_reply, post_date, ncs, now)
                n_unch += 1
                bump_counter(conn, "reply_unchanged_checks_total", 1)
            next_due = now + cd
            n_ok += 1
            bump_counter(conn, "reply_checks_completed_total", 1)
        else:
            # Network/HTTP error or skipped -> backoff on failures, do not advance reply version
            fc += 1
            cd = min(24 * 3600.0, 3600.0 * (2 ** min(fc - 1, 5)))
            next_due = now + cd
            n_fail += 1
            bump_counter(conn, "reply_refresh_error_backoffs_total", 1)
            last_change = None

        if last_change is not None:
            conn.execute(
                "UPDATE msg_reply_refresh_state SET last_check_epoch=?, last_refresh_epoch=?, next_due_epoch=?, check_count=?, fail_count=?, "
                "no_change_streak=?, reply_version_no=?, last_reply_sig=?, last_reply_change_epoch=COALESCE(?, last_reply_change_epoch) "
                "WHERE record_id=?",
                (now, now, next_due, cc, fc, ncs, vno, sig_after, last_change, rid),
            )
        else:
            conn.execute(
                "UPDATE msg_reply_refresh_state SET last_check_epoch=?, last_refresh_epoch=?, next_due_epoch=?, check_count=?, fail_count=?, "
                "no_change_streak=?, reply_version_no=?, last_reply_sig=? WHERE record_id=?",
                (now, now, next_due, cc, fc, ncs, vno, sig_after, rid),
            )
        conn.execute("DELETE FROM p94_reply_refresh_jobs WHERE queue_url=?", (u_q,))
    if rows:
        conn.commit()
    return {"processed_jobs": len(rows), "ok": n_ok, "version_updated": n_ver, "unchanged": n_unch, "error_backoff": n_fail}


def enqueue_due_reply_refreshes_v4(conn, now: float | None = None, max_enq: int = 10,
                                  max_pending_refresh: int = REPLY_TARGET_PEND) -> dict:
    now = float(now if now is not None else time.time())
    ensure_schema(conn)
    conn.execute("PRAGMA busy_timeout=30000")

    pend_rr = conn.execute("SELECT COUNT(*) FROM queue WHERE kind='msg_reply_refresh' AND status IN ('PENDING','RUNNING')").fetchone()[0]
    if pend_rr >= max_pending_refresh:
        return {"enqueued": 0, "reason": "PENDING_REFRESH_AT_CAP", "pend_rr": pend_rr}
    gpend = conn.execute("SELECT COUNT(*) FROM queue WHERE status IN ('PENDING','RUNNING')").fetchone()[0]
    if gpend >= 20000:
        return {"enqueued": 0, "reason": "GLOBAL_PENDING_CAP", "gpend": gpend}

    # Avoid double-queuing records already having a pending job in p94_reply_refresh_jobs
    busy_rids = {r[0] for r in conn.execute("SELECT DISTINCT record_id FROM p94_reply_refresh_jobs").fetchall()}
    host_blocks = get_active_host_blocks(conn, now)

    detail_map = {}
    for req_url, method, body_form, body_is_json, referer, mj in conn.execute(
        "SELECT req_url, method, body_form, body_is_json, referer, msg_extra FROM queue "
        "WHERE kind='msg_detail' AND status LIKE 'DONE%' ORDER BY rowid DESC LIMIT 20000"
    ).fetchall():
        dkey = req_url or ""
        if mj:
            try:
                d = json.loads(mj)
                dkey = d.get("detail_key_url") or dkey
            except Exception:
                pass
        if dkey and dkey not in detail_map:
            detail_map[dkey] = (req_url, method, body_form, body_is_json, referer, mj)
        if req_url and req_url not in detail_map:
            detail_map[req_url] = (req_url, method, body_form, body_is_json, referer, mj)

    src_status = {r[0]: r[1] for r in conn.execute("SELECT source_key, status FROM msg_source_cfg").fetchall()}
    st_rows = conn.execute(
        "SELECT record_id, COALESCE(next_due_epoch, last_refresh_epoch) FROM msg_reply_refresh_state"
    ).fetchall()
    state_due = {r[0]: (float(r[1]) if r[1] is not None else None) for r in st_rows}

    # Phase 10 focus: reply refresh only for 2026 clean records with non-empty body (never loop on 2025/empty-body shells).
    # masked_json stores body under 'content' and 'content_masked' (p92_message_collector.ingest_items).
    recs = conn.execute(
        "SELECT record_id, msg_source_key, COALESCE(NULLIF(detail_url,''), NULLIF(source_url,''), ''), has_reply, detail_enriched, post_date, updated_at, first_saved_at "
        "FROM msg_records WHERE in_clean_candidates=1 AND in_historical=0 "
        "AND post_date >= '2026-01-01' "
        "AND COALESCE(NULLIF(json_extract(masked_json,'$.content'),''), NULLIF(json_extract(masked_json,'$.content_masked'),''), '') != ''"
    ).fetchall()

    def sort_key(r):
        rid, sk, du, hr, de, pd_s, up, fs = r
        grp = 0 if (not hr and de) else (1 if not hr else 2)
        return (grp, state_due.get(rid) or 0.0, str(fs or up or ""))

    recs.sort(key=sort_key)
    enq = 0
    skipped_cooldown = 0
    skipped_hostblock = 0
    skipped_no_detail_spec = 0
    per_src_rr: dict[str, int] = {}
    rr_src_cap = max(2, int(max_enq) // 2)
    for rid, sk, du, hr, de, pd_s, up_iso, fs_iso in recs:
        if enq >= max_enq or pend_rr + enq >= max_pending_refresh:
            break
        if per_src_rr.get(sk, 0) >= rr_src_cap:
            continue
        if rid in busy_rids:
            continue
        if src_status.get(sk) in (None, "BLOCKED_REFUSED", "STOPPED_PARSER_MISMATCH", "CANDIDATE_REJECTED"):
            continue
        due = state_due.get(rid)
        if due is None:
            # Never checked by refresh scheduler: natural 12h/48h cooldown measured from immutable first_saved_at
            # (updated_at is bumped by mere list re-scrape merges and must not indefinitely postpone refresh maturity).
            if hr:
                base_ts = dt_from_iso(fs_iso) or dt_from_iso(up_iso) or (now - 72 * 3600)
                due = base_ts + 48 * 3600.0
            else:
                base_ts = dt_from_iso(fs_iso) or dt_from_iso(up_iso) or (now - 24 * 3600)
                due = base_ts + 12 * 3600.0
        if now < due:
            skipped_cooldown += 1
            continue

        req = detail_map.get(du or "")
        if req is None:
            skipped_no_detail_spec += 1
            continue
        req_url, method, body_form, body_is_json, referer, mj_orig = req
        h = url_host(req_url or du)
        if h and h in host_blocks:
            skipped_hostblock += 1
            continue
        if "people.com.cn" in h:
            continue

        task_sig = sha256_hex(f"p94_rr|{rid}|{int(now // 600)}|{int(now)}")
        u_q = f"{req_url}{'&' if '?' in req_url else '?'}__p92q={task_sig[:24]}"
        ex_new = {}
        if mj_orig:
            try:
                ex_new = dict(json.loads(mj_orig))
            except Exception:
                ex_new = {}
        ex_new["cycle_tag"] = f"p94rr_{int(now)}"
        ex_new["reply_refresh"] = True
        ex_new["p94_cat"] = "reply_enrich"
        ex_new["p94_record_id"] = rid
        ex_json = json.dumps(ex_new, ensure_ascii=False)
        cur = conn.execute(
            "INSERT OR IGNORE INTO queue(url,kind,depth,priority,status,http_status,attempts,added_at,method,req_url,body_form,body_is_json,referer,msg_source_key,msg_extra,task_sig) "
            "VALUES (?, 'msg_reply_refresh', 0, ?, 'PENDING', NULL, 0, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (u_q, BAND_REPLY_PRIORITY, f"{now:.6f}", (method or "GET").upper(), req_url, body_form,
             1 if body_is_json else 0, referer, sk, ex_json, task_sig),
        )
        if cur.rowcount != 1:
            continue
        sig_before = record_reply_sig(conn, rid)
        base_cd = 12 * 3600.0 if not hr else 48 * 3600.0
        # Provisional 45-min lease prevents duplicate enqueue until job outcome processed
        conn.execute(
            "INSERT INTO msg_reply_refresh_state(record_id, last_refresh_epoch, next_due_epoch, last_queue_url, last_reply_sig) "
            "VALUES (?, ?, ?, ?, ?) "
            "ON CONFLICT(record_id) DO UPDATE SET last_refresh_epoch=excluded.last_refresh_epoch, "
            "next_due_epoch=excluded.next_due_epoch, last_queue_url=excluded.last_queue_url",
            (rid, now, now + 2700.0, u_q, sig_before),
        )
        conn.execute(
            "INSERT OR REPLACE INTO p94_reply_refresh_jobs(queue_url, record_id, enqueued_epoch, reply_sig_before, base_cooldown_s, reason) "
            "VALUES (?, ?, ?, ?, ?, ?)",
            (u_q, rid, now, sig_before, base_cd, "UNREPLIED" if not hr else "REPLYED_RECHECK"),
        )
        conn.execute(
            "INSERT OR REPLACE INTO p94_band_members(queue_url, band_no, category, assigned_epoch) VALUES (?, 145, 'reply_enrich', ?)",
            (u_q, now),
        )
        conn.execute("INSERT OR REPLACE INTO p94_task_category(queue_url, category, assigned_epoch) VALUES (?, 'reply_enrich', ?)", (u_q, now))
        per_src_rr[sk] = per_src_rr.get(sk, 0) + 1
        enq += 1

    conn.commit()
    bump_counter(conn, "reply_refresh_enqueued_total", enq)
    conn.commit()
    return {"enqueued": enq, "skipped_cooldown": skipped_cooldown, "skipped_hostblock": skipped_hostblock, "skipped_no_detail_spec": skipped_no_detail_spec, "pend_rr_before": pend_rr}


def _h2_refresh_source_set(conn, now: float) -> set:
    """Sources with >=3 clean nonhistorical H2/Q4 (post_date>=2026-07-01) first-saved landings in last 24h -> periodic page-1 refresh set."""
    try:
        cut = utc_iso(now - 24 * 3600.0)
        return {str(r[0]) for r in conn.execute(
            "SELECT msg_source_key FROM msg_records WHERE first_saved_at >= ? AND in_clean_candidates=1 AND in_historical=0 AND post_date>='2026-07-01' GROUP BY msg_source_key HAVING COUNT(*) >= 3",
            (cut,),
        ).fetchall() if r[0]}
    except Exception:
        return set()


def _backfill_missing_record_city_id(conn, now: float, force: bool = False) -> int:
    """Every 300s, fill msg_records.city_id from source city_id where record city_id is NULL/empty and source city_id is official non-empty (never overwrite non-null record city_id)."""
    last = float(get_meta(conn, "p10_cityid_backfill_last_epoch") or "0")
    if not force and now - last < 300.0:
        return 0
    cur = conn.execute(
        "UPDATE msg_records SET city_id=(SELECT s.city_id FROM msg_source_cfg s WHERE s.source_key=msg_records.msg_source_key) "
        "WHERE (city_id IS NULL OR city_id='') AND msg_source_key IN (SELECT source_key FROM msg_source_cfg WHERE city_id IS NOT NULL AND city_id<>'')"
    )
    set_meta(conn, "p10_cityid_backfill_last_epoch", str(now))
    return int(cur.rowcount or 0)


def _chain_next_due_delay(sk: str, st: str, prov_clean_n: int, nes: int, has_cursor: bool, recent_h2_set: set) -> float:
    """Chain next-due delay: proven H2/Q4 producer -> 20 min page-1 refresh; exhausted -> 4h; cursor-only weak walk -> 2h."""
    if sk in recent_h2_set:
        return 1200.0
    if st == "EXHAUSTED_PAGES_DONE":
        return INTERVAL_EXHAUSTED_NEW_S
    if has_cursor:
        return INTERVAL_WEAK_NEW_S
    return _source_interval_for_new(st, prov_clean_n, nes)


def _source_interval_for_new(st: str, province_clean_cnt: int, net_err_streak: int) -> float:
    if st == "EXHAUSTED_PAGES_DONE":
        return INTERVAL_EXHAUSTED_NEW_S
    if st == "STOPPED_EMPTY_NO_DATA":
        return INTERVAL_EMPTY_NO_DATA_S
    if st == "STOPPED_NETWORK_ERROR":
        return min(72 * 3600.0, INTERVAL_NET_ERR_BASE_S * (2 ** min(max(0, net_err_streak), 2)))
    return INTERVAL_WEAK_NEW_S if province_clean_cnt < WEAK_PROVINCE_CLEAN_THRESHOLD else INTERVAL_NORMAL_NEW_S


def _insert_msg_list_task(conn, build_spec_fn, cfg: dict, sk: str, city_id, page_num: int,
                         chain_id: str, priority: float, now: float) -> str:
    spec = build_spec_fn(cfg, page_num)
    req_url = spec["req_url"]
    task_sig = sha256_hex(f"p94_list|{sk}|{page_num}|{chain_id}|{int(now*1000)}")
    u_q = f"{req_url}{'&' if '?' in req_url else '?'}__p92q={task_sig[:24]}"
    mex = {
        "page": int(page_num),
        "cycle_tag": chain_id,
        "extra_headers": spec.get("extra_headers") or {},
        "p94_cat": "new_msg",
        "p94_chain_id": chain_id,
    }
    conn.execute(
        "INSERT OR IGNORE INTO queue(url,kind,depth,priority,status,http_status,attempts,added_at,method,req_url,body_form,body_is_json,referer,msg_source_key,msg_extra,task_sig) "
        "VALUES (?, 'msg_list', 0, ?, 'PENDING', NULL, 0, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        (u_q, priority, f"{now:.6f}", (spec.get("method") or "GET").upper(), req_url,
         spec.get("body_form_str"), 1 if spec.get("body_is_json") else 0, spec.get("referer") or cfg.get("list_url"),
         sk, json.dumps(mex, ensure_ascii=False), task_sig),
    )
    conn.execute("INSERT OR REPLACE INTO p94_band_members(queue_url, band_no, category, assigned_epoch) VALUES (?, 144, 'new_msg', ?)", (u_q, now))
    conn.execute("INSERT OR REPLACE INTO p94_task_category(queue_url, category, assigned_epoch) VALUES (?, 'new_msg', ?)", (u_q, now))
    return u_q


def _safe_note(note: str | None) -> dict:
    if not note:
        return {}
    try:
        d = json.loads(note)
        return d if isinstance(d, dict) else {}
    except Exception:
        import re
        out = {}
        for k in ("new_clean", "items_on_page", "repeat_page", "hist_dup", "pii_quar", "skipped_tiny_or_nodate", "updated_existing"):
            m = re.search(rf'"{k}"\s*:\s*(true|false|-?\d+)', note)
            if m:
                v = m.group(1)
                out[k] = (v == "true") if v in ("true", "false") else int(v)
        return out


def _save_frontier_resume_cursor(conn, sk: str, resume_page: int, reason: str, now: float) -> None:
    row = conn.execute("SELECT COALESCE(streak_count, 0) FROM p95_frontier_resume_cursor WHERE source_key=?", (sk,)).fetchone()
    streak = int(row[0]) + 1 if row and row[0] is not None else 1
    conn.execute(
        "INSERT OR REPLACE INTO p95_frontier_resume_cursor(source_key, resume_page, saved_epoch, reason, streak_count) VALUES (?,?,?,?,?)",
        (sk, int(resume_page), float(now), str(reason)[:120], streak),
    )
    # Never leave source claiming EXHAUSTED_PAGES_DONE while it still has a continuation cursor
    conn.execute("UPDATE msg_source_cfg SET status='PAGINATING' WHERE source_key=? AND status='EXHAUSTED_PAGES_DONE'", (sk,))


def process_frontier_jobs(conn, build_spec_fn, now: float) -> dict:
    """Advance frontier chains sequentially; preserve resume cursor at page cap or uncertain zero pages."""
    ensure_schema(conn)
    done_jobs = conn.execute(
        "SELECT j.queue_url, j.chain_id, j.source_key, j.page_num, q.status, q.note "
        "FROM p94_frontier_jobs j JOIN queue q ON q.url = j.queue_url "
        "WHERE q.status NOT IN ('PENDING', 'RUNNING') ORDER BY j.enqueued_epoch ASC LIMIT 1000"
    ).fetchall()
    enq_next = 0
    boundary_stop = 0
    err_stop = 0
    processed = 0
    cursor_saved_count = 0
    uncertain_continue_count = 0

    by_chain = defaultdict(list)
    for r in done_jobs:
        by_chain[r[1]].append(r)

    for chain_id, jobs in by_chain.items():
        jobs.sort(key=lambda r: r[3])
        crow = conn.execute(
            "SELECT source_key, next_page_to_enqueue, pages_enqueued, pages_completed, total_new_clean, status, "
            "COALESCE(start_page,1), COALESCE(last_page_done,0), COALESCE(uncertain_streak,0) "
            "FROM p94_frontier_chains WHERE chain_id=?",
            (chain_id,),
        ).fetchone()
        if not crow:
            for j in jobs:
                conn.execute("DELETE FROM p94_frontier_jobs WHERE queue_url=?", (j[0],))
            continue
        sk, next_p, pages_enq, pages_comp, tot_new, ch_status, start_pg, last_done_db, unc_streak = crow
        if ch_status != "RUNNING":
            for j in jobs:
                conn.execute("DELETE FROM p94_frontier_jobs WHERE queue_url=?", (j[0],))
            continue

        # Expected next absolute page: works both for legacy chains (start_pg=1) and resumed chains (start_pg>=1)
        last_done_abs = max(int(last_done_db or 0), int(pages_comp or 0) + int(start_pg or 1) - 1)
        expected_p = last_done_abs + 1
        chain_finished = False
        last_done_write = last_done_abs

        def _flush_chain():
            conn.execute(
                "UPDATE p94_frontier_chains SET next_page_to_enqueue=?, pages_completed=?, total_new_clean=?, last_page_done=?, uncertain_streak=? WHERE chain_id=?",
                (next_p, pages_comp, tot_new, last_done_write, int(unc_streak or 0), chain_id),
            )

        for u_q, cid, skey, pnum, qst, note_s in jobs:
            if pnum != expected_p:
                continue
            conn.execute("DELETE FROM p94_frontier_jobs WHERE queue_url=?", (u_q,))
            nd = _safe_note(note_s)
            nc_all = int(nd.get("new_clean") or 0)
            nc = int(nd.get("new_clean_2026")) if nd.get("new_clean_2026") is not None else nc_all
            it_cnt = int(nd.get("items_on_page") or 0)
            rep = bool(nd.get("repeat_page"))
            hist_dup_n = int(nd.get("page_hist_dup") if nd.get("page_hist_dup") is not None else (nd.get("hist_dup") or 0))
            piiq_n = int(nd.get("page_pii_quar") if nd.get("page_pii_quar") is not None else (nd.get("pii_quar") or 0))
            skip_n = int(nd.get("skipped_tiny_or_nodate") or 0)
            pages_comp = int(pages_comp or 0) + 1
            tot_new += nc
            expected_p = pnum + 1
            last_done_write = pnum
            processed += 1

            sst = conn.execute("SELECT status, total_pages_hint, config_json, city_id FROM msg_source_cfg WHERE source_key=?", (sk,)).fetchone()
            src_st = sst[0] if sst else "MISSING"
            tp_hint = sst[1] if sst else None

            # Only genuine historical-corpus duplicates prove a historical boundary. updated_existing rows are
            # online-pool items already collected on page 1, NOT proof that deeper pages are collected.
            if nc > 0:
                set_meta(conn, f"p94_zero_new_walk_{sk}", "0")
            known_dup_n = hist_dup_n
            is_known_boundary = bool(nc == 0 and (it_cnt == 0 or rep or (known_dup_n > 0 and skip_n == 0 and piiq_n == 0)))
            stop_reason = None
            cursor_page_to_save = None
            interval_override = None
            unc_streak_new = 0

            if qst != "DONE_MSG_LIST":
                stop_reason = f"STOP_ON_TASK_STATUS_{qst}"
                if qst == "HTTP_400" and nd.get("transient_igi_400_source_preserved"):
                    stop_reason = "IGI_TRANSIENT_400_RETRY_SAME_PAGE"
                    cursor_page_to_save = pnum
                    interval_override = 600.0
                elif src_st == "STOPPED_NETWORK_ERROR" or qst == "NETWORK_ERROR" or str(qst).startswith("HTTP_5"):
                    ns_row = conn.execute("SELECT COALESCE(net_error_streak,0) FROM p94_source_cycle_state WHERE source_key=?", (sk,)).fetchone()
                    nes = (int(ns_row[0]) if ns_row and ns_row[0] is not None else 0) + 1
                    conn.execute(
                        "INSERT INTO p94_source_cycle_state(source_key, net_error_streak) VALUES (?, ?) "
                        "ON CONFLICT(source_key) DO UPDATE SET net_error_streak=excluded.net_error_streak",
                        (sk, nes),
                    )
                    cursor_page_to_save = pnum  # retry the failed page next cycle
                err_stop += 1
            elif rep or (it_cnt == 0 and nc == 0 and skip_n == 0 and piiq_n == 0):
                stop_reason = "BOUNDARY_REACHED_REPEAT_PAGE_OR_ZERO_ITEMS"
            elif nc == 0 and is_known_boundary:
                stop_reason = "BOUNDARY_REACHED_CONFIRMED_HISTORICAL_PAGE"
            elif tp_hint and pnum >= int(tp_hint):
                stop_reason = "REACHED_TOTAL_PAGES_HINT"
                set_meta(conn, f"p94_zero_new_walk_{sk}", "0")
            elif src_st in ("BLOCKED_REFUSED", "STOPPED_PARSER_MISMATCH") or str(src_st).startswith("BLOCKED"):
                stop_reason = f"SOURCE_STATUS_STOP_{src_st}"
            elif nc == 0 and int(nd.get("updated_existing") or 0) > 0 and hist_dup_n == 0:
                chain_local_pg = pnum - int(start_pg or 1) + 1
                zero_walk = int(get_meta(conn, f"p94_zero_new_walk_{sk}") or "0") + 1
                set_meta(conn, f"p94_zero_new_walk_{sk}", str(zero_walk))
                if chain_local_pg < MAX_PAGES_PER_CHAIN and zero_walk < 32:
                    stop_reason = None
                    uncertain_continue_count += 1
                elif chain_local_pg >= MAX_PAGES_PER_CHAIN and zero_walk < 32:
                    stop_reason = "ONLINE_ALREADY_COLLECTED_CAP_SAVE_CURSOR"
                    cursor_page_to_save = pnum + 1
                    interval_override = 120.0
                else:
                    stop_reason = "ONLINE_ALREADY_COLLECTED_32P_ZERO_NEW_BACKOFF"
                    set_meta(conn, f"p94_zero_new_walk_{sk}", "0")
                    cursor_page_to_save = None
                    interval_override = INTERVAL_EXHAUSTED_NEW_S
            elif nc == 0 and int(nd.get("detail_enqueued") or 0) == 0:
                # Inline-empty list pages with detail tasks already DONE in queue yield new_clean=0/detail_enqueued=0
                # and updated_existing=0 (skipped_tiny on inline body). Do not stop after 3 pages before unfetched
                # frontier; walk up to MAX_PAGES_PER_CHAIN then save next-page cursor and resume in 10 min.
                # Pages with real hist_dup/page_hist_dup hits still stop immediately as boundary/slow-walk.
                chain_local_pg = pnum - int(start_pg or 1) + 1
                has_hist_hit = (int(nd.get("hist_dup") or 0) > 0 or int(nd.get("page_hist_dup") or 0) > 0)
                if not has_hist_hit and chain_local_pg < MAX_PAGES_PER_CHAIN and not (tp_hint and pnum >= int(tp_hint)):
                    stop_reason = None
                    uncertain_continue_count += 1
                elif not has_hist_hit and chain_local_pg >= MAX_PAGES_PER_CHAIN:
                    stop_reason = "ONLINE_DETAIL_DONE_WALK_CAP_SAVE_CURSOR"
                    if not (tp_hint and pnum + 1 > int(tp_hint)):
                        cursor_page_to_save = pnum + 1
                    interval_override = 600.0
                else:
                    stop_reason = "UNCERTAIN_ZERO_CLEAN_PAGES_SAVE_CURSOR"
                    if not (tp_hint and pnum + 1 > int(tp_hint)):
                        cursor_page_to_save = pnum + 1
                        interval_override = 1800.0
            elif (pnum - int(start_pg or 1) + 1) >= MAX_PAGES_PER_CHAIN:
                stop_reason = f"CAPPED_AT_MAX_PAGES_{MAX_PAGES_PER_CHAIN}"
                if not (tp_hint and pnum + 1 > int(tp_hint)):
                    cursor_page_to_save = pnum + 1
                    interval_override = 120.0  # resume from saved cursor after 2 minutes (multi-worker speed, never skip pages)

            if stop_reason is not None:
                if stop_reason.startswith("BOUNDARY"):
                    boundary_stop += 1
                elif stop_reason.startswith("CAPPED") or stop_reason.startswith("UNCERTAIN"):
                    boundary_stop += 1

                if cursor_page_to_save is not None:
                    _save_frontier_resume_cursor(conn, sk, cursor_page_to_save, stop_reason, now)
                    cursor_saved_count += 1
                else:
                    # Clean boundary / total pages reached / non-network terminal stop -> clear cursor
                    conn.execute("DELETE FROM p95_frontier_resume_cursor WHERE source_key=?", (sk,))

                ns_row = conn.execute("SELECT COALESCE(net_error_streak,0) FROM p94_source_cycle_state WHERE source_key=?", (sk,)).fetchone()
                nes_cur = int(ns_row[0]) if ns_row and ns_row[0] is not None else 0
                st_after = conn.execute("SELECT status FROM msg_source_cfg WHERE source_key=?", (sk,)).fetchone()
                st_after_s = st_after[0] if st_after else src_st
                if st_after_s == "PAGINATING" and cursor_page_to_save is None:
                    nes_cur = 0
                pcnt = conn.execute(
                    "SELECT COUNT(*) FROM msg_records r JOIN msg_source_cfg c ON r.msg_source_key=c.source_key WHERE c.source_key=? AND r.in_clean_candidates=1",
                    (sk,),
                ).fetchone()[0]
                prov_clean = conn.execute(
                    "SELECT COUNT(*) FROM msg_records r JOIN msg_source_cfg c ON r.msg_source_key=c.source_key "
                    "WHERE c.province=(SELECT province FROM msg_source_cfg WHERE source_key=?) AND r.in_clean_candidates=1",
                    (sk,),
                ).fetchone()[0]
                interval_s = interval_override if interval_override is not None else _source_interval_for_new(st_after_s, int(prov_clean or 0), nes_cur)
                h2_refresh_set = _h2_refresh_source_set(conn, now)
                chain_nc_row = conn.execute("SELECT COALESCE(total_new_clean,0) FROM p94_frontier_chains WHERE chain_id=?", (chain_id,)).fetchone()
                chain_nc_tot = int(chain_nc_row[0] or 0) if chain_nc_row else 0
                if sk in h2_refresh_set and not (interval_override == 120.0 and chain_nc_tot > 0):
                    interval_s = 1200.0
                elif interval_override == 120.0 and chain_nc_tot == 0:
                    interval_s = 1200.0
                conn.execute(
                    "INSERT INTO p94_source_cycle_state(source_key, next_new_due_epoch, last_new_cycle_finished_epoch, net_error_streak, cycles_completed) "
                    "VALUES (?, ?, ?, ?, ?) ON CONFLICT(source_key) DO UPDATE SET next_new_due_epoch=excluded.next_new_due_epoch, "
                    "last_new_cycle_finished_epoch=excluded.last_new_cycle_finished_epoch, net_error_streak=excluded.net_error_streak, "
                    "cycles_completed=excluded.cycles_completed",
                    (sk, now + interval_s, now, nes_cur, (int((conn.execute("SELECT COALESCE(cycles_completed,0) FROM p94_source_cycle_state WHERE source_key=?", (sk,)).fetchone() or [0])[0] or 0) + 1)),
                )
                # Clean any remaining queued frontier job rows of this chain
                for u_clean in [x[0] for x in conn.execute(
                    "SELECT j.queue_url FROM p94_frontier_jobs j JOIN queue q ON q.url=j.queue_url WHERE j.chain_id=? AND q.status='PENDING'",
                    (chain_id,),
                ).fetchall()]:
                    conn.execute("UPDATE queue SET status='SKIPPED_CHAIN_FINISHED', priority=700.0 WHERE url=? AND status='PENDING'", (u_clean,))
                    conn.execute("DELETE FROM p94_frontier_jobs WHERE queue_url=?", (u_clean,))
                conn.execute(
                    "UPDATE p94_frontier_chains SET status='DONE', stopped_reason=?, finished_epoch=? WHERE chain_id=?",
                    (stop_reason, now, chain_id),
                )
                unc_streak = unc_streak_new
                next_p = pnum + 1
                _flush_chain()
                conn.execute(
                    "INSERT OR REPLACE INTO p94_frontier_history(chain_id, source_key, finished_epoch, pages_completed, pages_enqueued, total_new_clean, stopped_reason) "
                    "VALUES (?, ?, ?, ?, (SELECT pages_enqueued FROM p94_frontier_chains WHERE chain_id=?), ?, ?)",
                    (chain_id, sk, now, pages_comp, chain_id, tot_new, stop_reason),
                )
                bump_counter(conn, "frontier_chains_completed_total", 1)
                bump_counter(conn, "frontier_chain_new_clean_sum_total", tot_new)
                chain_finished = True
                break
            else:
                if not sst:
                    continue
                cfg = json.loads(sst[2])
                cid_next = sst[3]
                pages_enq += 1
                u_next = _insert_msg_list_task(conn, build_spec_fn, cfg, sk, cid_next, pnum + 1, chain_id, BAND_NEW_PRIORITY, now)
                conn.execute(
                    "INSERT OR REPLACE INTO p94_frontier_jobs(queue_url, chain_id, source_key, page_num, enqueued_epoch) VALUES (?, ?, ?, ?, ?)",
                    (u_next, chain_id, sk, pnum + 1, now),
                )
                next_p = pnum + 1
                unc_streak = unc_streak_new
                enq_next += 1
                bump_counter(conn, "frontier_pages_enqueued_total", 1)

        if not chain_finished:
            next_p = expected_p
            _flush_chain()

    conn.commit()
    return {
        "completed_pages_processed": processed, "next_pages_enqueued": enq_next,
        "boundary_stops": boundary_stop, "error_stops": err_stop,
        "cursor_saved_count": cursor_saved_count, "uncertain_continue_count": uncertain_continue_count,
    }


def plan_new_frontier_chains(conn, build_spec_fn, now: float | None = None) -> dict:
    now = float(now if now is not None else time.time())
    ensure_schema(conn)
    # Ensure every source has a staggered initial next_new_due_epoch so initial wave spreads over first ~90 min
    # and never bursts 55 sources at once.
    srcs = conn.execute("SELECT source_key, status, config_json, city_id FROM msg_source_cfg").fetchall()
    prov_clean = dict(conn.execute(
        "SELECT COALESCE(c.province,''), COUNT(*) FROM msg_records r JOIN msg_source_cfg c ON r.msg_source_key=c.source_key "
        "WHERE r.in_clean_candidates=1 GROUP BY COALESCE(c.province,'')"
    ).fetchall())
    existing_state = {r[0]: (r[1], r[2] or 0) for r in conn.execute("SELECT source_key, next_new_due_epoch, net_error_streak FROM p94_source_cycle_state").fetchall()}

    for sk, st, cj, cid in srcs:
        if sk not in existing_state:
            if st in ("BLOCKED_REFUSED", "STOPPED_PARSER_MISMATCH", "STOPPED_HTTP_301"):
                due0 = now + INTERVAL_EMPTY_NO_DATA_S  # very far/low priority; blocked types filtered below
            else:
                h = int(sha256_hex(sk)[:8], 16) % 5400
                due0 = now + 60.0 + h  # spread initial due over 1..90 minutes
            conn.execute(
                "INSERT OR IGNORE INTO p94_source_cycle_state(source_key, next_new_due_epoch, net_error_streak, cycles_completed) VALUES (?, ?, 0, 0)",
                (sk, due0),
            )
    conn.commit()

    recent_h2_srcs = _h2_refresh_source_set(conn, now)
    running_chains = conn.execute("SELECT COUNT(*) FROM p94_frontier_chains WHERE status='RUNNING'").fetchone()[0]
    if running_chains >= MAX_ACTIVE_FRONTEND_CHAINS:
        return {"started_chains": 0, "reason": "MAX_ACTIVE_CHAINS", "running_chains": running_chains}

    due_rows = conn.execute(
        "SELECT s.source_key, s.status, s.config_json, s.city_id, st.next_new_due_epoch, COALESCE(st.net_error_streak,0) "
        "FROM msg_source_cfg s JOIN p94_source_cycle_state st ON s.source_key=st.source_key "
        "WHERE st.next_new_due_epoch IS NOT NULL AND st.next_new_due_epoch <= ? "
        "AND s.status IN ('PAGINATING', 'EXHAUSTED_PAGES_DONE', 'STOPPED_EMPTY_NO_DATA', 'STOPPED_NETWORK_ERROR') "
        "AND NOT EXISTS (SELECT 1 FROM p94_frontier_chains c WHERE c.source_key=s.source_key AND c.status='RUNNING') "
        "ORDER BY st.next_new_due_epoch ASC LIMIT ?",
        (now, max(500, (MAX_ACTIVE_FRONTEND_CHAINS - running_chains) * 4)),
    ).fetchall()

    started = 0
    for sk, st, cj, cid, due_ep, nes in due_rows:
        active_c = conn.execute(
            "SELECT COUNT(*) FROM p94_frontier_chains WHERE source_key=? AND status='RUNNING'", (sk,)
        ).fetchone()[0]
        if active_c > 0:
            continue
        cfg = json.loads(cj)
        chain_id = f"p94inc_{sha256_hex(sk + str(now))[:16]}"
        set_meta(conn, f"p94_zero_new_walk_{sk}", "0")
        cur_row = conn.execute("SELECT resume_page FROM p95_frontier_resume_cursor WHERE source_key=?", (sk,)).fetchone()
        start_page = int(cur_row[0]) if cur_row and cur_row[0] else 1
        prov_clean_n = int(prov_clean.get(_src_prov(conn, sk), 0) or 0)
        next_due_reserved = now + _chain_next_due_delay(sk, st, prov_clean_n, int(nes or 0), bool(cur_row), recent_h2_srcs)
        conn.execute(
            "UPDATE p94_source_cycle_state SET next_new_due_epoch=? WHERE source_key=?",
            (next_due_reserved, sk),
        )
        u1 = _insert_msg_list_task(conn, build_spec_fn, cfg, sk, cid, start_page, chain_id, BAND_NEW_PRIORITY, now)
        conn.execute(
            "INSERT INTO p94_frontier_chains(chain_id, source_key, started_epoch, next_page_to_enqueue, pages_enqueued, pages_completed, total_new_clean, status, start_page, last_page_done, uncertain_streak) "
            "VALUES (?, ?, ?, ?, 1, 0, 0, 'RUNNING', ?, ?, 0)",
            (chain_id, sk, now, start_page + 1, start_page, start_page - 1),
        )
        conn.execute(
            "INSERT OR REPLACE INTO p94_frontier_jobs(queue_url, chain_id, source_key, page_num, enqueued_epoch) VALUES (?, ?, ?, ?, ?)",
            (u1, chain_id, sk, start_page, now),
        )
        started += 1
        bump_counter(conn, "frontier_chains_started_total", 1)

    conn.commit()
    return {"started_chains": started, "running_chains_before": running_chains}


def _src_prov(conn, sk: str) -> str:
    r = conn.execute("SELECT COALESCE(province,'') FROM msg_source_cfg WHERE source_key=?", (sk,)).fetchone()
    return r[0] if r else ""


def seed_oneoff_repairs_once(conn, build_spec_fn, now: float | None = None) -> dict:
    """Bounded one-off source recovery probes (each runs at most once ever, tracked by p94_meta_kv)."""
    now = float(now if now is not None else time.time())
    ensure_schema(conn)
    out = {"linzhi_https_seeded": 0, "net_error_expedite": 0}

    # Expedite Jingdezhen (STOPPED_NETWORK_ERROR) first retry within ~3 minutes of Phase 9.4 deployment (once)
    if not get_meta(conn, "p94_jdz_expedited_once"):
        sk_jdz = "igi_2378cd4b77"
        conn.execute("UPDATE p94_source_cycle_state SET next_new_due_epoch=? WHERE source_key=?", (now + 120.0, sk_jdz))
        set_meta(conn, "p94_jdz_expedited_once", utc_iso(now))
        out["net_error_expedite"] = 1

    # Linzhi frontmail HTTP 301 on POST: try https upgrade once via normal collector (robots + verify=True enforced)
    if not get_meta(conn, "p94_linzhi_https_tried"):
        sk_lz = "frontmail_ac744039b9"
        row = conn.execute("SELECT config_json FROM msg_source_cfg WHERE source_key=?", (sk_lz,)).fetchone()
        if row:
            cfg = dict(json.loads(row[0]))
            old_url = cfg.get("list_url") or ""
            if old_url.startswith("http://www.linzhi.gov.cn/"):
                cfg["list_url"] = "https://" + old_url[len("http://"):]
                cfg["referer"] = "https://www.linzhi.gov.cn/"
                # Save https list_url into cfg so run_task builds https detail URLs for this source's items
                conn.execute("UPDATE msg_source_cfg SET config_json=? WHERE source_key=? AND status!='BLOCKED_REFUSED'", (json.dumps(cfg, ensure_ascii=False), sk_lz))
                u_q = _insert_msg_list_task(conn, build_spec_fn, cfg, sk_lz, cfg.get("city_id"), 1, f"p94_lz_https_{int(now)}", BAND_NEW_PRIORITY, now)
                conn.execute(
                    "INSERT OR REPLACE INTO p94_oneoff_probes(queue_url, source_key, kind_probe, enqueued_epoch, handled) VALUES (?, ?, 'LZ_HTTPS_UPGRADE', ?, 0)",
                    (u_q, sk_lz, now),
                )
                set_meta(conn, "p94_linzhi_https_tried", utc_iso(now))
                out["linzhi_https_seeded"] = 1
    conn.commit()

    # Handle one-off probe outcomes (record clean outcome flag)
    for u_q, sk, kp in conn.execute("SELECT queue_url, source_key, kind_probe FROM p94_oneoff_probes WHERE handled=0").fetchall():
        qr = conn.execute("SELECT status FROM queue WHERE url=?", (u_q,)).fetchone()
        if not qr or qr[0] in ("PENDING", "RUNNING"):
            continue
        conn.execute("UPDATE p94_oneoff_probes SET handled=1 WHERE queue_url=?", (u_q,))
        bump_counter(conn, "oneoff_https_probe_success_total" if qr[0] == "DONE_MSG_LIST" else "oneoff_https_probe_fail_total", 1)
    conn.commit()

    # P9.5 one-time recovery: restore valid continuation cursors for P9.4 chains capped at page 8 without cursor
    if not get_meta(conn, "p95_dropped_cursors_recovered_once"):
        capped = conn.execute(
            "SELECT source_key, MAX(pages_completed) FROM p94_frontier_chains "
            "WHERE stopped_reason LIKE 'CAPPED_AT_MAX_PAGES%' AND pages_completed >= ? GROUP BY source_key",
            (MAX_PAGES_PER_CHAIN,),
        ).fetchall()
        rec_n = 0
        for sk_c, max_pg_done in capped:
            rp = int(max_pg_done) + 1
            conn.execute(
                "INSERT OR IGNORE INTO p95_frontier_resume_cursor(source_key, resume_page, saved_epoch, reason, streak_count) VALUES (?, ?, ?, ?, 0)",
                (sk_c, rp, now, "P95_RECOVER_DROPPED_P94_PAGE_CAP_CURSOR"),
            )
            conn.execute("UPDATE msg_source_cfg SET status='PAGINATING' WHERE source_key=? AND status='EXHAUSTED_PAGES_DONE'", (sk_c,))
            conn.execute(
                "INSERT INTO p94_source_cycle_state(source_key, next_new_due_epoch) VALUES (?, ?) "
                "ON CONFLICT(source_key) DO UPDATE SET next_new_due_epoch=MIN(COALESCE(next_new_due_epoch, excluded.next_new_due_epoch), excluded.next_new_due_epoch)",
                (sk_c, now + 600.0 + rec_n * 60.0),
            )
            rec_n += 1
        out["p95_dropped_cursors_recovered"] = rec_n
        set_meta(conn, "p95_dropped_cursors_recovered_once", utc_iso(now))

    # P9.5 one-time scheduled re-verification of network-error sources (Cangzhou, Jingdezhen) through normal rate-gated frontier
    if not get_meta(conn, "p95_neterr_retry_once"):
        for idx, sk_n in enumerate(("frontmail_876c10f9c0", "igi_2378cd4b77")):
            r_n = conn.execute("SELECT status FROM msg_source_cfg WHERE source_key=?", (sk_n,)).fetchone()
            if r_n and r_n[0] == "STOPPED_NETWORK_ERROR":
                conn.execute(
                    "INSERT INTO p94_source_cycle_state(source_key, next_new_due_epoch) VALUES (?, ?) "
                    "ON CONFLICT(source_key) DO UPDATE SET next_new_due_epoch=excluded.next_new_due_epoch",
                    (sk_n, now + 240.0 + idx * 120.0),
                )
                out.setdefault("p95_neterr_retry_scheduled", []).append(sk_n)
        set_meta(conn, "p95_neterr_retry_once", utc_iso(now))

    # P9.5 one-time Xinyang config repair activation (config_json already updated offline/ops before flag triggers)
    if not get_meta(conn, "p95_xinyang_repair_activated_once"):
        sk_xy = "html_static_list_db2d0299e2"
        r_xy = conn.execute("SELECT status, config_json FROM msg_source_cfg WHERE source_key=?", (sk_xy,)).fetchone()
        if r_xy:
            c_xy = json.loads(r_xy[1])
            if c_xy.get("use_html_mapped"):
                conn.execute("UPDATE msg_source_cfg SET status='PAGINATING', blocked_reason=NULL, updated_at=? WHERE source_key=?", (utc_iso(now), sk_xy))
                conn.execute(
                    "INSERT INTO p94_source_cycle_state(source_key, next_new_due_epoch) VALUES (?, ?) "
                    "ON CONFLICT(source_key) DO UPDATE SET next_new_due_epoch=excluded.next_new_due_epoch",
                    (sk_xy, now + 150.0),
                )
                out["p95_xinyang_repair_activated"] = 1
        set_meta(conn, "p95_xinyang_repair_activated_once", utc_iso(now))
    conn.commit()
    return out


_STATS_CFG_CACHE: dict = {}
MAX_BAND143_CAP = 36



def canonicalize_stats_url(u: str) -> str:
    try:
        raw = urllib.parse.urldefrag(str(u or '').strip())[0]
        p = urllib.parse.urlsplit(raw)
        if not p.hostname:
            return raw
        scheme = (p.scheme or 'http').lower()
        host = p.hostname.lower()
        try:
            port = p.port
        except ValueError:
            return raw
        netloc = host if (port is None or (scheme == 'https' and port == 443) or (scheme == 'http' and port == 80)) else f'{host}:{port}'
        qs_pairs = [(k, v) for k, v in urllib.parse.parse_qsl(p.query, keep_blank_values=True) if k != '__p92q']
        query = urllib.parse.urlencode(qs_pairs)
        return urllib.parse.urlunsplit((scheme, netloc, p.path or '/', query, ''))
    except Exception:
        return str(u or '')


def _canon_dedup_keys(u: str) -> set:
    c = canonicalize_stats_url(u)
    keys = {c}
    if c.startswith('http://'):
        keys.add('https://' + c[len('http://'):])
    elif c.startswith('https://'):
        keys.add('http://' + c[len('https://'):])
    return keys


def load_stats_target_cfg(module_dir=None) -> dict:
    p = (Path(module_dir) if module_dir else Path(__file__).resolve().parent) / 'p94_stats_target_cities.json'
    if not p.is_file():
        return {'target_city_ids': set(), 'priority_seed_urls': set()}
    mtime = p.stat().st_mtime_ns
    cache_k = str(p)
    ent = _STATS_CFG_CACHE.get(cache_k)
    if ent and ent[0] == mtime:
        return ent[1]
    data = json.loads(p.read_text(encoding='utf-8'))
    tids = set(str(x).zfill(6) for x in data.get('target_city_ids', []))
    purls = set()
    for u in data.get('priority_seed_urls', []):
        purls.add(str(u))
        purls.add(canonicalize_stats_url(str(u)))
    pfront = set()
    for u in data.get('priority_front_urls', []):
        pfront.add(str(u))
        pfront.add(canonicalize_stats_url(str(u)))
    cfg = {'target_city_ids': tids, 'priority_seed_urls': purls, 'priority_front_urls': pfront}
    _STATS_CFG_CACHE[cache_k] = (mtime, cfg)
    return cfg


def stats_candidate_rank(url: str, kind: str, depth: int, city_ids, target_city_set: set, priority_seed_set: set):
    """Pure ranking for Band 143 stats_material slot selection. Never trusts queue.priority (mutated to HOLD=700)."""
    url_l = str(url or '').lower()
    kind = str(kind or '')
    cset = set(str(c).zfill(6) for c in (city_ids or []) if str(c or '').strip())
    is_target = bool(cset & target_city_set)
    is_seed = (url in priority_seed_set) or (canonicalize_stats_url(url) in priority_seed_set)
    old_path_year = bool(re.search(r'/(?:20(?:0\d|1\d|2[0-2]))/', url_l) or re.search(r'/t(?:20(?:0\d|1\d|2[0-2]))', url_l))
    if '2026' in url_l or '2025' in url_l:
        yp = 1
    elif '2024' in url_l:
        yp = 2
    elif '2023' in url_l:
        yp = 3
    elif old_path_year:
        yp = 8
    else:
        yp = 4
    dp = int(depth or 0)

    if kind == 'data_nav_index':
        return ((0, 0, 0 if is_target else 1, dp, url), 'T0_data_nav_index')
    if kind == 'bulletin_index' and is_target:
        return ((0, 1, 0 if is_seed else 1, 0, url), 'T0_target_bulletin_index')
    if kind in ('bulletin_article', 'doc_attachment', 'bulletin_pdf_attachment') and is_target and ((is_seed and yp < 8) or yp <= 3):
        return ((0, 2, 0 if is_seed else 1, yp, url), 'T0_target_recent_bulletin')
    if kind == 'bulletin_index':
        return ((1, 0, 0, 0, url), 'T1_other_bulletin_index')
    if kind == 'bulletin_article' and is_target:
        return ((1, 1, 0, yp, url), 'T1_target_other_year_bulletin')
    if kind == 'yearbook_link' and is_target:
        return ((1, 2, 0 if is_seed else 1, yp, url), 'T1_target_yearbook_link')
    if is_target:
        return ((2, 0, 0, yp, url), 'T2_target_other_stats')
    return ((3, 0, 0, yp, url), 'T3_other_stats_tail')


def select_stats_band143(conn, limit: int = SHARED_TARGET_PEND, now: float | None = None, target_cfg: dict | None = None, max_per_host: int = 3) -> list:
    now_f = float(now if now is not None else time.time())
    if target_cfg is None:
        target_cfg = load_stats_target_cfg()
    tset = set(target_cfg.get('target_city_ids') or set())
    pset = set(target_cfg.get('priority_seed_urls') or set())
    pfront_list = []
    seen_front = set()
    for u in (target_cfg.get('priority_front_urls') or []):
        uu = str(u)
        if uu not in seen_front:
            seen_front.add(uu)
            pfront_list.append(uu)

    done_keys = set()
    for u, fu in conn.execute("SELECT url, final_url FROM queue WHERE status LIKE 'DONE%'").fetchall():
        done_keys |= _canon_dedup_keys(u)
        if fu:
            done_keys |= _canon_dedup_keys(fu)

    blocked_hosts = set()
    try:
        for (h,) in conn.execute("SELECT host FROM host_block WHERE blocked_until_epoch > ?", (now_f,)).fetchall():
            blocked_hosts.add(str(h).lower())
    except Exception:
        pass

    rows = conn.execute(
        "SELECT url, kind, depth, priority, added_at FROM queue "
        "WHERE status='PENDING' AND (msg_source_key IS NULL OR msg_source_key='') AND kind NOT LIKE 'msg_%'"
    ).fetchall()
    qc_map = defaultdict(set)
    try:
        for u, cid in conn.execute("SELECT url, city_id FROM queue_city").fetchall():
            if cid:
                qc_map[u].add(str(cid))
    except Exception:
        pass

    ranked = []
    row_by_url = {}
    front_eligible = {}
    for u, kind, depth, prio, added_at in rows:
        ckeys = _canon_dedup_keys(u)
        if ckeys & done_keys:
            continue
        host = (urllib.parse.urlparse(u).hostname or '').lower()
        if host and host in blocked_hosts:
            continue
        rk, tier_name = stats_candidate_rank(u, kind, depth, qc_map.get(u, set()), tset, pset)
        ranked.append((rk, tier_name, u, host))
        row_by_url[u] = (kind, host)
        if u not in front_eligible:
            front_eligible[u] = True

    ranked.sort(key=lambda x: x[0])
    front_picked = []
    front_cap = max(0, min(int(limit), 8, int(limit) // 2 if int(limit) >= 4 else int(limit)))
    for fu in pfront_list:
        if len(front_picked) >= front_cap:
            break
        # Match either exact url or canonical form among eligible rows
        matched_u = None
        if fu in row_by_url:
            matched_u = fu
        else:
            cfu = canonicalize_stats_url(fu)
            for cand_u in row_by_url:
                if canonicalize_stats_url(cand_u) == cfu:
                    matched_u = cand_u
                    break
        if matched_u and matched_u not in front_picked:
            front_picked.append(matched_u)

    picked = list(front_picked)
    picked_set = set(picked)
    host_cnt = Counter((urllib.parse.urlparse(u).hostname or '').lower() for u in picked)
    tier_counts = Counter()
    if picked:
        tier_counts['T00_priority_front_whitelist'] = len(picked)

    def _take(u, host, tier_name):
        picked.append(u)
        picked_set.add(u)
        host_cnt[host] += 1
        tier_counts[tier_name] += 1

    cap = int(max_per_host) if max_per_host and int(max_per_host) > 0 else 0
    groups = defaultdict(list)
    for item in ranked:
        if item[2] not in picked_set:
            groups[int(item[0][0])].append(item)

    for tier_no in sorted(groups.keys()):
        if len(picked) >= limit:
            break
        g_items = groups[tier_no]
        if cap:
            deferred = []
            for rk, tier_name, u, host in g_items:
                if len(picked) >= limit:
                    break
                if u in picked_set:
                    continue
                if host_cnt[host] >= cap:
                    deferred.append((rk, tier_name, u, host))
                    continue
                _take(u, host, tier_name)
            if len(picked) < limit:
                for rk, tier_name, u, host in deferred:
                    if len(picked) >= limit:
                        break
                    if u in picked_set:
                        continue
                    _take(u, host, tier_name)
        else:
            for rk, tier_name, u, host in g_items:
                if len(picked) >= limit:
                    break
                if u in picked_set:
                    continue
                _take(u, host, tier_name)

    try:
        summary = {
            'at_epoch': now_f, 'at_utc': utc_iso(now_f), 'limit': int(limit), 'picked_count': len(picked),
            'tier_counts': dict(tier_counts), 'distinct_hosts': len(set(h for h in (urllib.parse.urlparse(u).hostname or '' for u in picked))),
            'candidates_eligible': len(ranked),
        }
        conn.execute("INSERT OR REPLACE INTO p94_meta_kv(k, v) VALUES ('stats_band143_last_pick', ?)", (json.dumps(summary, ensure_ascii=False),))
        conn.commit()
    except Exception:
        pass
    return picked


def maintain_band_balance(conn, now: float | None = None) -> dict:
    """Keep top-3 PENDING priority bands category-separated and fair across 4 logical categories.

    Band 145 (priority 725): reply_enrich (msg_reply_refresh + promoted initial msg_detail).
    Band 144 (priority 720): new_msg (frontier chain msg_list pages).
    Band 143 (priority 715): 120s alternating slot between history_backfill (even slot) and stats_material (odd slot).
    All other PENDING rows held at priority 700 (band 140), outside top-3 unless a curated band has no real due work.
    """
    try:
        _backfill_missing_record_city_id(conn, float(now if now is not None else time.time()))
    except Exception:
        pass
    now = float(now if now is not None else time.time())
    ensure_schema(conn)
    slot_owner = "history_backfill" if int(now // 120.0) % 4 == 0 else "stats_material"

    # Prune band_members whose queue row is no longer PENDING
    conn.execute("DELETE FROM p94_band_members WHERE queue_url NOT IN (SELECT url FROM queue WHERE status='PENDING')")

    # 1) Compute desired URL sets for each of the 3 bands
    # Bound reply refresh share so Band 145 always keeps most slots for 2026 initial detail enrichment
    reply_urls = [r[0] for r in conn.execute(
        "SELECT url FROM queue WHERE status='PENDING' AND kind='msg_reply_refresh' ORDER BY added_at ASC LIMIT ?",
        (min(REPLY_TARGET_PEND, 40),),
    ).fetchall()]
    # Band 145 priority guarantee for naturally-due reply refresh jobs (originally intended by reply_urls first):
    # Collector picks within a band by host_done ascending, so mixing due reply-refresh with a 390-detail buffer
    # would starve refresh jobs behind lower-host_done details. When msg_reply_refresh PENDING exists, give band 145
    # (priority 725..729) purely to those naturally-due refresh jobs; once they drain (cooldowns bound new arrivals),
    # the 725 pool immediately refills with the detail completion pool below (all remain PENDING at HOLD=700 meanwhile).
    pool_target_145 = max(REPLY_TARGET_PEND, BAND145_POOL_PEND_TARGET)
    need_reply_slots = max(0, pool_target_145 - len(reply_urls))
    detail_urls = []
    prio_detail_tag_urls: list[str] = []
    src_det_yield: dict[str, tuple[int, int]] = {}
    src_histdup_dead: set[str] = set()
    try:
        _d_yield_acc: dict[str, list[int]] = {}
        for sk_dy, note_dy in conn.execute(
            "SELECT msg_source_key, note FROM queue WHERE kind='msg_detail' AND status='DONE_MSG_DETAIL' "
            "AND fetched_at >= ? AND note IS NOT NULL ORDER BY fetched_at DESC LIMIT 4000",
            (utc_iso(now - 86400.0),),
        ).fetchall():
            if not sk_dy:
                continue
            nc_dy = 0
            hd_dy = 0
            try:
                jd = json.loads(note_dy or "{}")
                if isinstance(jd, dict):
                    nc_dy = int(jd.get("new_clean") or 0)
                    hd_dy = int(jd.get("hist_dup") or 0)
            except Exception:
                mn_dy = re.search(r"new_clean[+=](\d+)", str(note_dy or ""))
                nc_dy = int(mn_dy.group(1)) if mn_dy else 0
            ent = _d_yield_acc.setdefault(sk_dy, [0, 0, 0])
            ent[0] += 1
            ent[1] += nc_dy
            ent[2] += hd_dy
        src_det_yield = {k: (int(v[0]), int(v[1])) for k, v in _d_yield_acc.items()}
        # True historical-duplicate dominated sources (not mere updated_existing re-fetch pollution): exclude even explicit-2026.
        src_histdup_dead = {k for k, v in _d_yield_acc.items() if v[0] >= 10 and v[2] * 2 >= v[0] and v[1] * 10 < v[0]}
    except Exception:
        src_det_yield = {}

    def _det_yield_tier(sk_d: str) -> int:
        # 0 = proven >=50% detail new_clean over >=5 tasks (last 24h); 2 = proven 0 or <5% new_clean over enough tasks; 1 = middle/untested
        st_d = src_det_yield.get(sk_d or "")
        if not st_d:
            return 1
        t_d, nc_d = st_d
        if t_d >= 10 and (nc_d == 0 or (t_d >= 30 and nc_d * 20 < t_d)):
            return 2
        if t_d >= 5 and nc_d * 2 >= t_d:
            return 0
        return 1

    if need_reply_slots > 0:
        prov_clean = dict(conn.execute(
            "SELECT COALESCE(c.source_key,''), COUNT(*) FROM msg_records r JOIN msg_source_cfg c ON r.msg_source_key=c.source_key "
            "WHERE r.in_clean_candidates=1 GROUP BY c.source_key"
        ).fetchall())
        dead_detail_src_statuses = ('STOPPED_PARSER_MISMATCH', 'STOPPED_HTTP_404', 'STOPPED_HTTP_500', 'STOPPED_HTTP_502', 'BLOCKED_REFUSED', 'CANDIDATE_REJECTED')
        dead_ph = ",".join("?" * len(dead_detail_src_statuses))
        try:
            drows = conn.execute(
                f"SELECT q.url, q.msg_source_key, q.added_at, q.req_url, q.msg_extra FROM queue q "
                f"LEFT JOIN msg_source_cfg c ON c.source_key=q.msg_source_key "
                f"WHERE q.status='PENDING' AND q.kind='msg_detail' AND COALESCE(c.status,'') NOT IN ({dead_ph}) "
                f"AND COALESCE(c.status,'') NOT LIKE 'STOPPED%' {_detail_2026_sql_clause('q.msg_extra')} "
                f"ORDER BY q.added_at ASC LIMIT 12000",
                dead_detail_src_statuses,
            ).fetchall()
            drows = [r for r in drows if _keep_detail_row_2026(r)]
        except Exception:
            drows = [(r[0], r[1], r[2], '', None) for r in conn.execute("SELECT url, msg_source_key, added_at FROM queue WHERE status='PENDING' AND kind='msg_detail' ORDER BY added_at ASC LIMIT 6000").fetchall()]
        rec_info = {}
        try:
            for du, hr, has_rd, inc in conn.execute(
                "SELECT detail_url, has_reply, CASE WHEN json_extract(masked_json,'$.reply_date') IS NOT NULL AND json_extract(masked_json,'$.reply_date')!='' THEN 1 ELSE 0 END, "
                "CASE WHEN in_clean_candidates=1 AND in_historical=0 THEN 1 ELSE 0 END FROM msg_records"
            ).fetchall():
                if du:
                    rec_info[du] = (int(hr or 0), int(has_rd or 0), int(inc or 0))
        except Exception:
            rec_info = {}
        cand_sk_set = set()
        try:
            cand_sk_set = {r[0] for r in conn.execute("SELECT source_key FROM p95_source_candidates WHERE status IN ('CANDIDATE_QUEUED','CANDIDATE_DETAIL_PROBE')").fetchall()}
        except Exception:
            cand_sk_set = set()

        def _detail_key_of_q(row_q):
            dk_q = row_q[3] or row_q[0] or ''
            if row_q[4]:
                try:
                    dk_q = json.loads(row_q[4]).get('detail_key_url') or dk_q
                except Exception:
                    pass
            return dk_q

        def _is_fresh_q(row_q):
            # Match only item-level identities (detail_key_url, task queue url, fallback.detail_url).
            # NEVER match bare req_url: for POST detail APIs req_url is a shared static endpoint URL.
            cand_keys = [k for k in (_detail_key_of_q(row_q), row_q[0]) if k]
            if row_q[4]:
                try:
                    fdu = str((json.loads(row_q[4]).get('fallback') or {}).get('detail_url') or '').strip()
                    if fdu:
                        cand_keys.append(fdu)
                except Exception:
                    pass
            return not any(k in rec_info for k in cand_keys)

        fresh_drows = [r for r in drows if _is_fresh_q(r)]
        saved_drows = [r for r in drows if not _is_fresh_q(r)]

        def _tier_of(row):
            u, sk_m, ad, ru, me_s = row
            dk = _detail_key_of_q(row)
            hr, has_rd, inc = rec_info.get(dk) or rec_info.get(ru or '', (0, 0, 0))
            if inc == 0:
                return 0
            if hr == 0 and has_rd == 1:
                return 1
            if hr == 0:
                return 2
            if not has_rd:
                return 3
            return 4

        cand_rows = [r for r in fresh_drows if r[1] in cand_sk_set]
        if cand_sk_set:
            try:
                seen_c = {r[0] for r in cand_rows}
                extra_c = conn.execute(
                    f"SELECT q.url, q.msg_source_key, q.added_at, q.req_url, q.msg_extra FROM queue q "
                    f"LEFT JOIN msg_source_cfg c ON c.source_key=q.msg_source_key "
                    f"WHERE q.status='PENDING' AND q.kind='msg_detail' AND COALESCE(c.status,'') NOT IN ({dead_ph}) "
                    f"AND q.msg_source_key IN (SELECT source_key FROM p95_source_candidates WHERE status IN ('CANDIDATE_QUEUED','CANDIDATE_DETAIL_PROBE')) "
                    f"ORDER BY q.added_at ASC LIMIT 200",
                    dead_detail_src_statuses,
                ).fetchall()
                for r_ec in extra_c:
                    if r_ec[0] not in seen_c:
                        cand_rows.append(r_ec)
                        seen_c.add(r_ec[0])
            except Exception:
                pass
        cand_rows.sort(key=lambda r: (str(r[2] or ''), r[0]))
        cand_sel = cand_rows[:min(8, need_reply_slots)]
        cand_set_u = {r[0] for r in cand_sel}
        # P10: bounded quota (<=60 of pool_target) for explicitly flagged priority 2026 sources (e.g. non-inline HTML sources
        # whose list pages did not create msg_records rows so they never appear in t0/t1 tiers). Hot-read from SQLite every tick.
        prio_src_sel = []
        try:
            prio_sk_list = [r[0] for r in conn.execute(
                "SELECT source_key FROM msg_source_cfg WHERE status IN ('PAGINATING','EXHAUSTED_PAGES_DONE') AND COALESCE(json_extract(config_json,'$.priority_2026_source'),0)=1"
            ).fetchall()]
            prio_sk_list = [s for s in prio_sk_list if _det_yield_tier(s) != 2]
            if prio_sk_list and need_reply_slots > 0:
                per_src_cap = max(6, int(need_reply_slots * 0.25))
                per_src_lists = []
                for psk in sorted(prio_sk_list):
                    rr = conn.execute(
                        f"SELECT url, msg_source_key, added_at, req_url, msg_extra FROM queue WHERE status='PENDING' AND kind='msg_detail' AND msg_source_key=? "
                        f"{_detail_2026_sql_clause('queue.msg_extra')} ORDER BY added_at ASC LIMIT ?",
                        (psk, max(per_src_cap * 4, 200)),
                    ).fetchall()
                    rr = [r for r in rr if _keep_detail_row_2026(r) and _is_fresh_q(r)]
                    rr.sort(key=lambda r: (-_row_date_rank(r), str(r[2] or ''), r[0]))
                    rr = rr[:per_src_cap]
                    if rr:
                        per_src_lists.append(list(rr))
                # round-robin across priority sources up to 60 slots
                cap_total = min(60, max(0, need_reply_slots - len(cand_sel)))
                idx_r = 0
                seen_p = set(cand_set_u)
                while len(prio_src_sel) < cap_total and per_src_lists:
                    progressed = False
                    for lst_p in per_src_lists:
                        if idx_r < len(lst_p):
                            r_p = lst_p[idx_r]
                            if r_p[0] not in seen_p:
                                prio_src_sel.append(r_p)
                                seen_p.add(r_p[0])
                                progressed = True
                                if len(prio_src_sel) >= cap_total:
                                    break
                    if not progressed:
                        break
                    idx_r += 1
        except Exception:
            prio_src_sel = []
        prio_src_u = {r[0] for r in prio_src_sel}
        used_sel_u = cand_set_u | prio_src_u
        rest_fresh = [r for r in fresh_drows if r[0] not in used_sel_u and (r[1] or '') not in src_histdup_dead]
        # Unknown-date exploration excludes proven dead/zero-new tier-2 sources; explicit-2026 fallback.post_date rows
        # are NOT excluded by tier-2 labels caused only by updated_existing re-fetch pollution.
        fresh_2026_only = [r for r in rest_fresh if _row_date_rank(r) >= 1]
        fresh_unk_only = [r for r in rest_fresh if _row_date_rank(r) < 1 and _det_yield_tier(r[1] or '') != 2]
        try:
            import p10_source_health_and_ledger as _H2
            _use_swrr = True
        except Exception:
            _H2 = None
            _use_swrr = False
        _perf_src_cache = None

        def _build_t01_stream(rows_pool: list, allow_t2: bool = False) -> list:
            nonlocal _perf_src_cache
            by_sk_fresh: dict[str, list] = {}
            for r in rows_pool:
                by_sk_fresh.setdefault(r[1] or '', []).append(r)
            for sk_b in by_sk_fresh:
                by_sk_fresh[sk_b].sort(key=lambda r: (-_row_date_rank(r), str(r[2] or ''), r[0]))
            prof_by_sk: dict[str, tuple[int, int]] = {}
            if _use_swrr:
                try:
                    if _perf_src_cache is None:
                        _perf_src_cache = _H2.compute_source_window_perf(conn, now)
                    for sk_p in by_sk_fresh:
                        bt_p = _det_yield_tier(sk_p)
                        if allow_t2 and bt_p == 2:
                            bt_p = 1
                        prof_by_sk[sk_p] = _H2.source_weight_profile(sk_p, _perf_src_cache.get(sk_p), bt_p)
                        if allow_t2 and prof_by_sk[sk_p][0] == 2:
                            prof_by_sk[sk_p] = (1, 1)
                except Exception:
                    prof_by_sk = {}
            interleaved_by_tier: dict[int, list] = {0: [], 1: []}
            for yt in (0, 1):
                if allow_t2:
                    sks_yt = [s for s in sorted(by_sk_fresh.keys()) if (prof_by_sk.get(s, (1, 1))[0] == 0) == (yt == 0)]
                else:
                    sks_yt = sorted([s for s in by_sk_fresh if (prof_by_sk.get(s, (_det_yield_tier(s), 1))[0] if prof_by_sk else _det_yield_tier(s)) == yt])
                rows_yt = {s: by_sk_fresh[s] for s in sks_yt}
                if _use_swrr and rows_yt:
                    w_yt = {s: (prof_by_sk.get(s, (yt, 1))[1] or 1) for s in sks_yt}
                    interleaved_by_tier[yt] = _H2.weighted_interleave_bucket_rows(rows_yt, w_yt)
                else:
                    interleaved_by_tier[yt] = [r for s in sks_yt for r in rows_yt[s]]
            out_s: list = []
            ia, ib = 0, 0
            la, lb = interleaved_by_tier[0], interleaved_by_tier[1]
            while ia < len(la) or ib < len(lb):
                for _ in range(5):
                    if ia < len(la):
                        out_s.append(la[ia])
                        ia += 1
                if ib < len(lb):
                    out_s.append(lb[ib])
                    ib += 1
            return out_s

        mixed_2026 = _build_t01_stream(fresh_2026_only, allow_t2=True)
        mixed_unk = _build_t01_stream(fresh_unk_only, allow_t2=False)
        # 5:1 explicit-2026 to unknown-date exploration mix (exploration quota preserved; if one stream empty, other fills all)
        mixed_t01: list = []
        ia, ib = 0, 0
        while ia < len(mixed_2026) or ib < len(mixed_unk):
            for _ in range(5):
                if ia < len(mixed_2026):
                    mixed_t01.append(mixed_2026[ia])
                    ia += 1
            if ib < len(mixed_unk):
                mixed_t01.append(mixed_unk[ib])
                ib += 1

        rem = max(0, need_reply_slots - len(cand_sel) - len(prio_src_sel))
        sel_t0 = mixed_t01[:rem]
        sel_urls = list(dict.fromkeys([r[0] for r in cand_sel] + [r[0] for r in prio_src_sel] + [r[0] for r in sel_t0]))
        if len(sel_urls) < need_reply_slots:
            have = set(sel_urls)
            saved_sorted = sorted(saved_drows, key=lambda r: (_tier_of(r), str(r[2] or ''), r[0]))
            extra_pool = saved_sorted
            for r in extra_pool:
                if len(sel_urls) >= need_reply_slots:
                    break
                if r[0] not in have:
                    sel_urls.append(r[0])
                    have.add(r[0])
        detail_urls = sel_urls

        def _rr_by_sk(rows_seq: list) -> list:
            groups: dict[str, list] = {}
            for r in rows_seq:
                groups.setdefault(r[1] or '', []).append(r)
            out_rr: list = []
            sks_rr = sorted(groups.keys())
            idx_rr = 0
            rem_n = sum(len(v) for v in groups.values())
            while rem_n > 0 and sks_rr:
                s_cur = sks_rr[idx_rr % len(sks_rr)]
                if groups[s_cur]:
                    out_rr.append(groups[s_cur].pop(0))
                    rem_n -= 1
                idx_rr += 1
            return out_rr

        # Source-balanced tag pool: round-robin across sources for explicit-2026 fresh rows so top SWRR weights cannot
        # crowd 5 sources into 250/300 tags while smaller fresh backlogs (e.g. IGI 93/68/35/23) get 0 tags.
        sel_t0_2026 = [r for r in sel_t0 if _row_date_rank(r) >= 1]
        sel_t0_unk = [r for r in sel_t0 if _row_date_rank(r) < 1]
        prio_detail_tag_urls = list(dict.fromkeys(
            [r[0] for r in prio_src_sel] + [r[0] for r in _rr_by_sk(sel_t0_2026)] + [r[0] for r in _rr_by_sk(sel_t0_unk)] + [r[0] for r in cand_sel]
        ))[:1200]

    band145_urls = list(dict.fromkeys(reply_urls + detail_urls))

    # Band 144: frontier chain URLs (stay at exact 720.0 priority, category new_msg)
    promoted_2026_list_urls = []
    prio144_prio_map: dict[str, float] = {}
    band144_urls = [r[0] for r in conn.execute(
        "SELECT j.queue_url FROM p94_frontier_jobs j JOIN queue q ON q.url=j.queue_url "
        "WHERE q.status='PENDING' ORDER BY j.enqueued_epoch ASC LIMIT ?",
        (NEW_TARGET_PEND,),
    ).fetchall()]
    band144_frontier_set = set(band144_urls)

    # Recent list net-new yield and NEW detail-task enqueue yield per source from completed list notes
    recent_nc: dict[str, list[int]] = {}
    recent_det_enq: dict[str, list[int]] = {}
    try:
        for sk_r, note_r in conn.execute(
            "SELECT msg_source_key, note FROM queue WHERE kind='msg_list' AND status LIKE 'DONE%' AND note IS NOT NULL AND note != '' "
            "ORDER BY fetched_at DESC LIMIT 4000"
        ).fetchall():
            if not sk_r or len(recent_nc.get(sk_r, [])) >= 6:
                continue
            nc_v = None
            de_v = 0
            try:
                jn = json.loads(note_r)
                if isinstance(jn, dict):
                    if jn.get("new_clean") is not None:
                        nc_v = int(jn.get("new_clean") or 0)
                    if jn.get("detail_enqueued") is not None:
                        de_v = int(jn.get("detail_enqueued") or 0)
            except Exception:
                mn = re.search(r"new_clean[+=](\d+)", str(note_r))
                if mn:
                    nc_v = int(mn.group(1))
            if nc_v is not None:
                recent_nc.setdefault(sk_r, []).append(nc_v)
            recent_det_enq.setdefault(sk_r, []).append(de_v)
    except Exception:
        recent_nc = {}
        recent_det_enq = {}

    src_cfg_map: dict[str, tuple] = {}
    src_status_map: dict[str, str] = {}
    try:
        for sk_c, fam_c, cj_c, st_c in conn.execute("SELECT source_key, family, config_json, status FROM msg_source_cfg").fetchall():
            src_status_map[sk_c] = st_c or ""
            try:
                src_cfg_map[sk_c] = (fam_c, json.loads(cj_c) if cj_c else {})
            except Exception:
                src_cfg_map[sk_c] = (fam_c, {})
    except Exception:
        src_cfg_map = {}
        src_status_map = {}

    # Immutable first_saved_at 45m breakdown by post_date year: separates sources currently producing pre-2026-dominated
    # inline pages (e.g. activity-sorted JSON APIs deep in 2021 pages) from sources currently producing 2026 rows.
    src_fs45: dict[str, tuple[int, int, int, int, int]] = {}
    try:
        cut_fs45 = utc_iso(now - 45 * 60.0)
        for sk_f, n26_f, npre_f, nh2_f, nq4_f, ndec_f in conn.execute(
            "SELECT msg_source_key, SUM(CASE WHEN post_date>='2026-01-01' THEN 1 ELSE 0 END), SUM(CASE WHEN post_date<'2026-01-01' THEN 1 ELSE 0 END), "
            "SUM(CASE WHEN post_date>='2026-07-01' THEN 1 ELSE 0 END), SUM(CASE WHEN post_date>='2026-10-01' THEN 1 ELSE 0 END), "
            "SUM(CASE WHEN post_date>='2026-12-01' THEN 1 ELSE 0 END) "
            "FROM msg_records WHERE first_saved_at >= ? AND in_clean_candidates=1 AND in_historical=0 GROUP BY msg_source_key",
            (cut_fs45,),
        ).fetchall():
            if sk_f:
                src_fs45[str(sk_f)] = (int(n26_f or 0), int(npre_f or 0), int(nh2_f or 0), int(nq4_f or 0), int(ndec_f or 0))
    except Exception:
        src_fs45 = {}

    paused_list_sks: set[str] = set()
    try:
        for (pk_k,) in conn.execute("SELECT k FROM meta WHERE k LIKE 'pause_list_promotion_%' AND v='1'").fetchall():
            paused_list_sks.add(str(pk_k)[len("pause_list_promotion_"):])
    except Exception:
        paused_list_sks = set()

    def _list_tier_priority(sk_l: str) -> float:
        fam_l, cfg_l = src_cfg_map.get(sk_l, ("", {}))
        rec_l = recent_nc.get(sk_l) or []
        de_l = recent_det_enq.get(sk_l) or []
        return _list_priority_from_signals(
            fam_l, cfg_l, sk_l in paused_list_sks, src_fs45.get(sk_l, (0, 0, 0, 0, 0)),
            len(rec_l), sum(rec_l[:4]), sum(de_l[:4]), src_status_map.get(sk_l, ""),
        )

    # Explicit high-yield inline list sources (priority_new_msg) -> tier 724.0 (sz_hdjlpt inline or verified inline sources)
    try:
        b144_set0 = set(band144_urls)
        inline_rows = conn.execute(
            "SELECT q.url, q.msg_source_key FROM queue q JOIN msg_source_cfg c ON c.source_key=q.msg_source_key "
            "WHERE q.status='PENDING' AND q.kind='msg_list' AND c.status IN ('PAGINATING','EXHAUSTED_PAGES_DONE') "
            "AND COALESCE(json_extract(c.config_json,'$.priority_new_msg'),0)=1 "
            "ORDER BY CAST(q.added_at AS REAL) ASC, q.added_at ASC LIMIT ?",
            (max(NEW_TARGET_PEND, 80),),
        ).fetchall()
        for u_in, sk_in in inline_rows:
            if u_in not in b144_set0 and len(band144_urls) < max(NEW_TARGET_PEND, 80):
                band144_urls.append(u_in)
                b144_set0.add(u_in)
                promoted_2026_list_urls.append(u_in)
                prio144_prio_map[u_in] = 724.0 if src_cfg_map.get(sk_in, ("", {}))[0] == "sz_hdjlpt" else 723.0
    except Exception:
        pass

    # Promote verified 2026-producing message list pages into Band 144 (excluding recent zero-yield sources)
    try:
        b144_set1 = set(band144_urls)
        src_2026_yield = {}
        for sk_y, h2c, yc, q4c, decc in conn.execute(
            "SELECT msg_source_key, SUM(CASE WHEN post_date>='2026-07-01' THEN 1 ELSE 0 END), COUNT(*), "
            "SUM(CASE WHEN post_date>='2026-10-01' THEN 1 ELSE 0 END), SUM(CASE WHEN post_date>='2026-12-01' THEN 1 ELSE 0 END) FROM msg_records "
            "WHERE in_clean_candidates=1 AND in_historical=0 AND post_date>='2026-01-01' GROUP BY msg_source_key HAVING COUNT(*)>=10"
        ).fetchall():
            src_2026_yield[sk_y] = (int(h2c or 0), int(yc or 0), int(q4c or 0), int(decc or 0))
        extra_flag_sk = {sk for sk in src_cfg_map if src_cfg_map[sk][0] == "sz_hdjlpt" or src_cfg_map[sk][1].get("priority_new_msg") or src_cfg_map[sk][1].get("priority_2026_source")}
        for sk_y in extra_flag_sk:
            src_2026_yield.setdefault(sk_y, (0, 0, 0, 0))
        # Drop candidates whose recent pages show zero net-new (unless sz_hdjlpt)
        src_2026_yield = {sk: v for sk, v in src_2026_yield.items() if _list_tier_priority(sk) > 0}
        if src_2026_yield:
            ph_y = ",".join("?" * len(src_2026_yield))
            lrows_26 = conn.execute(
                f"SELECT q.url, q.msg_source_key, COALESCE(CAST(json_extract(q.msg_extra,'$.page') AS INTEGER),1) AS pg, q.added_at "
                f"FROM queue q JOIN msg_source_cfg c ON c.source_key=q.msg_source_key "
                f"WHERE q.status='PENDING' AND q.kind='msg_list' AND c.status IN ('PAGINATING','EXHAUSTED_PAGES_DONE') "
                f"AND q.msg_source_key IN ({ph_y}) LIMIT 4000",
                tuple(sorted(src_2026_yield.keys())),
            ).fetchall()
            per_src_rows = {}
            for u_y, sk_y, pg_y, ad_y in lrows_26:
                per_src_rows.setdefault(sk_y, []).append((int(pg_y or 1), str(ad_y or ''), u_y))
            src_order = sorted(src_2026_yield.keys(), key=lambda s: (-_list_tier_priority(s), -src_2026_yield[s][2], -src_2026_yield[s][0], -src_2026_yield[s][1], s))
            for s in src_order:
                per_src_rows.get(s, []).sort()
            idx_round = 0
            cap_144_total = max(NEW_TARGET_PEND, 400)
            while len(band144_urls) < cap_144_total and idx_round < 60:
                added_this = False
                for s in src_order:
                    lst_s = per_src_rows.get(s) or []
                    if idx_round < len(lst_s):
                        u_c = lst_s[idx_round][2]
                        if u_c not in b144_set1 and len(band144_urls) < cap_144_total:
                            band144_urls.append(u_c)
                            b144_set1.add(u_c)
                            promoted_2026_list_urls.append(u_c)
                            prio144_prio_map[u_c] = _list_tier_priority(s)
                            added_this = True
                if not added_this:
                    break
                idx_round += 1
    except Exception:
        pass

    # Band 143: current slot owner's category ONLY
    band143_urls = []
    if slot_owner == "history_backfill":
        prov_tot = dict(conn.execute(
            "SELECT COALESCE(c.province,''), COUNT(*) FROM msg_records r JOIN msg_source_cfg c ON r.msg_source_key=c.source_key "
            "WHERE r.in_clean_candidates=1 GROUP BY COALESCE(c.province,'')"
        ).fetchall())
        active_frontier_urls = {r[0] for r in band144_urls}
        mrows = conn.execute(
            "SELECT q.url, c.province, q.added_at, COALESCE(CAST(json_extract(q.msg_extra,'$.page') AS INTEGER),1) FROM queue q JOIN msg_source_cfg c ON q.msg_source_key=c.source_key "
            "WHERE q.status='PENDING' AND q.kind='msg_list' AND c.status IN ('PAGINATING','EXHAUSTED_PAGES_DONE') "
            "AND COALESCE(json_extract(q.msg_extra,'$.p94_cat'),'') != 'new_msg' LIMIT 3000"
        ).fetchall()
        mrows = [r for r in mrows if r[0] not in active_frontier_urls]
        # Weak-province priority ascending, then earlier page number so history advances sequentially
        mrows.sort(key=lambda r: (int(prov_tot.get(r[1] or "", 0) or 0), int(r[3] or 1), str(r[2] or ""), r[0]))
        band143_urls = [r[0] for r in mrows[:SHARED_TARGET_PEND]]
    else:
        # stats_material: independent tier ranking (never trusts queue.priority which is overwritten by HOLD=700)
        stats_pool_143 = select_stats_band143(conn, limit=max(SHARED_TARGET_PEND * 4, 72), now=now)

    # Window-latched pure Band 143 slot:
    # - On a new window (slot_owner flips at window boundary): populate band 143 purely with current slot_owner items.
    # - Within the same window: NEVER yank still-PENDING band 143 items; only top up freed slots with unused items of same slot_owner.
    wkey = str(int(now // 120.0))
    is_new_window = True
    prev_used_set = set()
    try:
        prev_wkey_row = conn.execute("SELECT v FROM p94_meta_kv WHERE k='band143_window_key'").fetchone()
        prev_wkey = prev_wkey_row[0] if prev_wkey_row else None
        is_new_window = (prev_wkey != wkey)
        if not is_new_window:
            urow = conn.execute("SELECT v FROM p94_meta_kv WHERE k='band143_window_used'").fetchone()
            if urow and urow[0]:
                prev_used_set = set(json.loads(urow[0]))
    except Exception:
        is_new_window = True
        prev_used_set = set()

    cur_143_pend_urls = []
    try:
        cur_143_pend_urls = [r[0] for r in conn.execute(
            "SELECT m.queue_url FROM p94_band_members m JOIN queue q ON q.url=m.queue_url WHERE m.band_no=143 AND q.status='PENDING'"
        ).fetchall()]
    except Exception:
        cur_143_pend_urls = []

    b145_set, b144_set = set(band145_urls), set(band144_urls)

    if slot_owner == 'history_backfill':
        # Re-fetch history pool with wider limit for top-up
        prov_tot_h = dict(conn.execute(
            "SELECT COALESCE(c.province,''), COUNT(*) FROM msg_records r JOIN msg_source_cfg c ON r.msg_source_key=c.source_key "
            "WHERE r.in_clean_candidates=1 GROUP BY COALESCE(c.province,'')"
        ).fetchall())
        mrows_h = conn.execute(
            "SELECT q.url, c.province, q.added_at, COALESCE(CAST(json_extract(q.msg_extra,'$.page') AS INTEGER),1) FROM queue q JOIN msg_source_cfg c ON q.msg_source_key=c.source_key "
            "WHERE q.status='PENDING' AND q.kind='msg_list' AND c.status IN ('PAGINATING','EXHAUSTED_PAGES_DONE') "
            "AND COALESCE(json_extract(q.msg_extra,'$.p94_cat'),'') != 'new_msg' LIMIT 3000"
        ).fetchall()
        mrows_h = [r for r in mrows_h if r[0] not in b144_set]
        mrows_h.sort(key=lambda r: (int(prov_tot_h.get(r[1] or '', 0) or 0), int(r[3] or 1), str(r[2] or ''), r[0]))
        pool_for_slot = [r[0] for r in mrows_h[:400]]
    else:
        pool_for_slot = stats_pool_143

    probe_pool = []
    front_pend_sorted = []
    if slot_owner == "stats_material":
        try:
            import p95_source_expansion as _sx
            probe_pool = _sx.get_probe_pool_urls(conn, limit=32, now=now)
        except Exception:
            probe_pool = []
        try:
            fcfg = load_stats_target_cfg()
            fset = set(fcfg.get('priority_front_urls') or set())
        except Exception:
            fset = set()
        if fset:
            frows = []
            seen_canon_fp = set()
            for u, st, ad in conn.execute("SELECT url, status, added_at FROM queue WHERE status='PENDING'").fetchall():
                cu = canonicalize_stats_url(u)
                if cu in seen_canon_fp:
                    continue
                if u in fset or cu in fset:
                    seen_canon_fp.add(cu)
                    frows.append((u, str(ad or ''), cu))
            frows.sort(key=lambda r: (r[1], r[0]))
            front_pend_sorted = [r[0] for r in frows]

    probe_head = [u for u in probe_pool if u not in b145_set and u not in b144_set][:24]

    if slot_owner == 'stats_material':
        front_batch = [u for u in front_pend_sorted if u not in b145_set and u not in b144_set][:5]
        fb_set = set(front_batch)
        probe_batch = [u for u in probe_head if u not in fb_set][:12]
        # Pure front-only pool while explicit front items are pending (no cross-batch or low-host_done probe interleaving);
        # probe_batch takes over the exclusive pool immediately once front batch drains.
        fp_head = list(front_batch) if front_batch else list(probe_batch)
        if is_new_window:
            band143_urls = list(dict.fromkeys(fp_head))
            cur_used_set = set(band143_urls)
            if not fp_head:
                # Pure normal stats_material pool when neither explicit front nor probes are pending
                for u in pool_for_slot:
                    if len(band143_urls) >= SHARED_TARGET_PEND:
                        break
                    if u not in cur_used_set and u not in b145_set and u not in b144_set:
                        band143_urls.append(u)
                        cur_used_set.add(u)
        else:
            cur_clean = [u for u in cur_143_pend_urls if u not in b145_set and u not in b144_set][:MAX_BAND143_CAP]
            band143_urls = list(dict.fromkeys(cur_clean))
            cur_used_set = set(prev_used_set) | set(band143_urls)
            has_fp = bool(front_pend_sorted or probe_head)
            if has_fp:
                # Strict batch latch within the window: NEVER inject next batch ahead of remaining current batch.
                # Current batch members drain one by one from band_cands until all DONE (so high host_done tasks cannot starve).
                if not band143_urls:
                    for u in fp_head:
                        if u not in cur_used_set and u not in b145_set and u not in b144_set:
                            band143_urls.append(u)
                            cur_used_set.add(u)
            else:
                for u in pool_for_slot:
                    if len(band143_urls) >= SHARED_TARGET_PEND:
                        break
                    if u in cur_used_set or u in b145_set or u in b144_set or u in band143_urls:
                        continue
                    band143_urls.append(u)
                    cur_used_set.add(u)
    else:
        if is_new_window:
            band143_urls = [u for u in pool_for_slot if u not in b145_set and u not in b144_set][:SHARED_TARGET_PEND]
            cur_used_set = set(band143_urls)
        else:
            cur_clean = [u for u in cur_143_pend_urls if u not in b145_set and u not in b144_set][:MAX_BAND143_CAP]
            band143_urls = list(dict.fromkeys(cur_clean))
            cur_used_set = set(prev_used_set) | set(band143_urls)
            for u in pool_for_slot:
                if len(band143_urls) >= SHARED_TARGET_PEND:
                    break
                if u in cur_used_set or u in b145_set or u in b144_set or u in band143_urls:
                    continue
                band143_urls.append(u)
                cur_used_set.add(u)

    if paused_list_sks:
        try:
            ph_p = ",".join("?" for _ in paused_list_sks)
            paused_list_urls = {r[0] for r in conn.execute(
                f"SELECT url FROM queue WHERE status='PENDING' AND kind='msg_list' AND msg_source_key IN ({ph_p})",
                tuple(sorted(paused_list_sks)),
            ).fetchall()}
            if paused_list_urls:
                band144_urls = [u for u in band144_urls if u not in paused_list_urls]
                band143_urls = [u for u in band143_urls if u not in paused_list_urls]
                promoted_2026_list_urls = [u for u in promoted_2026_list_urls if u not in paused_list_urls]
                for u in paused_list_urls:
                    prio144_prio_map.pop(u, None)
        except Exception:
            pass

    desired_map = {}
    for u in band145_urls:
        desired_map[u] = (145, BAND_REPLY_PRIORITY, "reply_enrich")
    for u in band144_urls:
        if u not in desired_map:
            desired_map[u] = (144, BAND_NEW_PRIORITY, "new_msg")
    for u in band143_urls:
        if u not in desired_map:
            desired_map[u] = (143, BAND_SHARED_PRIORITY, slot_owner)

    # 2) Demote PENDING rows in bands >=143 not in desired_map
    high_pend = [r[0] for r in conn.execute("SELECT url FROM queue WHERE status='PENDING' AND priority >= 715.0").fetchall()]
    to_demote = [u for u in high_pend if u not in desired_map]
    if to_demote:
        for i in range(0, len(to_demote), 400):
            chunk = to_demote[i:i + 400]
            ph = ",".join("?" * len(chunk))
            conn.execute(f"UPDATE queue SET priority=? WHERE status='PENDING' AND url IN ({ph})", [HOLD_PRIORITY] + chunk)
            conn.execute(f"DELETE FROM p94_band_members WHERE queue_url IN ({ph})", chunk)

    # Tag all non-frontier promoted list URLs in band144 as prio_2026_list (priority tiers 724/723/722 honored by collector)
    tag_inline_urls = [u for u in band144_urls if u not in band144_frontier_set]

    # 3) Promote desired URLs to exact band priorities and record band/category tags
    for band_no, prio, cat in ((145, BAND_REPLY_PRIORITY, "reply_enrich"), (144, BAND_NEW_PRIORITY, "new_msg"), (143, BAND_SHARED_PRIORITY, slot_owner)):
        urls = [u for u, v in desired_map.items() if v[0] == band_no]
        if not urls:
            continue
        for i in range(0, len(urls), 400):
            chunk = urls[i:i + 400]
            ph = ",".join("?" * len(chunk))
            if band_no == 144 and prio144_prio_map:
                for u_one in chunk:
                    p_one = prio144_prio_map.get(u_one, BAND_NEW_PRIORITY)
                    conn.execute("UPDATE queue SET priority=? WHERE status='PENDING' AND url=?", (float(p_one), u_one))
            else:
                conn.execute(f"UPDATE queue SET priority=? WHERE status='PENDING' AND url IN ({ph})", [prio] + chunk)
            for u in chunk:
                conn.execute(
                    "INSERT OR REPLACE INTO p94_band_members(queue_url, band_no, category, assigned_epoch) VALUES (?, ?, ?, ?)",
                    (u, band_no, cat, now),
                )
                conn.execute(
                    "INSERT OR REPLACE INTO p94_task_category(queue_url, category, assigned_epoch) VALUES (?, ?, ?)",
                    (u, cat, now),
                )
    if tag_inline_urls:
        try:
            for i in range(0, len(tag_inline_urls), 400):
                chunk_t = tag_inline_urls[i:i + 400]
                ph_t = ",".join("?" * len(chunk_t))
                conn.execute(f"UPDATE p94_band_members SET category='prio_2026_list' WHERE queue_url IN ({ph_t})", chunk_t)
        except Exception:
            pass
    # Tag source-diverse fresh detail selections in band_members for collector direct Band 145 pick.
    # Clear previous tick's prio_2026_detail tags first so stale/already-saved tags never accumulate.
    try:
        conn.execute("UPDATE p94_band_members SET category='reply_enrich' WHERE band_no=145 AND category='prio_2026_detail'")
    except Exception:
        pass
    if prio_detail_tag_urls:
        try:
            for u_tag in prio_detail_tag_urls:
                conn.execute("UPDATE p94_band_members SET category='prio_2026_detail' WHERE queue_url=?", (u_tag,))
        except Exception:
            pass

    # Candidate probe conveyor: native SX enqueues candidate list tasks at 715.0, but Step 2 demotes non-desired_map
    # rows to HOLD 700 outside core bands 143-145, starving CANDIDATE_QUEUED sources (measured 68/79 at 700, 1 fetch/1h).
    # Collector Band 143 selects by queue.priority in [715,720), so lifting a bounded <=60 least-recently-evaluated set
    # back to 715.0 restores native candidate probing without touching p94_band_members or slot_owner latches.
    try:
        cq_rows = conn.execute(
            "SELECT q.url FROM queue q JOIN p95_source_candidates c ON c.source_key=q.msg_source_key "
            "WHERE q.status='PENDING' AND q.kind='msg_list' AND q.priority < 715.0 "
            "AND c.status IN ('CANDIDATE_QUEUED','CANDIDATE_DETAIL_PROBE') "
            "ORDER BY COALESCE(c.last_eval_epoch, 0) ASC, COALESCE(c.first_enqueued_epoch, 0) ASC, q.added_at ASC LIMIT 60"
        ).fetchall()
        cq_urls = [r[0] for r in cq_rows]
        if cq_urls:
            ph_cq = ",".join("?" * len(cq_urls))
            conn.execute(f"UPDATE queue SET priority=715.0 WHERE status='PENDING' AND kind='msg_list' AND url IN ({ph_cq})", cq_urls)
    except Exception:
        pass

    # Bounded p10pc official hub HTML / JS-shell discovery conveyor (non-msg bulletin_article tasks tagged in msg_extra).
    # Without this they sit at priority 700/705 outside core bands 143-145, starving native HTML link mining & JS endpoint mining.
    try:
        hub_urls = [r[0] for r in conn.execute(
            "SELECT url FROM queue WHERE status='PENDING' AND kind='bulletin_article' AND priority < 715.0 "
            "AND COALESCE(json_extract(msg_extra,'$.p10pc_hub'),0)=1 ORDER BY added_at ASC, url ASC LIMIT 10"
        ).fetchall()]
        if hub_urls:
            ph_h = ",".join("?" * len(hub_urls))
            conn.execute(f"UPDATE queue SET priority=715.0 WHERE status='PENDING' AND kind='bulletin_article' AND url IN ({ph_h})", hub_urls)
        js_urls = [r[0] for r in conn.execute(
            "SELECT url FROM queue WHERE status='PENDING' AND kind='bulletin_article' AND priority < 715.0 "
            "AND COALESCE(json_extract(msg_extra,'$.p10pc_static_js'),0)=1 "
            "ORDER BY CASE WHEN COALESCE(json_extract(msg_extra,'$.reason'),'')='js_shell' THEN 0 ELSE 1 END, added_at ASC, url ASC LIMIT 4"
        ).fetchall()]
        if js_urls:
            ph_j = ",".join("?" * len(js_urls))
            conn.execute(f"UPDATE queue SET priority=715.0 WHERE status='PENDING' AND kind='bulletin_article' AND url IN ({ph_j})", js_urls)
    except Exception:
        pass

    # Multi-worker stale RUNNING sweep: workers write fetched_at at atomic claim time; only >15min stale claims recycled.
    try:
        conn.execute("UPDATE queue SET status='PENDING' WHERE status='RUNNING' AND fetched_at IS NOT NULL AND fetched_at < ?", (utc_iso(now - 900.0),))
    except Exception:
        pass

    try:
        conn.execute("INSERT OR REPLACE INTO p94_meta_kv(k, v) VALUES ('band143_window_key', ?)", (wkey,))
        conn.execute("INSERT OR REPLACE INTO p94_meta_kv(k, v) VALUES ('band143_window_used', ?)", (json.dumps(sorted(cur_used_set)),))
    except Exception:
        pass

    conn.commit()
    # Report actual current PENDING top bands
    top_bands = conn.execute(
        "SELECT CAST(priority/5 AS INTEGER)*5 AS b, COUNT(*) FROM queue WHERE status='PENDING' GROUP BY b ORDER BY b DESC LIMIT 5"
    ).fetchall()
    return {
        "slot_owner_143": slot_owner,
        "band145_count": len(band145_urls), "band144_count": len(band144_urls), "band143_count": len(band143_urls),
        "demoted_count": len(to_demote), "top_bands_now": top_bands,
    }


def prune_scheduler_tables(conn, now: float | None = None) -> None:
    now_t = float(now if now is not None else time.time())
    conn.execute("DELETE FROM p94_frontier_chains WHERE status != 'RUNNING' AND finished_epoch < ?", (now_t - 86400.0,))
    conn.execute("DELETE FROM p94_frontier_history WHERE chain_id NOT IN (SELECT chain_id FROM p94_frontier_history ORDER BY finished_epoch DESC LIMIT 2000)")
    conn.execute("DELETE FROM p94_task_category WHERE assigned_epoch < ? AND queue_url NOT IN (SELECT url FROM queue WHERE status IN ('PENDING','RUNNING'))", (now_t - 7*86400.0,))
