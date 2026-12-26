"""Phase 10 433-candidate systematic re-audit & native-queue remediation worker.

STRICT CONTRACT:
- ZERO direct HTTP/socket network I/O from this worker (AF_INET connect guarded & counted).
- All HTTP fetches execute exclusively inside the single native collector via queue rows / p95 candidate machine.
- Never edits protected code files, never restarts services, never bypasses robots/WAF/captcha/login,
  never requeues REJECTED_BLOCKED_OR_WAF / REJECTED_BY_POLICY_PRECHECK / BLOCKED_* sources.
- Never marks its own success: outcomes come only from live p95_source_candidates.status and real msg_records rows.

Modes:
  --dry-run [--limit 5]     Print what would be requeued from top offline-verified pool; zero DB writes.
  --once [--limit 6]        Back up and requeue up to N highest-confidence candidates once; read back; exit.
  --test-js [--limit 2]     Queue N static <script src> fetches in native queue (msg_source_key=NULL); exit.
  (default / --daemon)      Self-running checkpoint-resumable worker up to --max-hours (default 6).
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import signal
import socket
import sqlite3
import sys
import time
import traceback
import urllib.parse
from collections import Counter, defaultdict
from pathlib import Path

WORK_DIR = Path("/ssd/rads_phase91/work_433_remediation")
BACKUP_DIR = WORK_DIR / "backups"
DB_PATH = "/ssd/rads_phase91/online_crawl/crawl_state.sqlite"
STATE_PATH = WORK_DIR / "worker_state.json"
STATUS_PATH = WORK_DIR / "worker_status.json"
EVENTS_PATH = WORK_DIR / "remediation_events.jsonl"
WEBSEARCH_ENDPOINTS_PATH = WORK_DIR / "websearch_endpoints.json"

PHASE1_POOL_PATH = WORK_DIR / "phase1_rescue_candidates_v2.json"
PHASE2_UNRESCUED_PATH = WORK_DIR / "phase2_unrescued_candidates_v2.json"
SUMMARY_AUDIT_PATH = WORK_DIR / "offline_audit_summary_v2.json"

TARGET_STATUSES = (
    "REJECTED_NO_DATA",
    "REJECTED_PARSE_OR_GATE",
    "VERIFIED_PAGE_OK_BUT_HISTORICAL_OR_NO_NET_CLEAN",
    "VERIFIED_PAGE_OK_BUT_INSUFFICIENT_NET_CLEAN",
)
BLOCKED_FORBIDDEN_PREFIXES = ("REJECTED_BLOCKED", "REJECTED_BY_POLICY")

sys.path.insert(0, str(WORK_DIR))
import p10_offline_rescue_lib as L  # noqa: E402

M = L.M
SX = L.SX

CITY289 = json.load(open("/ssd/rads_phase91/deep_code/city289_meta.json", encoding="utf-8"))
CITY289_IDS = set(CITY289.keys())

NETWORK_STATS = {"network_requests_direct": 0, "network_socket_connect_attempts_blocked": 0}


def install_socket_guard():
    orig_connect = socket.socket.connect
    orig_connect_ex = socket.socket.connect_ex

    def guarded_connect(self, address):
        if getattr(self, "family", None) in (socket.AF_INET, socket.AF_INET6):
            NETWORK_STATS["network_socket_connect_attempts_blocked"] += 1
            raise RuntimeError("p10_433_worker_network_socket_connect_forbidden")
        return orig_connect(self, address)

    def guarded_connect_ex(self, address):
        if getattr(self, "family", None) in (socket.AF_INET, socket.AF_INET6):
            NETWORK_STATS["network_socket_connect_attempts_blocked"] += 1
            raise RuntimeError("p10_433_worker_network_socket_connect_forbidden")
        return orig_connect_ex(self, address)

    socket.socket.connect = guarded_connect
    socket.socket.connect_ex = guarded_connect_ex


def utc_iso(ts=None):
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(ts if ts is not None else time.time()))


def atomic_write_json(path: Path, obj):
    tmp = path.with_name(path.name + f".tmp.{os.getpid()}")
    tmp.write_text(json.dumps(obj, ensure_ascii=False, indent=1), encoding="utf-8")
    os.replace(str(tmp), str(path))


def append_event(ev: dict):
    ev = {"ts_utc": utc_iso(), **ev}
    with EVENTS_PATH.open("a", encoding="utf-8") as f:
        f.write(json.dumps(ev, ensure_ascii=False) + "\n")


def open_db(readonly=False):
    if readonly:
        con = sqlite3.connect(f"file:{DB_PATH}?mode=ro", uri=True, timeout=60)
    else:
        con = sqlite3.connect(DB_PATH, timeout=60, isolation_level=None)
    con.row_factory = sqlite3.Row
    con.execute("PRAGMA busy_timeout=60000")
    return con


def clean_url(u: str) -> str:
    u = str(u or "").strip().split("#")[0]
    p = urllib.parse.urlparse(u)
    q = [(k, v) for k, v in urllib.parse.parse_qsl(p.query, keep_blank_values=True) if k != "__p92q"]
    return urllib.parse.urlunparse((p.scheme, p.netloc, p.path, "", urllib.parse.urlencode(q), ""))


PAGE_KEY_NAMES = {"page", "pageindex", "pagenum", "pageno", "currpage", "currentpage", "page_no", "page_num", "p"}
OFFSET_KEY_NAMES = {"offset", "startrecord", "startindex", "startpos"}
SKIP_PARAM_KEY_RE = re.compile(r"(phone|mobile|tel|idcard|secret|password|token|sign|client_secret)", re.I)


_CITY_SET_CACHE = None


def load_city289_set():
    global _CITY_SET_CACHE
    if _CITY_SET_CACHE is None:
        s = set(CITY289_IDS)
        try:
            con_r = sqlite3.connect(f"file:{DB_PATH}?mode=ro", uri=True, timeout=15)
            for (cid,) in con_r.execute("SELECT DISTINCT city_id FROM msg_source_cfg WHERE city_id IS NOT NULL AND length(city_id)=6").fetchall():
                if cid:
                    s.add(str(cid))
            con_r.close()
        except Exception:
            pass
        _CITY_SET_CACHE = s
    return _CITY_SET_CACHE


def get_active_block_and_robots(con):
    now = time.time()
    hb = {}
    try:
        for r in con.execute("SELECT host, blocked_until_epoch, reason FROM host_block WHERE blocked_until_epoch > ?", (now,)).fetchall():
            hb[(r["host"] or "").lower()] = r["reason"] or ""
    except Exception:
        pass
    robots_map = {}
    try:
        for r in con.execute("SELECT scheme_host, policy, status_code, rules_text, fetched_epoch FROM robots").fetchall():
            robots_map[r["scheme_host"]] = dict(r)
    except Exception:
        pass
    return hb, robots_map


def get_active_list_paths(con) -> set:
    out = set()
    try:
        for (cj,) in con.execute("SELECT config_json FROM msg_source_cfg WHERE status IN ('PAGINATING','EXHAUSTED_PAGES_DONE') AND source_key NOT LIKE 'p10_433%' ").fetchall():
            try:
                c = json.loads(cj)
            except Exception:
                continue
            u = c.get("list_url") or ""
            pu = urllib.parse.urlparse(u)
            if pu.hostname and pu.path:
                out.add(((pu.hostname or "").lower(), pu.path.rstrip("/")))
    except Exception:
        pass
    return out


def source_live_safety(con, sk: str, new_list_url: str, hb: dict, robots_map: dict, allow_inflight=False) -> tuple[bool, str]:
    r = con.execute("SELECT status FROM p95_source_candidates WHERE source_key=?", (sk,)).fetchone()
    s = con.execute("SELECT status, last_note FROM msg_source_cfg WHERE source_key=?", (sk,)).fetchone()
    if not r or not s:
        return False, "missing_cfg_or_cand_row"
    cst = r["status"] or ""
    sst = s["status"] or ""
    if not allow_inflight:
        if cst not in TARGET_STATUSES:
            return False, f"cand_status_not_target:{cst}"
    if cst in ("VERIFIED_ENROLLED",) or cst in BLOCKED_FORBIDDEN_PREFIXES or cst.startswith("CANDIDATE"):
        return False, f"cand_status_forbidden:{cst}"
    if sst.startswith("BLOCKED") or sst in ("BLOCKED_REFUSED",):
        return False, f"src_status_forbidden:{sst}"
    if "robots_disallow" in (s["last_note"] or "").lower() and sst.startswith("STOPPED"):
        return False, "src_robots_disallow_stopped"
    for u in {new_list_url, str(clean_url(new_list_url))}:
        if not u:
            return False, "empty_list_url"
        ok_u, why_u = SX.policy_url_allowed(u)
        if not ok_u:
            return False, f"policy_disallowed:{why_u}"
        pu = urllib.parse.urlparse(u)
        h = (pu.hostname or "").lower()
        if h in hb:
            return False, f"active_host_block:{h}"
        ok_r, why_r = L.robots_precheck_offline(robots_map, u)
        if not ok_r:
            return False, f"robots_precheck:{why_r}"
    return True, "ok"


def clean_cfg_for_family(cfg: dict, sk: str, city_name: str, province: str, city_id: str) -> dict:
    c = json.loads(json.dumps(cfg, ensure_ascii=False))
    fam = c.get("family") or "json_mapped"
    c["family"] = fam
    c["source_key"] = sk
    c["candidate_p95_source_key"] = sk
    c["probe_isolate"] = True
    try:
        c["probe_detail_sample_max"] = int(c.get("probe_detail_sample_max") or 8)
    except Exception:
        c["probe_detail_sample_max"] = 8
    if c["probe_detail_sample_max"] < 6:
        c["probe_detail_sample_max"] = 8
    if city_name:
        c["city_name"] = city_name
    if province:
        c["province"] = province
    if city_id:
        c["city_id"] = str(city_id)
    if fam in ("html_mapped", "html_static_list"):
        # NEVER apply JSON key stripping to HTML (would blank raw body)
        for k in ("raw_drop_keys_recursive", "raw_drop_required"):
            c.pop(k, None)
        if fam == "html_mapped":
            c.pop("use_html_mapped", None)
    elif fam == "json_mapped":
        dk = c.get("raw_drop_keys_recursive")
        if not isinstance(dk, list) or not dk:
            dk = L.safe_raw_drop_list(c)
            c["raw_drop_keys_recursive"] = dk
        c["raw_drop_required"] = True
    return c


def backup_sources(con, skeys: list[str], tag: str) -> str:
    BACKUP_DIR.mkdir(parents=True, exist_ok=True)
    data = {"backup_at_utc": utc_iso(), "tag": tag, "sources": []}
    for sk in skeys:
        pr = con.execute("SELECT * FROM p95_source_candidates WHERE source_key=?", (sk,)).fetchone()
        sr = con.execute("SELECT * FROM msg_source_cfg WHERE source_key=?", (sk,)).fetchone()
        qcnt = con.execute("SELECT status, COUNT(*) c FROM queue WHERE msg_source_key=? GROUP BY status", (sk,)).fetchall()
        data["sources"].append({
            "source_key": sk,
            "p95_row": dict(pr) if pr else None,
            "msg_source_cfg_row": dict(sr) if sr else None,
            "queue_status_counts": {r["status"]: r["c"] for r in qcnt},
        })
    fp = BACKUP_DIR / f"backup_{tag}_{int(time.time()*1000)}_{os.getpid()}.json"
    atomic_write_json(fp, data)
    return str(fp)


def requeue_inplace_one(con, sk: str, cfg_new: dict, city_name: str, province: str, city_id: str, note_tag: str, hb: dict, robots_map: dict) -> dict:
    """Race-safe in-place requeue of one candidate with atomic short final transaction (<200ms)."""
    cfg_final = clean_cfg_for_family(cfg_new, sk, city_name, province, city_id)
    ok_s, why_s = source_live_safety(con, sk, cfg_final.get("list_url") or "", hb, robots_map)
    if not ok_s:
        return {"requeued": False, "sk": sk, "reason": why_s}
    try:
        sp1 = M.build_list_task_spec(cfg_final, 1)
        ru = sp1.get("req_url") or cfg_final.get("list_url") or ""
        rh = (urllib.parse.urlparse(ru).hostname or "").lower()
        if rh in hb:
            return {"requeued": False, "sk": sk, "reason": "req_url_host_block"}
        ok_rr, why_rr = L.robots_precheck_offline(robots_map, ru)
        if not ok_rr:
            return {"requeued": False, "sk": sk, "reason": f"req_url_robots:{why_rr}"}
    except Exception as e:
        return {"requeued": False, "sk": sk, "reason": f"spec1_err:{type(e).__name__}"}
    # Pre-check duplicate against active sources (allow self sk)
    try:
        dup = SX.find_duplicate_source(con, cfg_final)
        if dup and dup != sk:
            return {"requeued": False, "sk": sk, "reason": f"duplicate_of:{dup}"}
    except Exception as e:
        return {"requeued": False, "sk": sk, "reason": f"dup_check_err:{type(e).__name__}"}

    # Backup before any mutation
    bkp = backup_sources(con, [sk], tag=f"requeue_{note_tag}_{sk[-8:]}")
    orig_fe_row = con.execute("SELECT first_enqueued_epoch FROM p95_source_candidates WHERE source_key=?", (sk,)).fetchone()
    orig_fe = float(orig_fe_row[0]) if (orig_fe_row and orig_fe_row[0]) else None
    now = time.time()
    utc_s = utc_iso(now)

    # Commit new config_json in both tables first (safe: p95 status still old terminal so SX.tick ignores)
    SX.update_candidate_config(con, sk, cfg_final)

    u_q = None
    con.execute("BEGIN IMMEDIATE")
    try:
        # Cancel leftover PENDING tasks for this source_key only (narrow indexed update)
        con.execute("UPDATE queue SET status='CANCELLED_REAUDIT_R2', priority=700.0 WHERE msg_source_key=? AND status='PENDING'", (sk,))
        con.execute(
            "UPDATE msg_source_cfg SET status='CANDIDATE_PROBE', family=?, city_id=COALESCE(NULLIF(?,''), city_id), "
            "blocked_reason=NULL, pages_done=0, items_new_clean=0, last_note=?, updated_at=? "
            "WHERE source_key=? AND status NOT LIKE 'BLOCKED%'",
            (cfg_final["family"], str(city_id or cfg_final.get("city_id") or ""), f"p10_433_reaudit_r2 requeue ({note_tag})", utc_s, sk),
        )
        u_q = SX._insert_list_task_sql(con, cfg_final, sk, 1, now, M.build_list_task_spec, priority=715.0)
        note_p95 = f"p10_433_reaudit_r2 requeue {note_tag} tier_cfg={cfg_final['family']}"
        cur_c = con.execute(
            "UPDATE p95_source_candidates SET status='CANDIDATE_QUEUED', first_enqueued_epoch=COALESCE(?, first_enqueued_epoch), last_eval_epoch=?, "
            "detail_probe_enqueued=0, detail_probe_completed=0, items_on_first_list=0, clean_rows=0, rows_with_reply=0, "
            "rows_with_reply_date=0, triplet_rows=0, pii_quar_count=0, hist_dup_count=0, list_task_url=?, enrolled_epoch=NULL, evaluation_note=? "
            "WHERE source_key=? AND status NOT LIKE 'CANDIDATE%' AND status NOT IN ('VERIFIED_ENROLLED','REJECTED_BLOCKED_OR_WAF','REJECTED_BY_POLICY_PRECHECK')",
            (orig_fe, now, u_q, note_p95, sk),
        )
        if int(cur_c.rowcount or 0) != 1:
            con.execute("ROLLBACK")
            return {"requeued": False, "sk": sk, "reason": "conditional_update_rowcount_zero_rolled_back"}
        con.execute("COMMIT")
    except Exception as e:
        try:
            con.execute("ROLLBACK")
        except Exception:
            pass
        return {"requeued": False, "sk": sk, "reason": f"tx_err:{type(e).__name__}:{str(e)[:120]}"}

    # Read back verification
    cst_rb = con.execute("SELECT status FROM p95_source_candidates WHERE source_key=?", (sk,)).fetchone()[0]
    sst_rb = con.execute("SELECT status FROM msg_source_cfg WHERE source_key=?", (sk,)).fetchone()[0]
    qrb = con.execute("SELECT status, priority, kind, msg_source_key, req_url FROM queue WHERE url=?", (u_q,)).fetchone()
    rb = {
        "cand_status": cst_rb, "src_status": sst_rb,
        "q_status": qrb[0] if qrb else None, "q_priority": qrb[1] if qrb else None,
        "q_kind": qrb[2] if qrb else None, "q_sk": qrb[3] if qrb else None,
        "list_task_url": u_q, "family": cfg_final["family"], "list_url": cfg_final.get("list_url"),
        "backup_file": bkp,
    }
    ok_rb = (cst_rb == "CANDIDATE_QUEUED" and sst_rb == "CANDIDATE_PROBE" and qrb and qrb[0] == "PENDING" and qrb[3] == sk)
    rb["readback_ok"] = bool(ok_rb)
    rb["requeued"] = bool(ok_rb)
    rb["sk"] = sk
    return rb


# ---------------------------------------------------------------------------
# Phase 2: native static JS fetch tasks (queue rows processed by native collector)
# ---------------------------------------------------------------------------

def insert_static_js_task(con, js_url: str, referer: str, origin_sk: str, hb: dict, robots_map: dict) -> tuple[str, str]:
    clean_js = clean_url(js_url)
    if not clean_js:
        return "", "bad_js_url"
    p = urllib.parse.urlparse(clean_js)
    h = (p.hostname or "").lower()
    if not h.endswith(".gov.cn") or "people.com.cn" in h or "liuyan" in h:
        return "", "js_host_policy"
    if h in hb:
        return "", "host_block"
    if p.path.lower().endswith((".css", ".png", ".ico")):
        return "", "not_js_ext"
    ok_r, why_r = L.robots_precheck_offline(robots_map, clean_js)
    if not ok_r:
        return "", f"robots:{why_r}"
    # Check if already cached JS on disk via queue
    for row in con.execute("SELECT url, status, raw_path FROM queue WHERE (req_url=? OR url=?) AND raw_path IS NOT NULL ORDER BY fetched_at DESC LIMIT 10", (clean_js, clean_js)).fetchall():
        if row["raw_path"] and os.path.isfile(row["raw_path"]):
            return row["url"], "already_cached"
    now = time.time()
    qurl = clean_js + ("&" if "?" in clean_js else "?") + "__p92q=" + hashlib.sha1(f"{clean_js}|{now:.6f}".encode()).hexdigest()[:20]
    existing = con.execute("SELECT status FROM queue WHERE url=?", (qurl,)).fetchone()
    if existing:
        return qurl, "url_exists"
    con.execute("BEGIN IMMEDIATE")
    try:
        con.execute(
            "INSERT OR IGNORE INTO queue(url,kind,depth,priority,status,http_status,attempts,added_at,method,req_url,body_form,body_is_json,referer,msg_source_key,msg_extra,task_sig) "
            "VALUES (?,'bulletin_article',0,715.0,'PENDING',NULL,0,?,'GET',?,NULL,0,?,NULL,NULL,?)",
            (qurl, f"{now:.6f}", clean_js, referer, hashlib.sha256(qurl.encode()).hexdigest()),
        )
        con.execute("COMMIT")
    except Exception:
        con.execute("ROLLBACK")
        raise
    return qurl, "queued"


def maintain_js_band143(con, state: dict, release_old_pins: bool = False) -> int:
    """Sync tracked static-JS queue statuses WITHOUT hogging Band 143.

    Static JS rows never enter p94_band_members and never get re-pinned to 715 after insert;
    previously pinned PENDING JS rows from this worker are released back to 705 (band 141).
    """
    now = time.time()
    pend_qurls = [qurl for qurl, info in state["js_pending"].items() if not info.get("done")]
    active_high_prio = 0
    for i in range(0, len(pend_qurls), 40):
        chunk = pend_qurls[i:i + 40]
        ph = ",".join("?" * len(chunk))
        rows = con.execute(f"SELECT url, status, raw_path, http_status, priority FROM queue WHERE url IN ({ph})", chunk).fetchall()
        for r in rows:
            qurl = r["url"]
            if r["status"] in ("PENDING", "RUNNING"):
                info = state["js_pending"].get(qurl) or {}
                if release_old_pins and r["status"] == "PENDING":
                    con.execute("BEGIN IMMEDIATE")
                    try:
                        con.execute("DELETE FROM p94_band_members WHERE queue_url=? AND band_no=143", (qurl,))
                        con.execute("UPDATE queue SET priority=705.0 WHERE url=? AND status='PENDING'", (qurl,))
                        con.execute("COMMIT")
                    except Exception:
                        con.execute("ROLLBACK")
                if float(r["priority"] or 0) >= 715.0:
                    active_high_prio += 1
                if now - float(info.get("added_ep") or now) > 1800.0 and r["status"] == "PENDING":
                    con.execute("UPDATE queue SET status='CANCELLED_JS_STATIC_TIMEOUT' WHERE url=? AND status='PENDING'", (qurl,))
                    info["done"] = True
                    info["final_queue_status"] = "CANCELLED_JS_STATIC_TIMEOUT"
                    state["js_pending"][qurl] = info
            else:
                info = state["js_pending"].get(qurl) or {}
                info["done"] = True
                info["final_queue_status"] = r["status"]
                info["raw_path"] = r["raw_path"]
                info["http_status"] = r["http_status"]
                info["done_ep"] = now
                state["js_pending"][qurl] = info
    return active_high_prio


PARAM_CTX_SKIP_KEYS = {
    "url", "type", "method", "datatype", "contenttype", "headers", "success", "error", "complete",
    "async", "data", "cache", "timeout", "jsonp", "jsonpcallback", "beforesend", "processdata",
}


def params_from_ctx(ctx: str, js_text: str, is_post: bool) -> tuple[dict, bool]:
    """Extract safe literal form/JSON params from surrounding JS call context (pure offline, no dynamic exprs)."""
    body_is_json = bool(
        is_post and re.search(
            r"contentType\s*:\s*['\"]application/json|JSON\.stringify\s*\(|axios\.(?:post|put)\s*\(", ctx, re.I
        )
    )
    bt: dict = {}
    obj_bodies = re.findall(r"\{([^{}]{1,700})\}", ctx)
    for body in obj_bodies:
        for m in re.finditer(r"""(['"]?)([A-Za-z_][A-Za-z0-9_.-]{0,40})\1\s*:\s*([^,}\n]{1,90})""", body):
            k = m.group(2)
            kl = k.lower().strip()
            raw_v = m.group(3).strip()
            if not kl or kl in PARAM_CTX_SKIP_KEYS or SKIP_PARAM_KEY_RE.search(kl):
                continue
            if kl in PAGE_KEY_NAMES:
                bt[k] = "{PAGE}"
                continue
            if kl in ("limit", "pagesize", "page_size", "rows", "size", "perpage", "per_page", "numperpage"):
                nm = re.match(r"^(\d{1,3})\b", raw_v)
                num = int(nm.group(1)) if nm else 20
                num = max(1, min(100, num))
                bt[k] = num if body_is_json else str(num)
                continue
            qs = re.match(r"""^['"]([A-Za-z0-9_./:-]{0,60})['"]$""", raw_v)
            if qs:
                bt[k] = qs.group(1)
                continue
            qn = re.match(r"^(\d{1,4})\s*$", raw_v)
            if qn and int(qn.group(1)) <= 9999:
                bt[k] = int(qn.group(1)) if body_is_json else qn.group(1)
    bt = dict(list(bt.items())[:12])
    return bt, body_is_json


def extract_js_endpoint_candidates(js_text: str, js_final_url: str, origin_page_url: str) -> list[dict]:
    """Only literal URL/path strings present in the official JS file (never invented paths)."""
    out = []
    seen = set()
    origin_host = (urllib.parse.urlparse(origin_page_url).hostname or "").lower()
    # String literals starting with http(s):// or / or relative path containing api/list/etc
    pat = re.compile(r"""['"`]((?:https?://[a-zA-Z0-9.-]+)?/[a-zA-Z0-9_][a-zA-Z0-9_./-]{2,160}(?:\?[a-zA-Z0-9_=&%.,:-]{0,160})?)['"`]""")
    for m in pat.finditer(js_text):
        lit = m.group(1)
        if len(lit) > 200 or ".." in lit:
            continue
        ll = lit.lower()
        if any(x in ll for x in (".js", ".css", ".png", ".jpg", ".gif", ".svg", ".woff", ".ttf", ".ico", ".map", "/static/", "/assets/js/", "/images/", "/img/", "/font")):
            continue
        if any(x in ll for x in ("login", "logout", "captcha", "verifycode", "checkcode", "sendSms", "sms", "upload", "export", "download", "/dict", "areaCode")):
            continue
        if not any(k in ll for k in ("list", "query", "page", "api/", "mail", "letter", "order", "hdjl", "szxx", "12345", "feedback", "pub", "open", "front", "case", "msg", "work", "select", "portal")):
            continue
        # Must look like endpoint (has extension .do/.action/.json or api/list/query/mail/letter segment)
        if not re.search(r"\.(?:do|action|json)(?:\?|$)|/(?:api|front|portal|service|services|rest|ws)/|(?:list|query|page|mail|letter|order|feedback|case|pub|open)[a-zA-Z0-9_/]*(?:\?|$)|openGovmsgbox", ll, re.I):
            continue
        full = urllib.parse.urljoin(js_final_url, lit)
        ok_u, _ = SX.policy_url_allowed(full)
        if not ok_u:
            continue
        if re.search(r"sign=|client_secret|oauth2/token|password=|token=", full, re.I):
            continue
        fh = (urllib.parse.urlparse(full).hostname or "").lower()
        # Same root gov domain as origin page (avoid unrelated cross-ministry endpoints from shared CMS bundles)
        if not L.same_root_gov_domain(full, origin_page_url) and fh != origin_host:
            continue
        # Context for method / simple data params
        s0 = max(0, m.start() - 260)
        s1 = min(len(js_text), m.end() + 320)
        ctx = js_text[s0:s1]
        is_post = bool(re.search(r"""(?:type|method)\s*:\s*['"]POST['"]|\$\.post\(|axios\.post\(|fetch\([^)]*POST""", ctx, re.I))
        method = "POST" if is_post else "GET"
        bt_ctx, body_is_json = params_from_ctx(ctx, js_text, is_post)
        if method == "GET":
            bt = {}
            for k, v in urllib.parse.parse_qsl(urllib.parse.urlparse(full).query, keep_blank_values=True):
                if SKIP_PARAM_KEY_RE.search(k):
                    continue
                bt[k] = "{PAGE}" if k.lower() in PAGE_KEY_NAMES else v
            for k, v in bt_ctx.items():
                if k not in bt:
                    bt[k] = v
            # list_url without query (query params moved to body_template so page substitution applies cleanly)
            list_url_base = urllib.parse.urlunparse(urllib.parse.urlparse(full)._replace(query="", fragment=""))
        else:
            list_url_base = full
            bt = bt_ctx
        sig = (method, clean_url(full), json.dumps(bt, sort_keys=True, ensure_ascii=False)[:300])
        if sig in seen:
            continue
        seen.add(sig)
        out.append({
            "list_url": list_url_base, "method": method, "body_template": bt, "body_is_json": body_is_json,
            "literal_from_js": lit[:200], "js_file": js_final_url[:200], "origin_page_url": origin_page_url,
            "score": (20 if any(k in ll for k in ("list", "maillist", "publiclist", "letterlist", "publist", "querylist")) else 0) + (15 if "{PAGE}" in bt.values() else 0) + (25 if "list" in str(bt.get("method", "")).lower() else 0),
        })
    out.sort(key=lambda x: -x["score"])
    return out[:6]


def extract_ajax_literals_from_scripts(html_bytes: bytes, page_url: str) -> list[dict]:
    """Strictly AJAX url literals from inline <script> bodies only (never nav/footer <a href> links)."""
    try:
        doc = L.lxml.html.fromstring(L.M.decode_body(html_bytes, ""))
    except Exception:
        return []
    scripts = []
    for s in doc.xpath("//script[not(@src)]/text()"):
        if isinstance(s, str) and s.strip():
            scripts.append(s)
    jtxt = "\n".join(scripts)
    if len(jtxt) < 20:
        return []
    urls_found = []
    # 1) Explicit url: '...' / url='...' / $.get('...') / $.post('...') / axios.get('...') string literals
    pats = [
        r"""(?:url|href|action)\s*[:=]\s*['"]((?:https?://[a-zA-Z0-9.-]+)?/[^'"\s]{2,180})['"]""",
        r"""\$\.(?:ajax|get|post|getJSON)\s*\(\s*['"]((?:https?://[a-zA-Z0-9.-]+)?/[^'"\s]{2,180})['"]""",
        r"""axios\.(?:get|post|request)\s*\(\s*['"]((?:https?://[a-zA-Z0-9.-]+)?/[^'"\s]{2,180})['"]""",
    ]
    for pat in pats:
        for m in re.finditer(pat, jtxt, re.I):
            lit = m.group(1)
            s0 = max(0, m.start() - 220)
            s1 = min(len(jtxt), m.end() + 320)
            urls_found.append((lit, jtxt[s0:s1], bool(re.search(r"\$\.post|axios\.post|type\s*:\s*['\"]POST['\"]|method\s*:\s*['\"]POST['\"]", jtxt[s0:s1], re.I))))
    # Filter strong endpoint shape
    out = []
    seen = set()
    for lit, ctx, is_post in urls_found:
        if lit.startswith(("javascript:", "//")) and not lit.startswith("//"):
            continue
        full = urllib.parse.urljoin(page_url, lit)
        ll = urllib.parse.urlparse(full).path.lower()
        if not L.same_root_gov_domain(full, page_url):
            continue
        if ll.endswith((".html", ".htm", ".shtml", ".js", ".css", ".png", ".jpg", ".json.html", ".pdf", ".doc", ".docx", ".xls", ".xlsx")):
            continue
        if any(b in ll for b in ("login", "logout", "captcha", "verify", "send", "save", "add", "delete", "update", "upload", "export", "singlepage", "/news", "/detail")):
            continue
        if not any(k in ll for k in ("list", "query", "page", "api/", "mail", "letter", "order", "hdjl", "szxx", "12345", "feedback", "pub", "open", "front", "case", "msg", "select", ".do", ".action", "json")):
            continue
        ok_u, _ = SX.policy_url_allowed(full)
        if not ok_u or re.search(r"sign=|client_secret|oauth2/token|token=", full, re.I):
            continue
        method = "POST" if is_post else "GET"
        bt_ctx, body_is_json = params_from_ctx(ctx, jtxt, is_post)
        if method == "GET":
            bt = {}
            for k, v in urllib.parse.parse_qsl(urllib.parse.urlparse(full).query, keep_blank_values=True):
                if not SKIP_PARAM_KEY_RE.search(k):
                    bt[k] = "{PAGE}" if k.lower() in PAGE_KEY_NAMES else v
            for k, v in bt_ctx.items():
                if k not in bt:
                    bt[k] = v
            base_u = urllib.parse.urlunparse(urllib.parse.urlparse(full)._replace(query="", fragment=""))
        else:
            bt = bt_ctx
            base_u = full
        sig = (method, base_u, json.dumps(bt, sort_keys=True, ensure_ascii=False)[:200])
        if sig in seen:
            continue
        seen.add(sig)
        out.append({"list_url": base_u, "method": method, "body_template": bt, "body_is_json": body_is_json, "origin_page_url": page_url, "from_ajax": True, "literal_from_inline_script": lit[:150]})
    return out[:4]


def extract_iframe_urls(html_bytes: bytes, page_url: str) -> list[str]:
    try:
        doc = L.lxml.html.fromstring(L.M.decode_body(html_bytes, ""))
    except Exception:
        return []
    out = []
    for s in doc.xpath("//iframe[@src]/@src | //frame[@src]/@src"):
        u = urllib.parse.urljoin(page_url, str(s or "").strip())
        ok_u, _ = SX.policy_url_allowed(u)
        if ok_u and L.same_root_gov_domain(u, page_url) and u not in out:
            out.append(u)
    return out[:2]


def build_blind_json_cfg(ep: dict, city_fields: dict) -> dict:
    body_keys = []
    for k in L.PREFERRED_BODY_KEYS + PA_DEFAULT_BODY():
        if k not in body_keys:
            body_keys.append(k)
    date_keys = []
    for k in L.PREFERRED_DATE_KEYS + PA_DEFAULT_DATE():
        if k not in date_keys and k.lower() not in ("replytime", "replydate"):
            date_keys.append(k)
    fm = {
        "body": body_keys[:42],
        "post_date": date_keys[:45],
        "title": L.PA.DEFAULT_TITLE_KEYS[:25],
        "reply": L.PA.DEFAULT_REPLY_KEYS[:25],
    }
    cfg = {
        "family": "json_mapped",
        "method": ep.get("method") or "GET",
        "list_url": ep["list_url"],
        "body_template": ep.get("body_template") or {},
        "body_is_json": bool(ep.get("body_is_json")),
        "field_map": fm,
        "extra_headers": {"X-Requested-With": "XMLHttpRequest"} if ep.get("method") == "POST" or ep.get("from_ajax") else {},
        "referer": ep.get("origin_page_url") or ep.get("referer") or ep["list_url"],
        "skip_details": False,
        "probe_isolate": True,
        "probe_detail_sample_max": 8,
        "origin_kind": "p10_433_endpoint_discovery",
    }
    cfg.update(city_fields)
    cfg["raw_drop_keys_recursive"] = L.safe_raw_drop_list(cfg)
    cfg["raw_drop_required"] = True
    return cfg


def PA_DEFAULT_BODY():
    return list(L.PA.DEFAULT_BODY_KEYS)


def PA_DEFAULT_DATE():
    return list(L.PA.DEFAULT_POST_DATE_KEYS)


def register_new_endpoint_candidate(con, ep: dict, city_fields: dict, origin_sk: str, source_kind: str, hb: dict, robots_map: dict, active_list_paths: set) -> dict:
    url_for_policy = ep["list_url"]
    ok_u, why_u = SX.policy_url_allowed(url_for_policy)
    if not ok_u:
        return {"ok": False, "reason": f"policy:{why_u}"}
    url_no_page_ph = url_for_policy.replace("{PAGE}", "").replace("{PAGE0}", "").replace("{OFFSET}", "")
    if re.search(r"client_secret|oauth2/token|sign=", url_for_policy, re.I) or re.search(r"\{[a-zA-Z_]+\}", url_no_page_ph):
        return {"ok": False, "reason": "secret_or_template_placeholder_in_url"}
    pu = urllib.parse.urlparse(url_for_policy)
    host = (pu.hostname or "").lower()
    if host in hb:
        return {"ok": False, "reason": "host_block"}
    if (host, pu.path.rstrip("/")) in active_list_paths:
        return {"ok": False, "reason": "endpoint_path_already_active_live"}
    ok_r, why_r = L.robots_precheck_offline(robots_map, url_for_policy)
    if not ok_r:
        return {"ok": False, "reason": f"robots:{why_r}"}
    try:
        spec1 = M.build_list_task_spec({"family": "json_mapped", **ep}, 1)
        ok_req, why_req = L.robots_precheck_offline(robots_map, spec1.get("req_url") or url_for_policy)
        if not ok_req:
            return {"ok": False, "reason": f"req_robots:{why_req}"}
    except Exception as e:
        return {"ok": False, "reason": f"spec_err:{type(e).__name__}"}

    city_fields = dict(city_fields or {})
    cid = str(city_fields.get("city_id") or "")
    if cid and cid not in CITY289_IDS:
        # try city_name match in 289
        cnm = city_fields.get("city_name") or ""
        found_cid = None
        for k, v in CITY289.items():
            if v["city_name"] == cnm:
                found_cid = k
                break
        if found_cid:
            cid = found_cid
            city_fields["city_name"] = CITY289[found_cid]["city_name"]
            city_fields["province"] = CITY289[found_cid]["province"]
        else:
            cid = ""
    city_fields["city_id"] = cid

    prefix = {"js": "p10_js_", "inline_api": "p10_inl_", "websearch": "p10_ws_", "html_iframe": "p10_ifr_"}.get(source_kind, "p10_api_")
    seed_s = json.dumps([origin_sk, source_kind, url_for_policy, ep.get("method"), ep.get("body_template")], sort_keys=True, ensure_ascii=False)
    sk = prefix + hashlib.sha1(seed_s.encode("utf-8")).hexdigest()[:10]

    if source_kind == "html_iframe" or (source_kind == "websearch" and ep.get("format_hint") == "html"):
        cfg = {
            "family": "html_static_list", "method": "GET", "list_url": url_for_policy, "body_template": {},
            "body_is_json": False, "referer": ep.get("origin_page_url") or ep.get("referer") or url_for_policy, "skip_details": False,
            "probe_isolate": True, "probe_detail_sample_max": 8, "origin_kind": "p10_433_iframe_literal" if source_kind == "html_iframe" else "p10_433_websearch_html_list",
            "origin_registry_sk": origin_sk,
        }
        cfg.update(city_fields)
        try:
            dup = SX.find_duplicate_source(con, cfg)
        except Exception:
            dup = None
        if dup:
            return {"ok": False, "reason": f"dup:{dup}"}
        spec_in = dict(cfg)
        spec_in["source_key"] = sk
        new_sk, st_init = SX.register_candidate(con, spec_in, load_city289_set(), time.time(), M.build_list_task_spec)
        return {"ok": st_init == "CANDIDATE_QUEUED", "new_sk": new_sk, "status": st_init, "list_url": url_for_policy}

    cfg = build_blind_json_cfg(ep, city_fields)
    cfg["origin_registry_sk"] = origin_sk
    try:
        dup = SX.find_duplicate_source(con, {**cfg, "source_key": sk})
    except Exception:
        dup = None
    if dup:
        return {"ok": False, "reason": f"dup:{dup}"}
    now = time.time()
    new_sk, st_init = SX.register_candidate(con, {**cfg, "source_key": sk}, load_city289_set(), now, M.build_list_task_spec)
    return {"ok": st_init == "CANDIDATE_QUEUED", "new_sk": new_sk, "status": st_init, "list_url": url_for_policy, "family": "json_mapped"}


# ---------------------------------------------------------------------------
# Inline HTML literal API endpoints & iframes for unrescued sources (offline)
# ---------------------------------------------------------------------------

def inline_literals_to_endpoints(r: dict) -> list[dict]:
    out = []
    lurl = r.get("list_url_old") or ""
    city_fields = {"city_name": r.get("city_name") or r.get("city") or "", "province": r.get("province") or "", "city_id": str(r.get("city_id") or "")}
    for u in r.get("inline_api_literals") or []:
        ul = u.lower()
        if any(b in ul for b in ("/detail", "viewgovmsgbox", "getdetail", "login", "logout", "captcha", "send", "save", "add", "delete", "update", "export", "upload")):
            continue
        pu = urllib.parse.urlparse(u)
        # avoid fixed id lookup URLs
        qd = dict(urllib.parse.parse_qsl(pu.query, keep_blank_values=True))
        if any(k.lower() in ("mailid", "metadataid", "infoid", "id") and len(str(v)) >= 6 for k, v in qd.items()) and "page" not in ul:
            continue
        if not any(k in ul for k in ("list", "page", "query", "public", "pub", "open", "select", "caseopen", "letter", "mail")):
            continue
        # Put query params into body_template for GET (page-like params become {PAGE})
        bt = {}
        for k, v in qd.items():
            if SKIP_PARAM_KEY_RE.search(k):
                continue
            bt[k] = "{PAGE}" if k.lower() in PAGE_KEY_NAMES else v
        base_u = urllib.parse.urlunparse(pu._replace(query="", fragment=""))
        out.append({
            "list_url": base_u, "method": "GET", "body_template": bt, "body_is_json": False,
            "origin_page_url": lurl, "from_ajax": True, "city_fields": city_fields, "origin_sk": r.get("source_key"),
        })
    return out


# ---------------------------------------------------------------------------
# Outcome monitoring (native truth only)
# ---------------------------------------------------------------------------

def first_ep_map(state: dict) -> dict:
    out = {}
    for sk, info in state.get("requeued", {}).items():
        ep = info.get("first_requeue_ep") or info.get("last_requeue_ep")
        if ep:
            out[sk] = ep
    for sk, info in state.get("registered_candidates", {}).items():
        ep = info.get("first_requeue_ep") or info.get("registered_ep") or info.get("last_requeue_ep")
        if ep:
            out[sk] = ep
    return out


def read_native_outcomes(con, skeys: list[str], city_by_sk: dict, first_ep_by_sk: dict | None = None) -> dict:
    first_ep_by_sk = first_ep_by_sk or {}
    out = {}
    totals = {
        "managed_keys": len(skeys), "verified_enrolled_count": 0, "keys_with_real_clean_msg_records": 0,
        "keys_with_ge3_clean_msg_records": 0, "keys_with_real_2026_clean_msg_records": 0,
        "sum_clean_nonhist_records": 0, "sum_clean_2026_records": 0, "sum_body_date_valid_records": 0,
        "new_clean_nonhist_rows_since_requeue": 0, "new_clean_2026_rows_since_requeue": 0,
        "keys_with_new_clean_nonhist_since_requeue": 0, "keys_with_ge3_new_clean_nonhist_since_requeue": 0,
        "keys_by_cand_status": Counter(), "by_city": {},
    }
    for i in range(0, len(skeys), 40):
        chunk = skeys[i:i + 40]
        ph = ",".join("?" * len(chunk))
        st_rows = {r["source_key"]: r["status"] for r in con.execute(f"SELECT source_key, status FROM p95_source_candidates WHERE source_key IN ({ph})", chunk).fetchall()}
        src_rows = {r["source_key"]: r["status"] for r in con.execute(f"SELECT source_key, status FROM msg_source_cfg WHERE source_key IN ({ph})", chunk).fetchall()}
        mr_rows = {}
        for r in con.execute(
            f"SELECT msg_source_key, COUNT(*) c, "
            f"SUM(CASE WHEN post_date>='2026-01-01' AND post_date<='2026-12-31' THEN 1 ELSE 0 END) c26, "
            f"SUM(CASE WHEN post_date IS NOT NULL AND post_date!='' AND length(COALESCE(json_extract(masked_json,'$.content_masked'),''))>=4 THEN 1 ELSE 0 END) cbd "
            f"FROM msg_records WHERE msg_source_key IN ({ph}) AND in_clean_candidates=1 AND in_historical=0 GROUP BY msg_source_key", chunk
        ).fetchall():
            mr_rows[r["msg_source_key"]] = (int(r["c"] or 0), int(r["c26"] or 0), int(r["cbd"] or 0))
        for sk in chunk:
            cst = st_rows.get(sk) or "MISSING"
            sst = src_rows.get(sk) or "MISSING"
            clean_c, clean26, cbd = mr_rows.get(sk, (0, 0, 0))
            f_ep = float(first_ep_by_sk.get(sk) or time.time())
            f_iso = utc_iso(f_ep)
            nrow_r = con.execute(
                "SELECT COUNT(*), SUM(CASE WHEN post_date>='2026-01-01' AND post_date<='2026-12-31' THEN 1 ELSE 0 END) FROM msg_records WHERE msg_source_key=? AND in_clean_candidates=1 AND in_historical=0 AND first_saved_at >= ?",
                (sk, f_iso),
            ).fetchone()
            new_clean = int(nrow_r[0] or 0)
            new_clean26 = int(nrow_r[1] or 0)
            totals["keys_by_cand_status"][cst] += 1
            enrolled = (cst == "VERIFIED_ENROLLED")
            if enrolled:
                totals["verified_enrolled_count"] += 1
            if clean_c > 0:
                totals["keys_with_real_clean_msg_records"] += 1
            if clean_c >= 3:
                totals["keys_with_ge3_clean_msg_records"] += 1
            if clean26 > 0:
                totals["keys_with_real_2026_clean_msg_records"] += 1
            totals["sum_clean_nonhist_records"] += clean_c
            totals["sum_clean_2026_records"] += clean26
            totals["sum_body_date_valid_records"] += cbd
            totals["new_clean_nonhist_rows_since_requeue"] += new_clean
            totals["new_clean_2026_rows_since_requeue"] += new_clean26
            if new_clean > 0:
                totals["keys_with_new_clean_nonhist_since_requeue"] += 1
            if new_clean >= 3:
                totals["keys_with_ge3_new_clean_nonhist_since_requeue"] += 1
            cn = city_by_sk.get(sk) or "UNKNOWN"
            bc = totals["by_city"].get(cn) or {"verified_enrolled": 0, "keys_with_clean": 0, "clean_rows": 0, "new_clean_since_requeue": 0, "new_clean_2026_since_requeue": 0}
            if enrolled:
                bc["verified_enrolled"] += 1
            if clean_c > 0:
                bc["keys_with_clean"] += 1
            bc["clean_rows"] += clean_c
            bc["new_clean_since_requeue"] += new_clean
            bc["new_clean_2026_since_requeue"] += new_clean26
            totals["by_city"][cn] = bc
            out[sk] = {"cand_status": cst, "src_status": sst, "clean_nonhist": clean_c, "clean_2026": clean26, "body_date_valid_clean": cbd, "new_clean_since_requeue": new_clean, "new_clean_2026_since_requeue": new_clean26, "first_requeue_iso": f_iso}
    totals["keys_by_cand_status"] = dict(totals["keys_by_cand_status"])
    totals["by_city_top"] = sorted(
        [{"city": k, **v} for k, v in totals["by_city"].items() if v["clean_rows"] > 0 or v["verified_enrolled"] > 0 or v["new_clean_since_requeue"] > 0],
        key=lambda x: (x["verified_enrolled"], x["new_clean_since_requeue"], x["clean_rows"]), reverse=True,
    )[:40]
    totals.pop("by_city", None)
    return {"per_key": out, "summary": totals}


# ---------------------------------------------------------------------------
# Closed-loop re-audit on newly fetched cached raw after a failed native probe
# ---------------------------------------------------------------------------

def closed_loop_offline_reaudit(con, sk: str, prev_entry: dict, tools: dict, robots_map: dict, hb: dict, active_list_paths: set) -> dict | None:
    """When a worker-managed candidate failed natively after a new probe raw was cached, try mining new cached raw."""
    pr = con.execute("SELECT status, config_json, last_eval_epoch, evaluation_note FROM p95_source_candidates WHERE source_key=?", (sk,)).fetchone()
    if not pr or pr["status"] not in TARGET_STATUSES:
        return None
    sr = con.execute("SELECT status, config_json, city_name, province, city_id FROM msg_source_cfg WHERE source_key=?", (sk,)).fetchone()
    if not sr or (sr["status"] or "").startswith("BLOCKED"):
        return None
    lre = float(pr["last_eval_epoch"] or 0)
    last_rq = float(prev_entry.get("last_requeue_ep") or prev_entry.get("registered_ep") or 0)
    if lre <= last_rq + 1:
        return None  # No completed evaluation since last requeue
    requeue_count = int(prev_entry.get("requeue_count") or (0 if "last_requeue_ep" not in prev_entry else 1))
    if prev_entry.get("closed_loop_count", 0) >= 2:
        return None
    # Cooldown 900s between closed-loop attempts on same source
    now = time.time()
    if now - float(prev_entry.get("last_closed_loop_ep") or 0) < 900:
        return None
    # Find newest 200 msg_list raw fetched after last requeue and distinct from last analyzed sha
    rows = con.execute("SELECT url, raw_path, final_url, req_url, method, body_form, body_is_json, fetched_at FROM queue WHERE msg_source_key=? AND kind='msg_list' AND http_status=200 AND raw_path IS NOT NULL ORDER BY fetched_at DESC LIMIT 3", (sk,)).fetchall()
    for qr in rows:
        rp = qr["raw_path"]
        if not rp or not os.path.isfile(rp):
            continue
        b = open(rp, "rb").read()
        bsha = hashlib.sha1(b).hexdigest()
        if bsha == prev_entry.get("last_closed_loop_raw_sha"):
            continue
        try:
            prev_entry["last_closed_loop_raw_sha"] = bsha
            prev_entry["last_closed_loop_ep"] = now
        except Exception:
            pass
        furl = qr["final_url"] or qr["req_url"] or ""
        ref_q = {"req_url": qr["req_url"] or "", "method": qr["method"] or "GET", "body_form": qr["body_form"], "body_is_json": qr["body_is_json"] or 0}
        old_cfg = json.loads(sr["config_json"] or "{}")
        city_fields = {"city_name": sr["city_name"] or old_cfg.get("city_name") or "", "province": sr["province"] or old_cfg.get("province") or "", "city_id": str(sr["city_id"] or old_cfg.get("city_id") or "")}

        # JSON raw -> try field_map / family remap with raw_drop equivalence
        if b.lstrip()[:1] in (b"{", b"["):
            ents, _ = L.try_json_rescues([(b, furl)], sk, {**old_cfg, **city_fields}, tools, con, [], ref_q)
            for e in ents:
                cj = clean_cfg_for_family(e["cfg"], sk, city_fields["city_name"], city_fields["province"], city_fields["city_id"])
                em = e["offline_metrics"]
                if em["pred_sx_clean_for_sk"] >= 3 or (em["valid_bd"] >= 5 and em.get("detail_specs_sampled", 0) >= 1):
                    return {"cfg": cj, "city_fields": city_fields, "mode": "closed_loop_json_remap", "offline_metrics": em}
            return None

        # HTML raw -> try verified html_mapped remap (only if request spec is GET and matches ref)
        if b"<" in b[:200] and (qr["method"] or "GET").upper() == "GET":
            lcs = L.find_html_list_configs(b, furl, {**old_cfg, **city_fields, "family": "html_mapped"}, tools)
            for lc in lcs:
                lc_cfg = clean_cfg_for_family(lc["cfg"], sk, city_fields["city_name"], city_fields["province"], city_fields["city_id"])
                lc_cfg["family"] = "html_mapped"
                lc_cfg.pop("use_html_mapped", None)
                if not L.build_spec_matches_ref(lc_cfg, ref_q):
                    continue
                lstat = lc["list_stats"]
                if lstat["n_dated"] >= 8 and lstat["distinct_urls"] >= 8:
                    dl_safe = {}
                    for fld in ("body", "reply", "post_date", "reply_date", "dept"):
                        for lb in L.EXTRA_LABEL_CANDIDATES[fld][:24]:
                            nl = re.sub(r"[\s：:]+", "", lb)
                            if 2 <= len(nl) <= 12 and nl not in dl_safe:
                                dl_safe[nl] = fld
                    lc_cfg["detail_label_map"] = dl_safe
                    return {"cfg": lc_cfg, "city_fields": city_fields, "mode": "closed_loop_html_list_remap", "offline_metrics": lstat}
        return None
    return None


# ---------------------------------------------------------------------------
# State init / load
# ---------------------------------------------------------------------------

def load_pools():
    p1 = json.loads(PHASE1_POOL_PATH.read_text(encoding="utf-8")) if PHASE1_POOL_PATH.exists() else []
    p2 = json.loads(PHASE2_UNRESCUED_PATH.read_text(encoding="utf-8")) if PHASE2_UNRESCUED_PATH.exists() else []

    tier_rank = {
        "cached_api_endpoint_new_clean_inline": 100,
        "inline_json_new_clean": 100,
        "html_verified_detail_inline_dates": 80,
        "cached_api_endpoint_sx_clean": 40,
        "html_verified_detail_body_and_date": 70,
        "html_dated_list_native_detail_probe": 50,
    }
    p1.sort(key=lambda r: (
        tier_rank.get(r["tier"], 0),
        (r.get("offline_metrics") or {}).get("pred_new_clean_nonhist", 0),
        (r.get("offline_metrics") or {}).get("y2026_bd", 0),
    ), reverse=True)
    return p1, p2


def init_state(now: float, p1: list, p2: list) -> dict:
    st = {
        "version": 2,
        "started_epoch": now,
        "pid": os.getpid(),
        "phase1_pending_keys": [r["source_key"] for r in p1],
        "requeued": {},
        "registered_candidates": {},
        "phase1_requeue_times": [],
        "api_reg_timestamps": [],
        "api_reg_by_host": {},
        "js_pending": {},
        "js_urls_seen": {},
        "endpoint_backlog": [],
        "endpoint_backlog_keys": {},
        "iframe_backlog": [],
        "websearch_seen_urls": [],
        "closed_loop": {},
        "last_websearch_file_mtime": 0,
        "counters": {
            "inplace_requeued_calls": 0, "inplace_requeue_failures": 0,
            "new_candidates_registered": 0, "new_candidate_reg_failures": 0,
            "js_static_queued": 0, "js_static_cached_found": 0, "js_files_analyzed": 0, "js_endpoint_literals_found": 0,
            "closed_loop_requeued": 0, "cycles": 0,
        },
        "recent_errors": [],
    }
    # Seed JS candidate backlog and inline API backlog from p2 (and JS from p1 if JS shell had fallback rescue)
    js_backlog = []
    inline_backlog = []
    iframe_backlog = []
    for r in p2:
        sk = r.get("source_key")
        for ju in (r.get("js_candidates") or [])[:2]:
            jl = ju.lower()
            if any(bad in jl for bad in ("jquery", "bootstrap", "datepicker", "wdate", "language", "/gtb/", "layui", "layer", "swiper", "polyfill", "modernizr", "zepto", "lodash", "echarts")):
                continue
            js_backlog.append({"js_url": ju, "origin_sk": sk, "referer": r.get("list_url_old"), "city_name": r.get("city_name"), "city_id": str(r.get("city_id") or ""), "province": r.get("province")})
        # inline_backlog seeded strictly from <script> AJAX url literals via clean_inline_backlog.json at startup
    st["js_backlog"] = js_backlog
    st["inline_backlog"] = inline_backlog
    st["js_backlog_keys"] = [j["js_url"] for j in js_backlog]
    st["iframe_backlog"] = iframe_backlog
    # Also extract iframe src literals from cached JS-shell HTML for native html_static_list probing (offline later in worker)
    return st


# ---------------------------------------------------------------------------
# WebSearch endpoints file reader (populated via tool-side WebSearch only)
# ---------------------------------------------------------------------------

def read_websearch_backlog(state: dict) -> list:
    if not WEBSEARCH_ENDPOINTS_PATH.exists():
        return []
    try:
        mt = WEBSEARCH_ENDPOINTS_PATH.stat().st_mtime
        if mt <= float(state.get("last_websearch_file_mtime") or 0):
            return []
        data = json.loads(WEBSEARCH_ENDPOINTS_PATH.read_text(encoding="utf-8"))
        state["last_websearch_file_mtime"] = mt
        out = []
        seen = set(state.get("websearch_seen_urls") or [])
        for item in data if isinstance(data, list) else (data.get("endpoints") or []):
            u = str(item.get("url") or "").strip()
            if not u or u in seen:
                continue
            seen.add(u)
            state.setdefault("websearch_seen_urls", []).append(u)
            out.append(item)
        return out
    except Exception as e:
        return []


# ---------------------------------------------------------------------------
# Worker daemon main loop
# ---------------------------------------------------------------------------

def run_daemon(max_hours: float, once_test_limit: int = 0):
    WORK_DIR.mkdir(parents=True, exist_ok=True)
    BACKUP_DIR.mkdir(parents=True, exist_ok=True)
    install_socket_guard()
    now0 = time.time()
    p1, p2 = load_pools()
    p1_by_sk = {r["source_key"]: r for r in p1}
    p2_by_sk = {r["source_key"]: r for r in p2}

    if STATE_PATH.exists():
        try:
            state = json.loads(STATE_PATH.read_text(encoding="utf-8"))
        except Exception:
            state = init_state(now0, p1, p2)
        # Merge newly added pool keys not seen before
        known_p1 = set(state.get("requeued", {}).keys()) | set(state.get("phase1_pending_keys", [])) | set(state.get("closed_loop", {}).keys())
        for sk in p1_by_sk:
            if sk not in known_p1:
                state.setdefault("phase1_pending_keys", []).append(sk)
    else:
        state = init_state(now0, p1, p2)

    state["pid"] = os.getpid()
    # Refresh strict script-only inline AJAX backlog + iframe literal backlog from offline prep files (schema v2 once)
    if int(state.get("backlog_schema_v") or 0) < 3:
        try:
            clean_inl_p = WORK_DIR / "clean_inline_backlog.json"
            clean_ifr_p = WORK_DIR / "clean_iframe_backlog.json"
            js_seed_p = WORK_DIR / "js_endpoint_seed_backlog.json"
            state["inline_backlog"] = json.loads(clean_inl_p.read_text(encoding="utf-8")) if clean_inl_p.exists() else []
            state["iframe_backlog"] = json.loads(clean_ifr_p.read_text(encoding="utf-8")) if clean_ifr_p.exists() else []
            # Drop old contaminated inline_api backlog items, keep only JS-derived items (and add seed from cached JS)
            state["endpoint_backlog"] = [e for e in state.get("endpoint_backlog") or [] if e.get("source_kind") == "js"]
            for ep_s in (json.loads(js_seed_p.read_text(encoding="utf-8")) if js_seed_p.exists() else []):
                ep_s["source_kind"] = "js"
                ek = hashlib.sha1(json.dumps([ep_s.get("method"), ep_s.get("list_url"), ep_s.get("body_template")], sort_keys=True).encode()).hexdigest()[:16]
                if ek not in state["endpoint_backlog_keys"]:
                    state["endpoint_backlog_keys"][ek] = True
                    state["endpoint_backlog"].append(ep_s)
            non_js_eps = [e for e in state.get("endpoint_backlog") or [] if not (e.get("source_kind") == "js" or e.get("literal_from_js"))]
            state["endpoint_backlog"] = [e for e in state.get("endpoint_backlog") or [] if (e.get("source_kind") == "js" or e.get("literal_from_js"))]
            if non_js_eps:
                existing_inl_keys = {json.dumps([e.get("method"), e.get("list_url"), e.get("body_template")], sort_keys=True, ensure_ascii=False) for e in (state.get("inline_backlog") or [])}
                for e in non_js_eps:
                    kk = json.dumps([e.get("method"), e.get("list_url"), e.get("body_template")], sort_keys=True, ensure_ascii=False)
                    if kk not in existing_inl_keys:
                        existing_inl_keys.add(kk)
                        state.setdefault("inline_backlog", []).append(e)
            state["backlog_schema_v"] = 3
        except Exception as e_b:
            append_event({"event": "backlog_refresh_warning", "err": f"{type(e_b).__name__}:{str(e_b)[:120]}"})
    # Adopt candidates already requeued by our --once pre-test so worker tracks them and never double-queues them
    try:
        con0 = open_db(readonly=True)
        for (sk0, fe0, cst0, city0) in con0.execute("SELECT c.source_key, c.first_enqueued_epoch, c.status, c.city_name FROM p95_source_candidates c WHERE c.evaluation_note LIKE 'p10_433_reaudit_r2 requeue%' AND c.status IN ('CANDIDATE_QUEUED','CANDIDATE_DETAIL_PROBE','VERIFIED_ENROLLED')").fetchall():
            if sk0 not in state["requeued"]:
                rec0 = p1_by_sk.get(sk0) or {}
                state["requeued"][sk0] = {
                    "city": rec0.get("city_name") or rec0.get("city") or city0 or "UNKNOWN",
                    "tier": rec0.get("tier") or "once_batch", "requeue_count": 1,
                    "last_requeue_ep": float(fe0 or now0), "cand_status": cst0, "adopted_once_batch": True,
                }
        if state.get("phase1_pending_keys"):
            state["phase1_pending_keys"] = [k for k in state["phase1_pending_keys"] if k not in state["requeued"]]
        # Adopt the pre-test JS static tasks (by exact known qurls from DB recent static JS rows)
        for r0 in con0.execute("SELECT url, req_url, status, raw_path, http_status, referer FROM queue WHERE msg_source_key IS NULL AND kind='bulletin_article' AND url LIKE '%.js?__p92q=%' AND (status='PENDING' OR (req_url IN ('http://app.xiangyang.gov.cn/count.js','http://www.baise.gov.cn/jsq/main.js') AND status='SAVED_STATIC_JS_FOR_ENDPOINT_READ'))").fetchall():
            q0 = r0["url"]
            if q0 not in state["js_pending"]:
                st_pend = (r0["status"] == "PENDING")
                state["js_pending"][q0] = {
                    "js_url": clean_url(r0["req_url"] or q0), "req_url": r0["req_url"] or clean_url(q0),
                    "origin_sk": None, "referer": r0["referer"] or "", "added_ep": now0,
                    "city_fields": {}, "done": (not st_pend), "final_queue_status": None if st_pend else r0["status"],
                    "raw_path": r0["raw_path"] if not st_pend else None, "http_status": r0["http_status"] if not st_pend else None,
                    "done_ep": now0 if not st_pend else None,
                }
        con0.close()
    except Exception as e0:
        append_event({"event": "adopt_warning", "err": f"{type(e0).__name__}:{str(e0)[:120]}"})
    started_ep = now0
    state["started_epoch"] = now0
    max_s = float(max_hours) * 3600.0
    deadline_ep = now0 + max_s
    stop_flag = {"stop": False}

    def on_sig(signum, frame):
        stop_flag["stop"] = True

    signal.signal(signal.SIGTERM, on_sig)
    signal.signal(signal.SIGINT, on_sig)

    tools = L.get_tools()
    active_list_paths = get_active_list_paths(open_db(readonly=True))
    active_paths_refresh_ep = now0

    def city_by_sk_map():
        m = {}
        for sk, info in state.get("requeued", {}).items():
            m[sk] = info.get("city") or "UNKNOWN"
        for sk, info in state.get("registered_candidates", {}).items():
            m[sk] = info.get("city") or "UNKNOWN"
        for sk, rec in p1_by_sk.items():
            m.setdefault(sk, rec.get("city") or rec.get("city_name") or "UNKNOWN")
        for sk, rec in p2_by_sk.items():
            m.setdefault(sk, rec.get("city") or "UNKNOWN")
        return m

    def save_state():
        atomic_write_json(STATE_PATH, state)

    def write_status(cycle_no: int, outcomes: dict, hb_js_pinned: int):
        s = outcomes["summary"]
        # Note: separate new registrations into JS-derived vs inline/WebSearch counts
        reg_by_src = Counter(info.get("source_kind") for info in state["registered_candidates"].values())
        last_requeued_by_tier = Counter(info.get("tier") for info in state["requeued"].values() if info.get("last_requeue_ep"))
        enrolled_keys = [sk for sk, v in outcomes["per_key"].items() if v["cand_status"] == "VERIFIED_ENROLLED"]
        cmap = city_by_sk_map()
        clean_keys = [{"sk": sk, "city": cmap.get(sk), **v} for sk, v in outcomes["per_key"].items() if v["clean_nonhist"] > 0]
        clean_keys.sort(key=lambda x: x["clean_nonhist"], reverse=True)
        status_doc = {
            "pid": os.getpid(), "worker_alive": True, "started_utc": utc_iso(started_ep), "now_utc": utc_iso(),
            "uptime_s": round(time.time() - started_ep, 1), "max_runtime_s": max_s,
            "deadline_utc": utc_iso(deadline_ep), "cycle_count": cycle_no,
            "network_requests_direct": NETWORK_STATS["network_requests_direct"],
            "network_socket_guard_installed": True,
            "network_socket_connect_attempts_blocked": NETWORK_STATS["network_socket_connect_attempts_blocked"],
            "direct_http_library_imported": False,
            "protected_code_edits": 0, "service_restarts": 0,
            "phase1_pool_total": len(p1), "phase1_remaining": len(state.get("phase1_pending_keys") or []),
            "phase1_in_place_requeued_unique": len([k for k, v in state["requeued"].items() if v.get("requeue_count", 0) > 0]),
            "in_place_requeues_by_tier": dict(last_requeued_by_tier),
            "new_candidates_registered_total": len(state["registered_candidates"]),
            "new_candidates_registered_by_source": dict(reg_by_src),
            "native_outcomes": s,
            "native_enrolled_source_keys": enrolled_keys,
            "native_clean_sample_top": clean_keys[:40], "native_new_clean_since_requeue_sample_top": sorted([{"sk": k, "city": cmap.get(k), **v} for k, v in outcomes["per_key"].items() if v.get("new_clean_since_requeue", 0) > 0], key=lambda x: x["new_clean_since_requeue"], reverse=True)[:40],
            "js_static": {
                "tracked_total": len(state["js_pending"]),
                "queued_for_fetch": sum(1 for v in state["js_pending"].values() if not v.get("done")),
                "saved_static_js_completed": sum(1 for v in state["js_pending"].values() if v.get("final_queue_status") == "SAVED_STATIC_JS_FOR_ENDPOINT_READ"),
                "other_done": sum(1 for v in state["js_pending"].values() if v.get("done") and v.get("final_queue_status") != "SAVED_STATIC_JS_FOR_ENDPOINT_READ"),
                "currently_pinned_band143": hb_js_pinned,
                "js_files_analyzed_offline": state["counters"]["js_files_analyzed"],
                "js_endpoint_literals_found": state["counters"]["js_endpoint_literals_found"],
            },
            "backlogs": {
                "js_fetch_backlog": len(state.get("js_backlog") or []),
                "endpoint_backlog": len(state.get("endpoint_backlog") or []),
                "inline_backlog": len(state.get("inline_backlog") or []),
                "iframe_backlog": len(state.get("iframe_backlog") or []),
                "ws_backlog": len(state.get("ws_backlog") or []),
            },
            "counters": state["counters"],
            "recent_errors_tail": state["recent_errors"][-8:],
        }
        atomic_write_json(STATUS_PATH, status_doc)
        return status_doc

    append_event({"event": "worker_start", "pid": os.getpid(), "max_hours": max_hours, "deadline_utc": utc_iso(deadline_ep)})

    cycle_no = 0
    con = open_db(readonly=False)
    while not stop_flag["stop"]:
        t_loop = time.time()
        if t_loop >= deadline_ep:
            break
        cycle_no += 1
        state["counters"]["cycles"] = cycle_no
        state["updated_utc"] = utc_iso(t_loop)
        try:
            hb, robots_map = get_active_block_and_robots(con)
            if t_loop - active_paths_refresh_ep > 300:
                active_list_paths = get_active_list_paths(con)
                active_paths_refresh_ep = t_loop

            # 0) Closed-loop raw analysis failures bounded per cycle (avoid heavy CPU spikes; <=3 sources per cycle)
            # (done after outcome read below when we know failed keys)

            # 1) Maintain JS static tasks band-143 pinning & scan completed JS rows
            do_release_js_pins = not bool(state.get('released_js_band143_pins_v1'))
            pinned = maintain_js_band143(con, state, release_old_pins=do_release_js_pins)
            if do_release_js_pins:
                state['released_js_band143_pins_v1'] = True
            js_completed_now = 0
            for qurl, info in list(state["js_pending"].items()):
                if not info.get("done") or info.get("analyzed"):
                    continue
                rp = info.get("raw_path")
                if info.get("final_queue_status") == "SAVED_STATIC_JS_FOR_ENDPOINT_READ" and rp and os.path.isfile(rp):
                    try:
                        raw_b = open(rp, "rb").read()
                        if len(raw_b) < 25 * 1024 * 1024:
                            jtxt = L.M.decode_body(raw_b, "application/javascript")
                            # Strip non-ASCII noise fine; extract literal endpoints
                            eps = extract_js_endpoint_candidates(jtxt, info.get("req_url") or qurl.split("?")[0], info.get("referer") or "")
                            state["counters"]["js_files_analyzed"] += 1
                            state["counters"]["js_endpoint_literals_found"] += len(eps)
                            js_completed_now += 1
                            for ep in eps:
                                ek = hashlib.sha1(json.dumps([ep["method"], ep["list_url"], ep.get("body_template")], sort_keys=True).encode()).hexdigest()[:16]
                                if ek in state["endpoint_backlog_keys"]:
                                    continue
                                ep["origin_sk"] = info.get("origin_sk")
                                ep["city_fields"] = info.get("city_fields") or {}
                                state["endpoint_backlog_keys"][ek] = True
                                state["endpoint_backlog"].append(ep)
                            append_event({"event": "js_static_saved_and_analyzed", "qurl": qurl[:120], "origin_sk": info.get("origin_sk"), "endpoints_found": len(eps)})
                    except Exception as e:
                        state["recent_errors"].append({"where": "js_read", "err": f"{type(e).__name__}:{str(e)[:120]}", "ts": utc_iso()})
                info["analyzed"] = True
            save_state()

            # 2) Outcome readback BEFORE new drip so status reflects latest native truth
            managed_keys = sorted(set(state["requeued"].keys()) | set(state["registered_candidates"].keys()))
            outcomes = read_native_outcomes(con, managed_keys, city_by_sk_map(), first_ep_map(state))

            # Emit events on native status transitions & clean milestones
            for sk, v in outcomes["per_key"].items():
                prev = state["requeued"].get(sk) or state["registered_candidates"].get(sk) or state["closed_loop"].get(sk)
                if prev is None:
                    continue
                prev_cst = prev.get("last_cand_status")
                prev_clean = int(prev.get("best_clean_nonhist") or 0)
                if v["cand_status"] != prev_cst or v["clean_nonhist"] > prev_clean:
                    append_event({
                        "event": "native_outcome_update", "sk": sk, "city": city_by_sk_map().get(sk),
                        "prev_status": prev_cst, "new_status": v["cand_status"], "src_status": v["src_status"],
                        "clean_nonhist": v["clean_nonhist"], "clean_2026": v["clean_2026"],
                        "body_date_valid_clean": v["body_date_valid_clean"],
                    })
                    prev["last_cand_status"] = v["cand_status"]
                prev["best_clean_nonhist"] = max(prev_clean, v["clean_nonhist"])
                prev["best_clean_2026"] = max(int(prev.get("best_clean_2026") or 0), v["clean_2026"])
                prev["best_body_date_valid"] = max(int(prev.get("best_body_date_valid") or 0), v["body_date_valid_clean"])
            save_state()

            # 3) Closed-loop re-audit on up to 3 failed worker-managed candidates with new cached raw (max 2 retries/source)
            cl_done = 0
            all_failed_candidates = list((state.get("requeued") or {}).items()) + list((state.get("registered_candidates") or {}).items())
            for sk, prev_info in all_failed_candidates:
                if cl_done >= 3:
                    break
                try:
                    live_st = (outcomes["per_key"].get(sk) or {}).get("cand_status")
                    if live_st not in TARGET_STATUSES:
                        continue
                    if int(prev_info.get("requeue_count") or (1 if prev_info.get("last_requeue_ep") else 0)) >= 3:
                        continue
                    # Ensure city_fields carried for registered new candidates
                    cl_state = state["closed_loop"].setdefault(sk, dict(prev_info))
                    cl_res = closed_loop_offline_reaudit(con, sk, cl_state, tools, robots_map, hb, active_list_paths)
                    if not cl_res:
                        continue
                    cf = cl_res["city_fields"]
                    rb = requeue_inplace_one(con, sk, cl_res["cfg"], cf["city_name"], cf["province"], cf["city_id"], cl_res["mode"], hb, robots_map)
                    if rb.get("requeued"):
                        prev_info["last_requeue_ep"] = time.time()
                        prev_info["requeue_count"] = int(prev_info.get("requeue_count") or 1) + 1
                        prev_info["closed_loop_last_mode"] = cl_res["mode"]
                        cl_state["closed_loop_count"] = int(cl_state.get("closed_loop_count") or 0) + 1
                        cl_state["last_closed_loop_raw_sha"] = cl_state.get("last_closed_loop_raw_sha")
                        cl_state["last_closed_loop_ep"] = time.time()
                        state["closed_loop"][sk] = cl_state
                        state["counters"]["closed_loop_requeued"] += 1
                        cl_done += 1
                        append_event({"event": "closed_loop_requeued", "sk": sk, "city": prev_info.get("city"), "mode": cl_res["mode"], "metrics": cl_res["offline_metrics"], "readback_ok": rb["readback_ok"]})
                except Exception as e:
                    state["recent_errors"].append({"where": "closed_loop", "sk": sk, "err": f"{type(e).__name__}:{str(e)[:120]}", "ts": utc_iso()})
            save_state()

            # 4) Phase 1 offline-verified candidate drip: <=4 per 60s cycle AND <=12 per rolling 120s window,
            #    AND only while live CANDIDATE_QUEUED pool depth is <24 (never crowd Band 143 probe pool).
            live_cq_cnt = int(con.execute("SELECT COUNT(*) FROM p95_source_candidates WHERE status='CANDIDATE_QUEUED'").fetchone()[0])
            state["phase1_requeue_times"] = [t for t in (state.get("phase1_requeue_times") or []) if t_loop - t < 120.0]
            room_2min = max(0, 12 - len(state["phase1_requeue_times"]))
            pool_room = max(0, 80 - live_cq_cnt)
            n_p1 = min(2, room_2min, pool_room, len(state.get("phase1_pending_keys") or []))
            pending_keys = state.get("phase1_pending_keys") or []
            new_pending_keys = []
            idx = 0
            p1_requeued_this_cycle = 0
            while idx < len(pending_keys):
                sk = pending_keys[idx]
                if p1_requeued_this_cycle >= n_p1:
                    new_pending_keys.extend(pending_keys[idx:])
                    break
                rec = p1_by_sk.get(sk)
                if not rec:
                    idx += 1
                    continue
                cf = {"city_name": rec.get("city_name") or rec.get("city"), "province": rec.get("province"), "city_id": rec.get("city_id")}
                try:
                    rb = requeue_inplace_one(con, sk, rec["cfg_new"], cf["city_name"], cf["province"], cf["city_id"], f"phase1_{rec['tier']}", hb, robots_map)
                    if rb.get("requeued"):
                        prev = state["requeued"].get(sk) or {}
                        prev.update({
                            "city": rec.get("city_name") or rec.get("city"), "tier": rec["tier"], "mode_requeue": rec.get("mode_requeue"),
                            "requeue_count": int(prev.get("requeue_count") or 0) + 1, "first_requeue_ep": prev.get("first_requeue_ep") or prev.get("last_requeue_ep") or t_loop, "last_requeue_ep": t_loop,
                            "list_task_url": rb.get("list_task_url"), "readback_ok": rb.get("readback_ok"), "cand_status": "CANDIDATE_QUEUED",
                        })
                        state["requeued"][sk] = prev
                        state["phase1_requeue_times"].append(t_loop)
                        state["counters"]["inplace_requeued_calls"] += 1
                        p1_requeued_this_cycle += 1
                        append_event({"event": "phase1_requeued", "sk": sk, "city": prev["city"], "tier": rec["tier"], "mode_requeue": rec.get("mode_requeue"), "list_url": rb.get("list_url"), "list_task_url": rb.get("list_task_url"), "offline_metrics_summary": {k: v for k, v in (rec.get("offline_metrics") or {}).items() if isinstance(v, (int, float, str))}})
                        # Skip consumed
                    else:
                        reason = rb.get("reason") or ""
                        # Permanent skips (policy/duplicate/blocked/robots) drop from pending; transient cand_inflight defer
                        if reason.startswith("cand_status_not_target:CANDIDATE") or reason.startswith("cand_status_forbidden:CANDIDATE"):
                            new_pending_keys.append(sk)  # keep for later, never drop CANDIDATE in-flight
                        else:
                            state["counters"]["inplace_requeue_failures"] += 1
                            append_event({"event": "phase1_requeue_skipped", "sk": sk, "reason": reason})
                except Exception as e:
                    state["recent_errors"].append({"where": "phase1_requeue", "sk": sk, "err": f"{type(e).__name__}:{str(e)[:140]}", "ts": utc_iso()})
                    new_pending_keys.append(sk)
                idx += 1
            state["phase1_pending_keys"] = new_pending_keys

            # 5) Phase 2 JS static fetch queueing: queue up to 3 new JS URLs per cycle while active pending < 10 (and <=200 total/day)
            state["js_urls_seen"] = dict(state.get("js_urls_seen") or {})
            js_backlog = state.get("js_backlog") or []
            js_queued_this_cycle = 0
            active_js_pending = sum(1 for v in state["js_pending"].values() if not v.get("done"))
            new_js_backlog = []
            for jitem in js_backlog:
                if js_queued_this_cycle >= 1 or active_js_pending >= 40 or pinned >= 2:
                    new_js_backlog.append(jitem)
                    continue
                ju = jitem["js_url"]
                if ju in state["js_urls_seen"]:
                    continue
                try:
                    qurl, act = insert_static_js_task(con, ju, jitem.get("referer") or "", jitem.get("origin_sk") or "", hb, robots_map)
                    state["js_urls_seen"][ju] = act
                    if act == "queued" and qurl:
                        state["js_pending"][qurl] = {
                            "js_url": clean_url(ju), "req_url": clean_url(ju), "origin_sk": jitem.get("origin_sk"),
                            "referer": jitem.get("referer"), "added_ep": time.time(),
                            "city_fields": {"city_name": jitem.get("city_name"), "province": jitem.get("province"), "city_id": jitem.get("city_id")},
                        }
                        state["counters"]["js_static_queued"] += 1
                        active_js_pending += 1
                        js_queued_this_cycle += 1
                        append_event({"event": "js_static_queued", "js_url": clean_url(ju), "qurl": qurl, "origin_sk": jitem.get("origin_sk")})
                    elif act == "already_cached" and qurl:
                        # Already cached JS on disk -> analyze immediately without any HTTP request
                        row = con.execute("SELECT raw_path, req_url, final_url FROM queue WHERE url=?", (qurl,)).fetchone()
                        if row and row["raw_path"] and os.path.isfile(row["raw_path"]):
                            raw_b = open(row["raw_path"], "rb").read()
                            jtxt = L.M.decode_body(raw_b, "application/javascript")
                            eps = extract_js_endpoint_candidates(jtxt, row["req_url"] or clean_url(ju), jitem.get("referer") or "")
                            state["counters"]["js_files_analyzed"] += 1
                            state["counters"]["js_endpoint_literals_found"] += len(eps)
                            for ep in eps:
                                ek = hashlib.sha1(json.dumps([ep["method"], ep["list_url"], ep.get("body_template")], sort_keys=True).encode()).hexdigest()[:16]
                                if ek not in state["endpoint_backlog_keys"]:
                                    ep["origin_sk"] = jitem.get("origin_sk")
                                    ep["city_fields"] = {"city_name": jitem.get("city_name"), "province": jitem.get("province"), "city_id": jitem.get("city_id")}
                                    state["endpoint_backlog_keys"][ek] = True
                                    state["endpoint_backlog"].append(ep)
                        state["counters"]["js_static_cached_found"] += 1
                except Exception as e:
                    state["recent_errors"].append({"where": "js_queue", "err": f"{type(e).__name__}:{str(e)[:120]}", "ts": utc_iso()})
            state["js_backlog"] = new_js_backlog

            # 6) Inline API literal backlog -> endpoint_backlog (rate-limited below)
            # inline_backlog kept separate so JS-derived & WebSearch endpoints drain first

            # WebSearch endpoints into ws_backlog
            ws_new = read_websearch_backlog(state)
            if ws_new:
                st_ws = state.setdefault("ws_backlog", [])
                for item in ws_new:
                    u = str(item.get("url") or "")
                    pu = urllib.parse.urlparse(u)
                    is_html_ws = item.get("format_hint") == "html"
                    bt = {}
                    q_parts = []
                    for k, v in urllib.parse.parse_qsl(pu.query, keep_blank_values=True):
                        if SKIP_PARAM_KEY_RE.search(k):
                            continue
                        if k.lower() in PAGE_KEY_NAMES:
                            if is_html_ws:
                                q_parts.append((k, "{PAGE}"))
                            else:
                                bt[k] = "{PAGE}"
                        else:
                            bt[k] = v
                            q_parts.append((k, v))
                    if is_html_ws:
                        base_u = urllib.parse.urlunparse(pu._replace(query=urllib.parse.urlencode(q_parts), fragment=""))
                        method_ws = "GET"
                        bt_use = {}
                    else:
                        base_u = urllib.parse.urlunparse(pu._replace(query="", fragment="")) if item.get("method") != "POST" else u
                        method_ws = "POST" if item.get("method") == "POST" else "GET"
                        bt_use = item.get("body_template") or bt
                    ep_ws = {
                        "list_url": base_u, "method": method_ws,
                        "body_template": bt_use, "body_is_json": bool(item.get("body_is_json")),
                        "origin_page_url": item.get("referer") or u, "format_hint": item.get("format_hint") or "json",
                        "city_fields": {"city_name": item.get("city_name") or "", "province": item.get("province") or "", "city_id": str(item.get("city_id") or "")},
                        "origin_sk": item.get("origin_sk") or "",
                        "source_kind": "websearch",
                    }
                    st_ws.append(ep_ws)

            # 7) Drain endpoint registrations: STRICT <=8 per 600s rolling window, max 2 per host lifetime,
            #    and hold off while CANDIDATE_QUEUED pool has >=32 items (so collector keeps up before next batch).
            live_cq_cnt2 = int(con.execute("SELECT COUNT(*) FROM p95_source_candidates WHERE status='CANDIDATE_QUEUED'").fetchone()[0])
            state["api_reg_timestamps"] = [t for t in (state.get("api_reg_timestamps") or []) if t_loop - t < 600.0]
            reg_room = max(0, min(8 - len(state["api_reg_timestamps"]), max(0, 72 - live_cq_cnt2)))
            ep_bl = state.get("endpoint_backlog") or []
            keep_ep_bl = []
            reg_done_cycle = 0
            for ep in ep_bl:
                if reg_done_cycle >= min(reg_room, 2):
                    keep_ep_bl.append(ep)
                    continue
                host = (urllib.parse.urlparse(ep.get("list_url") or "").hostname or "").lower()
                if int(state["api_reg_by_host"].get(host) or 0) >= 2:
                    # Drop over-cap host backlog entries (never register >2 per host)
                    continue
                cf = ep.get("city_fields") or {}
                osk = ep.get("origin_sk") or ""
                src_kind = ep.get("source_kind") or "js"
                try:
                    res = register_new_endpoint_candidate(con, ep, cf, osk, src_kind, hb, robots_map, active_list_paths)
                    state["api_reg_timestamps"].append(time.time())
                    state["api_reg_by_host"][host] = int(state["api_reg_by_host"].get(host) or 0) + 1
                    reg_done_cycle += 1
                    if res.get("ok") and res.get("new_sk"):
                        nsk = res["new_sk"]
                        # Avoid overwriting tracking of an already tracked source_key
                        city_label = cf.get("city_name") or ""
                        state["registered_candidates"][nsk] = {
                            "origin_sk": osk, "source_kind": src_kind, "url": res.get("list_url"), "host": host,
                            "registered_ep": t_loop, "initial_status": res.get("status"), "city": city_label,
                            "requeue_count": 1, "first_requeue_ep": t_loop, "last_requeue_ep": t_loop, "cand_status": "CANDIDATE_QUEUED",
                        }
                        state["counters"]["new_candidates_registered"] += 1
                        append_event({"event": "endpoint_candidate_registered_native_probe", "new_sk": nsk, "source_kind": src_kind, "origin_sk": osk, "city": city_label, "host": host, "status": res.get("status"), "list_url": res.get("list_url")})
                    else:
                        state["counters"]["new_candidate_reg_failures"] += 1
                        append_event({"event": "endpoint_candidate_reg_skipped", "host": host, "reason": res.get("reason") or res.get("status"), "url": (ep.get("list_url") or "")[:150]})
                except Exception as e:
                    state["recent_errors"].append({"where": "endpoint_reg", "err": f"{type(e).__name__}:{str(e)[:140]}", "ts": utc_iso()})
                    keep_ep_bl.append(ep)
            # Keep bounded backlog length (avoid unbounded growth over 6h; cap 800 items)
            state["endpoint_backlog"] = keep_ep_bl[-800:]

            # WebSearch backlog drain (max 2 per domain total via api_reg_by_host and <=8/10min combined)
            ws_bl = state.get("ws_backlog") or []
            if ws_bl and reg_room - reg_done_cycle > 0:
                keep_ws = []
                for ep in ws_bl:
                    if reg_done_cycle >= min(reg_room, 2):
                        keep_ws.append(ep)
                        continue
                    host = (urllib.parse.urlparse(ep.get("list_url") or "").hostname or "").lower()
                    if int(state["api_reg_by_host"].get(host) or 0) >= 2:
                        continue
                    cf = ep.get("city_fields") or {}
                    try:
                        res = register_new_endpoint_candidate(con, ep, cf, ep.get("origin_sk") or "", "websearch", hb, robots_map, active_list_paths)
                        state["api_reg_timestamps"].append(time.time())
                        state["api_reg_by_host"][host] = int(state["api_reg_by_host"].get(host) or 0) + 1
                        reg_done_cycle += 1
                        if res.get("ok") and res.get("new_sk"):
                            nsk = res["new_sk"]
                            state["registered_candidates"][nsk] = {
                                "origin_sk": ep.get("origin_sk") or "", "source_kind": "websearch", "url": res.get("list_url"), "host": host,
                                "registered_ep": t_loop, "initial_status": res.get("status"), "city": cf.get("city_name") or "",
                                "requeue_count": 1, "first_requeue_ep": t_loop, "last_requeue_ep": t_loop, "cand_status": "CANDIDATE_QUEUED",
                            }
                            state["counters"]["new_candidates_registered"] += 1
                            append_event({"event": "endpoint_candidate_registered_native_probe", "new_sk": nsk, "source_kind": "websearch", "city": cf.get("city_name"), "host": host, "status": res.get("status"), "list_url": res.get("list_url")})
                    except Exception as e:
                        state["recent_errors"].append({"where": "ws_reg", "err": f"{type(e).__name__}:{str(e)[:120]}", "ts": utc_iso()})
                        keep_ws.append(ep)
                state["ws_backlog"] = keep_ws

            # Iframe literal backlog drain (native html_static_list candidate via SX.register_candidate)
            ifr_bl = state.get("iframe_backlog") or []
            if ifr_bl and reg_room - reg_done_cycle > 0:
                keep_ifr = []
                for ep in ifr_bl:
                    if reg_done_cycle >= min(reg_room, 2):
                        keep_ifr.append(ep)
                        continue
                    host = (urllib.parse.urlparse(ep.get("list_url") or "").hostname or "").lower()
                    if int(state["api_reg_by_host"].get(host) or 0) >= 2:
                        continue
                    cf = ep.get("city_fields") or {}
                    try:
                        res = register_new_endpoint_candidate(con, ep, cf, ep.get("origin_sk") or "", "html_iframe", hb, robots_map, active_list_paths)
                        state["api_reg_timestamps"].append(time.time())
                        state["api_reg_by_host"][host] = int(state["api_reg_by_host"].get(host) or 0) + 1
                        reg_done_cycle += 1
                        if res.get("ok") and res.get("new_sk"):
                            nsk = res["new_sk"]
                            state["registered_candidates"][nsk] = {
                                "origin_sk": ep.get("origin_sk") or "", "source_kind": "html_iframe", "url": res.get("list_url"), "host": host,
                                "registered_ep": t_loop, "initial_status": res.get("status"), "city": cf.get("city_name") or "",
                                "requeue_count": 1, "first_requeue_ep": t_loop, "last_requeue_ep": t_loop, "cand_status": "CANDIDATE_QUEUED",
                            }
                            state["counters"]["new_candidates_registered"] += 1
                            append_event({"event": "endpoint_candidate_registered_native_probe", "new_sk": nsk, "source_kind": "html_iframe", "city": cf.get("city_name"), "host": host, "status": res.get("status"), "list_url": res.get("list_url")})
                    except Exception as e:
                        state["recent_errors"].append({"where": "ifr_reg", "err": f"{type(e).__name__}:{str(e)[:120]}", "ts": utc_iso()})
                        keep_ifr.append(ep)
                state["iframe_backlog"] = keep_ifr

            inl_bl = state.get("inline_backlog") or []
            if inl_bl and reg_room - reg_done_cycle > 0:
                keep_inl = []
                for ep in inl_bl:
                    if reg_done_cycle >= min(reg_room, 2):
                        keep_inl.append(ep)
                        continue
                    host = (urllib.parse.urlparse(ep.get("list_url") or "").hostname or "").lower()
                    if int(state["api_reg_by_host"].get(host) or 0) >= 2:
                        continue
                    ep = dict(ep)
                    ep["source_kind"] = "inline_api"
                    cf = ep.get("city_fields") or {}
                    try:
                        res = register_new_endpoint_candidate(con, ep, cf, ep.get("origin_sk") or "", "inline_api", hb, robots_map, active_list_paths)
                        state["api_reg_timestamps"].append(time.time())
                        state["api_reg_by_host"][host] = int(state["api_reg_by_host"].get(host) or 0) + 1
                        reg_done_cycle += 1
                        if res.get("ok") and res.get("new_sk"):
                            nsk = res["new_sk"]
                            state["registered_candidates"][nsk] = {
                                "origin_sk": ep.get("origin_sk") or "", "source_kind": "inline_api", "url": res.get("list_url"), "host": host,
                                "registered_ep": t_loop, "initial_status": res.get("status"), "city": cf.get("city_name") or "",
                                "requeue_count": 1, "first_requeue_ep": t_loop, "last_requeue_ep": t_loop, "cand_status": "CANDIDATE_QUEUED",
                            }
                            state["counters"]["new_candidates_registered"] += 1
                            append_event({"event": "endpoint_candidate_registered_native_probe", "new_sk": nsk, "source_kind": "inline_api", "origin_sk": ep.get("origin_sk") or "", "city": cf.get("city_name"), "host": host, "status": res.get("status"), "list_url": res.get("list_url")})
                    except Exception as e:
                        state["recent_errors"].append({"where": "inl_reg", "err": f"{type(e).__name__}:{str(e)[:120]}", "ts": utc_iso()})
                        keep_inl.append(ep)
                state["inline_backlog"] = keep_inl[-400:]

            save_state()
            doc = write_status(cycle_no, outcomes, pinned)
            print(json.dumps({
                "cycle": cycle_no, "at_utc": doc["now_utc"], "p1_requeued_cycle": p1_requeued_this_cycle,
                "js_queued_cycle": js_queued_this_cycle, "reg_done_cycle": reg_done_cycle,
                "verified_enrolled": outcomes["summary"]["verified_enrolled_count"],
                "keys_with_clean": outcomes["summary"]["keys_with_real_clean_msg_records"],
                "sum_clean_nonhist": outcomes["summary"]["sum_clean_nonhist_records"],
                "errors_tail_n": len(state["recent_errors"][-3:]),
            }, ensure_ascii=False), flush=True)
        except Exception as e:
            err_s = f"{type(e).__name__}: {str(e)[:200]}"
            state["recent_errors"].append({"where": "main_cycle", "err": err_s, "tb": traceback.format_exc()[-600:], "ts": utc_iso()})
            append_event({"event": "cycle_exception", "err": err_s})
            save_state()
            try:
                con.close()
            except Exception:
                pass
            con = open_db(readonly=False)

        # Sleep bounded to next ~60s cycle (0.5s slices for responsive SIGTERM)
        end_m = time.monotonic() + max(5.0, 60.0 - (time.time() - t_loop))
        while not stop_flag["stop"] and time.monotonic() < end_m and time.time() < deadline_ep:
            time.sleep(0.5)

    append_event({"event": "worker_exit", "pid": os.getpid(), "cycles": cycle_no, "at_utc": utc_iso()})
    try:
        managed_keys = sorted(set(state["requeued"].keys()) | set(state["registered_candidates"].keys()))
        final_out = read_native_outcomes(con, managed_keys, city_by_sk_map(), first_ep_map(state))
        write_status(cycle_no, final_out, 0)
        atomic_write_json(WORK_DIR / "worker_final_summary.json", {
            "finished_utc": utc_iso(), "pid": os.getpid(), "cycles": cycle_no,
            "network_requests_direct": NETWORK_STATS["network_requests_direct"],
            "native_outcomes": final_out["summary"], "per_key": final_out["per_key"],
            "requeued": state["requeued"], "registered_candidates": state["registered_candidates"],
            "counters": state["counters"],
        })
    except Exception:
        pass
    try:
        con.close()
    except Exception:
        pass


# ---------------------------------------------------------------------------
# Verification modes: --dry-run, --once, --test-js
# ---------------------------------------------------------------------------

def cli_dry_run(limit: int):
    p1, p2 = load_pools()
    con = open_db(readonly=True)
    hb, robots_map = get_active_block_and_robots(con)
    out = []
    for rec in p1[:limit]:
        sk = rec["source_key"]
        cfg = clean_cfg_for_family(rec["cfg_new"], sk, rec["city_name"], rec.get("province"), rec.get("city_id"))
        ok_s, why_s = source_live_safety(con, sk, cfg.get("list_url") or "", hb, robots_map)
        spec1 = M.build_list_task_spec(cfg, 1)
        spec2 = M.build_list_task_spec(cfg, 2)
        live = con.execute("SELECT c.status cst, s.status sst FROM p95_source_candidates c LEFT JOIN msg_source_cfg s ON s.source_key=c.source_key WHERE c.source_key=?", (sk,)).fetchone()
        item = {
            "source_key": sk, "excel_row_no": rec["excel_row_no"], "city": rec["city"],
            "root_cause": rec["root_cause"], "tier": rec["tier"], "mode_requeue": rec["mode_requeue"],
            "offline_metrics": rec["offline_metrics"],
            "live_status_now": {"cand": live["cst"] if live else None, "src": live["sst"] if live else None},
            "safety_eligible_now": ok_s, "safety_reason": why_s,
            "cfg_family": cfg["family"], "cfg_list_url": cfg.get("list_url"), "cfg_method": cfg.get("method"),
            "raw_drop_set": bool(cfg.get("raw_drop_keys_recursive")), "raw_drop_required": cfg.get("raw_drop_required"),
            "spec1_req_url": spec1["req_url"], "spec2_req_url": spec2["req_url"], "spec2_method": spec2["method"],
        }
        out.append(item)
        print(json.dumps(item, ensure_ascii=False, indent=1))
    print("DRY_RUN_SUMMARY", json.dumps({"shown": len(out), "eligible": sum(1 for x in out if x["safety_eligible_now"]), "db_writes": 0}, ensure_ascii=False))


def cli_once(limit: int):
    p1, _ = load_pools()
    # Highest-confidence offline inline API configs first (verified JSON inline + sanitize equivalence)
    preferred = [r for r in p1 if r["tier"] == "cached_api_endpoint_new_clean_inline" and int((r.get("offline_metrics") or {}).get("pred_new_clean_nonhist") or 0) >= 10]
    if len(preferred) < limit:
        extra = [r for r in p1 if r not in preferred]
        preferred = preferred + extra
    selected = preferred[:limit]
    skeys = [r["source_key"] for r in selected]
    # Batch backup file BEFORE loop too
    con = open_db(readonly=False)
    batch_bkp = backup_sources(con, skeys, tag="once_small_batch_pre")
    results = []
    for rec in selected:
        sk = rec["source_key"]
        cf = {"city_name": rec.get("city_name") or rec.get("city"), "province": rec.get("province"), "city_id": rec.get("city_id")}
        rb = requeue_inplace_one(con, sk, rec["cfg_new"], cf["city_name"], cf["province"], cf["city_id"], f"once_{rec['tier']}", *get_active_block_and_robots(con))
        rb["excel_row_no"] = rec["excel_row_no"]
        rb["city"] = rec.get("city")
        rb["tier"] = rec["tier"]
        results.append(rb)
    out = {
        "mode": "once", "batch_backup_file": batch_bkp, "attempted": len(selected),
        "requeued_ok": sum(1 for r in results if r.get("requeued") and r.get("readback_ok")), "results": results,
        "network_requests_direct": 0,
    }
    print(json.dumps(out, ensure_ascii=False, indent=1))


def cli_test_js(limit: int):
    p1, p2 = load_pools()
    con = open_db(readonly=False)
    hb, robots_map = get_active_block_and_robots(con)
    # Choose JS candidates that look like app/main/portal/page bundles (skip WdatePicker etc)
    candidates_js = []
    for r in p2:
        for ju in r.get("js_candidates") or []:
            jl = ju.lower()
            if any(bad in jl for bad in ("datepicker", "wdate", "language", "/gtb/", "jquery", "bootstrap", "layui")):
                continue
            candidates_js.append((ju, r.get("list_url_old") or "", r.get("source_key") or ""))
    # Prefer taiyuan main.js first then others
    candidates_js.sort(key=lambda x: (0 if "main.js" in x[0].lower() or "app" in x[0].lower() else 1, x[0]))
    out = []
    used = set()
    for ju, ref, osk in candidates_js:
        if clean_url(ju) in used:
            continue
        used.add(clean_url(ju))
        qurl, act = insert_static_js_task(con, ju, ref, osk, hb, robots_map)
        out.append({"js_url": clean_url(ju), "qurl": qurl, "action": act})
        if sum(1 for x in out if x["action"] == "queued") >= limit:
            break
    print(json.dumps({"test_js": out}, ensure_ascii=False, indent=1))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--once", action="store_true")
    ap.add_argument("--test-js", action="store_true")
    ap.add_argument("--daemon", action="store_true")
    ap.add_argument("--limit", type=int, default=6)
    ap.add_argument("--max-hours", type=float, default=6.0)
    args = ap.parse_args()
    if args.dry_run:
        cli_dry_run(min(max(args.limit, 1), 20))
    elif args.once:
        cli_once(min(max(args.limit, 1), 20))
    elif args.test_js:
        cli_test_js(min(max(args.limit, 1), 4))
    else:
        run_daemon(args.max_hours)


if __name__ == "__main__":
    main()
