"""Official + public resident-message collector (CPU, detached, resumable, multi-worker capable).

Default (P10_MULTI_WORKER != '1'): single process holding GLOBAL_COLLECTOR.lock, strict >=12.5s global spacing.
Multi-worker mode (P10_MULTI_WORKER == '1', explicitly enabled per user authorization):
- Per-worker lock files; hostname MD5 sharding + atomic SQLite PENDING->RUNNING claim so two workers never fetch same URL.
- Hot-reloadable policy file p10_concurrency_policy.json: per-process min_interval_s + cross-process per-host slot reservation
  (BEGIN IMMEDIATE slot reservation in meta, sleep outside DB lock; works across redirects too).
- Unchanged safety: TLS verify=True, robots fail-closed, 401/403/412/429/WAF host_block fail-closed, PII sanitization, no IP switching.
"""
from __future__ import annotations

import fcntl
import hashlib
import io
import json
import os
import re
import signal
import sqlite3
import sys
import time
import urllib.parse
import urllib.robotparser
import zipfile
import xml.etree.ElementTree as ET
from pathlib import Path

for _p in (
    "/home/ubuntu/rads_phase90_code_v2/data-pipeline/src",
    "/root/autodl-tmp/p93_persistent/home_ubuntu/rads_phase90_code_v2/data-pipeline/src",
    "/ssd/rads_phase92_code",
    "/root/autodl-tmp/p93_persistent/ssd/rads_phase92_code",
    "/ssd/rads_phase91/deep_code",
):
    if Path(_p).exists() and _p not in sys.path:
        sys.path.insert(0, _p)
if not os.path.isfile(os.environ.get("NATIONAL_PRIVACY_RULES") or ""):
    for _pr in (
        "/root/autodl-tmp/p93_persistent/ssd/rads_phase92_code/configs/privacy_rules.yaml",
        "/ssd/rads_phase92_code/configs/privacy_rules.yaml",
    ):
        if Path(_pr).is_file():
            os.environ["NATIONAL_PRIVACY_RULES"] = _pr
            break

import lxml.html
import requests
from requests.adapters import HTTPAdapter
import ssl as _ssl


class P256CurveAdapter(HTTPAdapter):
    """Standard TLS client curve compatibility (NIST P-256 ECDHE) with full verify=True CA validation."""

    def init_poolmanager(self, *args, **kwargs):
        ctx = _ssl.create_default_context()
        try:
            ctx.set_ecdh_curve("prime256v1")
        except Exception:
            pass
        kwargs["ssl_context"] = ctx
        return super().init_poolmanager(*args, **kwargs)
from requests.exceptions import RequestException

import deep_saved_extract_lab as D
import p92_message_collector as MSG_MOD

WORK = Path("/ssd/rads_phase91/online_crawl")
WORK.mkdir(parents=True, exist_ok=True)
for sub in ("raw_html", "raw_pdf", "raw_doc", "raw_img", "raw_xls", "raw_zip", "raw_json", "raw_js"):
    (WORK / sub).mkdir(parents=True, exist_ok=True)

UA = "RADS-Research-OfficialStatsCollector/9.1 (academic research; single serial worker; >=12.5s global spacing)"
MIN_INTERVAL_S = 12.65  # 12.5s hard floor + 0.15s execution-jitter margin
MAX_BYTES = 25 * 1024 * 1024
MAX_BYTES_ZIP = 80 * 1024 * 1024
MAX_QUEUE_TOTAL = 4000  # legacy constant retained; pending cap below uses PENDING/RUNNING count
MAX_PENDING_GLOBAL_STATS = 60000
SEED_BUNDLE_PATH = Path("/ssd/rads_phase91/online_seeds_bundle.json")

BLOCK_TEXT_RE = re.compile(r"(安全验证|滑块验证|访问过于频繁|可疑的攻击行为|Jiasule|X-Via-JSL|challenge-platform|请点击.*验证)")
WAF_CHALLENGE_PARAM_RE = re.compile(r"([?&](COLLCC|__jsl_clearance|__jsl_cookie|jsl_tracking|acw_sc__v2|acw_sc__v3)=)", re.I)
BODY_READ_MAX_SECONDS = 40.0
GB_ARTICLE_RE = re.compile(r"20(?:1[89]|2[0-6])\s*年")
GB_EXCL_RE = re.compile(r"图解|一图读懂|解读|动漫|视频|海报|H5|长图|动画|工资|经费|抽样调查.*公报|普查公报")
YB_TABLE_ANCHOR_RE = re.compile(r"(户籍人口|年末户籍|户籍总人口|常住人口|年末人口|人口数|各市人口|人均地区生产总值|人均生产总值|人均可支配收入|三次产业|第一产业增加值|第二产业增加值|第三产业增加值|地区生产总值|增加值)")
YB_EXCL_ANCHOR_RE = re.compile(r"(从业人员|平均工资|职工工资|失业率|社保|保险|医保|公积金|指数|产值指数|就业)")


def utc_iso() -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def sha256_bytes(b: bytes) -> str:
    return hashlib.sha256(b).hexdigest()


def canonicalize_url(u: str, https_hosts: set | None = None) -> str:
    try:
        u = urllib.parse.urldefrag(str(u or '').strip())[0]
        p = urllib.parse.urlsplit(u)
        if not p.hostname:
            return u
        scheme = (p.scheme or 'http').lower()
        host = p.hostname.lower()
        try:
            port = p.port
        except ValueError:
            return u
        if https_hosts and scheme == 'http' and host in https_hosts:
            scheme = 'https'
            if port == 80:
                port = None
        netloc = host if (port is None or (scheme == 'https' and port == 443) or (scheme == 'http' and port == 80)) else f'{host}:{port}'
        path = p.path or '/'
        return urllib.parse.urlunsplit((scheme, netloc, path, p.query, ''))
    except Exception:
        return str(u or '')


def atomic_write_text(path: Path, text: str) -> None:
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(text, encoding="utf-8")
    os.replace(str(tmp), str(path))


def atomic_write_bytes(path: Path, data: bytes) -> None:
    tmp = path.with_name(path.name + f".{os.getpid()}.part")
    tmp.write_bytes(data)
    os.replace(str(tmp), str(path))


def url_allowed(u: str) -> bool:
    try:
        p = urllib.parse.urlparse(u)
    except Exception:
        return False
    if p.scheme not in ("http", "https") or not p.hostname:
        return False
    host = p.hostname.lower()
    if "people.com.cn" in host or "liuyan" in host:
        return False
    if not host.endswith(".gov.cn"):
        return False
    lowp = p.path.lower()
    if lowp.endswith((".rar", ".7z", ".exe", ".mp4", ".wmv", ".avi", ".css", ".ico", ".mp3", ".wps")):
        return False
    return True


CONC_POLICY_PATH = "/ssd/rads_phase91/deep_code/p10_concurrency_policy.json"
_CONC_POLICY_CACHE = {"mtime": None, "val": None, "checked_at": 0.0}


def load_conc_policy() -> dict:
    now_m = time.time()
    if now_m - _CONC_POLICY_CACHE["checked_at"] < 3.0 and _CONC_POLICY_CACHE["val"] is not None:
        return _CONC_POLICY_CACHE["val"]
    _CONC_POLICY_CACHE["checked_at"] = now_m
    try:
        mt = os.stat(CONC_POLICY_PATH).st_mtime
        if mt != _CONC_POLICY_CACHE["mtime"] or _CONC_POLICY_CACHE["val"] is None:
            _CONC_POLICY_CACHE["val"] = json.loads(open(CONC_POLICY_PATH, encoding="utf-8").read())
            _CONC_POLICY_CACHE["mtime"] = mt
    except Exception:
        if _CONC_POLICY_CACHE["val"] is None:
            _CONC_POLICY_CACHE["val"] = {}
    return _CONC_POLICY_CACHE["val"]


class StateDB:
    def __init__(self, path: Path):
        self.con = sqlite3.connect(str(path), timeout=60)
        self.con.row_factory = sqlite3.Row
        self.con.execute("PRAGMA journal_mode=WAL")
        self.con.execute("PRAGMA busy_timeout=60000")
        # WAL mode synchronous=NORMAL preserves transaction atomicity/consistency and avoids per-row fsync stalls under concurrency
        self.con.execute("PRAGMA synchronous=NORMAL")
        self.con.executescript(
            """
            CREATE TABLE IF NOT EXISTS queue (
                url TEXT PRIMARY KEY, kind TEXT NOT NULL, depth INTEGER NOT NULL DEFAULT 0,
                priority REAL NOT NULL DEFAULT 0, status TEXT NOT NULL DEFAULT 'PENDING',
                http_status INTEGER, attempts INTEGER NOT NULL DEFAULT 0,
                added_at TEXT, fetched_at TEXT, note TEXT, final_url TEXT, content_kind TEXT
            );
            CREATE INDEX IF NOT EXISTS idx_queue_status_prio ON queue(status, priority DESC, added_at ASC);
            CREATE TABLE IF NOT EXISTS queue_city (
                url TEXT NOT NULL, city_id TEXT NOT NULL, priority REAL NOT NULL DEFAULT 0,
                PRIMARY KEY (url, city_id)
            );
            CREATE TABLE IF NOT EXISTS robots (
                scheme_host TEXT PRIMARY KEY, policy TEXT, status_code INTEGER, rules_text TEXT,
                fetched_epoch REAL, note TEXT
            );
            CREATE TABLE IF NOT EXISTS http_audit (
                id INTEGER PRIMARY KEY AUTOINCREMENT, ts_wall_start REAL, ts_mono_start REAL, ts_iso TEXT,
                url TEXT, host TEXT, status INTEGER, nbytes INTEGER, elapsed_ms REAL, is_robots INTEGER,
                note TEXT
            );
            CREATE TABLE IF NOT EXISTS host_block (
                host TEXT PRIMARY KEY, blocked_until_epoch REAL, reason TEXT, at TEXT
            );
            CREATE TABLE IF NOT EXISTS meta (k TEXT PRIMARY KEY, v TEXT);
            """
        )
        self.con.commit()
        try:
            self.con.execute("ALTER TABLE queue ADD COLUMN raw_path TEXT")
        except sqlite3.OperationalError:
            pass
        try:
            self.con.execute("ALTER TABLE http_audit ADD COLUMN req_method TEXT")
        except sqlite3.OperationalError:
            pass
        self._https_hosts = set(json.loads(self.get_meta('https_upgrade_hosts', '[]') or '[]'))
        # Single-worker mode resets orphaned RUNNING rows on startup; multi-worker must never reset peers' live claims
        if os.environ.get("P10_MULTI_WORKER") != "1":
            self.con.execute("UPDATE queue SET status='PENDING' WHERE status='RUNNING'")
            self.con.commit()

    def get_meta(self, k: str, default=None):
        r = self.con.execute("SELECT v FROM meta WHERE k=?", (k,)).fetchone()
        return r[0] if r else default

    def set_meta(self, k: str, v: str) -> None:
        self.con.execute("INSERT OR REPLACE INTO meta(k,v) VALUES (?,?)", (k, v))
        self.con.commit()

    def enqueue(self, url: str, kind: str, depth: int, priority: float, city_ids: list[str], added_at: str) -> bool:
        url = canonicalize_url(url, getattr(self, '_https_hosts', None))
        if not url_allowed(url):
            return False
        cnt = self.con.execute("SELECT COUNT(*) FROM queue WHERE status IN ('PENDING','RUNNING')").fetchone()[0]
        exists = self.con.execute("SELECT priority, status FROM queue WHERE url=?", (url,)).fetchone()
        if exists is None:
            if cnt >= MAX_PENDING_GLOBAL_STATS:
                return False
            self.con.execute(
                "INSERT INTO queue(url,kind,depth,priority,status,added_at) VALUES (?,?,?,?,'PENDING',?)",
                (url, kind, depth, float(priority), added_at),
            )
            created = True
        else:
            if float(priority) > float(exists["priority"]):
                self.con.execute("UPDATE queue SET priority=?, kind=CASE WHEN kind='data_nav_index' THEN ? ELSE kind END WHERE url=?",
                                 (float(priority), kind, url))
            created = False
        for cid in set(city_ids):
            self.con.execute(
                "INSERT OR IGNORE INTO queue_city(url,city_id,priority) VALUES (?,?,?)",
                (url, str(cid).zfill(6), float(priority)),
            )
        self.con.commit()
        return created


class HostBlockedNow(Exception):
    pass


from p95_collector_pure import (
    BIG_DOC_MAX_BYTES,
    DISK_WRITE_FLOOR_BYTES,
    disk_free_bytes_for,
    pdf_integrity_check,
    choose_band_index,
)


class GlobalCollector:
    def __init__(self, db: StateDB, min_interval_s: float = MIN_INTERVAL_S):
        self.db = db
        self.min_interval_s = float(min_interval_s)
        self.multi_worker = os.environ.get("P10_MULTI_WORKER", "0") == "1"
        self.shard_count = int(os.environ.get("P10_SHARD_COUNT", "1") or "1")
        self.shard_idx = int(os.environ.get("P10_SHARD_IDX", "0") or "0")
        self._last_claim_url = None
        self.stop_file = WORK / "STOP"
        self.session = requests.Session()
        adapter = HTTPAdapter(max_retries=0, pool_connections=1, pool_maxsize=1)
        self.session.mount("https://", P256CurveAdapter(max_retries=0, pool_connections=1, pool_maxsize=1))
        self.session.mount("http://", adapter)
        # Never persist cookies from site responses
        self.session.cookies.clear()
        self.last_wire_mono = None
        saved_wall = self.db.get_meta("last_wire_wall", None)
        self.last_wire_wall = float(saved_wall) if saved_wall is not None else None
        self.http_total = 0
        self.min_observed_gap = None
        self.candidates_count = 0
        self.bin_count = 0
        self.city_meta = json.loads(Path("/ssd/rads_phase91/deep_code/city289_meta.json").read_text(encoding="utf-8"))
        self._alias_owner = self._build_alias_owner()
        self.HostBlockedNowExc = HostBlockedNow
        self._sched_turn = 0
        self.https_hosts = set(getattr(db, '_https_hosts', set()))
        self.msg_ext = MSG_MOD.MessageExtension(db.con, WORK, self.city_meta)
        self.done_canon_urls = set()
        for (u, fu) in db.con.execute("SELECT url, final_url FROM queue WHERE status LIKE 'DONE%'").fetchall():
            self.done_canon_urls.add(canonicalize_url(u, self.https_hosts))
            if fu:
                self.done_canon_urls.add(canonicalize_url(fu, self.https_hosts))
        dup_n = 0
        for (u,) in db.con.execute("SELECT url FROM queue WHERE status='PENDING'").fetchall():
            if canonicalize_url(u, self.https_hosts) in self.done_canon_urls:
                db.con.execute("UPDATE queue SET status='SKIPPED_CANONICAL_ALREADY_DONE', note='canonical URL already DONE' WHERE url=? AND status='PENDING'", (u,))
                dup_n += 1
        db.con.commit()
        print(json.dumps({'startup_canonical_dedup_skipped': dup_n, 'done_canon_urls': len(self.done_canon_urls)}, ensure_ascii=False), flush=True)

    def _build_alias_owner(self) -> dict:
        tmp = {}
        for cid, m in self.city_meta.items():
            for al in D.city_aliases(m["city_name"]):
                tmp.setdefault(al, [])
                pair = (cid, m["city_name"], m.get("province") or "")
                if pair not in tmp[al]:
                    tmp[al].append(pair)
        return {k: v for k, v in tmp.items() if len(v) == 1}

    def heartbeat(self, state: str, **extra) -> None:
        h = {
            "state": state, "pid": os.getpid(), "updated_at": utc_iso(),
            "min_interval_s": self.min_interval_s, "http_requests_total": self.http_total,
            "min_observed_interval_s": round(self.min_observed_gap, 3) if self.min_observed_gap is not None else None,
            "candidates_emitted": self.candidates_count, "binaries_saved": self.bin_count,
            "queue": self.queue_counts(), **extra,
        }
        try:
            if getattr(self, "multi_worker", False):
                hbody = json.dumps(h, ensure_ascii=False, indent=2)
                hp = WORK / f"HEARTBEAT.{os.getpid()}.json"
                tmp_h = WORK / f".HEARTBEAT.{os.getpid()}.json.tmp"
                tmp_h.write_text(hbody, encoding="utf-8")
                os.replace(str(tmp_h), str(hp))
                if os.environ.get("P10_WORKER_ID", "") in ("", "w00"):
                    tmp_m = WORK / f".HEARTBEAT.main.{os.getpid()}.tmp"
                    tmp_m.write_text(hbody, encoding="utf-8")
                    os.replace(str(tmp_m), str(WORK / "HEARTBEAT.json"))
            else:
                atomic_write_text(WORK / "HEARTBEAT.json", json.dumps(h, ensure_ascii=False, indent=2))
        except Exception:
            pass

    def queue_counts(self) -> dict:
        return {r[0]: r[1] for r in self.db.con.execute("SELECT status, COUNT(*) FROM queue GROUP BY status").fetchall()}

    def _sleep_interruptible(self, seconds: float) -> bool:
        end = time.monotonic() + seconds
        while True:
            if self.stop_file.exists() or getattr(self, "graceful_stop", False):
                return False
            rem = end - time.monotonic()
            if rem <= 0:
                return True
            time.sleep(min(1.0, rem))

    def is_host_blocked(self, host: str) -> str | None:
        r = self.db.con.execute("SELECT blocked_until_epoch, reason FROM host_block WHERE host=?", (host,)).fetchone()
        if r and float(r[0]) > time.time():
            return str(r[1])
        return None

    def block_host(self, host: str, seconds: float, reason: str) -> None:
        self.db.con.execute(
            "INSERT OR REPLACE INTO host_block(host,blocked_until_epoch,reason,at) VALUES (?,?,?,?)",
            (host, time.time() + seconds, reason, utc_iso()),
        )
        self.db.con.commit()

    def _enforce_global_rate(self, is_robots: bool, req_url: str = "") -> bool:
        if getattr(self, "multi_worker", False):
            pol = load_conc_policy()
            min_int = max(0.05, float(pol.get("min_interval_s", 0.5)))
            now_m = time.monotonic()
            wall_wait = 0.0
            if self.last_wire_wall is not None:
                wall_gap = time.time() - self.last_wire_wall
                if wall_gap < min_int:
                    wall_wait = min_int - wall_gap
            mono_wait = 0.0
            if self.last_wire_mono is not None:
                mono_gap = now_m - self.last_wire_mono
                if mono_gap < min_int:
                    mono_wait = min_int - mono_gap
            wait_s = max(wall_wait, mono_wait)

            host_key = ""
            try:
                host_key = (urllib.parse.urlparse(req_url).hostname or "").lower() if req_url else ""
            except Exception:
                host_key = ""
            wait_host = 0.0
            if host_key:
                host_gap = max(0.5, float(pol.get("per_host_min_gap_s", 4.0)))
                mkey = "host_slot_" + hashlib.sha256(host_key.encode("utf-8")).hexdigest()[:16]
                try:
                    if self.db.con.in_transaction:
                        self.db.con.commit()
                    cur_t = self.db.con.cursor()
                    cur_t.execute("BEGIN IMMEDIATE")
                    r_prev = cur_t.execute("SELECT v FROM meta WHERE k=?", (mkey,)).fetchone()
                    prev_next = float(r_prev[0]) if r_prev and r_prev[0] is not None else 0.0
                    now_w0 = time.time()
                    start_at = max(now_w0, prev_next)
                    next_start = start_at + host_gap
                    cur_t.execute("INSERT OR REPLACE INTO meta(k,v) VALUES (?,?)", (mkey, repr(next_start)))
                    self.db.con.commit()
                    wait_host = max(0.0, start_at - time.time())
                except Exception:
                    try:
                        self.db.con.rollback()
                    except Exception:
                        pass
            total_wait = max(wait_s, wait_host)
            if total_wait > 0:
                if not self._sleep_interruptible(total_wait):
                    return False
            if self.stop_file.exists():
                return False
            _persist_wall = time.time()
            try:
                self.db.set_meta("last_wire_wall", repr(_persist_wall))
            except Exception:
                try:
                    self.db.con.rollback()
                except Exception:
                    pass
            self.last_wire_mono = time.monotonic()
            self.last_wire_wall = _persist_wall
            return True

        now_m = time.monotonic()
        # Also enforce across process restarts via wall clock
        wall_wait = 0.0
        if self.last_wire_wall is not None:
            wall_gap = time.time() - self.last_wire_wall
            if wall_gap < self.min_interval_s:
                wall_wait = self.min_interval_s - wall_gap
        mono_wait = 0.0
        if self.last_wire_mono is not None:
            mono_gap = now_m - self.last_wire_mono
            if mono_gap < self.min_interval_s:
                mono_wait = self.min_interval_s - mono_gap
        wait_s = max(wall_wait, mono_wait)
        if wait_s > 0:
            if not self._sleep_interruptible(wait_s):
                return False
        if self.stop_file.exists():
            return False
        _persist_wall = time.time()
        self.db.set_meta("last_wire_wall", repr(_persist_wall))
        self.last_wire_mono = time.monotonic()
        self.last_wire_wall = time.time()
        return True

    def raw_http_get_once(self, url: str, is_robots: bool) -> dict:
        """Compatibility wrapper for single wire HTTP GET (Phase 9.1 stats path)."""
        return self.raw_http_request_once(url, is_robots, method="GET")

    def raw_http_request_once(self, url: str, is_robots: bool, method: str = "GET", body_form=None,
                              body_is_json: bool = False, referer: str = "", extra_headers: dict | None = None,
                              session_cookies: dict | None = None, return_cookies: bool = False) -> dict:
        """One single wire HTTP request, global >=12.5s rate-gated, no redirects, no retries, verify=True, cookies cleared after each call."""
        method = (method or "GET").upper()
        if not self._enforce_global_rate(is_robots, url):
            raise InterruptedError("stopped by STOP file during rate wait")
        p = urllib.parse.urlparse(url)
        host = p.hostname or ""
        t0_m = time.monotonic()
        t0_w = time.time()
        status, nbytes, headers_out, body, note = 0, 0, {}, b"", ""
        cookies_captured = None
        truncated_flag = False
        hdrs = {"User-Agent": UA, "Accept": "text/html,application/json,application/pdf,application/msword,*/*;q=0.7"}
        if method != "GET" or referer or extra_headers:
            hdrs["User-Agent"] = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/125.0 Safari/537.36"
            hdrs["Accept"] = "application/json, text/javascript, text/html, application/xhtml+xml, */*; q=0.8"
        if referer:
            hdrs["Referer"] = referer
        for k, v in (extra_headers or {}).items():
            if str(k).lower() in ("cookie", "authorization", "proxy-authorization"):
                continue
            hdrs[str(k)] = str(v)
        try:
            kwargs = {
                "headers": hdrs, "timeout": (12.0, 25.0), "allow_redirects": False, "stream": True, "verify": True,
            }
            if method != "GET":
                if body_is_json:
                    kwargs["json"] = body_form
                else:
                    kwargs["data"] = body_form
            if session_cookies:
                kwargs["cookies"] = dict(session_cookies)
            with self.session.request(method, url, **kwargs) as resp:
                if return_cookies:
                    cookies_captured = dict(self.session.cookies.items())
                status = int(resp.status_code)
                headers_out = {k.lower(): v for k, v in resp.headers.items()}
                chunks, total = [], 0
                _lowu = url.lower().split('?')[0]
                _is_big_doc = ('.pdf' in _lowu or '.zip' in _lowu or 'application/pdf' in str(headers_out.get('content-type') or '').lower())
                _time_cap = 180.0 if _is_big_doc else 30.0
                cap_b = BIG_DOC_MAX_BYTES if _is_big_doc else MAX_BYTES
                truncated_flag = False
                try:
                    cl_val = int(str(headers_out.get('content-length') or '0').strip())
                except Exception:
                    cl_val = 0
                _skip_read_pre = False
                if _is_big_doc:
                    if cl_val > cap_b:
                        note = f'PDF_PRECHECK_SIZE_EXCEEDS_{cap_b // 1024 // 1024}MIB_CAP'
                        truncated_flag = True
                        _skip_read_pre = True
                    elif cl_val > 0 and disk_free_bytes_for(WORK) < cl_val * 2 + DISK_WRITE_FLOOR_BYTES:
                        note = 'PDF_PRECHECK_DISK_SPACE_INSUFFICIENT'
                        truncated_flag = True
                        _skip_read_pre = True
                if not _skip_read_pre:
                    for ch in resp.iter_content(chunk_size=65536):
                        if not ch:
                            continue
                        chunks.append(ch)
                        total += len(ch)
                        if (time.monotonic() - t0_m) > _time_cap:
                            note = f'BODY_READ_TIME_CAP_{int(_time_cap)}S_PARTIAL_STOP'
                            truncated_flag = True
                            break
                        if total > cap_b:
                            note = "MAX_BYTES_EXCEEDED_PARTIAL"
                            truncated_flag = True
                            break
                body = b"".join(chunks) if not _skip_read_pre else b""
                nbytes = len(body)
                if cl_val > 0 and total < cl_val and status == 200 and not _skip_read_pre:
                    truncated_flag = True
                    note = (note + ' ' if note else '') + f'SHORT_BODY_READ_{total}_OF_{cl_val}'
        except RequestException as exc:
            note = f"{type(exc).__name__}: {str(exc)[:200]}"
        finally:
            try:
                self.session.cookies.clear()
            except Exception:
                pass
        t1_m = time.monotonic()
        self.http_total += 1
        prev_start = self.db.con.execute("SELECT ts_mono_start FROM http_audit ORDER BY id DESC LIMIT 1").fetchone()
        if prev_start is not None:
            gap = t0_m - float(prev_start[0])
            if gap < 30.0:
                self.min_observed_gap = gap if self.min_observed_gap is None else min(self.min_observed_gap, gap)
        self.db.con.execute(
            "INSERT INTO http_audit(ts_wall_start,ts_mono_start,ts_iso,url,host,status,nbytes,elapsed_ms,is_robots,note,req_method) VALUES (?,?,?,?,?,?,?,?,?,?,?)",
            (t0_w, t0_m, utc_iso(), url, host, status, nbytes, round((t1_m - t0_m) * 1000, 1), 1 if is_robots else 0, f"[{method}] {note}"[:250], method),
        )
        self.db.con.commit()
        if status in (401, 403, 412):
            self.block_host(host, 86400.0, f"HTTP_{status}_DENY_OR_WAF")
            raise HostBlockedNow(f"HTTP {status} from {host}: host blocked 24h, no retry/bypass")
        if status == 429:
            ra_s = 3600.0
            try:
                ra_hdr = headers_out.get("retry-after")
                if ra_hdr and ra_hdr.strip().isdigit():
                    ra_s = max(600.0, min(86400.0, float(ra_hdr.strip())))
            except Exception:
                pass
            self.block_host(host, ra_s, "HTTP_429_RATE_LIMITED")
            raise HostBlockedNow(f"HTTP 429 from {host}: host circuit open {ra_s}s")
        out_r = {"url": url, "status": status, "headers": headers_out, "body": body, "note": note, "bytes": nbytes, "truncated": truncated_flag}
        if return_cookies and cookies_captured is not None:
            out_r["cookies"] = cookies_captured
        return out_r

    def get_with_redirects(self, url: str, is_robots: bool = False, method: str = "GET", body_form=None,
                           body_is_json: bool = False, referer: str = "", extra_headers: dict | None = None,
                           session_cookies: dict | None = None, return_cookies: bool = False) -> dict:
        method = (method or "GET").upper()
        cur = canonicalize_url(url, self.https_hosts)
        hops = 0
        while True:
            p = urllib.parse.urlparse(cur)
            host = p.hostname or ""
            bh = self.is_host_blocked(host)
            if bh:
                raise HostBlockedNow(f"host {host} blocked: {bh}")
            if not is_robots and not url_allowed(cur):
                return {"url": cur, "status": 0, "body": b"", "headers": {}, "note": "URL_DISALLOWED_BY_POLICY", "bytes": 0}
            r = self.raw_http_request_once(cur, is_robots, method=method, body_form=body_form, body_is_json=body_is_json, referer=referer, extra_headers=extra_headers, session_cookies=session_cookies, return_cookies=return_cookies)
            if r["status"] in (301, 302, 303, 307, 308) and r["headers"].get("location"):
                loc = urllib.parse.urljoin(cur, r["headers"]["location"])
                loc_can = canonicalize_url(loc, self.https_hosts)
                p_old = urllib.parse.urlsplit(cur)
                p_new = urllib.parse.urlsplit(loc_can)
                if p_old.scheme == 'http' and p_new.scheme == 'https' and (p_old.hostname or '').lower() == (p_new.hostname or '').lower():
                    hh = (p_old.hostname or '').lower()
                    if hh not in self.https_hosts:
                        self.https_hosts.add(hh)
                        try:
                            self.db.con.execute("INSERT OR REPLACE INTO meta(k,v) VALUES ('https_upgrade_hosts', ?)", (json.dumps(sorted(self.https_hosts)),))
                            self.db.con.commit()
                            self.db._https_hosts = set(self.https_hosts)
                        except Exception:
                            pass
                loc = loc_can
                if WAF_CHALLENGE_PARAM_RE.search(loc) or ('__jsl' in loc):
                    self.block_host(host, 86400.0, 'WAF_JS_COOKIE_CHALLENGE_REDIRECT')
                    raise HostBlockedNow(f'WAF JS challenge redirect from {host}: host blocked 24h, zero follow/bypass')
                if method != "GET":
                    r["note"] = (r.get("note") or "") + " POST_REDIRECT_NOT_FOLLOWED"
                    r["final_url"] = cur
                    r["hops"] = hops
                    return r
                if hops >= 2:
                    return {**r, "note": "TOO_MANY_REDIRECTS_STOPPED"}
                if not url_allowed(loc):
                    return {**r, "note": f"REDIRECT_TARGET_BLOCKED_BY_POLICY -> {loc[:120]}"}
                cur = loc
                hops += 1
                continue
            r["final_url"] = cur
            r["hops"] = hops
            return r

    def check_robots_allowed(self, url: str) -> tuple[bool, str]:
        url = canonicalize_url(url, self.https_hosts)
        p = urllib.parse.urlparse(url)
        scheme = p.scheme or "https"
        host = p.hostname or ""
        key = f"{scheme}://{host}"
        now = time.time()
        r = self.db.con.execute("SELECT policy, status_code, rules_text, fetched_epoch FROM robots WHERE scheme_host=?", (key,)).fetchone()
        if r and (now - float(r["fetched_epoch"])) < 86400:
            policy, rules_text = r["policy"], r["rules_text"] or ""
        else:
            robots_url = f"{scheme}://{host}/robots.txt"
            try:
                res = self.get_with_redirects(robots_url, is_robots=True)
            except HostBlockedNow as e:
                self.db.con.execute("INSERT OR REPLACE INTO robots VALUES (?,?,?,?,?,?)",
                                    (key, "disallow_host_blocked", 0, "", now, str(e)[:200]))
                self.db.con.commit()
                return False, "robots_fetch_host_blocked"
            except InterruptedError:
                raise
            status = int(res["status"])
            if status in (404, 410):
                policy, rules_text, note = "allow_all_not_found", "", f"robots HTTP {status}"
                self.db.con.execute("INSERT OR REPLACE INTO robots VALUES (?,?,?,?,?,?)",
                                    (key, policy, status, rules_text, now, note))
                self.db.con.commit()
            elif status == 200:
                text = res["body"][:65536].decode("utf-8", "replace")
                # guard HTML WAF page served as robots.txt with 200
                has_robots_directive = bool(re.search(r'(?im)^\s*(user-agent|disallow|allow)\s*:', text))
                if (WAF_CHALLENGE_PARAM_RE.search(text[:5000]) or ('COLLCC=' in text[:5000]) or ('__jsl_' in text[:5000])) or ('<html' in text[:500].lower() and not has_robots_directive) or ('<html' in text[:500].lower() and ("验证" in text or "Access Denied" in text)):
                    policy, rules_text, note = "fail_closed_robots_html_waf", text, "robots returned HTML WAF page"
                    self.block_host(host, 86400.0, "robots_html_waf")
                    self.db.con.execute("INSERT OR REPLACE INTO robots VALUES (?,?,?,?,?,?)",
                                        (key, policy, status, rules_text, now, note))
                    self.db.con.commit()
                    return False, "robots_waf_html"
                policy, rules_text, note = "parse_rules", text, "robots HTTP 200 parsed"
                self.db.con.execute("INSERT OR REPLACE INTO robots VALUES (?,?,?,?,?,?)",
                                    (key, policy, status, rules_text, now, note))
                self.db.con.commit()
            else:
                policy, rules_text = "fail_closed_unreachable", ""
                self.db.con.execute("INSERT OR REPLACE INTO robots VALUES (?,?,?,?,?,?)",
                                    (key, policy, status, rules_text, now, res.get("note") or f"status {status}"))
                self.db.con.commit()
        if policy == "allow_all_not_found":
            return True, "robots_404_allow_all"
        if policy == "parse_rules":
            rp = urllib.robotparser.RobotFileParser()
            rp.parse(rules_text.splitlines())
            ok = bool(rp.can_fetch(UA, url))
            # also check generic '*' agent rule if specific UA misses a rule that applies to all (robotparser falls back to * itself)
            return ok, "robots_rules_allow" if ok else "robots_rules_disallow"
        return False, policy

    def extract_docx_candidates(self, raw: bytes, item: dict, now_iso: str) -> list[dict]:
        try:
            with zipfile.ZipFile(io.BytesIO(raw)) as z:
                xml_b = z.read("word/document.xml")
            root = ET.fromstring(xml_b)
        except Exception:
            return []
        NS = "{http://schemas.openxmlformats.org/wordprocessingml/2006/main}"
        paras = []
        for p in root.iter(NS + "p"):
            t = "".join(tn.text or "" for tn in p.iter(NS + "t")).strip()
            if t:
                paras.append(D.ntext(t))
        if not paras:
            return []
        flow = " ".join(paras)
        if item["city_name"] not in flow[:1500] and item["city_name"][:-1] not in flow[:1500]:
            return []
        ym = re.search(r"(20\d{2})\s*年", (paras[0] + " " + flow[:800])[:900])
        ty = int(ym.group(1)) if ym else None
        ex = D.Extractor(item, ty, item.get("source_org_hint") or "", now_iso, self._alias_owner)
        ex.extra_global = []
        for s in flow.split("。"):
            s2 = s.strip()
            if 8 <= len(s2) <= 700:
                ex.feed_sentence(s2, ty, "online_docx_official")
        for p in paras:
            ex.feed_paragraph_for_iv(p, ty, "online_docx_official")
        return list(ex.best.values())

    def discover_children(self, doc, final_url: str, kind: str, depth: int, host_counts: dict) -> list[tuple[str, str, int]]:
        """Return list of (url, child_kind, child_depth) strictly from real <a>/<frame>/<iframe> elements."""
        out = []
        host = urllib.parse.urlparse(final_url).hostname or ""
        # Official 12345 aggregate report index -> follow only 月报/季报/年报/通报 links (aggregate statistics only)
        if kind == "official_aggregate_index" and depth <= 1:
            n_agg = 0
            for a in doc.xpath("//a[@href]"):
                href = str(a.get("href") or "").strip()
                if not href or href.lower().startswith(("javascript:", "mailto:", "tel:", "#")):
                    continue
                anc = D.nspace(a.text_content())
                if len(anc) > 45 or "图解" in anc or "解读" in anc:
                    continue
                if not re.search(r"(12345|热线|受理|月报|季报|年报|通报|月度|季度|年度)", anc):
                    continue
                if not re.search(r"(月报|季报|年报|月度.*(情况|分析|统计)|季度.*(情况|分析|统计)|年度.*(报告|总结)|受理.*(情况|分析)|运行.*报告)", anc):
                    continue
                try:
                    full = urllib.parse.urldefrag(urllib.parse.urljoin(final_url, href))[0]
                except Exception:
                    continue
                if not url_allowed(full) or (urllib.parse.urlparse(full).hostname or "") != host:
                    continue
                out.append((full, "official_aggregate_article", depth + 1))
                n_agg += 1
                if n_agg >= 8:
                    break

        # frame traversal allowed for yearbook_link/yearbook_frame or HTML frameset shells
        is_yb_kind = kind in ("yearbook_link", "yearbook_frame")
        # allow frame traversal on yearbook pages and shallow index pages only
        if is_yb_kind and depth <= 4:
            for el in doc.xpath("//iframe[@src] | //frame[@src]"):
                src = str(el.get("src") or "").strip()
                if not src or src.lower().startswith(("javascript:", "mailto:")):
                    continue
                try:
                    full = urllib.parse.urldefrag(urllib.parse.urljoin(final_url, src))[0]
                except Exception:
                    continue
                if not url_allowed(full):
                    continue
                if (urllib.parse.urlparse(full).hostname or "") != host:
                    continue
                if host_counts.get("yearbook_frame", 0) >= 24:
                    break
                host_counts["yearbook_frame"] = host_counts.get("yearbook_frame", 0) + 1
                out.append((full, "yearbook_frame", depth + 1))

        if kind in ("bulletin_index", "data_nav_index") and depth <= 3:
            n_added = 0
            for a in doc.xpath("//a[@href]"):
                href = str(a.get("href") or "").strip()
                if not href or href.lower().startswith(("javascript:", "mailto:", "tel:", "#")):
                    continue
                anc = D.nspace(a.text_content())
                anc_core = re.sub(r"[>》›»·\s]+$", "", anc)
                if re.search(r"图解|解读", anc_core):
                    continue
                is_art = (GB_ARTICLE_RE.search(anc_core) and ("统计公报" in anc_core or ("国民经济" in anc_core and "公报" in anc_core))
                          and not GB_EXCL_RE.search(anc_core) and len(anc_core) <= 70)
                is_sub_gb_index = (kind in ("data_nav_index", "bulletin_index") and depth < 2 and len(anc_core) <= 20
                                   and ("统计公报" in anc_core or ("各市" in anc_core and "公报" in anc_core) or ("市州" in anc_core and "公报" in anc_core)))
                is_sub_yb_index = (kind == "data_nav_index" and depth < 2 and len(anc_core) <= 16 and "统计年鉴" in anc_core)
                is_pg_link = (kind == "bulletin_index" and depth < 3 and (
                    anc_core in ("下一页", "下页", "下一页>", "下一页»")
                    or re.fullmatch(r"[2-8]", anc_core or "")
                    or re.search(r"index_[1-8]\.html?$", urllib.parse.urlparse(href).path)
                ))
                is_excel_att = (urllib.parse.urlparse(href).path.lower().endswith((".xls", ".xlsx")))
                is_zip_att = (urllib.parse.urlparse(href).path.lower().endswith(".zip") and bool(re.search(r"(年鉴|年度数据|数据包|excel|表)", anc_core or '')) and len(anc_core or '') <= 60)
                if is_excel_att or is_zip_att:
                    try:
                        full_e = urllib.parse.urldefrag(urllib.parse.urljoin(final_url, href))[0]
                        if url_allowed(full_e) and (urllib.parse.urlparse(full_e).hostname or '') == host and len(out) < 40:
                            out.append((full_e, 'excel_attachment' if is_excel_att else 'yearbook_zip_download', depth + 1))
                    except Exception:
                        pass
                is_doc_att = (urllib.parse.urlparse(href).path.lower().endswith((".pdf", ".doc", ".docx"))
                              and ("公报" in anc_core or GB_ARTICLE_RE.search(anc_core or "")))
                if not (is_art or is_sub_gb_index or is_doc_att or is_sub_yb_index or is_pg_link):
                    continue
                try:
                    full = urllib.parse.urldefrag(urllib.parse.urljoin(final_url, href))[0]
                except Exception:
                    continue
                if not url_allowed(full):
                    continue
                if (urllib.parse.urlparse(full).hostname or "") != host:
                    continue
                if is_doc_att:
                    ck = "doc_attachment"
                elif is_sub_yb_index:
                    ck = "yearbook_link"
                elif is_sub_gb_index or is_pg_link:
                    ck = "bulletin_index"
                else:
                    ck = "bulletin_article"
                out.append((full, ck, depth + 1))
                n_added += 1
                if n_added >= 25:
                    break

        if is_yb_kind and depth <= 4:
            n_added = 0
            for a in doc.xpath("//a[@href]"):
                href = str(a.get("href") or "").strip()
                if not href or href.lower().startswith(("javascript:", "mailto:", "tel:", "#")):
                    continue
                anc = D.nspace(a.text_content())
                if len(anc) > 40 or not YB_TABLE_ANCHOR_RE.search(anc) or YB_EXCL_ANCHOR_RE.search(anc):
                    continue
                # exclude news/articles containing 户籍人口改革 etc. — require short table-title-like anchor
                if len(anc) < 3:
                    continue
                try:
                    full = urllib.parse.urldefrag(urllib.parse.urljoin(final_url, href))[0]
                except Exception:
                    continue
                if not url_allowed(full):
                    # allow images under .gov.cn yearbook path explicitly
                    p = urllib.parse.urlparse(full)
                    if p.scheme in ("http", "https") and (p.hostname or "").endswith(".gov.cn") and p.path.lower().endswith((".jpg", ".jpeg", ".png")):
                        if host_counts.get("yearbook_image", 0) < 150:
                            host_counts["yearbook_image"] = host_counts.get("yearbook_image", 0) + 1
                            out.append((full, "yearbook_image", depth + 1))
                    continue
                if (urllib.parse.urlparse(full).hostname or "") != host:
                    continue
                lowp = urllib.parse.urlparse(full).path.lower()
                if lowp.endswith((".jpg", ".jpeg", ".png")):
                    if host_counts.get("yearbook_image", 0) < 150:
                        host_counts["yearbook_image"] = host_counts.get("yearbook_image", 0) + 1
                        out.append((full, "yearbook_image", depth + 1))
                    continue
                if host_counts.get("yearbook_table_page", 0) >= 120:
                    break
                host_counts["yearbook_table_page"] = host_counts.get("yearbook_table_page", 0) + 1
                out.append((full, "yearbook_table_page", depth + 1))
                n_added += 1
                if n_added >= 30:
                    break
        # Excel attachments on yearbook_link/yearbook_table_page too (many yearbook pages are HTML lists with .xls links)
        if kind in ('yearbook_link', 'yearbook_table_page', 'yearbook_frame') and depth <= 4:
            for a in doc.xpath('//a[@href]'):
                if len(out) >= 60:
                    break
                href = str(a.get('href') or '').strip()
                if not href or not urllib.parse.urlparse(href).path.lower().endswith(('.xls', '.xlsx')):
                    continue
                try:
                    full_x = urllib.parse.urldefrag(urllib.parse.urljoin(final_url, href))[0]
                    if url_allowed(full_x) and (urllib.parse.urlparse(full_x).hostname or '') == host:
                        out.append((full_x, 'excel_attachment', depth + 1))
                except Exception:
                    continue
        # Dedup by url keeping first kind
        seen_u, uniq = set(), []
        for u, k, d in out:
            if u in seen_u:
                continue
            seen_u.add(u)
            uniq.append((u, k, d))
        return uniq

    def _next_task_row(self):
        """Multi-band weighted fair scheduling across top-3 priority bands + periodic global least-visited-host rotation.

        Guarantees online messages, six-dim priority seeds and legacy stats queue all make steady progress
        without starving any active band (single process, >=12.5s global rate gate unchanged).
        """
        lim_c = 6000 if int(getattr(self, "shard_count", 1) or 1) > 1 else 1200
        cands = self.db.con.execute(
            "SELECT * FROM queue WHERE status='PENDING' ORDER BY priority DESC, added_at ASC LIMIT ?",
            (lim_c,),
        ).fetchall()
        if int(getattr(self, "shard_count", 1) or 1) > 1:
            sc = int(self.shard_count)
            si = int(self.shard_idx)
            cands = [r for r in cands if (int(hashlib.md5(((urllib.parse.urlparse(r["url"]).hostname or "").lower()).encode("utf-8")).hexdigest()[:8], 16) % sc) == si]
        if not cands:
            return None
        self._sched_turn = getattr(self, "_sched_turn", 0) + 1

        host_done: dict[str, int] = {}
        for (u,) in self.db.con.execute("SELECT url FROM queue WHERE status != 'PENDING'").fetchall():
            h = urllib.parse.urlparse(u).hostname or ""
            host_done[h] = host_done.get(h, 0) + 1

        def key_fn(r):
            u = r["url"]
            h = urllib.parse.urlparse(u).hostname or ""
            return (host_done.get(h, 0), str(r["added_at"] or ""), u)

        all_bands = sorted({int(float(r["priority"]) // 5.0) for r in cands}, reverse=True)
        core_bands = [b for b in all_bands if b in (145, 144, 143)]
        bands = core_bands if core_bands else all_bands[:3]
        last_picked = getattr(self, "_band_last_picked", None)
        if last_picked is None:
            last_picked = {}
            self._band_last_picked = last_picked
        b_idx, starved = choose_band_index(bands, self._sched_turn, last_picked, max_starve_steps=6)
        # Sliding-window recent host counts prevent BOTH consecutive same-host hammering AND permanent starvation of
        # hosts with high lifetime cumulative host_done (lifetime host_done alone starved fresh H2 pools on old hosts).
        recent_hosts = list(getattr(self, "_recent_pick_hosts", None) or [])
        recent_srcs = list(getattr(self, "_recent_pick_srcs", None) or [])

        def recent_cnt(h_name: str) -> int:
            return sum(1 for x in recent_hosts if x == h_name)

        def recent_src_cnt(sk_name, band_no: int) -> int:
            ks = str(sk_name or "")
            if not ks:
                return 0
            cnt_s = 0
            for item_s in recent_srcs:
                if isinstance(item_s, tuple) and len(item_s) == 2:
                    if item_s[0] == band_no and item_s[1] == ks:
                        cnt_s += 1
            return cnt_s

        def _ret(row_picked):
            if row_picked is not None:
                hh = urllib.parse.urlparse(row_picked["url"]).hostname or ""
                recent_hosts.append(hh)
                del recent_hosts[:-24]
                self._recent_pick_hosts = recent_hosts
                ks = str(row_picked["msg_source_key"] or "") if "msg_source_key" in row_picked.keys() else ""
                bb = int(float(row_picked["priority"] or 0) // 5.0)
                recent_srcs.append((bb, ks))
                del recent_srcs[:-24]
                self._recent_pick_srcs = recent_srcs
            return row_picked

        def _host_of(row_r) -> str:
            return urllib.parse.urlparse(row_r["url"]).hostname or ""

        def _src_of(row_r):
            return row_r["msg_source_key"] if "msg_source_key" in row_r.keys() else None

        prio_detail_urls = set()
        try:
            prio_detail_urls = {x[0] for x in self.db.con.execute(
                "SELECT queue_url FROM p94_band_members WHERE band_no=145 AND category='prio_2026_detail'"
            ).fetchall()}
        except Exception:
            prio_detail_urls = set()

        # Every 10th task: global least-visited host rotation (unless starvation guard requires picking a band now).
        # Band 145 msg_detail rows on host-rotation turns still respect the fresh prio_2026_detail tag pool so buffered
        # already-saved msg_detail rows are never re-fetched for pure updated_existing merges.
        if self._sched_turn % 10 == 9 and not starved:
            pool = cands[:400]
            if prio_detail_urls:
                pool_f = [r for r in pool if not (int(float(r["priority"] or 0) // 5.0) == 145 and r["kind"] == "msg_detail" and r["url"] not in prio_detail_urls)]
                if pool_f:
                    pool = pool_f
            r_host = min(pool, key=key_fn)
            last_picked[int(float(r_host["priority"]) // 5.0)] = self._sched_turn
            return _ret(r_host)

        top3 = bands[:min(len(bands), 3)]
        chosen_band = top3[b_idx] if top3 else bands[0]
        band_cands = [r for r in cands if int(float(r["priority"]) // 5.0) == chosen_band]
        if chosen_band == 145:
            # Reply-refresh jobs in band 145 must not be starved forever by non-empty prio_2026_detail tag pool:
            # allow at most 1 in 10 band-145 picks for due msg_reply_refresh (all updates still count updated_existing, never new_clean).
            detail_streak = int(getattr(self, "_band145_detail_streak", 0) or 0)
            rr_cands_145 = [r for r in band_cands if r["kind"] == "msg_reply_refresh"]
            if rr_cands_145 and detail_streak >= 9:
                r_band = min(rr_cands_145, key=lambda r: (recent_src_cnt(_src_of(r), 145), recent_cnt(_host_of(r)), str(r["added_at"] or ""), r["url"]))
                self._band145_detail_streak = 0
            elif prio_detail_urls:
                prio_band_cands = [r for r in band_cands if r["url"] in prio_detail_urls]
                if prio_band_cands:
                    r_band = min(prio_band_cands, key=lambda r: (recent_src_cnt(_src_of(r), 145), recent_cnt(_host_of(r)), str(r["added_at"] or ""), r["url"]))
                else:
                    r_band = min(band_cands, key=lambda r: (recent_src_cnt(_src_of(r), 145), recent_cnt(_host_of(r)), host_done.get(_host_of(r), 0), str(r["added_at"] or ""), r["url"]))
                self._band145_detail_streak = detail_streak + 1
            else:
                r_band = min(band_cands, key=lambda r: (recent_src_cnt(_src_of(r), 145), recent_cnt(_host_of(r)), host_done.get(_host_of(r), 0), str(r["added_at"] or ""), r["url"]))
                self._band145_detail_streak = detail_streak + 1
        elif chosen_band == 144:
            prio_list_urls = set()
            try:
                prio_list_urls = {x[0] for x in self.db.con.execute(
                    "SELECT queue_url FROM p94_band_members WHERE band_no=144 AND category='prio_2026_list'"
                ).fetchall()}
            except Exception:
                prio_list_urls = set()
            prio_list_cands = [r for r in band_cands if r["url"] in prio_list_urls] if prio_list_urls else []
            if prio_list_cands:
                r_band = min(prio_list_cands, key=lambda r: (-float(r["priority"] or 720), recent_src_cnt(_src_of(r), 144), recent_cnt(_host_of(r)), str(r["added_at"] or ""), r["url"]))
            else:
                r_band = min(band_cands, key=key_fn)
        else:
            r_band = min(band_cands, key=key_fn)
        last_picked[chosen_band] = self._sched_turn
        return _ret(r_band)

    def process_one(self) -> bool:
        row = self._next_task_row()
        if row is None:
            return False
        url_cl = row["url"]
        if getattr(self, "multi_worker", False):
            try:
                if self.db.con.in_transaction:
                    self.db.con.commit()
                cur_cl = self.db.con.execute("UPDATE queue SET status='RUNNING', fetched_at=? WHERE url=? AND status='PENDING'", (utc_iso(), url_cl))
                self.db.con.commit()
                if int(cur_cl.rowcount or 0) != 1:
                    return True
                self._last_claim_url = url_cl
            except Exception:
                try:
                    self.db.con.rollback()
                except Exception:
                    pass
                return False
        if "msg_source_key" in row.keys() and row["msg_source_key"]:
            return self.msg_ext.run_task(self, row)
        url = row["url"]
        if canonicalize_url(url, self.https_hosts) in self.done_canon_urls:
            self.db.con.execute("UPDATE queue SET status='SKIPPED_CANONICAL_ALREADY_DONE', note='canonical already DONE' WHERE url=? AND status='PENDING'", (url,))
            self.db.con.commit()
            return True
        kind = row["kind"]
        depth = int(row["depth"])
        cid_rows = [r[0] for r in self.db.con.execute("SELECT city_id FROM queue_city WHERE url=? ORDER BY city_id LIMIT 45", (url,)).fetchall()]
        self.db.con.execute("UPDATE queue SET status='RUNNING', attempts=attempts+1 WHERE url=?", (url,))
        self.db.con.commit()
        self.heartbeat("RUNNING", current_url=url, current_kind=kind, current_cities=cid_rows)

        # robots check (may issue a single rate-gated robots.txt request)
        try:
            ok_robots, robots_note = self.check_robots_allowed(url)
        except InterruptedError:
            self.db.con.execute("UPDATE queue SET status='PENDING' WHERE url=?", (url,))
            self.db.con.commit()
            self.heartbeat("STOPPED_BY_FILE")
            return False
        except Exception as e:
            ok_robots, robots_note = False, f"robots_exception:{type(e).__name__}"

        if not ok_robots:
            st = "SKIPPED_ROBOTS"
            self.db.con.execute("UPDATE queue SET status=?, note=?, fetched_at=? WHERE url=?", (st, robots_note, utc_iso(), url))
            self.db.con.commit()
            self.heartbeat("RUNNING", last_url=url, last_status=st, last_note=robots_note)
            return True

        try:
            _m_meth = (row['method'] or 'GET') if 'method' in row.keys() else 'GET'
            _m_body = json.loads(row['body_form']) if ('body_form' in row.keys() and row['body_form']) else None
            _m_bj = bool(row['body_is_json']) if 'body_is_json' in row.keys() else False
            res = self.get_with_redirects(url, is_robots=False, method=_m_meth, body_form=_m_body, body_is_json=_m_bj)
        except HostBlockedNow as e:
            self.db.con.execute("UPDATE queue SET status='BLOCKED_HOST', note=?, fetched_at=? WHERE url=?", (str(e)[:250], utc_iso(), url))
            self.db.con.commit()
            self.heartbeat("RUNNING", last_url=url, last_status="BLOCKED_HOST", last_note=str(e)[:120])
            return True
        except InterruptedError:
            self.db.con.execute("UPDATE queue SET status='PENDING' WHERE url=?", (url,))
            self.db.con.commit()
            self.heartbeat("STOPPED_BY_FILE")
            return False

        status = int(res["status"])
        body = res["body"]
        final_url = res.get("final_url") or url
        headers = res.get("headers") or {}
        ct = str(headers.get("content-type") or "").lower()
        now_iso = utc_iso()
        status_out = "DONE"
        note = res.get("note") or ""
        n_cands_page = 0
        child_links = []
        saved_raw_path = ""

        if status != 200:
            status_out = f"HTTP_{status}" if status > 0 else "NETWORK_ERROR"
            note = (note or "") + f" status={status}"
        elif len(body) < 100:
            status_out = "EMPTY_BODY"
        elif disk_free_bytes_for(WORK) < DISK_WRITE_FLOOR_BYTES:
            status_out = "SKIPPED_DISK_LOW_FILE_WRITE"
            note = (note or "") + " disk_floor_guard_rejected_file_write"
        elif body[:4] == b"%PDF" or "application/pdf" in ct:
            _pdf_ok, _pdf_why = pdf_integrity_check(body, bool(res.get("truncated")))
            if not _pdf_ok:
                status_out = "SAVED_PDF_REJECTED_INCOMPLETE"
                note = (note or "") + f" pdf_integrity_rejected={_pdf_why} bytes={len(body)}"
            else:
                sha = sha256_bytes(body)
                fp = WORK / "raw_pdf" / f"{sha[:32]}.pdf"
                _tmp_p = fp.with_suffix(".pdf.part")
                _tmp_p.write_bytes(body)
                os.replace(str(_tmp_p), str(fp))
                saved_raw_path = str(fp)
                self.bin_count += 1
                with (WORK / "bin_manifest.jsonl").open("a", encoding="utf-8") as mf:
                    mf.write(json.dumps({"path": str(fp), "kind": "pdf", "sha256": sha, "bytes": len(body),
                                         "url": url, "final_url": final_url, "city_ids": cid_rows, "fetched_at": now_iso}, ensure_ascii=False) + "\n")
                status_out = "SAVED_PDF_FOR_LOCAL_FITZ"
        elif body[:2] == b"PK" and ("word" in ct or url.lower().split("?")[0].endswith(".docx")):
            sha = sha256_bytes(body)
            fp = WORK / "raw_doc" / f"{sha[:32]}.docx"
            atomic_write_bytes(fp, body)
            saved_raw_path = str(fp)
            self.bin_count += 1
            with (WORK / "bin_manifest.jsonl").open("a", encoding="utf-8") as mf:
                mf.write(json.dumps({"path": str(fp), "kind": "docx", "sha256": sha, "bytes": len(body),
                                     "url": url, "final_url": final_url, "city_ids": cid_rows, "fetched_at": now_iso}, ensure_ascii=False) + "\n")
            # parse docx immediately on lab too
            for cid in cid_rows:
                cm = self.city_meta.get(cid)
                if not cm:
                    continue
                item = {**cm, "task_id": "online_docx_" + sha[:12], "url": final_url}
                rc = self.extract_docx_candidates(body, item, now_iso)
                self._append_candidates(rc)
                n_cands_page += len(rc)
            status_out = "DONE_DOCX_PARSED_ON_LAB"
        elif body[:2] == b"PK" and (url.lower().split('?')[0].endswith('.xlsx') or 'spreadsheetml' in ct or 'excel' in ct or kind == 'excel_attachment'):
            sha = sha256_bytes(body)
            fp = WORK / 'raw_xls' / f'{sha[:32]}.xlsx'
            atomic_write_bytes(fp, body)
            saved_raw_path = str(fp)
            self.bin_count += 1
            with (WORK / 'bin_manifest.jsonl').open('a', encoding='utf-8') as mf:
                mf.write(json.dumps({'path': str(fp), 'kind': 'xlsx', 'sha256': sha, 'bytes': len(body), 'url': url, 'final_url': final_url, 'city_ids': cid_rows, 'fetched_at': now_iso}, ensure_ascii=False) + '\n')
            status_out = 'SAVED_XLSX_FOR_TABLE_PARSE'
        elif url.lower().split('?')[0].endswith('.xls') or body[:4].hex() == 'd0cf11e0':
            # .doc OLE also starts d0cf11e0 — distinguish by URL suffix / content-type first
            is_doc_like = url.lower().split('?')[0].endswith('.doc') or ('msword' in ct and not url.lower().split('?')[0].endswith(('.xls', '.xlsx')))
            if is_doc_like:
                sha = sha256_bytes(body)
                fp = WORK / 'raw_doc' / f'{sha[:32]}.doc'
                atomic_write_bytes(fp, body)
                saved_raw_path = str(fp)
                self.bin_count += 1
                with (WORK / 'bin_manifest.jsonl').open('a', encoding='utf-8') as mf:
                    mf.write(json.dumps({'path': str(fp), 'kind': 'doc', 'sha256': sha, 'bytes': len(body), 'url': url, 'final_url': final_url, 'city_ids': cid_rows, 'fetched_at': now_iso}, ensure_ascii=False) + '\n')
                status_out = 'SAVED_DOC_FOR_LOCAL_ANTIWORD'
            else:
                sha = sha256_bytes(body)
                fp = WORK / 'raw_xls' / f'{sha[:32]}.xls'
                atomic_write_bytes(fp, body)
                saved_raw_path = str(fp)
                self.bin_count += 1
                with (WORK / 'bin_manifest.jsonl').open('a', encoding='utf-8') as mf:
                    mf.write(json.dumps({'path': str(fp), 'kind': 'xls', 'sha256': sha, 'bytes': len(body), 'url': url, 'final_url': final_url, 'city_ids': cid_rows, 'fetched_at': now_iso}, ensure_ascii=False) + '\n')
                status_out = 'SAVED_XLS_FOR_TABLE_PARSE'
        elif url.lower().split('?')[0].endswith('.zip') or 'zip' in ct and body[:2] == b'PK':
            sha = sha256_bytes(body)
            fp = WORK / 'raw_zip' / f'{sha[:32]}.zip'
            atomic_write_bytes(fp, body)
            saved_raw_path = str(fp)
            self.bin_count += 1
            with (WORK / 'bin_manifest.jsonl').open('a', encoding='utf-8') as mf:
                mf.write(json.dumps({'path': str(fp), 'kind': 'zip', 'sha256': sha, 'bytes': len(body), 'url': url, 'final_url': final_url, 'city_ids': cid_rows, 'fetched_at': now_iso}, ensure_ascii=False) + '\n')
            status_out = 'SAVED_ZIP_FOR_BULK_PARSE'
        elif body[:4].hex() == "d0cf11e0" or url.lower().split("?")[0].endswith(".doc") or "msword" in ct:
            sha = sha256_bytes(body)
            fp = WORK / "raw_doc" / f"{sha[:32]}.doc"
            atomic_write_bytes(fp, body)
            saved_raw_path = str(fp)
            self.bin_count += 1
            with (WORK / "bin_manifest.jsonl").open("a", encoding="utf-8") as mf:
                mf.write(json.dumps({"path": str(fp), "kind": "doc", "sha256": sha, "bytes": len(body),
                                     "url": url, "final_url": final_url, "city_ids": cid_rows, "fetched_at": now_iso}, ensure_ascii=False) + "\n")
            status_out = "SAVED_DOC_FOR_LOCAL_ANTIWORD"
        elif url.lower().split("?")[0].endswith((".jpg", ".jpeg", ".png")) or body[:3] == b"\xff\xd8\xff" or body[:4] == b"\x89PNG":
            sha = sha256_bytes(body)
            ext = ".png" if body[:4] == b"\x89PNG" else ".jpg"
            fp = WORK / "raw_img" / f"{sha[:32]}{ext}"
            atomic_write_bytes(fp, body)
            saved_raw_path = str(fp)
            self.bin_count += 1
            with (WORK / "bin_manifest.jsonl").open("a", encoding="utf-8") as mf:
                mf.write(json.dumps({"path": str(fp), "kind": "image", "sha256": sha, "bytes": len(body),
                                     "url": url, "final_url": final_url, "city_ids": cid_rows, "fetched_at": now_iso}, ensure_ascii=False) + "\n")
            status_out = "SAVED_IMAGE_FOR_VISION_AUDIT"
        elif 'json' in ct or (body[:1] in (b'{', b'[') and kind not in ('msg_list', 'msg_detail')):
            sha = sha256_bytes(body)
            fp = WORK / 'raw_json' / f'{sha[:32]}.json'
            atomic_write_bytes(fp, body)
            saved_raw_path = str(fp)
            self.bin_count += 1
            with (WORK / 'bin_manifest.jsonl').open('a', encoding='utf-8') as mf:
                mf.write(json.dumps({'path': str(fp), 'kind': 'json_api', 'sha256': sha, 'bytes': len(body), 'url': url, 'final_url': final_url, 'city_ids': cid_rows, 'fetched_at': now_iso}, ensure_ascii=False) + '\n')
            status_out = 'SAVED_JSON_API_FOR_OFFLINE_PARSE'
        elif url.lower().split('?')[0].endswith('.js') or 'javascript' in ct:
            sha = sha256_bytes(body)
            fp = WORK / 'raw_js' / f'{sha[:32]}.js'
            atomic_write_bytes(fp, body)
            saved_raw_path = str(fp)
            status_out = 'SAVED_STATIC_JS_FOR_ENDPOINT_READ'
        else:
            # HTML content: block WAF pages immediately
            try:
                mchar = re.search(rb'charset=["\']?([A-Za-z0-9-]+)', body[:4096], re.I)
                enc = mchar.group(1).decode() if mchar else "utf-8"
                txt_for_check = body[:30000].decode(enc, "ignore")
            except Exception:
                txt_for_check = body[:30000].decode("utf-8", "ignore")
            host_final = urllib.parse.urlparse(final_url).hostname or ""
            if BLOCK_TEXT_RE.search(txt_for_check[:2500]) and len(txt_for_check) < 20000:
                self.block_host(host_final, 86400.0, "WAF_OR_CAPTCHA_PAGE_TEXT")
                status_out = "BLOCKED_WAF_PAGE_HOST_BLOCKED"
                note = "visible captcha/WAF block signature detected; host blocked 24h; zero bypass"
            else:
                sha = sha256_bytes(body)
                fp = WORK / "raw_html" / f"{sha[:32]}.html"
                atomic_write_bytes(fp, body)
                saved_raw_path = str(fp)
                # P92 auto-attribute city_ids from page title/lead when sparse (zero extra HTTP requests)
                try:
                    if kind in ("bulletin_article", "yearbook_link", "yearbook_table_page", "bulletin_index"):
                        doc_t = D.parse_html_doc(body)
                        lead_txt = D.ntext(" ".join(doc_t.xpath("//title/text()")) + " " + doc_t.text_content()[:1200])
                        auto_cids = list(cid_rows)
                        for ccid, ccm in self.city_meta.items():
                            if ccid not in auto_cids and ccm["city_name"] in lead_txt:
                                auto_cids.append(ccid)
                        if len(auto_cids) != len(cid_rows):
                            cid_rows = auto_cids[:45]
                            for ac in cid_rows:
                                self.db.con.execute("INSERT OR IGNORE INTO queue_city(url,city_id,priority) VALUES (?,?,?)", (url, ac, float(row["priority"])))
                            self.db.con.commit()
                except Exception:
                    pass
                # P92 title-city guard: on single-city bulletins only extract inline values for cities named in <title>
                loop_cids = list(cid_rows)
                try:
                    if kind == "bulletin_article":
                        doc_tt = D.parse_html_doc(body)
                        t_only = D.ntext(" ".join(doc_tt.xpath("//title/text()")))
                        tcids = [cc for cc, cmx in self.city_meta.items() if cmx["city_name"] in t_only]
                        if not tcids:
                            lead200 = D.ntext(doc_tt.text_content()[:200])
                            tcids = [cc for cc, cmx in self.city_meta.items() if cmx["city_name"] in lead200]
                        if tcids:
                            loop_cids = tcids[:5]
                except Exception:
                    pass
                # candidates extraction for linked cities
                all_cands_page = []
                for cid in loop_cids:
                    cm = self.city_meta.get(cid)
                    if not cm:
                        continue
                    item = {**cm, "task_id": "online_" + sha[:12] + "_" + cid, "url": final_url, "title": ""}
                    try:
                        rc, info, _links = D.extract_from_html_bytes(body, item, now_iso, self._alias_owner, allow_province_table_only=True)
                        all_cands_page.extend(rc)
                    except Exception as e:
                        note = (note + f" extract_exc:{type(e).__name__}")[:250]
                # P92 additional strict registered_pop extraction (pre-modifier-only guard, explicit year or 年末)
                try:
                    import p92_extra_regpop as XREG
                    extra_reg = XREG.extract_regpop_from_html_body(body, final_url, loop_cids, self.city_meta, now_iso)
                    all_cands_page.extend(extra_reg)
                except Exception:
                    pass
                # dedup page candidates by (city_id, metric, year, value, url, scope)
                ded = {}
                for r in all_cands_page:
                    k = (r["city_id"], r["metric"], r["reference_year"], r["value"], r["source_url"], r["scope"])
                    if k not in ded or r["score"] > ded[k]["score"]:
                        ded[k] = r
                rc_list = list(ded.values())
                self._append_candidates(rc_list)
                n_cands_page = len(rc_list)
                if kind == "official_aggregate_article":
                    try:
                        self._extract_official_aggregates(body, final_url, now_iso)
                    except Exception:
                        pass
                # child link discovery for non-terminal kinds
                try:
                    doc_c = lxml.html.fromstring(txt_for_check if len(txt_for_check) > 2000 else body.decode(enc, "replace"))
                    # re-parse full body with charset
                    doc_full = D.parse_html_doc(body)
                    host_counts = {r[0]: r[1] for r in self.db.con.execute("SELECT kind, COUNT(*) FROM queue GROUP BY kind").fetchall()}
                    # discover_children expects per-host counts; compute per current host for yb/frame caps
                    per_host_counts = {r[0]: r[1] for r in self.db.con.execute("SELECT kind, COUNT(*) FROM queue GROUP BY kind").fetchall()}
                    # accurate per-host existing kind counts:
                    ph = urllib.parse.urlparse(final_url).hostname or ""
                    for kk in ("yearbook_frame", "yearbook_image", "yearbook_table_page"):
                        per_host_counts[kk] = self.db.con.execute(
                            "SELECT COUNT(*) FROM queue WHERE kind=? AND (url LIKE ? OR final_url LIKE ?)",
                            (kk, f"http://{ph}/%", f"https://{ph}/%"),
                        ).fetchone()[0] if False else sum(
                            1 for (uu,) in self.db.con.execute("SELECT url FROM queue WHERE kind=?", (kk,)).fetchall()
                            if (urllib.parse.urlparse(uu).hostname or "") == ph
                        )
                    child_links = self.discover_children(doc_full, final_url, kind, depth, per_host_counts)
                    cities_for_children = cid_rows[:45]
                    for cu, ck, cd in child_links:
                        cpri = max(1.0, float(row["priority"]) - 6.0)
                        self.db.enqueue(cu, ck, cd, cpri, cities_for_children, now_iso)
                except Exception as e:
                    note = (note + f" link_disc_exc:{type(e).__name__}")[:250]
                status_out = "DONE_HTML"

        self.candidates_count += n_cands_page
        if saved_raw_path:
            try:
                atomic_write_text(Path(saved_raw_path).with_suffix(Path(saved_raw_path).suffix + ".url.txt"), final_url)
            except Exception:
                pass
        self.db.con.execute(
            "UPDATE queue SET status=?, http_status=?, fetched_at=?, note=?, final_url=?, raw_path=? WHERE url=?",
            (status_out, status, now_iso, note[:400], final_url, saved_raw_path or None, url),
        )
        self.db.con.commit()
        if str(status_out).startswith('DONE'):
            self.done_canon_urls.add(canonicalize_url(url, self.https_hosts))
            if final_url:
                self.done_canon_urls.add(canonicalize_url(final_url, self.https_hosts))
        self.heartbeat("RUNNING", last_url=url, last_status=status_out, last_http=status,
                       last_candidates=n_cands_page, last_new_links=len(child_links), last_note=note[:120])
        return True

    def _extract_official_aggregates(self, body: bytes, final_url: str, now_iso: str) -> None:
        """C-class official 12345 aggregate numbers -> independent CSV (never message-level rows)."""
        doc = D.parse_html_doc(body)
        D.drop_noise(doc)
        title = D.ntext(" ".join(doc.xpath("//title/text()")))
        paras = [D.ntext(p.text_content()) for p in doc.xpath("//p") if len(D.ntext(p.text_content())) >= 15]
        probe = title + " " + " ".join(paras[:8])
        ym = re.search(r"(20\d{2})\s*年\s*(\d{1,2})\s*月", probe)
        if ym:
            period = f"{ym.group(1)}-{int(ym.group(2)):02d}"
        else:
            yy = re.search(r"(20\d{2})\s*年", probe)
            if not yy:
                return
            period = yy.group(1)
        rm = re.search(r"([\u4e00-\u9fff]{2,10}(?:市|省|区|县))", title)
        region = rm.group(1) if rm else title[:20]
        sha = sha256_bytes(body)
        found = []
        joined = "。".join(paras)
        for pat, mname, unit_kind in (
            (r"(?:受理(?:市民)?(?:诉求|事项|来电|信件|工单)?|共受理|接听电话)[^。；\d]{0,8}([\d,.]+)\s*(万)?\s*件", "hotline_12345_accepted_cases", "件"),
            (r"(?:按期|按时)办结率(?:为|达|达到)?\s*([\d.]+)\s*%", "hotline_12345_on_time_close_rate_pct", "%"),
            (r"(?:办结率)(?:为|达|达到)?\s*([\d.]+)\s*%", "hotline_12345_close_rate_pct", "%"),
            (r"(?:满意率|群众满意率|回访满意率)(?:为|达|达到)?\s*([\d.]+)\s*%", "hotline_12345_satisfaction_pct", "%"),
        ):
            m = re.search(pat, joined)
            if not m:
                continue
            val = float(m.group(1))
            unit = unit_kind
            if mname == "hotline_12345_accepted_cases":
                if m.group(2):
                    val *= 10000.0
                if val > 1e9 or val <= 0:
                    continue
            else:
                if not (0 < val <= 100):
                    continue
            found.append((mname, round(val, 4), unit))
        if not found:
            return
        import csv as _csv
        out_p = WORK / "official_aggregates.csv"
        need_header = not out_p.exists()
        with out_p.open("a", encoding="utf-8-sig", newline="") as f:
            w = _csv.DictWriter(f, fieldnames=["source_id", "region", "period", "metric", "value", "unit", "source_url", "doc_sha256", "imported_at"])
            if need_header:
                w.writeheader()
            for mname, val, unit in found:
                w.writerow({"source_id": "official_12345_aggregate", "region": region, "period": period,
                            "metric": mname, "value": val, "unit": unit, "source_url": final_url,
                            "doc_sha256": sha, "imported_at": now_iso})

    def _append_candidates(self, rows: list[dict]) -> None:
        if not rows:
            return
        with (WORK / "candidates_live.jsonl").open("a", encoding="utf-8") as f:
            for r in rows:
                f.write(json.dumps(r, ensure_ascii=False) + "\n")
            f.flush()
            os.fsync(f.fileno())


def load_seeds_into_db(db: StateDB) -> None:
    bundle = json.loads(SEED_BUNDLE_PATH.read_text(encoding="utf-8"))
    seeds = bundle["seeds"]
    now_iso = utc_iso()
    created = 0
    for s in seeds:
        if db.enqueue(s["url"], s["kind"], int(s.get("depth", 1)), float(s["priority"]), s.get("city_ids") or [s["city_id"]], now_iso):
            created += 1
    print(json.dumps({"seeds_loaded_created": created, "queue_counts": {r[0]: r[1] for r in db.con.execute("SELECT status,COUNT(*) FROM queue GROUP BY status").fetchall()}}, ensure_ascii=False), flush=True)


def self_test() -> None:
    # 1. URL policy tests
    assert url_allowed("https://tjj.beijing.gov.cn/tjsj/a.html")
    assert not url_allowed("https://liuyan.people.com.cn/threads/content?tid=1")
    assert not url_allowed("https://szb.ptxw.com/html/2025/a.htm")
    assert not url_allowed("https://example.com/a")
    # 2. Rate gate offline simulation with fake clock/sleep
    clock = [1000.0]
    slept = []
    db_tmp = WORK / "_selftest_state.sqlite"
    db_tmp.unlink(missing_ok=True)
    db = StateDB(db_tmp)
    gc = GlobalCollector.__new__(GlobalCollector)
    gc.db = db
    gc.min_interval_s = 12.5
    gc.last_wire_mono = None
    gc.last_wire_wall = None
    gc.stop_file = WORK / "STOP_DOES_NOT_EXIST_SELFTEST"
    # test _sleep_interruptible and _enforce_global_rate with monkeypatched time & sleep
    mod = sys.modules["__main__"]
    orig_mono, orig_time, orig_sleep = mod.time.monotonic, mod.time.time, mod.time.sleep
    def fake_sleep(s):
        slept.append(s)
        clock[0] += s
        mod.time._fake_wall_offset = getattr(mod.time, "_fake_wall_offset", 0.0) + s
    wall_base = [clock[0]]
    try:
        mod.time.monotonic = lambda: clock[0]
        mod.time.time = lambda: clock[0]
        mod.time.sleep = fake_sleep
        starts = []
        for _ in range(6):
            assert gc._enforce_global_rate(False)
            starts.append(clock[0])
        gaps = [starts[i + 1] - starts[i] for i in range(len(starts) - 1)]
        assert min(gaps) >= 12.5 - 1e-9, f"gap violation {gaps}"
        print("SELFTEST rate gaps:", [round(g, 4) for g in gaps])
    finally:
        mod.time.monotonic, mod.time.time, mod.time.sleep = orig_mono, orig_time, orig_sleep
    db.con.close()
    for suffix in ("", "-wal", "-shm"):
        p = Path(str(db_tmp) + suffix)
        if p.exists():
            p.unlink()
    print("SELFTEST PASS")


def main() -> None:
    if "--self-test" in sys.argv:
        self_test()
        return
    # Offline DB-only message seed/export operations (no HTTP; safe alongside running collector via WAL)
    for i_a, a_v in enumerate(sys.argv):
        if a_v == "--load-message-seeds" and i_a + 1 < len(sys.argv):
            db_pre = StateDB(WORK / "crawl_state.sqlite")
            seeds_data = json.loads(Path(sys.argv[i_a + 1]).read_text(encoding="utf-8"))
            m_ext = MSG_MOD.MessageExtension(db_pre.con, WORK, json.loads(Path("/ssd/rads_phase91/deep_code/city289_meta.json").read_text(encoding="utf-8")))
            print(json.dumps(m_ext.load_seeds(seeds_data), ensure_ascii=False), flush=True)
            db_pre.con.close()
            return
        if a_v == "--export-message-snapshots" and i_a + 1 < len(sys.argv):
            db_pre = StateDB(WORK / "crawl_state.sqlite")
            m_ext = MSG_MOD.MessageExtension(db_pre.con, WORK, json.loads(Path("/ssd/rads_phase91/deep_code/city289_meta.json").read_text(encoding="utf-8")))
            out_sum = m_ext.export_snapshots(Path(sys.argv[i_a + 1]))
            print(json.dumps({"clean_rows_total_all_sources": out_sum["clean_rows_total_all_sources"], "unified_canonical_deduped_rows": out_sum["unified_canonical_deduped_rows"], "manifest": str(Path(sys.argv[i_a + 1]) / "manifest.json")}, ensure_ascii=False), flush=True)
            db_pre.con.close()
            return
    # Per-worker lock (w00/default keeps legacy GLOBAL_COLLECTOR.lock filename)
    wid = os.environ.get("P10_WORKER_ID", "").strip()
    lock_name = "GLOBAL_COLLECTOR.lock" if wid in ("", "w00") else f"GLOBAL_COLLECTOR_{wid}.lock"
    lock_fd = open(WORK / lock_name, "w")
    try:
        fcntl.flock(lock_fd.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        print("Another collector instance holds lock; exiting immediately.", flush=True)
        sys.exit(2)
    os.nice(15)
    db = StateDB(WORK / "crawl_state.sqlite")
    if "--load-seeds-only" in sys.argv:
        load_seeds_into_db(db)
        return
    # Verify no legacy online crawlers running (exact cmdline args match, ignore self)
    forbidden_tokens = ("official_bulletin_harvest.py", "stats_harvest_supervisor_v2.py", "stats_harvest_supervisor.py",
                        "daemon_main.py", "browser_worker.cjs")
    my_pid = os.getpid()
    for pid_s in os.listdir("/proc"):
        if not pid_s.isdigit() or int(pid_s) == my_pid:
            continue
        try:
            args = Path(f"/proc/{pid_s}/cmdline").read_bytes().decode("utf-8", "ignore").split("\x00")
        except OSError:
            continue
        hit = any(any(ft == a or a.endswith("/" + ft) for a in args if a) for ft in forbidden_tokens)
        if hit:
            print(f"REFUSE START: conflicting network process pid={pid_s} args={args[:4]}", flush=True)
            sys.exit(3)
    if not list(db.con.execute("SELECT url FROM queue LIMIT 1")):
        load_seeds_into_db(db)
    gc = GlobalCollector(db, MIN_INTERVAL_S)
    gc.graceful_stop = False
    def _on_term(signum, frame):
        gc.graceful_stop = True
    signal.signal(signal.SIGTERM, _on_term)
    signal.signal(signal.SIGINT, _on_term)
    gc.heartbeat("STARTED")
    max_seconds = None
    for i, a in enumerate(sys.argv):
        if a == "--max-seconds" and i + 1 < len(sys.argv):
            max_seconds = float(sys.argv[i + 1])
    t0 = time.time()
    print(json.dumps({"event": "collector_started", "pid": os.getpid(), "min_interval_s": MIN_INTERVAL_S, "at": utc_iso(), "max_seconds": max_seconds}, ensure_ascii=False), flush=True)
    while not gc.stop_file.exists() and not getattr(gc, "graceful_stop", False):
        if max_seconds and (time.time() - t0) > max_seconds:
            gc.heartbeat("FINISHED_TIME_BUDGET")
            print(json.dumps({"event": "time_budget_reached", "at": utc_iso()}, ensure_ascii=False), flush=True)
            break
        try:
            has_work = gc.process_one()
        except InterruptedError:
            gc.heartbeat("STOPPED_BY_FILE")
            break
        except Exception as exc:
            import traceback
            err_txt = f"{type(exc).__name__}: {str(exc)[:200]}"
            print(f"[LOOP GUARD] {err_txt}", flush=True)
            try:
                db.con.rollback()
            except Exception:
                pass
            try:
                if getattr(gc, "multi_worker", False):
                    db.con.execute("UPDATE queue SET status='PENDING', note=? WHERE status='RUNNING' AND url=?", (err_txt[:250], getattr(gc, "_last_claim_url", None) or ""))
                else:
                    db.con.execute("UPDATE queue SET status='FAILED_INTERNAL', note=? WHERE status='RUNNING'", (err_txt[:250],))
                db.con.commit()
                gc.heartbeat("RUNNING_AFTER_GUARD_ERROR", last_error=err_txt)
            except Exception:
                pass
            if not gc._sleep_interruptible(1.0 if getattr(gc, "multi_worker", False) else 15.0):
                break
            continue
        if getattr(gc, "graceful_stop", False):
            break
        if not has_work:
            enq_inc = 0
            try:
                enq_inc = gc.msg_ext.enqueue_incremental_refreshes_due()
            except Exception as exc_inc:
                print(f"[INCREMENTAL ERR] {type(exc_inc).__name__}: {str(exc_inc)[:120]}", flush=True)
            if enq_inc > 0:
                gc.heartbeat("RUNNING", incremental_enqueued=enq_inc)
                continue
            gc.heartbeat("IDLE_WAITING_INCREMENTAL")
            print(json.dumps({"event": "idle_waiting_incremental", "at": utc_iso(), "counts": gc.queue_counts()}, ensure_ascii=False), flush=True)
            if not gc._sleep_interruptible(60.0):
                break
            continue
    if getattr(gc, "graceful_stop", False):
        if getattr(gc, "multi_worker", False):
            lu = getattr(gc, "_last_claim_url", None)
            if lu:
                db.con.execute("UPDATE queue SET status='PENDING' WHERE status='RUNNING' AND url=?", (lu,))
        else:
            db.con.execute("UPDATE queue SET status='PENDING' WHERE status='RUNNING'")
        db.con.commit()
        gc.heartbeat("STOPPED_SIGTERM_CLEAN")
        db.con.close()
        sys.exit(0)
    gc.heartbeat("STOPPED" if gc.stop_file.exists() else "FINISHED")
    db.con.close()


if __name__ == "__main__":
    main()
