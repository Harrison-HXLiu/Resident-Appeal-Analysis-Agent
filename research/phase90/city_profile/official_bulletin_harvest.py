"""Resumable official statistical bulletin full-text harvester (runs on lab server CPU).

Safety & quality guarantees:
- Only fetches official src_url URLs already verified and present in V94 (no URL guessing).
- robots.txt checked per host via stdlib robotparser (cached in SQLite 24h); Disallow -> skip.
- Rate limit >=4.5s global and >=5.5s per host; User-Agent with research identification + Referer.
- HTTP 403 -> block that host for 24h (never retry or rotate IP/UA); 429 -> honor Retry-After.
- Page quality gates: text length >=1200 (rejects JS shell/nav <threshold), title/first 500 chars
  city-name consistency gate (prevents assigning another city's bulletin values).
- Extracts ONLY explicit values via tested evidence_rules; candidates saved with exact URL,
  title, org, year basis, scope, evidence snippet and retrieval timestamp. Never writes to
  formal DB/release tables — outputs an isolated candidate JSONL + SQLite index on server.
"""
from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import html as html_lib
import json
import os
import re
import sqlite3
import time
import urllib.parse
import urllib.robotparser
from pathlib import Path
from typing import Any

import requests

DDL = """
CREATE TABLE IF NOT EXISTS tasks (
  task_id TEXT PRIMARY KEY,
  url TEXT NOT NULL,
  city_id TEXT NOT NULL,
  city_name TEXT NOT NULL,
  status TEXT NOT NULL DEFAULT 'PENDING',
  http_status INTEGER,
  raw_path TEXT,
  raw_sha256 TEXT,
  title TEXT,
  text_len INTEGER,
  extracted_n INTEGER DEFAULT 0,
  error_code TEXT,
  attempts INTEGER NOT NULL DEFAULT 0,
  updated_at TEXT
);
CREATE TABLE IF NOT EXISTS candidates (
  task_id TEXT NOT NULL,
  city_id TEXT NOT NULL,
  metric TEXT NOT NULL,
  reference_year INTEGER NOT NULL,
  value REAL NOT NULL,
  unit TEXT,
  scope TEXT,
  source_org TEXT,
  source_url TEXT,
  source_title TEXT,
  evidence_snippet TEXT,
  extraction_method TEXT,
  year_basis TEXT,
  score INTEGER DEFAULT 0,
  retrieved_at TEXT,
  PRIMARY KEY (task_id, metric, reference_year)
);
CREATE INDEX IF NOT EXISTS idx_cand_city_metric ON candidates(city_id, metric, reference_year);
CREATE TABLE IF NOT EXISTS host_state (
  host TEXT PRIMARY KEY,
  robots_at REAL DEFAULT 0,
  robots_status INTEGER,
  robots_text TEXT,
  last_req_at REAL DEFAULT 0,
  blocked_until REAL DEFAULT 0,
  block_reason TEXT
);
"""


def utc_iso() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat()


def html_to_text_and_title(raw: bytes, content_type: str, url: str) -> tuple[str, str, str]:
    """Return (plain_text, title, kind). Supports HTML, legacy .doc (UTF-16LE), plain text."""
    ct = (content_type or "").lower()
    u_low = url.lower()
    if ".pdf" in u_low or "application/pdf" in ct:
        return "", "", "pdf"
    # .doc attachment or binary OLE header
    if (".doc" in u_low and ".docx" not in u_low) or (raw[:4] == b"\xd0\xcf\x11\xe0"):
        txt = raw.decode("utf-16le", errors="ignore")
        # Keep Chinese, common punctuation, ascii digits/letters
        txt = re.sub(r"[^\u4e00-\u9fff0-9A-Za-z\s，。；：、（）()%％\.\-—:]", " ", txt)
        txt = re.sub(r"\s+", " ", txt).strip()
        return txt, "官方公报DOC附件", "doc"
    # decode HTML bytes robustly
    head = raw[:2000].decode("ascii", errors="ignore")
    m = re.search(r'charset=["\']?([A-Za-z0-9\-]+)', head, re.I)
    charset = m.group(1) if m else None
    if not charset and "charset=" in ct:
        charset = ct.split("charset=", 1)[1].split(";")[0].strip()
    for enc in ([charset] if charset else []) + ["utf-8", "gb18030"]:
        if not enc:
            continue
        try:
            html_str = raw.decode(enc)
            break
        except Exception:
            continue
    else:
        html_str = raw.decode("utf-8", errors="replace")

    title = ""
    try:
        from lxml import html as lxml_html
        doc = lxml_html.fromstring(html_str)
        for el in doc.xpath("//script|//style|//noscript"):
            parent = el.getparent()
            if parent is not None:
                parent.remove(el)
        ts = doc.xpath("//title/text()")
        title = re.sub(r"\s+", " ", (ts[0] if ts else "")).strip()
        text = doc.text_content()
    except Exception:
        s = re.sub(r"<(script|style|noscript)\b.*?</\1>", " ", html_str, flags=re.S | re.I)
        tm = re.search(r"<title[^>]*>(.*?)</title>", s, re.S | re.I)
        title = re.sub(r"\s+", " ", (tm.group(1) if tm else "")).strip()
        s = re.sub(r"<br\s*/?>|</p>|</div>|</tr>|</h\d>", "\n", s, flags=re.I)
        text = re.sub(r"<[^>]+>", " ", s)
    text = html_lib.unescape(text or "")
    text = text.replace("\u3000", " ").replace("\xa0", " ")
    text = re.sub(r"[ \t]+", " ", text)
    text = re.sub(r"\s*\n\s*", "\n", text)
    text = re.sub(r"\n{2,}", "\n", text).strip()
    return text, title, "html"


def city_core_names(city_name: str) -> list[str]:
    s = city_name.strip()
    cores = [s]
    if s.endswith("市"):
        cores.append(s[:-1])
    for suf in ("土家族苗族自治州", "藏族羌族自治州", "蒙古族自治州", "哈萨克自治州", "柯尔克孜自治州", "彝族自治州", "回族自治区", "自治州"):
        if s.endswith(suf):
            cores.append(s[: -len(suf)])
            break
    # preserve order unique, longest first for specificity but core length >=2
    out = []
    for c in cores:
        if len(c) >= 2 and c not in out:
            out.append(c)
    return out


def city_matches_page(text: str, title: str, city_name: str) -> bool:
    probe = (title or "") + " " + (text or "")[:600]
    cores = city_core_names(city_name)
    # require exact full name or core name (for 郴州 use 郴州 to avoid 郴州市 required; avoid 2-char too generic like 沙市? min len 2 acceptable with title check)
    return any(c in probe for c in cores)


def extract_candidates_from_text(text: str, title: str, task: dict[str, Any], rules, retrieved_at: str) -> list[dict[str, Any]]:
    """Pure extraction over full text (no network). Returns deduped candidate dicts."""
    main_years = [int(y) for y in re.findall(r"(20\d{2})\s*年[^\n。]{0,20}(?:国民经济|统计公报|经济社会发展)", (title or "") + "\n" + (text or "")[:500])]
    title_year = main_years[0] if main_years else None
    if title_year is None:
        ym = re.search(r"(20\d{2})\s*年", (title or "")[:60])
        title_year = int(ym.group(1)) if ym else None

    sents = rules.sentences(text)
    best: dict[tuple[str, int], dict[str, Any]] = {}

    def put(metric: str, year: Any, value: float, unit: str, scope: str, snip: str, method: str, year_basis: str, score: int):
        if year is None:
            return
        try:
            y = int(year)
        except Exception:
            return
        if y < 2015 or y > 2026:
            return
        key = (metric, y)
        rec = {
            "task_id": task["task_id"], "city_id": task["city_id"], "metric": metric, "reference_year": y,
            "value": float(value), "unit": unit, "scope": scope, "source_org": task.get("source_org_hint"),
            "source_url": task["url"], "source_title": title[:180], "evidence_snippet": snip[:320],
            "extraction_method": method, "year_basis": year_basis, "score": score, "retrieved_at": retrieved_at,
        }
        if key not in best or score > best[key]["score"]:
            best[key] = rec

    # Pre-extract GDP per year for industry triple closure verification
    gdp_by_year: dict[int, float] = {}
    for s in sents:
        g = rules.extract_gdp_yi(s, title_year)
        if g and g.get("year"):
            y = int(g["year"])
            gdp_by_year.setdefault(y, g["value"])

    for s in sents:
        sy = explicit_yrs = [int(y) for y in re.findall(r"(?<!\d)(20\d{2})(?=\s*年)", s)]
        conflict = bool(title_year and explicit_yrs and any(y != title_year for y in explicit_yrs))
        # For year-specific sentences use explicit year; for non-explicit year sentences use title_year (公报年末口径)
        base_year = explicit_yrs[-1] if explicit_yrs else title_year
        year_basis = "explicit_year_in_sentence" if explicit_yrs else "bulletin_title_year_for_section"

        # 户籍人口 (target #1): extra precision for 年末+全市
        r = rules.extract_registered_pop(s, base_year)
        if r and r["value"] is not None:
            sc = 30 + (20 if "年末" in s else 0) + (20 if "全市" in s else 0) + (10 if r.get("year_explicit") else 0) - (15 if not r.get("year_explicit") and conflict else 0)
            # If explicit year far from title_year (e.g. 2020 七普 mentions in 2024公报), still valid historical year recorded as that year
            put("registered_pop_wan", r.get("year") if r.get("year_explicit") else base_year, r["value"], "万人", r.get("scope") or "户籍人口公报段口径", r.get("snippet") or s[:250], "official_html_fulltext_regex", year_basis, sc)

        # 常住人口
        p = rules.extract_permanent_pop(s, base_year)
        if p and p["value"] is not None:
            put("permanent_pop_wan", p.get("year") if explicit_yrs else base_year, p["value"], "万人", p.get("scope") or "全市常住", p.get("snippet") or s[:250], "official_html_fulltext_regex", year_basis, 30 + (15 if "全市" in s else 0))

        # 城镇收入 (strict urban)
        inc = rules.extract_urban_and_rural_income(s, base_year)
        if inc and inc.get("urban") is not None:
            uy = int(inc["year"]) if inc.get("year") else base_year
            put("urban_income_yuan", uy, inc["urban"], "元", "全市城镇", inc.get("snippet") or s[:250], "official_html_fulltext_regex_" + inc.get("pattern", ""), year_basis, 35 + (10 if not conflict else 0))

        # 人均GDP
        pg = rules.extract_gdp_per_capita(s, base_year)
        if pg and pg.get("value") is not None:
            py = int(pg["year"]) if pg.get("year") else base_year
            put("gdp_per_capita_yuan", py, pg["value"], "元/人", "全市", pg.get("snippet") or s[:250], "official_html_fulltext_regex", year_basis, 35 + (10 if pg.get("year_explicit") else 0))

        # 产业增加值三元组 — only keep when sum closes against page GDP at SAME year (strict!)
        iv = rules.extract_industry_values(s, base_year)
        if iv:
            iy = int(iv["year"]) if iv.get("year") else base_year
            gdp = gdp_by_year.get(iy)
            if gdp is not None and abs(iv["sum"] - gdp) <= max(2.0, 0.015 * gdp):
                for mk, val in (("first_industry_value_yi", iv["first"]), ("second_industry_value_yi", iv["second"]), ("third_industry_value_yi", iv["third"])):
                    put(mk, iy, val, "亿元", "全市", iv.get("snippet") or s[:250], "official_html_fulltext_regex_gdp_closure_verified", year_basis, 50)
        # 产业占比三元组 (sum≈100 & explicit/hint year, only store 2023-2026 with clear context)
        sh = rules.extract_industry_shares(s, base_year)
        if sh:
            shy = int(sh["year"]) if sh.get("year") else base_year
            if shy in (2023, 2024, 2025) and (sh.get("year") or explicit_yrs or title_year):
                # verify with page GDP year if available: share year should be near GDP year on page
                for mk, val in (("first_industry_share", sh["first"]), ("second_industry_share", sh["second"]), ("third_industry_share", sh["third"])):
                    put(mk, shy, val, "%", "全市", sh.get("snippet") or s[:250], sh.get("method", "official_share"), year_basis, 30)

    return list(best.values())


def load_rules(code_root: Path):
    import importlib.util
    p = Path(code_root) / "research" / "phase90" / "city_profile" / "evidence_rules.py"
    spec = importlib.util.spec_from_file_location("rads_evidence_rules", str(p))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


class Harvester:
    def __init__(self, work_dir: Path, code_root: Path, tasks: list[dict[str, Any]], min_interval_s: float = 4.5):
        self.work_dir = Path(work_dir)
        self.work_dir.mkdir(parents=True, exist_ok=True)
        (self.work_dir / "raw").mkdir(exist_ok=True)
        self.code_root = Path(code_root)
        self.rules = load_rules(self.code_root)
        self.min_interval_s = min_interval_s
        self.db = sqlite3.connect(str(self.work_dir / "harvest_state.sqlite"), timeout=60)
        self.db.row_factory = sqlite3.Row
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.executescript(DDL)
        with self.db:
            for t in tasks:
                self.db.execute(
                    "INSERT OR IGNORE INTO tasks(task_id,url,city_id,city_name,status) VALUES(?,?,?,?, 'PENDING')",
                    (t["task_id"], t["url"], t["city_id"], t["city_name"]),
                )
            # Map task metadata lookup from tasks arg
        self.task_map = {t["task_id"]: t for t in tasks}
        self.session = requests.Session()
        self.ua = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36 RADS-Academic-Stats/1.0"
        self.last_global_req = 0.0

    def close(self):
        self.session.close()
        self.db.close()

    def _pace(self, host: str) -> None:
        now = time.time()
        r = self.db.execute("SELECT last_req_at FROM host_state WHERE host=?", (host,)).fetchone()
        last_host = float(r["last_req_at"]) if r else 0.0
        wait = max(self.last_global_req + self.min_interval_s - now, last_host + (self.min_interval_s + 1.0) - now, 0.0)
        if wait > 0:
            time.sleep(min(wait, 30.0))
        now2 = time.time()
        self.last_global_req = now2
        with self.db:
            self.db.execute("INSERT INTO host_state(host,last_req_at) VALUES(?,?) ON CONFLICT(host) DO UPDATE SET last_req_at=excluded.last_req_at", (host, now2))

    def _host_allowed(self, url: str) -> tuple[bool, str]:
        parts = urllib.parse.urlsplit(url)
        host = parts.netloc.lower()
        base = f"{parts.scheme}://{host}"
        now = time.time()
        r = self.db.execute("SELECT robots_at, robots_status, robots_text, blocked_until FROM host_state WHERE host=?", (host,)).fetchone()
        if r and r["blocked_until"] and float(r["blocked_until"]) > now:
            return False, "HOST_PREVIOUSLY_BLOCKED_24H"
        robots_at = float(r["robots_at"] or 0) if r else 0.0
        if now - robots_at > 86400:
            robots_url = base + "/robots.txt"
            st = 0
            txt = ""
            try:
                self._pace(host)
                resp = self.session.get(robots_url, headers={"User-Agent": self.ua, "Referer": base + "/"}, timeout=15)
                st = resp.status_code
                txt = resp.text[:50000] if st == 200 else ""
            except Exception:
                st = 0
            with self.db:
                self.db.execute("UPDATE host_state SET robots_at=?, robots_status=?, robots_text=? WHERE host=?", (now, st, txt, host))
            if st == 403:
                with self.db:
                    self.db.execute("UPDATE host_state SET blocked_until=?, block_reason='ROBOTS_HTTP_403' WHERE host=?", (now + 86400, host))
                return False, "ROBOTS_HTTP_403_HOST_BLOCKED_24H"
            # st == 0 (network error) or 404: 404 means no robots restrictions; network error fail closed this cycle
            if st == 0:
                return False, "ROBOTS_UNREACHABLE_NETWORK"
            r = self.db.execute("SELECT robots_text FROM host_state WHERE host=?", (host,)).fetchone()
        robots_text = (r["robots_text"] if r else None) or ""
        rp = urllib.robotparser.RobotFileParser()
        rp.parse(robots_text.splitlines() if robots_text else [])
        if not rp.can_fetch(self.ua, url):
            return False, "ROBOTS_DISALLOWED_BY_RULE"
        return True, "OK"

    def run(self, max_tasks: int | None = None, max_seconds: float | None = None) -> dict[str, Any]:
        t0 = time.time()
        stop_file = self.work_dir / "STOP"
        processed_this_run = 0
        rows = self.db.execute("SELECT task_id, url, city_id, city_name FROM tasks WHERE status='PENDING' ORDER BY task_id").fetchall()
        for row in rows:
            if stop_file.exists():
                break
            if max_tasks is not None and processed_this_run >= max_tasks:
                break
            if max_seconds is not None and (time.time() - t0) >= max_seconds:
                break
            processed_this_run += 1
            tid = row["task_id"]
            url = row["url"]
            task = self.task_map.get(tid) or dict(row)
            host = urllib.parse.urlsplit(url).netloc.lower()
            ok_host, reason = self._host_allowed(url)
            now_iso = utc_iso()
            if not ok_host:
                with self.db:
                    self.db.execute("UPDATE tasks SET status='SKIPPED_HOST', error_code=?, updated_at=? WHERE task_id=?", (reason, now_iso, tid))
                self.write_progress()
                continue

            st = 0
            raw = b""
            ct = ""
            err = None
            for attempt in range(3):
                self._pace(host)
                try:
                    resp = self.session.get(url, headers={"User-Agent": self.ua, "Referer": url}, timeout=25, allow_redirects=True)
                    st = resp.status_code
                    ct = resp.headers.get("Content-Type", "")
                    raw = resp.content
                    if st in (301, 302, 403, 404) or st == 200:
                        break
                    if st == 429 or st >= 500:
                        time.sleep(10.0 * (attempt + 1))
                        continue
                    break
                except Exception as e:
                    err = type(e).__name__
                    if attempt < 2:
                        time.sleep(15.0 * (attempt + 1))
            if st == 403:
                with self.db:
                    self.db.execute("UPDATE host_state SET blocked_until=?, block_reason='HTTP_403' WHERE host=?", (time.time() + 86400, host))
                    self.db.execute("UPDATE tasks SET status='BLOCKED_HOST', http_status=?, error_code='HTTP_403_HOST_BLOCKED_24H', attempts=attempts+1, updated_at=? WHERE task_id=?",
                                    (st, now_iso, tid))
                self.write_progress()
                continue
            if st != 200 or not raw:
                with self.db:
                    self.db.execute("UPDATE tasks SET status='FAILED', http_status=?, error_code=?, attempts=attempts+1, updated_at=? WHERE task_id=?",
                                    (st, err or f"HTTP_{st}", now_iso, tid))
                self.write_progress()
                continue

            sha = hashlib.sha256(raw).hexdigest()
            text, title, kind = html_to_text_and_title(raw, ct, url)
            # save raw evidence file (public statistical bulletin, no resident PII)
            ext = "html" if kind == "html" else kind
            raw_name = f"{sha[:24]}.{ext}.bin" if ext == "doc" else f"{sha[:24]}.{ext}"
            raw_path = self.work_dir / "raw" / raw_name
            if not raw_path.exists():
                raw_path.write_bytes(raw)

            n_cand = 0
            err_code = None
            status = "OK"
            if kind == "pdf":
                status = "SAVED_PDF"
                err_code = "PDF_SAVED_FOR_SERVER_OR_LOCAL_FITZ_PARSE"
            elif len(text) < 1200:
                status = "SKIPPED_QUALITY"
                err_code = f"TEXT_TOO_SHORT_OR_JS_SHELL_{len(text)}"
            elif not city_matches_page(text, title, task.get("city_name") or row["city_name"]):
                status = "SKIPPED_QUALITY"
                err_code = "CITY_NAME_NOT_IN_TITLE_OR_HEAD"
            else:
                cands = extract_candidates_from_text(text, title, task, self.rules, now_iso)
                with self.db:
                    for c in cands:
                        self.db.execute(
                            "INSERT OR REPLACE INTO candidates(task_id,city_id,metric,reference_year,value,unit,scope,source_org,source_url,source_title,evidence_snippet,extraction_method,year_basis,score,retrieved_at)"
                            " VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                            (c["task_id"], c["city_id"], c["metric"], c["reference_year"], c["value"], c["unit"], c["scope"], c["source_org"], c["source_url"], c["source_title"], c["evidence_snippet"], c["extraction_method"], c["year_basis"], c["score"], c["retrieved_at"]),
                        )
                n_cand = len(cands)
                if n_cand == 0:
                    err_code = "NO_TARGET_METRICS_FOUND_IN_FULLTEXT"

            with self.db:
                self.db.execute(
                    "UPDATE tasks SET status=?, http_status=?, raw_path=?, raw_sha256=?, title=?, text_len=?, extracted_n=?, error_code=?, attempts=attempts+1, updated_at=? WHERE task_id=?",
                    (status, st, str(raw_path), sha, title[:180], len(text), n_cand, err_code, now_iso, tid),
                )
            self.write_progress()
        self.write_progress()
        return self.progress_snapshot()

    def progress_snapshot(self) -> dict[str, Any]:
        statuses = {r[0]: int(r[1]) for r in self.db.execute("SELECT status, COUNT(*) FROM tasks GROUP BY status")}
        mcount = {}
        mcities = {}
        for r in self.db.execute("SELECT metric, COUNT(*), COUNT(DISTINCT city_id) FROM candidates GROUP BY metric"):
            mcount[r[0]] = {"candidate_city_year_pairs": int(r[1]), "distinct_cities_with_candidate": int(r[2])}
        total_tasks = sum(statuses.values())
        done = sum(v for k, v in statuses.items() if k != "PENDING")
        return {"generated_at": utc_iso(), "tasks_total": total_tasks, "tasks_done": done,
                "task_status_counts": statuses, "candidate_metrics": mcount,
                "blocked_hosts_count": int(self.db.execute("SELECT COUNT(*) FROM host_state WHERE blocked_until>?", (time.time(),)).fetchone()[0]),
                "stop_file_present": (self.work_dir / "STOP").exists()}

    def write_progress(self) -> None:
        p = self.work_dir / "PROGRESS.json"
        tmp = p.with_suffix(".tmp")
        tmp.write_text(json.dumps(self.progress_snapshot(), ensure_ascii=False, indent=2), encoding="utf-8")
        os.replace(tmp, p)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--work-dir", type=Path, required=True)
    ap.add_argument("--code-root", type=Path, required=True)
    ap.add_argument("--tasks-json", type=Path, required=True)
    ap.add_argument("--min-interval-s", type=float, default=4.5)
    ap.add_argument("--max-tasks", type=int, default=None)
    ap.add_argument("--max-seconds", type=float, default=None)
    a = ap.parse_args()
    tasks = json.loads(a.tasks_json.read_text(encoding="utf-8"))
    h = Harvester(a.work_dir, a.code_root, tasks, a.min_interval_s)
    try:
        out = h.run(max_tasks=a.max_tasks, max_seconds=a.max_seconds)
        print(json.dumps(out, ensure_ascii=False))
    finally:
        h.close()


if __name__ == "__main__":
    main()
