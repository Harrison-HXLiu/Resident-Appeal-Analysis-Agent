"""Apply verified anchor-based patch to produce official_global_collector_lab_p92.py from Phase 9.1 collector.

Phase 9.2 additions on top of initial patch:
- Multi-band weighted fair scheduling (top-3 priority bands rotate, every 10th pick global least-visited host)
  so online message tasks (band 140), six-dim priority missing-city seeds (band 139/138) and legacy stats queue all progress.
- Province-table city limits raised: cid_rows LIMIT 16 -> 45, child inheritance cid_rows[:20] -> [:45].
- YB_TABLE_ANCHOR_RE expanded for GDP & 3 industry absolute value-added tables (exclude index 指数).
- yearbook_image per-host cap 35 -> 150; yearbook_table_page cap 40 -> 120.
- discover_children for data_nav_index & bulletin_index: follow 统计公报/统计年鉴 sub-index links; follow same-host pagination links
  (下一页 / 2..8 / index_N.html with N<=8) on bulletin_index depth<=3 (cap 8 per page).
- Extra strict registered_pop_wan extraction on stats HTML pages (pre-modifier-only guard; no trailing-clause pollution).
"""
from pathlib import Path

HERE = Path(__file__).resolve().parent
SRC = HERE / "official_global_collector_lab_baseline.py" if (HERE / "official_global_collector_lab_baseline.py").exists() else (HERE / "official_global_collector_lab.py")
DST = HERE / "official_global_collector_lab_p92.py"


def rep(src: str, old: str, new: str) -> str:
    cnt = src.count(old)
    assert cnt == 1, f"anchor count {cnt} != 1 for: {old[:120]!r}"
    return src.replace(old, new, 1)


def main():
    # Base Phase 9.1 clean source (SRC local copy is Phase 9.1 original — verify it doesn't already have MSG_MOD)
    s = SRC.read_text(encoding="utf-8")
    if "p92_message_collector" in s:
        # local SRC already patched earlier -> use .p91 backup if needed; local SRC should be Phase 9.1 original
        raise RuntimeError("local SRC official_global_collector_lab.py already contains p92 patch; restore from Phase 9.1 baseline")

    s = rep(
        s,
        '"""Phase 9.1 single global official source collector on lab (CPU, detached, resumable).',
        '"""Phase 9.2 single global official + public resident-message collector on lab (CPU, detached, resumable).',
    )
    s = rep(
        s,
        'sys.path.insert(0, "/ssd/rads_phase91/deep_code")\n',
        'sys.path.insert(0, "/ssd/rads_phase91/deep_code")\n'
        'if Path("/ssd/rads_phase92_code").exists():\n'
        '    sys.path.insert(0, "/ssd/rads_phase92_code")\n'
        'if Path("/home/ubuntu/rads_phase90_code_v2/data-pipeline/src").exists():\n'
        '    sys.path.insert(0, "/home/ubuntu/rads_phase90_code_v2/data-pipeline/src")\n'
        'if Path("/ssd/rads_phase92_code/configs/privacy_rules.yaml").exists():\n'
        '    os.environ.setdefault("NATIONAL_PRIVACY_RULES", "/ssd/rads_phase92_code/configs/privacy_rules.yaml")\n',
    )
    s = rep(
        s,
        "import deep_saved_extract_lab as D\n",
        "import deep_saved_extract_lab as D\nimport p92_message_collector as MSG_MOD\n",
    )
    s = rep(
        s,
        "MIN_INTERVAL_S = 12.5",
        "MIN_INTERVAL_S = 12.65  # 12.5s hard floor + 0.15s execution-jitter margin",
    )
    # Allow official .xlsx/.xls (already allowed) and explicit .zip bulk yearbook downloads (rate-gated, capped at 80MB)
    s = rep(
        s,
        '    if lowp.endswith((".zip", ".rar", ".7z", ".exe", ".mp4", ".wmv", ".avi", ".css", ".js", ".ico", ".mp3", ".wps")):\n        return False',
        '    if lowp.endswith((".rar", ".7z", ".exe", ".mp4", ".wmv", ".avi", ".css", ".js", ".ico", ".mp3", ".wps")):\n        return False',
    )
    s = rep(
        s,
        "MAX_BYTES = 25 * 1024 * 1024",
        "MAX_BYTES = 25 * 1024 * 1024\nMAX_BYTES_ZIP = 80 * 1024 * 1024",
    )
    # raw_http_request_once per-URL cap (80MB for .zip else MAX_BYTES)
    s = rep(
        s,
        "                    if total > MAX_BYTES:\n                        note = \"MAX_BYTES_EXCEEDED_PARTIAL\"\n                        break",
        "                    cap_b = MAX_BYTES_ZIP if url.lower().split('?')[0].endswith('.zip') else MAX_BYTES\n"
        "                    if total > cap_b:\n"
        "                        note = \"MAX_BYTES_EXCEEDED_PARTIAL\"\n"
        "                        break",
    )
    # raw_xls and raw_zip dirs creation in WORK mkdir loop
    s = rep(
        s,
        'for sub in ("raw_html", "raw_pdf", "raw_doc", "raw_img"):',
        'for sub in ("raw_html", "raw_pdf", "raw_doc", "raw_img", "raw_xls", "raw_zip"):',
    )
    # process_one branches for xlsx/xls/zip binaries placed right after docx branch (before .doc OLE branch)
    s = rep(
        s,
        "        elif body[:4].hex() == \"d0cf11e0\" or url.lower().split(\"?\")[0].endswith(\".doc\") or \"msword\" in ct:",
        "        elif body[:2] == b\"PK\" and (url.lower().split('?')[0].endswith('.xlsx') or 'spreadsheetml' in ct or 'excel' in ct or kind == 'excel_attachment'):\n"
        "            sha = sha256_bytes(body)\n"
        "            fp = WORK / 'raw_xls' / f'{sha[:32]}.xlsx'\n"
        "            fp.write_bytes(body)\n"
        "            saved_raw_path = str(fp)\n"
        "            self.bin_count += 1\n"
        "            with (WORK / 'bin_manifest.jsonl').open('a', encoding='utf-8') as mf:\n"
        "                mf.write(json.dumps({'path': str(fp), 'kind': 'xlsx', 'sha256': sha, 'bytes': len(body), 'url': url, 'final_url': final_url, 'city_ids': cid_rows, 'fetched_at': now_iso}, ensure_ascii=False) + '\\n')\n"
        "            status_out = 'SAVED_XLSX_FOR_TABLE_PARSE'\n"
        "        elif url.lower().split('?')[0].endswith('.xls') or body[:4].hex() == 'd0cf11e0':\n"
        "            # .doc OLE also starts d0cf11e0 — distinguish by URL suffix / content-type first\n"
        "            is_doc_like = url.lower().split('?')[0].endswith('.doc') or ('msword' in ct and not url.lower().split('?')[0].endswith(('.xls', '.xlsx')))\n"
        "            if is_doc_like:\n"
        "                sha = sha256_bytes(body)\n"
        "                fp = WORK / 'raw_doc' / f'{sha[:32]}.doc'\n"
        "                fp.write_bytes(body)\n"
        "                saved_raw_path = str(fp)\n"
        "                self.bin_count += 1\n"
        "                with (WORK / 'bin_manifest.jsonl').open('a', encoding='utf-8') as mf:\n"
        "                    mf.write(json.dumps({'path': str(fp), 'kind': 'doc', 'sha256': sha, 'bytes': len(body), 'url': url, 'final_url': final_url, 'city_ids': cid_rows, 'fetched_at': now_iso}, ensure_ascii=False) + '\\n')\n"
        "                status_out = 'SAVED_DOC_FOR_LOCAL_ANTIWORD'\n"
        "            else:\n"
        "                sha = sha256_bytes(body)\n"
        "                fp = WORK / 'raw_xls' / f'{sha[:32]}.xls'\n"
        "                fp.write_bytes(body)\n"
        "                saved_raw_path = str(fp)\n"
        "                self.bin_count += 1\n"
        "                with (WORK / 'bin_manifest.jsonl').open('a', encoding='utf-8') as mf:\n"
        "                    mf.write(json.dumps({'path': str(fp), 'kind': 'xls', 'sha256': sha, 'bytes': len(body), 'url': url, 'final_url': final_url, 'city_ids': cid_rows, 'fetched_at': now_iso}, ensure_ascii=False) + '\\n')\n"
        "                status_out = 'SAVED_XLS_FOR_TABLE_PARSE'\n"
        "        elif url.lower().split('?')[0].endswith('.zip') or 'zip' in ct and body[:2] == b'PK':\n"
        "            sha = sha256_bytes(body)\n"
        "            fp = WORK / 'raw_zip' / f'{sha[:32]}.zip'\n"
        "            fp.write_bytes(body)\n"
        "            saved_raw_path = str(fp)\n"
        "            self.bin_count += 1\n"
        "            with (WORK / 'bin_manifest.jsonl').open('a', encoding='utf-8') as mf:\n"
        "                mf.write(json.dumps({'path': str(fp), 'kind': 'zip', 'sha256': sha, 'bytes': len(body), 'url': url, 'final_url': final_url, 'city_ids': cid_rows, 'fetched_at': now_iso}, ensure_ascii=False) + '\\n')\n"
        "            status_out = 'SAVED_ZIP_FOR_BULK_PARSE'\n"
        "        elif body[:4].hex() == \"d0cf11e0\" or url.lower().split(\"?\")[0].endswith(\".doc\") or \"msword\" in ct:",
    )
    # discover_children: excel and yearbook zip attachments inside bulletin/yearbook blocks
    s = rep(
        s,
        "                is_doc_att = (urllib.parse.urlparse(href).path.lower().endswith((\".pdf\", \".doc\", \".docx\"))",
        "                is_excel_att = (urllib.parse.urlparse(href).path.lower().endswith((\".xls\", \".xlsx\")))\n"
        "                is_zip_att = (urllib.parse.urlparse(href).path.lower().endswith(\".zip\") and bool(re.search(r\"(年鉴|年度数据|数据包|excel|表)\", anc_core or '')) and len(anc_core or '') <= 60)\n"
        "                if is_excel_att or is_zip_att:\n"
        "                    try:\n"
        "                        full_e = urllib.parse.urldefrag(urllib.parse.urljoin(final_url, href))[0]\n"
        "                        if url_allowed(full_e) and (urllib.parse.urlparse(full_e).hostname or '') == host and len(out) < 40:\n"
        "                            out.append((full_e, 'excel_attachment' if is_excel_att else 'yearbook_zip_download', depth + 1))\n"
        "                    except Exception:\n"
        "                        pass\n"
        "                is_doc_att = (urllib.parse.urlparse(href).path.lower().endswith((\".pdf\", \".doc\", \".docx\"))",
    )
    # Also allow excel attachment links on yearbook pages (outside bulletin block which only runs for bulletin/data_nav kinds):
    s = rep(
        s,
        "        # Dedup by url keeping first kind\n        seen_u, uniq = set(), []\n",
        "        # Excel attachments on yearbook_link/yearbook_table_page too (many yearbook pages are HTML lists with .xls links)\n"
        "        if kind in ('yearbook_link', 'yearbook_table_page', 'yearbook_frame') and depth <= 4:\n"
        "            for a in doc.xpath('//a[@href]'):\n"
        "                if len(out) >= 60:\n"
        "                    break\n"
        "                href = str(a.get('href') or '').strip()\n"
        "                if not href or not urllib.parse.urlparse(href).path.lower().endswith(('.xls', '.xlsx')):\n"
        "                    continue\n"
        "                try:\n"
        "                    full_x = urllib.parse.urldefrag(urllib.parse.urljoin(final_url, href))[0]\n"
        "                    if url_allowed(full_x) and (urllib.parse.urlparse(full_x).hostname or '') == host:\n"
        "                        out.append((full_x, 'excel_attachment', depth + 1))\n"
        "                except Exception:\n"
        "                    continue\n"
        "        # Dedup by url keeping first kind\n        seen_u, uniq = set(), []\n",
    )

    s = rep(
        s,
        "MAX_QUEUE_TOTAL = 4000",
        "MAX_QUEUE_TOTAL = 4000  # legacy constant retained; pending cap below uses PENDING/RUNNING count\nMAX_PENDING_GLOBAL_STATS = 60000",
    )
    s = rep(
        s,
        'YB_TABLE_ANCHOR_RE = re.compile(r"(户籍人口|年末户籍|户籍总人口|常住人口|年末人口|人口数|人均地区生产总值|人均可支配收入|三次产业)")',
        'YB_TABLE_ANCHOR_RE = re.compile(r"(户籍人口|年末户籍|户籍总人口|常住人口|年末人口|人口数|各市人口|人均地区生产总值|人均生产总值|人均可支配收入|三次产业|第一产业增加值|第二产业增加值|第三产业增加值|地区生产总值|增加值)")',
    )
    s = rep(
        s,
        'YB_EXCL_ANCHOR_RE = re.compile(r"(从业人员|平均工资|职工工资|失业率|社保|保险|医保|公积金)")',
        'YB_EXCL_ANCHOR_RE = re.compile(r"(从业人员|平均工资|职工工资|失业率|社保|保险|医保|公积金|指数|产值指数|就业)")',
    )

    # StateDB changes
    s = rep(
        s,
        '        try:\n            self.con.execute("ALTER TABLE queue ADD COLUMN raw_path TEXT")\n        except sqlite3.OperationalError:\n            pass\n',
        '        try:\n            self.con.execute("ALTER TABLE queue ADD COLUMN raw_path TEXT")\n        except sqlite3.OperationalError:\n            pass\n'
        '        try:\n            self.con.execute("ALTER TABLE http_audit ADD COLUMN req_method TEXT")\n        except sqlite3.OperationalError:\n            pass\n',
    )
    s = rep(
        s,
        '        cnt = self.con.execute("SELECT COUNT(*) FROM queue").fetchone()[0]\n',
        '        cnt = self.con.execute("SELECT COUNT(*) FROM queue WHERE status IN (\'PENDING\',\'RUNNING\')").fetchone()[0]\n',
    )
    s = rep(
        s,
        '            if cnt >= MAX_QUEUE_TOTAL:\n                return False',
        '            if cnt >= MAX_PENDING_GLOBAL_STATS:\n                return False',
    )

    # GlobalCollector init
    s = rep(
        s,
        '        self.city_meta = json.loads(Path("/ssd/rads_phase91/deep_code/city289_meta.json").read_text(encoding="utf-8"))\n        self._alias_owner = self._build_alias_owner()\n',
        '        self.city_meta = json.loads(Path("/ssd/rads_phase91/deep_code/city289_meta.json").read_text(encoding="utf-8"))\n'
        '        self._alias_owner = self._build_alias_owner()\n'
        '        self.HostBlockedNowExc = HostBlockedNow\n'
        '        self._sched_turn = 0\n'
        '        self.msg_ext = MSG_MOD.MessageExtension(db.con, WORK, self.city_meta)\n',
    )

    # HTTP method generalized
    old_http_start = "    def raw_http_get_once(self, url: str, is_robots: bool) -> dict:"
    old_http_end = "    def get_with_redirects(self, url: str, is_robots: bool = False) -> dict:"
    i0, i1 = s.index(old_http_start), s.index(old_http_end)
    new_http = '''    def raw_http_get_once(self, url: str, is_robots: bool) -> dict:
        """Compatibility wrapper for single wire HTTP GET (Phase 9.1 stats path)."""
        return self.raw_http_request_once(url, is_robots, method="GET")

    def raw_http_request_once(self, url: str, is_robots: bool, method: str = "GET", body_form=None,
                              body_is_json: bool = False, referer: str = "", extra_headers: dict | None = None) -> dict:
        """One single wire HTTP request, global >=12.5s rate-gated, no redirects, no retries, verify=True, cookies cleared after each call."""
        method = (method or "GET").upper()
        if not self._enforce_global_rate(is_robots):
            raise InterruptedError("stopped by STOP file during rate wait")
        p = urllib.parse.urlparse(url)
        host = p.hostname or ""
        t0_m = time.monotonic()
        t0_w = time.time()
        status, nbytes, headers_out, body, note = 0, 0, {}, b"", ""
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
            with self.session.request(method, url, **kwargs) as resp:
                status = int(resp.status_code)
                headers_out = {k.lower(): v for k, v in resp.headers.items()}
                chunks, total = [], 0
                for ch in resp.iter_content(chunk_size=65536):
                    if not ch:
                        continue
                    chunks.append(ch)
                    total += len(ch)
                    if total > MAX_BYTES:
                        note = "MAX_BYTES_EXCEEDED_PARTIAL"
                        break
                body = b"".join(chunks)
                nbytes = len(body)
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
        return {"url": url, "status": status, "headers": headers_out, "body": body, "note": note, "bytes": nbytes}

'''
    s = s[:i0] + new_http + s[i1:]

    old_gwr_start = "    def get_with_redirects(self, url: str, is_robots: bool = False) -> dict:"
    old_gwr_end = "    def check_robots_allowed(self, url: str) -> tuple[bool, str]:"
    j0, j1 = s.index(old_gwr_start), s.index(old_gwr_end)
    new_gwr = '''    def get_with_redirects(self, url: str, is_robots: bool = False, method: str = "GET", body_form=None,
                           body_is_json: bool = False, referer: str = "", extra_headers: dict | None = None) -> dict:
        method = (method or "GET").upper()
        cur = url
        hops = 0
        while True:
            p = urllib.parse.urlparse(cur)
            host = p.hostname or ""
            bh = self.is_host_blocked(host)
            if bh:
                raise HostBlockedNow(f"host {host} blocked: {bh}")
            if not is_robots and not url_allowed(cur):
                return {"url": cur, "status": 0, "body": b"", "headers": {}, "note": "URL_DISALLOWED_BY_POLICY", "bytes": 0}
            r = self.raw_http_request_once(cur, is_robots, method=method, body_form=body_form, body_is_json=body_is_json, referer=referer, extra_headers=extra_headers)
            if r["status"] in (301, 302, 303, 307, 308) and r["headers"].get("location"):
                loc = urllib.parse.urljoin(cur, r["headers"]["location"])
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

'''
    s = s[:j0] + new_gwr + s[j1:]

    # discover_children improvements
    # 1) yearbook caps & image caps (replace in is_yb_kind section — count occurrences carefully)
    s = rep(s, "if host_counts.get(\"yearbook_frame\", 0) >= 18:", "if host_counts.get(\"yearbook_frame\", 0) >= 24:")
    s = s.replace("if host_counts.get(\"yearbook_image\", 0) < 35:", "if host_counts.get(\"yearbook_image\", 0) < 150:")
    s = s.replace("if host_counts.get(\"yearbook_table_page\", 0) >= 40:", "if host_counts.get(\"yearbook_table_page\", 0) >= 120:")
    assert s.count("host_counts.get(\"yearbook_image\", 0) < 150:") == 2, "expected 2 image cap sites updated"

    # 2) sub-index & pagination discovery block added into bulletin_index/data_nav_index branch
    old_sub_anchor = '\n                is_sub_gb_index = (kind == "data_nav_index" and anc_core in ("统计公报", "年度公报", "年度统计公报") and depth < 2)\n'
    new_sub_anchor = (
        '\n                is_sub_gb_index = (kind in ("data_nav_index", "bulletin_index") and depth < 2 and len(anc_core) <= 20\n'
        '                                   and ("统计公报" in anc_core or ("各市" in anc_core and "公报" in anc_core) or ("市州" in anc_core and "公报" in anc_core)))\n'
        '                is_sub_yb_index = (kind == "data_nav_index" and depth < 2 and len(anc_core) <= 16 and "统计年鉴" in anc_core)\n'
        '                is_pg_link = (kind == "bulletin_index" and depth < 3 and (\n'
        '                    anc_core in ("下一页", "下页", "下一页>", "下一页»")\n'
        '                    or re.fullmatch(r"[2-8]", anc_core or "")\n'
        '                    or re.search(r"index_[1-8]\\.html?$", urllib.parse.urlparse(href).path)\n'
        '                ))\n'
    )
    s = rep(s, old_sub_anchor, new_sub_anchor)
    s = rep(
        s,
        '                if not (is_art or is_sub_gb_index or is_doc_att):\n                    continue',
        '                if not (is_art or is_sub_gb_index or is_doc_att or is_sub_yb_index or is_pg_link):\n                    continue',
    )
    s = rep(
        s,
        '                if is_doc_att:\n                    ck = "doc_attachment"\n                elif is_sub_gb_index:\n                    ck = "bulletin_index"\n                else:\n                    ck = "bulletin_article"',
        '                if is_doc_att:\n                    ck = "doc_attachment"\n                elif is_sub_yb_index:\n                    ck = "yearbook_link"\n                elif is_sub_gb_index or is_pg_link:\n                    ck = "bulletin_index"\n                else:\n                    ck = "bulletin_article"',
    )
    # sub-index count budget: existing n_added >= 25 break fine (25 links/page covers articles + pagination)

    # _next_task_row weighted band rotation
    old_next_start = "    def _next_task_row(self):"
    old_next_end = "    def process_one(self) -> bool:"
    k0, k1 = s.index(old_next_start), s.index(old_next_end)
    new_next = '''    def _next_task_row(self):
        """Multi-band weighted fair scheduling across top-3 priority bands + periodic global least-visited-host rotation.

        Guarantees online messages, six-dim priority seeds and legacy stats queue all make steady progress
        without starving any active band (single process, >=12.5s global rate gate unchanged).
        """
        cands = self.db.con.execute(
            "SELECT * FROM queue WHERE status='PENDING' ORDER BY priority DESC, added_at ASC LIMIT 1200"
        ).fetchall()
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

        # Every 10th task: pick global least-visited host across ALL PENDING to drain long-tail original queue
        if self._sched_turn % 10 == 9:
            pool = cands[:400]
            return min(pool, key=key_fn)

        bands = sorted({int(float(r["priority"]) // 5.0) for r in cands}, reverse=True)
        chosen_band = bands[(self._sched_turn - 1) % min(len(bands), 3)]
        band_cands = [r for r in cands if int(float(r["priority"]) // 5.0) == chosen_band]
        return min(band_cands, key=key_fn)

'''
    s = s[k0:k1] and s[:k0] + new_next + s[k1:]

    # process_one message branch + LIMIT 45 cid_rows + extra regpop extraction
    s = rep(
        s,
        '        row = self._next_task_row()\n        if row is None:\n            return False\n        url = row["url"]\n',
        '        row = self._next_task_row()\n'
        '        if row is None:\n'
        '            return False\n'
        '        if "msg_source_key" in row.keys() and row["msg_source_key"]:\n'
        '            return self.msg_ext.run_task(self, row)\n'
        '        url = row["url"]\n',
    )
    s = rep(
        s,
        'cid_rows = [r[0] for r in self.db.con.execute("SELECT city_id FROM queue_city WHERE url=? ORDER BY city_id LIMIT 16", (url,)).fetchall()]',
        'cid_rows = [r[0] for r in self.db.con.execute("SELECT city_id FROM queue_city WHERE url=? ORDER BY city_id LIMIT 45", (url,)).fetchall()]',
    )
    s = rep(
        s,
        '                    cities_for_children = cid_rows[:20]',
        '                    cities_for_children = cid_rows[:45]',
    )
    # Auto-attribute cities from page title/lead text when queue_city sparse, plus strict extra regpop
    s = rep(
        s,
        '                # candidates extraction for linked cities\n                all_cands_page = []\n                for cid in cid_rows:',
        '                # P92 auto-attribute city_ids from page title/lead when sparse (zero extra HTTP requests)\n'
        '                try:\n'
        '                    if kind in ("bulletin_article", "yearbook_link", "yearbook_table_page", "bulletin_index"):\n'
        '                        doc_t = D.parse_html_doc(body)\n'
        '                        lead_txt = D.ntext(" ".join(doc_t.xpath("//title/text()")) + " " + doc_t.text_content()[:1200])\n'
        '                        auto_cids = list(cid_rows)\n'
        '                        for ccid, ccm in self.city_meta.items():\n'
        '                            if ccid not in auto_cids and ccm["city_name"] in lead_txt:\n'
        '                                auto_cids.append(ccid)\n'
        '                        if len(auto_cids) != len(cid_rows):\n'
        '                            cid_rows = auto_cids[:45]\n'
        '                            for ac in cid_rows:\n'
        '                                self.db.con.execute("INSERT OR IGNORE INTO queue_city(url,city_id,priority) VALUES (?,?,?)", (url, ac, float(row["priority"])))\n'
        '                            self.db.con.commit()\n'
        '                except Exception:\n'
        '                    pass\n'
        '                # P92 title-city guard: on single-city bulletins only extract inline values for cities named in <title>\n'
        '                loop_cids = list(cid_rows)\n'
        '                try:\n'
        '                    if kind == "bulletin_article":\n'
        '                        doc_tt = D.parse_html_doc(body)\n'
        '                        t_only = D.ntext(" ".join(doc_tt.xpath("//title/text()")))\n'
        '                        tcids = [cc for cc, cmx in self.city_meta.items() if cmx["city_name"] in t_only]\n'
        '                        if not tcids:\n'
        '                            lead200 = D.ntext(doc_tt.text_content()[:200])\n'
        '                            tcids = [cc for cc, cmx in self.city_meta.items() if cmx["city_name"] in lead200]\n'
        '                        if tcids:\n'
        '                            loop_cids = tcids[:5]\n'
        '                except Exception:\n'
        '                    pass\n'
        '                # candidates extraction for linked cities\n                all_cands_page = []\n                for cid in loop_cids:',
    )
    s = rep(
        s,
        '                # dedup page candidates by (city_id, metric, year, value, url, scope)\n',
        '                # P92 additional strict registered_pop extraction (pre-modifier-only guard, explicit year or 年末)\n'
        '                try:\n'
        '                    import p92_extra_regpop as XREG\n'
        '                    extra_reg = XREG.extract_regpop_from_html_body(body, final_url, loop_cids, self.city_meta, now_iso)\n'
        '                    all_cands_page.extend(extra_reg)\n'
        '                except Exception:\n'
        '                    pass\n'
        '                # dedup page candidates by (city_id, metric, year, value, url, scope)\n',
    )

    # Offline DB-only CLI flags before flock + idle incremental wait
    s = rep(
        s,
        '    # Single global lock\n',
        '    # Offline DB-only message seed/export operations (no HTTP; safe alongside running collector via WAL)\n'
        '    for i_a, a_v in enumerate(sys.argv):\n'
        '        if a_v == "--load-message-seeds" and i_a + 1 < len(sys.argv):\n'
        '            db_pre = StateDB(WORK / "crawl_state.sqlite")\n'
        '            seeds_data = json.loads(Path(sys.argv[i_a + 1]).read_text(encoding="utf-8"))\n'
        '            m_ext = MSG_MOD.MessageExtension(db_pre.con, WORK, json.loads(Path("/ssd/rads_phase91/deep_code/city289_meta.json").read_text(encoding="utf-8")))\n'
        '            print(json.dumps(m_ext.load_seeds(seeds_data), ensure_ascii=False), flush=True)\n'
        '            db_pre.con.close()\n'
        '            return\n'
        '        if a_v == "--export-message-snapshots" and i_a + 1 < len(sys.argv):\n'
        '            db_pre = StateDB(WORK / "crawl_state.sqlite")\n'
        '            m_ext = MSG_MOD.MessageExtension(db_pre.con, WORK, json.loads(Path("/ssd/rads_phase91/deep_code/city289_meta.json").read_text(encoding="utf-8")))\n'
        '            out_sum = m_ext.export_snapshots(Path(sys.argv[i_a + 1]))\n'
        '            print(json.dumps({"clean_rows_total_all_sources": out_sum["clean_rows_total_all_sources"], "unified_canonical_deduped_rows": out_sum["unified_canonical_deduped_rows"], "manifest": str(Path(sys.argv[i_a + 1]) / "manifest.json")}, ensure_ascii=False), flush=True)\n'
        '            db_pre.con.close()\n'
        '            return\n'
        '    # Single global lock\n',
    )
    s = rep(
        s,
        '        if not has_work:\n            gc.heartbeat("QUEUE_IDLE_ALL_DONE")\n            print(json.dumps({"event": "queue_idle_done", "at": utc_iso(), "counts": gc.queue_counts()}, ensure_ascii=False), flush=True)\n            break\n',
        '        if not has_work:\n'
        '            enq_inc = 0\n'
        '            try:\n'
        '                enq_inc = gc.msg_ext.enqueue_incremental_refreshes_due()\n'
        '            except Exception as exc_inc:\n'
        '                print(f"[INCREMENTAL ERR] {type(exc_inc).__name__}: {str(exc_inc)[:120]}", flush=True)\n'
        '            if enq_inc > 0:\n'
        '                gc.heartbeat("RUNNING", incremental_enqueued=enq_inc)\n'
        '                continue\n'
        '            gc.heartbeat("IDLE_WAITING_INCREMENTAL")\n'
        '            print(json.dumps({"event": "idle_waiting_incremental", "at": utc_iso(), "counts": gc.queue_counts()}, ensure_ascii=False), flush=True)\n'
        '            if not gc._sleep_interruptible(60.0):\n'
        '                break\n'
        '            continue\n',
    )

    DST.write_text(s, encoding="utf-8", newline="\n")
    compile(s, str(DST), "exec")
    print("WROTE P92 collector v2:", DST, "lines:", len(s.splitlines()))


if __name__ == "__main__":
    main()
