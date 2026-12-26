"""Deterministic offline source loader and verbatim quote/table verifier for six-dim V10.

Used by scripts/d12_build_sixdim_v10_candidate.py (and offline spec preparation).
ZERO network I/O. Never disables TLS (no network calls at all here).
"""
from __future__ import annotations

import hashlib
import html
import io
import json
import os
import re
import subprocess
import zipfile
import warnings
warnings.filterwarnings("ignore")

import fitz  # PyMuPDF
from bs4 import BeautifulSoup

AW_PATH = r"C:\Users\蓝思间\Git\mingw64\bin\antiword.EXE"
WS_RE = re.compile(r"\s+")


def compact_text(s: str) -> str:
    """Remove layout whitespace and non-breaking/full-width spaces only (characters & punctuation untouched)."""
    return s.replace("\u00a0", "").replace("\u3000", "").replace("\u200b", "").replace("\ufeff", "").strip() if False else re.sub(r"\s+", "", s.replace("\u3000", "").replace("\u00a0", ""))


def html_to_clean_lines(raw_html: str) -> tuple[str, list[str]]:
    title = ""
    mt = re.search(r"<title[^>]*>(.*?)</title>", raw_html, re.S | re.I)
    if mt:
        title = re.sub(r"\s+", " ", html.unescape(re.sub(r"<[^>]+>", "", mt.group(1)))).strip()
    s = re.sub(r"<script\b.*?</script>|<style\b.*?</style>|<noscript\b.*?</noscript>", " ", raw_html, flags=re.S | re.I)
    s = re.sub(r"</(?:p|div|tr|li|h[1-6]|section|article)>|<br\s*/?>", "\n", s, flags=re.I)
    t = html.unescape(re.sub(r"<[^>]+>", "", s))
    lines = [re.sub(r"[ \t\r\f\v]+", " ", ln).strip() for ln in t.split("\n")]
    lines = [ln for ln in lines if ln]
    return title, lines


def docx_bytes_to_text(b: bytes) -> str:
    with zipfile.ZipFile(io.BytesIO(b)) as zf:
        x = zf.read("word/document.xml").decode("utf-8", "replace")
    x = re.sub(r"</w:p>", "\n", x)
    t = html.unescape(re.sub(r"<[^>]+>", "", x))
    return t


def doc_bytes_to_text(b: bytes, suffix_path: str) -> str:
    if os.path.exists(AW_PATH):
        try:
            r = subprocess.run([AW_PATH, "-m", "UTF-8.txt", suffix_path], capture_output=True, timeout=60)
            t = r.stdout.decode("utf-8", "replace")
            if len(t) >= 300 and ("公报" in t or "统计" in t):
                return t
        except Exception:
            pass
    # offline fallback on given temp suffix path
    raw = open(suffix_path, "rb").read()
    txt = raw.decode("utf-16le", "ignore")
    runs = re.findall(r"[\u4e00-\u9fff0-9A-Za-z，。；：、（）()%％\.\-\s]{20,}", txt)
    return " ".join(runs)


class SourceBundle:
    """Loaded text/tables of one official source file, with integrity metadata."""

    def __init__(self, kind: str, pages: list[str], title: str, meta: dict):
        self.kind = kind  # 'html', 'pdf', 'doc', 'docx', 'image', 'v9_evidence', 'xls_table'
        self.pages = pages  # for html/doc/docx single string at index 0 (may contain \n)
        self.title = title
        self.meta = meta  # includes source_url, sha256, cache_file/local_path, url_basis
        self.full_compact = compact_text("\n".join(pages))
        # For line-broken HTML pages: also keep a joined version without line breaks for substring searches
        self.pages_compact = [compact_text(p) for p in pages]

    def find_span(self, start_anchor: str, end_anchor: str, max_chars: int = 900, must_have: list[str] | None = None, page_hint: int | None = None) -> tuple[str, int]:
        must_have = must_have or []
        sc = compact_text(start_anchor)
        ec = compact_text(end_anchor)
        page_indices = [page_hint - 1] if page_hint else list(range(len(self.pages_compact)))
        for pi in page_indices:
            if pi < 0 or pi >= len(self.pages_compact):
                continue
            pc = self.pages_compact[pi]
            pos = 0
            while True:
                si = pc.find(sc, pos)
                if si < 0:
                    break
                epos = si
                while True:
                    ei = pc.find(ec, epos)
                    if ei < 0:
                        break
                    end = max(si + len(sc), ei + len(ec))
                    if (end - si) > max_chars:
                        break
                    eend = end
                    if eend < len(pc) and pc[eend] in ("。", ";", "；"):
                        if pc[eend] == "。":
                            eend += 1
                    sl = pc[si:eend]
                    if all(compact_text(m) in sl for m in must_have):
                        return sl, (pi + 1)
                    epos = ei + len(ec)
                pos = si + 1
        # Fallback for spans crossing HTML line/paragraph element boundaries (or PDF text runs across blocks):
        # search self.full_compact with the same exact span and must_have rules; resolve page number from start substring.
        if not page_hint:
            fc = self.full_compact
            pos = 0
            while True:
                si = fc.find(sc, pos)
                if si < 0:
                    break
                epos = si
                while True:
                    ei = fc.find(ec, epos)
                    if ei < 0:
                        break
                    end = max(si + len(sc), ei + len(ec))
                    if (end - si) > max_chars:
                        break
                    eend = end
                    if eend < len(fc) and fc[eend] == "。":
                        eend += 1
                    sl = fc[si:eend]
                    if all(compact_text(m) in sl for m in must_have):
                        pg_est = 1
                        probe = sc[:min(len(sc), 12)]
                        for idx_p, pc2 in enumerate(self.pages_compact):
                            if probe and probe in pc2:
                                pg_est = idx_p + 1
                                break
                        return sl, pg_est
                    epos = ei + len(ec)
                pos = si + 1
        raise ValueError(f"Quote span not found: start={start_anchor!r} end={end_anchor!r} must_have={must_have} page_hint={page_hint} (title={self.title!r})")


def load_http_bundle(url: str, cache_dir: str, cache_index: dict) -> SourceBundle:
    m = cache_index.get(url)
    if not m:
        raise ValueError(f"URL not in cache_index: {url}")
    if m.get("status") != 200:
        raise ValueError(f"Cached URL status != 200: {url} status={m.get('status')}")
    fp = os.path.join(cache_dir, m["cache_file"])
    b = open(fp, "rb").read()
    sha = hashlib.sha256(b).hexdigest()
    if m.get("sha256") and sha != m["sha256"]:
        raise ValueError(f"Cache sha256 mismatch for {url}")
    if m.get("host_blocked_now"):
        raise ValueError(f"Source URL host was blocked at fetch time (not valid evidence): {url}")

    fn = m["cache_file"]
    if fn.endswith(".pdf") or b[:5] == b"%PDF-":
        doc = fitz.open(stream=b, filetype="pdf")
        pages = [doc[i].get_text("text") for i in range(doc.page_count)]
        doc.close()
        if sum(len(p) for p in pages) < 200:
            raise ValueError(f"Scanned/empty-text PDF without text layer (cannot machine-verify verbatim text quote): {url}")
        title = re.sub(r"\s+", " ", pages[0]).strip()[:150] if pages else ""
        meta = {"source_url": url, "sha256": sha, "cache_file": fn, "local_path": fp}
        return SourceBundle("pdf", pages, title, meta)

    if fn.endswith(".doc"):
        t = doc_bytes_to_text(b, fp)
        title = re.sub(r"\s+", " ", t)[:120]
        meta = {"source_url": url, "sha256": sha, "cache_file": fn, "local_path": fp}
        return SourceBundle("doc", [t], title, meta)

    if fn.endswith(".docx"):
        t = docx_bytes_to_text(b)
        title = re.sub(r"\s+", " ", t)[:120]
        meta = {"source_url": url, "sha256": sha, "cache_file": fn, "local_path": fp}
        return SourceBundle("docx", [t], title, meta)

    s = b.decode("utf-8", "replace")
    if s.count("\ufffd") > 30:
        s = b.decode("gb18030", "replace")
    # Dynamic WAF shell guard (never accept as evidence)
    if re.search(r"page-analytics-id|<script[^>]+src=[\"']?/ob_[A-Za-z0-9]{8,}/", s[:6000]):
        raise ValueError(f"WAF JS shell page (not valid evidence): {url}")
    title, lines = html_to_clean_lines(s)
    if "404" in title or "页面未找到" in title or title.strip().startswith("404"):
        raise ValueError(f"Soft-404 page (not valid evidence): {url} title={title}")
    joined = "\n".join(lines)
    if len(compact_text(joined)) < 300:
        raise ValueError(f"HTML text too short (possible JS portal shell, not valid evidence): {url} len={len(joined)}")
    meta = {"source_url": url, "sha256": sha, "cache_file": fn, "local_path": fp, "content_sha_text_lines": len(lines)}
    return SourceBundle("html", [joined], title, meta)


def html_table_grid(table_soup) -> list[list[str]]:
    """Expand colspan/rowspan into rectangular string grid."""
    grid: list[list[str]] = []
    spans: dict[tuple[int, int], tuple[str, int]] = {}  # (r,c) -> (text, remaining_rows)
    trs = table_soup.find_all("tr")
    r = 0
    for tr in trs:
        row: list[str] = []
        c = 0
        # fill active rowspans at start and between cells
        cells = tr.find_all(["td", "th"], recursive=False)
        ci = 0
        while ci < len(cells) or any(rr == r for (rr, _) in list(spans.keys())):
            # fill any active spans at (r, c)
            while (r, c) in spans:
                txt, rem = spans[(r, c)]
                while len(row) <= c:
                    row.append("")
                row[c] = txt
                if rem <= 1:
                    del spans[(r, c)]
                else:
                    spans[(r, c)] = (txt, rem - 1)
                c += 1
            if ci >= len(cells):
                break
            cell = cells[ci]
            ci += 1
            txt = re.sub(r"\s+", " ", cell.get_text(" ")).strip()
            cs = int(cell.get("colspan", 1) or 1)
            rs = int(cell.get("rowspan", 1) or 1)
            for dc in range(cs):
                while len(row) <= c + dc:
                    row.append("")
                row[c + dc] = txt
                if rs > 1:
                    spans[(r, c + dc)] = (txt, rs - 1)
            c += cs
        # fill trailing spans
        while any(cc >= len(row) and rr == r for (rr, cc) in list(spans.keys())):
            cols = [cc for (rr, cc) in spans.keys() if rr == r]
            mx = max(cols)
            while len(row) <= mx:
                if len(row) in [cc for (rr, cc) in spans.keys() if rr == r]:
                    cpos = len(row)
                    txt, rem = spans[(r, cpos)]
                    row.append(txt)
                    if rem <= 1:
                        del spans[(r, cpos)]
                    else:
                        spans[(r, cpos)] = (txt, rem - 1)
                else:
                    row.append("")
        grid.append(row)
        r += 1
    maxw = max((len(rw) for rw in grid), default=0)
    for rw in grid:
        while len(rw) < maxw:
            rw.append("")
    return grid


def _direct_rows(table_soup) -> list[list[str]]:
    out = []
    for tr in table_soup.find_all("tr"):
        cells = [re.sub(r"\s+", " ", c.get_text(" ")).strip() for c in tr.find_all(["td", "th"], recursive=False)]
        if cells:
            out.append(cells)
    return out


def verify_html_table_value(html_raw: str, table_index: int, row_label: str, col_index: int, expected_val_str: str, header_must_contain: str) -> str:
    soup = BeautifulSoup(html_raw, "lxml")
    tables = soup.find_all("table")
    if table_index >= len(tables):
        raise ValueError(f"table_index {table_index} out of range ({len(tables)})")
    rows = _direct_rows(tables[table_index])
    # Strict DOM header layout check for Jiangxi indicator tables: 3 metric-group header cells and 4 subheader cells
    hdr0 = next((r for r in rows[:4] if any(header_must_contain in c for c in r)), None)
    if not hdr0:
        raise ValueError(f"Header {header_must_contain!r} not found in direct header rows: {rows[:4]}")
    h_idx = [i for i, c in enumerate(hdr0) if header_must_contain in c][0]
    sub_idx_of_hr = next((i for i, r in enumerate(rows[:5]) if r == hdr0), 0) + 1
    sub = rows[sub_idx_of_hr] if sub_idx_of_hr < len(rows) else []
    # Only accept when col_index maps deterministically: label col 0, h_idx-th metric group (1-based among metric groups after label)
    # For col_index == 1 we require h_idx == 1 and sub[0] absolute-value label:
    if not (h_idx == 1 and col_index == 1 and len(sub) >= 2 and "绝对值" in sub[0] and "增长" in sub[1]):
        raise ValueError(f"Unexpected table header structure hdr0={hdr0} sub={sub}; refuse ambiguous column mapping")

    label_clean = compact_text(row_label)
    for ri, rw in enumerate(rows):
        c0 = compact_text(rw[0]) if rw else ""
        if c0 == label_clean and ri >= 1 and len(rw) == len(sub) + 1:
            got = rw[col_index].replace(",", "").strip()
            exp = expected_val_str.replace(",", "").strip()
            if abs(float(got) - float(exp)) > 1e-6:
                raise ValueError(f"Table cell mismatch row={row_label} col={col_index}: got={got} exp={exp}")
            row_txt = " | ".join(c for c in rw if c != "")
            hdr_txt = hdr0[h_idx].strip() + "-" + sub[0].strip()
            quote = f"{row_txt} 〔行「{rw[0].strip()}」，列「{hdr_txt}」〕"
            return quote, hdr_txt, ri
    raise ValueError(f"Row label {row_label!r} not found in table {table_index} (or row length mismatch)")


def load_local_zip_member_html_text(zip_path: str, member_suffix: str) -> tuple[str, str, bytes]:
    zf = zipfile.ZipFile(zip_path)
    matches = []
    for info in zf.infolist():
        nm = info.filename
        try:
            fixed = nm.encode("cp437").decode("gbk")
        except Exception:
            fixed = nm
        if fixed.endswith(member_suffix):
            matches.append((nm, fixed))
    if not matches:
        raise ValueError(f"Member {member_suffix} not found in {zip_path}")
    raw_name = matches[0][0]
    b = zf.read(raw_name)
    s = b.decode("utf-8", "replace")
    if s.count("\ufffd") > 10:
        s = b.decode("gb18030", "replace")
    return raw_name, s, b


def verify_gd_zip_table_row(zip_path: str, member_suffix: str, row_label_compact: str, cell_checks: list[tuple[int, str]], title_must_contain: str, header_year_str: str | None = None) -> tuple[str, str, str]:
    """Verify exact cell strings in a specific HTML table row from Guangdong yearbook local zip."""
    member_name, h, b = load_local_zip_member_html_text(zip_path, member_suffix)
    sha = hashlib.sha256(b).hexdigest()
    soup = BeautifulSoup(h, "lxml")
    plain_title = re.sub(r"\s+", " ", soup.get_text(" "))[:300]
    if title_must_contain not in re.sub(r"\s+", "", plain_title):
        raise ValueError(f"Title must_contain {title_must_contain!r} not in {member_suffix} text head: {plain_title[:150]!r}")
    tables = soup.find_all("table")
    if not tables:
        raise ValueError(f"No <table> in {member_suffix}")
    grid = html_table_grid(tables[0])
    if header_year_str:
        # verify column alignment of year header with numeric year header in grid
        col0 = cell_checks[0][0]
        hdr_ok = any(col0 < len(g) and str(g[col0]).strip().startswith(str(header_year_str)) for g in grid[:8])
        if not hdr_ok:
            raise ValueError(f"Header year {header_year_str} not aligned at column {col0} in {member_suffix}; headers={[g[:12] for g in grid[:4]]}")
    lbl_target = re.sub(r"\s+", "", str(row_label_compact or ""))
    matches = []
    for r in grid:
        if not r:
            continue
        first_c = re.sub(r"\s+", "", str(r[0] or ""))
        if first_c and lbl_target and (first_c == lbl_target or (lbl_target in first_c and len(first_c) <= len(lbl_target) + 2)):
            matches.append(r)
    if not matches and lbl_target:
        for r in grid:
            if not r:
                continue
            cells_head = [re.sub(r"\s+", "", str(c or "")) for c in r[:2]]
            if any(lbl_target in lc for lc in cells_head if lc):
                matches.append(r)
    if len(matches) != 1:
        raise ValueError(f"Row label {row_label_compact!r} matched {len(matches)} rows in {member_suffix}")
    found_rw = matches[0]
    for idx, exp_s in cell_checks:
        if idx >= len(found_rw):
            raise ValueError(f"col {idx} >= row len in {member_suffix}")
        got_s = found_rw[idx].strip().replace(",", "")
        if abs(float(got_s) - float(str(exp_s).replace(",", ""))) > 1e-6:
            raise ValueError(f"Cell mismatch {member_suffix} row {row_label_compact} col {idx}: got {got_s} exp {exp_s}")
    row_verbatim = " | ".join(c.strip() for c in found_rw if c.strip() != "")
    quote = f"{row_verbatim} 〔{member_suffix.split('/')[-1]} 行「{found_rw[0].strip()}」〕"
    ref = f"{title_must_contain}（文件 {member_suffix.split('/')[-1]}），行「{row_label_compact}」"
    return quote, ref, sha
