"""RADS Phase 7.2 / L6 — 多格式官方统计公报指标提取库（只读公开页面）。

提供：
  fetch(url)                      -> (status, bytes, content_type)
  to_text(url, raw, workdir)      -> (text, method, extra)   支持 html / pdf / docx / doc / xls / xlsx
  extract_metrics(text, ...)      -> {metric: {...}}  每个值都带证据片段与原文单位

硬规则：
  * 只记录能在来源文本中直接定位到的数值；匹配不到就留 None，绝不估算/插值/凭记忆填充。
  * 每个值记录：原始单位、归一化值、证据片段（可直接回原文核对）、证据位置、是否疑似脚注。
  * 行政范围默认「全市」；若证据片段中出现「市辖区/市区/市本级」则标记并降级为不可用。
"""
from __future__ import annotations

import io
import os
import re
import shutil
import subprocess
import tempfile
import urllib.parse
import urllib.request
from pathlib import Path

UA = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                    "(KHTML, like Gecko) Chrome/120.0 Safari/537.36"}
SOFFICE = r"C:\Program Files\LibreOffice\program\soffice.exe"

# ---------------------------------------------------------------- fetch ----


def fetch(url: str, timeout: int = 30) -> tuple[int, bytes, str]:
    try:
        r = urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=timeout)
        raw = r.read(8_000_000)
        return r.status, raw, r.headers.get("Content-Type", "")
    except Exception as e:
        return getattr(e, "code", -1), b"", ""


def decode(raw: bytes) -> str:
    for enc in ("utf-8", "gb18030", "gbk"):
        try:
            return raw.decode(enc)
        except Exception:
            continue
    return raw.decode("utf-8", "ignore")


# ------------------------------------------------------------ html utils ----


def strip_html(h: str) -> str:
    h = re.sub(r"(?is)<(script|style|noscript).*?</\1>", " ", h)
    h = re.sub(r"(?i)<br\s*/?>|</p>|</div>|</tr>|</li>", "\n", h)
    h = re.sub(r"</t[dh]>", " ", h)
    h = re.sub(r"<[^>]+>", "", h)
    h = (h.replace("&nbsp;", " ").replace("&amp;", "&").replace("&ldquo;", "“")
          .replace("&rdquo;", "”").replace("&mdash;", "—").replace("&#160;", " "))
    # 去掉脚注/上标标记：①②…、[1]、(1) 形式的注号（避免把注号拼进数值）
    h = re.sub(r"[①②③④⑤⑥⑦⑧⑨⑩⑪⑫]", "", h)
    h = re.sub(r"\[\s*\d{1,2}\s*\]", "", h)
    h = re.sub(r"[ \t　\xa0]+", " ", h)
    h = re.sub(r"\n\s*\n+", "\n", h)
    return h.strip()


def html_tables_text(h: str) -> str:
    """把 HTML 表格按 '行' 展开，保留标签与数值的对应关系（避免正则跨列误取）。"""
    out = []
    for tm in re.finditer(r"(?is)<table.*?</table>", h):
        tbl = tm.group(0)
        for rm in re.finditer(r"(?is)<tr.*?</tr>", tbl):
            cells = [re.sub(r"\s+", " ", re.sub(r"<[^>]+>", "", cm.group(1))).strip()
                     for cm in re.finditer(r"(?is)<t[dh][^>]*>(.*?)</t[dh]>", rm.group(0))]
            cells = [c for c in cells if c != ""]
            if cells:
                out.append(" | ".join(cells))
    return "\n".join(out)


# ------------------------------------------------------------ to_text ----


def pdf_pages(raw: bytes) -> list[str]:
    from pypdf import PdfReader
    rd = PdfReader(io.BytesIO(raw))
    pages = []
    for p in rd.pages:
        t = p.extract_text() or ""
        # 去掉 PDF 常见的字间空格（中文被逐字拆开）
        t = re.sub(r"(?<=[一-鿿])\s+(?=[一-鿿])", "", t)
        t = re.sub(r"(?<=[一-鿿])\s+(?=[0-9])", "", t)
        t = re.sub(r"(?<=[0-9])\s+(?=[一-鿿])", "", t)
        t = re.sub(r"(?<=[0-9])\s+(?=[0-9,\.])", "", t)
        t = re.sub(r"[ \t\xa0]+", " ", t)
        pages.append(t)
    return pages


def docx_text(raw: bytes) -> tuple[str, list[tuple[int, str]]]:
    import docx
    d = docx.Document(io.BytesIO(raw))
    chunks = []
    for i, p in enumerate(d.paragraphs):
        if p.text.strip():
            chunks.append((i, p.text))
    for ti, t in enumerate(d.tables):
        for ri, row in enumerate(t.rows):
            cells = [c.text.strip() for c in row.cells]
            cells = [c for c in cells if c]
            if cells:
                chunks.append((f"table{ti}.row{ri}", " | ".join(cells)))
    return "\n".join(c for _, c in chunks), chunks


def doc_to_docx(raw: bytes, workdir: str) -> bytes | None:
    if not os.path.exists(SOFFICE):
        return None
    tmp = Path(workdir)
    tmp.mkdir(parents=True, exist_ok=True)
    src = tmp / "in.doc"
    out = tmp / "in.docx"
    if out.exists():
        out.unlink()          # 防止上一次转换的残留文件被误读
    src.write_bytes(raw)
    try:
        subprocess.run([SOFFICE, "--headless", "--norestore",
                        f"-env:UserInstallation=file:///{(tmp/'lo').as_posix()}",
                        "--convert-to", "docx", "--outdir", str(tmp), str(src)],
                       check=True, capture_output=True, timeout=180)
    except Exception:
        return None
    return out.read_bytes() if out.exists() else None


def excel_text(raw: bytes, url: str) -> tuple[str, list[tuple[str, str]]]:
    chunks = []
    if url.lower().endswith(".xlsx"):
        import openpyxl
        wb = openpyxl.load_workbook(io.BytesIO(raw), data_only=True, read_only=True)
        for ws in wb.worksheets:
            for ri, row in enumerate(ws.iter_rows(values_only=True), start=1):
                cells = [str(c).strip() for c in row if c is not None and str(c).strip() != ""]
                if cells:
                    chunks.append((f"{ws.title}!row{ri}", " | ".join(cells)))
        wb.close()
    else:
        import xlrd
        wb = xlrd.open_workbook(file_contents=raw)
        for sh in wb.sheets():
            for ri in range(sh.nrows):
                cells = [str(sh.cell_value(ri, ci)).strip()
                         for ci in range(sh.ncols)
                         if str(sh.cell_value(ri, ci)).strip() != ""]
                if cells:
                    chunks.append((f"{sh.name}!row{ri+1}", " | ".join(cells)))
    return "\n".join(c for _, c in chunks), chunks


def to_text(url: str, raw: bytes, workdir: str) -> tuple[str, str, list[tuple[str, str]]]:
    """返回 (text, extraction_method, located_chunks)。located_chunks 用于证据定位。"""
    low = url.lower().split("?")[0]
    if low.endswith(".pdf") or raw[:5] == b"%PDF-":
        pages = pdf_pages(raw)
        return ("\n".join(pages), "pdf_text(pypdf)",
                [(f"page{i+1}", p) for i, p in enumerate(pages)])
    if low.endswith(".docx") or raw[:2] == b"PK":
        txt, chunks = docx_text(raw)
        return txt, "docx_text(python-docx)", chunks
    if low.endswith(".doc"):
        conv = doc_to_docx(raw, workdir)
        if conv:
            txt, chunks = docx_text(conv)
            return txt, "doc->docx(LibreOffice)->python-docx", chunks
        return "", "doc_unsupported", []
    if low.endswith((".xls", ".xlsx")):
        txt, chunks = excel_text(raw, url)
        return txt, "excel_cells", chunks
    html = decode(raw)
    body = strip_html(html)
    tbl = html_tables_text(html)
    text = body + ("\n[TABLES]\n" + tbl if tbl else "")
    return text, "html_text+tables", [("html", body)]


# ------------------------------------------------------------ extraction ----

FOOTNOTE_CHARS = "①②③④⑤⑥⑦⑧⑨⑩⑪⑫*＊※"
SCOPE_BAD = re.compile(r"市辖区|市区|市本级|主城区")

# 每条规则： (指标, 归一化单位, [(正则, 数值分组, 单位分组或None, 单位归一化函数)])
NUM = r"([0-9][0-9,]*(?:\.[0-9]+)?)"


def _u_yi(u: str) -> tuple[float, str]:
    return 1.0, "亿元"


def _u_yuan(u: str) -> tuple[float, str]:
    return 1.0, "元"


def _u_wanren(u: str) -> tuple[float, str]:
    return 1.0, "万人"


# ---------------------------------------------------------------- 规则 ----
# 每条规则 = (指标, 归一化单位, [(标签正则, 原始单位, 标签与数值之间允许的最大非数字间隔)])
# 关键安全性质：间隔用 [^0-9。；！？;] 限定，因此
#   * 绝不跨越数字（不会把「增长6.1%」错当成 GDP 绝对量）
#   * 绝不跨越句末标点（不会跨句误配）
# 匹配后再检查间隔是否含「上年/调整为/同期/修订」，命中则跳过该处继续找下一处，
# 以规避「三次产业结构由上年的 a:b:c 调整为 c:d:e」这类上一年口径陷阱。
RULES = [
    ("gdp_yi", "亿元", [
        (r"(?:地区生产总值|生产总值|GDP)", "亿元", 24),
        (r"(?:地区生产总值|生产总值)", "万元", 24),
    ]),
    ("gdp_per_capita_yuan", "元", [
        (r"人均(?:地区)?生产总值", "元", 24),
        (r"人均GDP", "元", 24),
        (r"人均(?:地区)?生产总值", "万元", 24),
    ]),
    ("permanent_pop_wan", "万人", [
        (r"年末常住人口", "万人", 24),
        (r"常住人口", "万人", 24),
        (r"年末常住人口", "人", 24),
    ]),
    ("urban_income_yuan", "元", [
        (r"城镇(?:常住)?居民人均可支配收入", "元", 24),
    ]),
    ("rural_income_yuan", "元", [
        (r"农村(?:常住)?居民人均可支配收入", "元", 24),
        (r"农村(?:常住)?居民人均可支配收入", "万元", 24),
    ]),
    ("all_income_yuan", "元", [
        (r"(?:全体居民|全体|城乡常住居民|全市居民|全省居民)人均可支配收入", "元", 24),
    ]),
    ("first_industry_share", "%", [
        (r"第一产业增加值占(?:地区|全市|全市域)?生产总值的?比重(?:为|达)?", "%", 16),
        (r"一产(?:业)?增加值占(?:地区|全市)?生产总值比重", "%", 16),
        # 省略「占地区生产总值」的简写式：「第一产业增加值比重为15.5%」
        (r"第一产业增加值比重(?:为|达)", "%", 16),
    ]),
    ("second_industry_share", "%", [
        (r"第二产业增加值占(?:地区|全市|全市域)?生产总值的?比重(?:为|达)?", "%", 16),
        (r"二产(?:业)?增加值占(?:地区|全市)?生产总值比重", "%", 16),
        # 省略「占地区生产总值」的简写式：「第二产业增加值比重为27.8%」
        (r"第二产业增加值比重(?:为|达)", "%", 16),
    ]),
    ("third_industry_share", "%", [
        (r"第三产业增加值占(?:地区|全市|全市域)?生产总值的?比重(?:为|达)?", "%", 16),
        (r"三产(?:业)?增加值占(?:地区|全市)?生产总值比重", "%", 16),
        (r"第三产业增加值比重(?:为|达)", "%", 16),
    ]),
]

GAP_BAD = re.compile(r"上年|调整为|同期|修订")
GAP_CLS = r"[^0-9。；！？;]"

STRUCT_LABEL = re.compile(r"三次产业结构")
STRUCT_TRIPLE = re.compile(
    r"([0-9]+(?:\.[0-9]+)?)\s*[：:∶]\s*([0-9]+(?:\.[0-9]+)?)\s*[：:∶]\s*([0-9]+(?:\.[0-9]+)?)")
SHARE3_LABEL = re.compile(r"一、?二、?三(?:次)?产业增加值占(?:地区)?生产总值的?比重分别为")
SHARE3_TRIPLE = re.compile(
    r"([0-9]+(?:\.[0-9]+)?)\s*%[^0-9]{0,4}?([0-9]+(?:\.[0-9]+)?)\s*%[^0-9]{0,4}?([0-9]+(?:\.[0-9]+)?)\s*%")


def _ctx(text: str, start: int, end: int, width: int = 70) -> str:
    a = max(0, start - width)
    b = min(len(text), end + width)
    return re.sub(r"\s+", " ", text[a:b]).strip()


def _scope_window(text: str, start: int, end: int) -> str:
    """口径判定只看「标签前 15 字 ~ 数值结束」，避免把后文无关的「市辖区」误判进来。"""
    return text[max(0, start - 15):end]


def _located(chunks: list[tuple[str, str]], needle: str) -> str:
    """在带位置标识的片段中定位证据位置。"""
    key = re.sub(r"\s+", "", needle)[:16]
    for loc, c in chunks:
        if key and key in re.sub(r"\s+", "", c):
            return loc
    return "unknown"


def _normalize_unit(metric: str, unit: str, val: float) -> float:
    if metric.endswith("_share"):
        return val
    if unit == "万元" and metric == "gdp_yi":
        return val * 1e-4
    if unit == "万元" and metric.endswith("_yuan"):
        return val * 1e4
    if unit == "人":
        return val * 1e-4
    return val


def extract_metrics(text: str, chunks: list[tuple[str, str]]) -> dict:
    """返回 {metric: {...}}；匹配不到则该 metric 不出现（保持缺失）。"""
    # 统一空白：官方页面常硬换行，标签与数值会被换行隔开
    text = re.sub(r"\s+", " ", text)
    # 统一把注号（[2]、①…）替换为占位符「※」：
    #   * 「※」非数字、不跨句，因此标签与数值之间的注号不会再阻断匹配
    #     （PDF/DOCX/Excel 文本层此前未剥离注号，导致「地区生产总值（GDP）[2] 9100.3亿元」漏采）；
    #   * 「※」属于 FOOTNOTE_CHARS，命中时 footnote_suspect 仍会被置 True，
    #     证据片段中也能看出此处原文带注号。
    text = re.sub(r"\[\s*\d{1,2}\s*\]", "※", text)
    text = re.sub(r"［\s*\d{1,2}\s*］", "※", text)
    text = re.sub(r"[①②③④⑤⑥⑦⑧⑨⑩⑪⑫]", "※", text)
    # 紧跟在中文/右括号之后的「（2）」形式注号（公报里极常见，如「全市生产总值（2）6038.15亿元」）
    text = re.sub(r"(?<=[一-龥）)])[（(]\s*\d{1,2}\s*[）)]", "※", text)
    out: dict[str, dict] = {}

    for metric, norm_unit, rules in RULES:
        for label, unit, maxgap in rules:
            pat = re.compile(rf"({label}){GAP_CLS}{{0,{maxgap}}}?({NUM})\s*({re.escape(unit)})")
            hit = None
            for m in pat.finditer(text):
                gap = text[m.end(1):m.start(2)]
                if GAP_BAD.search(gap):
                    continue          # 上一年/调整前口径，跳过
                hit = m
                break
            if hit is None:
                continue
            raw_num = hit.group(2).replace(",", "")
            try:
                val = float(raw_num)
            except ValueError:
                continue
            ev = _ctx(text, hit.start(), hit.end())
            scope_bad = bool(SCOPE_BAD.search(_scope_window(text, hit.start(), hit.end())))
            fn = any(ch in text[max(0, hit.start() - 3):hit.end() + 3] for ch in FOOTNOTE_CHARS)
            out[metric] = {
                "value": _normalize_unit(metric, unit, val),
                "unit_original": unit,
                "unit_normalized": norm_unit,
                "raw_number": hit.group(2),
                "evidence": ev,
                "evidence_location": _located(chunks, hit.group(0)),
                "footnote_suspect": fn,
                "scope_ok": not scope_bad,
                "scope_note": ("证据片段含「市辖区/市区/市本级」，口径存疑" if scope_bad else "全市"),
                "pattern": f"{label} … {unit}",
            }
            break

    # ---- 合并式三次产业结构：取「三次产业结构」所在句内的最后一组 a:b:c ----
    for lab, tri, label_desc in ((STRUCT_LABEL, STRUCT_TRIPLE, "三次产业结构 a:b:c"),
                                 (SHARE3_LABEL, SHARE3_TRIPLE, "一/二/三产占比分别为")):
        m = lab.search(text)
        if not m:
            continue
        seg = text[m.end():m.end() + 160]
        cut = re.search(r"[。；]", seg)
        if cut:
            seg = seg[:cut.start()]
        triples = list(tri.finditer(seg))
        if not triples:
            continue
        t = triples[-1]           # 「由上年的 a:b:c 调整为 c:d:e」→ 取最后一组
        s_start = m.start()
        s_end = m.end() + t.end()
        ev = _ctx(text, s_start, s_end)
        bad = bool(SCOPE_BAD.search(_scope_window(text, s_start, s_end)))
        for metric, gi in (("first_industry_share", 1), ("second_industry_share", 2),
                           ("third_industry_share", 3)):
            if metric in out:
                continue
            out[metric] = {
                "value": float(t.group(gi)),
                "unit_original": "%",
                "unit_normalized": "%",
                "raw_number": t.group(gi),
                "evidence": ev,
                "evidence_location": _located(chunks, text[s_start:s_end]),
                "footnote_suspect": False,
                "scope_ok": not bad,
                "scope_note": "全市" if not bad else "证据片段含「市辖区/市区/市本级」",
                "pattern": label_desc,
            }
    return out
