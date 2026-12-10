"""RADS Phase 7.2 / 工作线B — 西北四省（青海/宁夏/甘肃/新疆）统计公报正文提取公共层。

与山东适配器的区别：
  * 山东 16 市分属 4 套模板，规则写在 city_metrics_shandong.py 里；
  * 青海/甘肃/新疆的市州公报模板更统一（多数为「一、综合 … 年末常住人口 … 居民收入」结构），
    但**行政层级写法差异大**（全市 / 全州 / 全区 / 全省），且正文常以 PDF/DOC 附件发布。
    因此本模块把「来源装载」与「标签→数值」规则分开，四个省各自的适配器只提供
    来源清单与本省特有的补充规则。

硬规则（与 V3/V4 一致）：
  * 只记录能在来源文本中直接定位到的数值；匹配不到就留空，绝不估算/插值。
  * 标签与数值之间的间隔用 [^0-9。；！？;] 限定，绝不跨数字、绝不跨句。
  * 间隔中若出现「上年/调整为/同期/修订/预计/目标」等词，说明不是本期核算值，跳过该处。
  * 证据片段窗口内出现「市辖区/市区/市本级」则视为口径存疑，不入库。
"""
from __future__ import annotations

import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import l6_extract_lib as L  # noqa: E402
import wb_common as W  # noqa: E402

NUM = r"([0-9][0-9,]*(?:\.[0-9]+)?)"
GAP_CLS = r"[^0-9。；！？;]"

GAP_BAD = re.compile(r"上年|调整为|同期|修订|突破|预计|力争|目标|规划|奋斗|左右|以上|同比|增长|下降|提高"
                     r"|消费|支出|收入比|储蓄|存款|中位数|户数|增速|扣除")
GAP_YEAR = re.compile(r"20[0-9]{2}\s*年")

SCOPE_BAD = re.compile(r"市辖区|市区|市本级|主城区")
FOOTNOTE_CHARS = "①②③④⑤⑥⑦⑧⑨⑩⑪⑫*＊※"

# 每条规则：
#   metric / unit / maxgap / labels / no_per_capita / neg_lookbehind /
#   gap_bad（间隔内出现即跳过）/ win_must（命中后 80 字窗口内必须出现的正则）
RULES: list[dict] = [
    dict(metric="gdp_yi", unit="亿元", maxgap=34,
         labels=["地区生产总值", "全市生产总值", "全州生产总值", "全区生产总值", "生产总值"],
         no_per_capita=True),
    dict(metric="gdp_per_capita_yuan", unit="元", maxgap=34,
         labels=["人均地区生产总值", "人均生产总值", "人均GDP"]),
    dict(metric="permanent_pop_wan", unit="万人", maxgap=30,
         labels=["年末常住人口", "年末全市常住人口", "年末全州常住人口", "年末全区常住人口"]),
    dict(metric="permanent_pop_wan", unit="万人", maxgap=24,
         labels=["常住人口"], neg_lookbehind="城镇乡村流动户籍"),
    # 部分公报写「年末全市人口 286.12 万人」，需确认同句语境为常住口径
    dict(metric="permanent_pop_wan", unit="万人", maxgap=24,
         labels=["年末全市人口", "年末全州人口", "年末全区人口", "年末人口"],
         win_must=r"常住"),
    dict(metric="urban_income_yuan", unit="元", maxgap=30,
         labels=["城镇居民人均可支配收入", "城镇常住居民人均可支配收入"]),
    dict(metric="rural_income_yuan", unit="元", maxgap=30,
         labels=["农村居民人均可支配收入", "农村常住居民人均可支配收入", "农牧民人均可支配收入"]),
    dict(metric="all_income_yuan", unit="元", maxgap=30,
         labels=["全体居民人均可支配收入", "全体常住居民人均可支配收入", "城乡居民人均可支配收入",
                 "全区居民人均可支配收入", "全市居民人均可支配收入", "全州居民人均可支配收入"]),
    dict(metric="all_income_yuan", unit="元", maxgap=30,
         labels=["居民人均可支配收入"], neg_lookbehind="城镇农村农牧"),
    dict(metric="registered_pop_wan", unit="万人", maxgap=20,
         labels=["年末户籍人口", "户籍人口", "户籍总人口"],
         gap_bad=r"来自|数据|口径|统计|公安|比上年"),
    dict(metric="urbanization_rate", unit="%", maxgap=26,
         labels=["常住人口城镇化率", "城镇化率", "城镇人口占常住人口比重"]),
]

# 「一、二、三产增加值分别占地区生产总值的23.3%、29.2%和47.5%」
SHARE3_LABEL = re.compile(r"一、?二、?三(?:次)?产(?:业)?增加值分别占(?:地区|全市|全州|全区)?生产总值的?")
SHARE3_TRIPLE = re.compile(
    r"([0-9]+(?:\.[0-9]+)?)\s*%[^0-9]{0,4}?([0-9]+(?:\.[0-9]+)?)\s*%[^0-9]{0,4}?([0-9]+(?:\.[0-9]+)?)\s*%")

STRUCT_LABELS = [re.compile(r"三次产业(?:结构|构成|之比|比例|比重)")]
STRUCT_TRIPLE = re.compile(
    r"([0-9]+(?:\.[0-9]+)?)\s*[：:∶]\s*([0-9]+(?:\.[0-9]+)?)\s*[：:∶]\s*([0-9]+(?:\.[0-9]+)?)")
SHARE_LABELS = [
    ("first_industry_share", r"第一产业增加值占(?:地区|全市|全州|全区)?生产总值的?比重(?:为|达)?"),
    ("second_industry_share", r"第二产业增加值占(?:地区|全市|全州|全区)?生产总值的?比重(?:为|达)?"),
    ("third_industry_share", r"第三产业增加值占(?:地区|全市|全州|全区)?生产总值的?比重(?:为|达)?"),
    ("first_industry_share", r"第一产业增加值比重(?:为|达)"),
    ("second_industry_share", r"第二产业增加值比重(?:为|达)"),
    ("third_industry_share", r"第三产业增加值比重(?:为|达)"),
    ("first_industry_share", r"第一产业占(?:地区|全市|全州|全区)?生产总值的?比重(?:为|达)?"),
    ("second_industry_share", r"第二产业占(?:地区|全市|全州|全区)?生产总值的?比重(?:为|达)?"),
    ("third_industry_share", r"第三产业占(?:地区|全市|全州|全区)?生产总值的?比重(?:为|达)?"),
]


def _lab(pats: list[str], neg_lookbehind: str | None = None) -> str:
    parts = [r"\s*".join(re.escape(ch) for ch in p) for p in pats]
    core = "(?:" + "|".join(parts) + ")"
    if neg_lookbehind:
        core = f"(?<![{neg_lookbehind}])(?<![{neg_lookbehind}]\\s)" + core
    return core


def _ctx(text: str, s: int, e: int, width: int = 70) -> str:
    return re.sub(r"\s+", " ", text[max(0, s - width):min(len(text), e + width)]).strip()


def _located(chunks, needle: str) -> str:
    key = re.sub(r"\s+", "", needle)[:16]
    for loc, c in chunks:
        if key and key in re.sub(r"\s+", "", c):
            return loc
    return "unknown"


def preprocess(text: str) -> str:
    text = re.sub(r"\s+", " ", text)
    text = re.sub(r"\[\s*\d{1,2}\s*\]", "※", text)
    text = re.sub(r"［\s*\d{1,2}\s*］", "※", text)
    text = re.sub(r"[①②③④⑤⑥⑦⑧⑨⑩⑪⑫]", "※", text)
    text = re.sub(r"(?<=[一-龥）)])[（(]\s*\d{1,2}\s*[）)]", "※", text)
    return text


def _hit(text: str, m, unit: str, pattern: str, chunks) -> dict:
    raw = m.group(2).replace(",", "")
    try:
        val = float(raw)
    except ValueError:
        return {}
    scope_win = text[max(0, m.start() - 15):m.end()]
    fn = any(ch in text[max(0, m.start() - 3):m.end() + 3] for ch in FOOTNOTE_CHARS)
    return {
        "value": val,
        "unit_original": unit,
        "unit_normalized": unit,
        "raw_number": m.group(2),
        "evidence": _ctx(text, m.start(), m.end()),
        "evidence_location": _located(chunks, m.group(0)),
        "footnote_suspect": fn,
        "scope_ok": not SCOPE_BAD.search(scope_win),
        "pattern": pattern,
    }


def extract(text: str, chunks, extra_rules: list[dict] | None = None) -> dict:
    text = preprocess(text)
    out: dict[str, dict] = {}
    rules = list(RULES) + list(extra_rules or [])

    for r in rules:
        metric, unit, maxgap = r["metric"], r["unit"], r["maxgap"]
        if metric in out:
            continue
        core = _lab(r["labels"], r.get("neg_lookbehind"))
        pat = re.compile(rf"({core}){GAP_CLS}{{0,{maxgap}}}?({NUM})\s*({re.escape(unit)})")
        gap_bad = re.compile(r["gap_bad"]) if r.get("gap_bad") else None
        win_must = re.compile(r["win_must"]) if r.get("win_must") else None
        for m in pat.finditer(text):
            gap = text[m.end(1):m.start(2)]
            if GAP_BAD.search(gap) or GAP_YEAR.search(gap):
                continue
            if gap_bad and gap_bad.search(gap):
                continue
            if r.get("no_per_capita") and "人均" in text[max(0, m.start() - 6):m.start()]:
                continue
            if win_must and not win_must.search(text[m.end():m.end() + 80]):
                continue
            h = _hit(text, m, unit, f"{r['labels'][0]} … {unit}", chunks)
            if h:
                out[metric] = h
                break

    # ---- 「第一/二/三产业增加值占…比重为 x%」----
    for metric, lab in SHARE_LABELS:
        if metric in out:
            continue
        pat = re.compile(rf"({lab}){GAP_CLS}{{0,18}}?({NUM})\s*(%)")
        for m in pat.finditer(text):
            gap = text[m.end(1):m.start(2)]
            if GAP_BAD.search(gap) or GAP_YEAR.search(gap):
                continue
            h = _hit(text, m, "%", f"{lab} … %", chunks)
            if h:
                out[metric] = h
                break

    # ---- 三次产业结构 a:b:c（取句内最后一组，规避「由上年 a:b:c 调整为 c:d:e」）----
    m = SHARE3_LABEL.search(text)
    if m:
        seg = text[m.end():m.end() + 120]
        cut = re.search(r"[。；]", seg)
        if cut:
            seg = seg[:cut.start()]
        t = SHARE3_TRIPLE.search(seg)
        if t:
            s0, s1 = m.start(), m.end() + t.end()
            ev = _ctx(text, s0, s1)
            bad = bool(SCOPE_BAD.search(text[max(0, s0 - 15):s1]))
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
                    "evidence_location": _located(chunks, text[s0:s1]),
                    "footnote_suspect": False,
                    "scope_ok": not bad,
                    "pattern": "一/二/三产增加值分别占生产总值 x%、y% 和 z%",
                }

    for lab in STRUCT_LABELS:
        m = lab.search(text)
        if not m:
            continue
        seg = text[m.end():m.end() + 200]
        cut = re.search(r"[。；]", seg)
        if cut:
            seg = seg[:cut.start()]
        triples = list(STRUCT_TRIPLE.finditer(seg))
        if not triples:
            continue
        t = triples[-1]
        s0, s1 = m.start(), m.end() + t.end()
        ev = _ctx(text, s0, s1)
        bad = bool(SCOPE_BAD.search(text[max(0, s0 - 15):s1]))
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
                "evidence_location": _located(chunks, text[s0:s1]),
                "footnote_suspect": False,
                "scope_ok": not bad,
                "pattern": "三次产业结构/构成 a:b:c",
            }
        break
    return out


# ------------------------------------------------------------- 装载来源 ----

FILE_RE = re.compile(r"""(?ix)
    ["'(]\s*
    ((?:https?://[^"'\s()]+|/[^\s"'()]+)
     \.(?:pdf|docx?|xlsx?|wps)
     (?:[?][^"'\s()]*)?)
    \s*["')]
""")
# 甘肃部分市局（JPAAS 模板）附件走 /api-gateway/.../download?fileUrl=…&fileName=xxx.pdf
JPAAS_RE = re.compile(r'(?i)(/api-gateway/[^"\'\s]*?fileName=[^"\'\s&]+\.(?:pdf|docx?|xlsx?))')


def find_files(html: str, base_url: str) -> list[str]:
    """扫描整页 HTML，找出公开附件（PDF/DOC/DOCX/XLS/XLSX）链接，去重保序。"""
    import urllib.parse
    out: list[str] = []
    cands = [m.group(1) for m in FILE_RE.finditer(html)]
    cands += [m.group(1) for m in JPAAS_RE.finditer(html)]
    for c in cands:
        c = c.replace("&amp;", "&")
        full = urllib.parse.urljoin(base_url, c)
        if full not in out:
            out.append(full)
    return out


def load_article(url: str, province: str, city: str, year: int, logs: list,
                 attach: bool = False, jsvar: str | None = None,
                 workdir: str | None = None) -> tuple[str, str, list, str, int]:
    """返回 (text, method, chunks, effective_url, http_status)。"""
    workdir = workdir or str(W.WORK_DIR / "lo")
    Path(workdir).mkdir(parents=True, exist_ok=True)
    st, raw, ct = W.fetch(url, timeout=60)
    logs.append(dict(province=province, city_name=city, year=year, url=url,
                     http_status=st, bytes=len(raw), content_type=ct,
                     source_kind="article_page"))
    if st != 200 or not raw:
        return "", "", [], url, st

    html = L.decode(raw)
    if jsvar:
        payload = W.js_string_payload(html, jsvar)
        if payload:
            body = L.strip_html(payload)
            tbl = L.html_tables_text(payload)
            text = body + ("\n[TABLES]\n" + tbl if tbl else "")
            return text, f"html(jsvar:{jsvar})+tables", [("jsvar", body)], url, 200
        logs.append(dict(province=province, city_name=city, year=year, url=url,
                         http_status=200, source_kind="article_page",
                         note=f"未找到 JS 变量 {jsvar}"))
        return "", "", [], url, 200

    if attach:
        for a in find_files(html, url):
            ast, araw, act = W.fetch(a, timeout=120)
            logs.append(dict(province=province, city_name=city, year=year, url=a,
                             http_status=ast, bytes=len(araw), content_type=act,
                             source_kind="attachment"))
            if ast != 200 or len(araw) < 2000:
                continue
            txt, meth, chunks = L.to_text(a, araw, workdir)
            if txt and len(txt) > 500:
                return txt, meth + "+page_attach", chunks, a, 200
        logs.append(dict(province=province, city_name=city, year=year, url=url,
                         http_status=200, source_kind="article_page",
                         note="页面附件均未取得可解析正文"))

    txt, meth, chunks = L.to_text(url, raw, workdir)
    return txt, meth, chunks, url, 200


def run(province: str, org_suffix: str, sources: dict, out_stem: str,
        extra_rules: list[dict] | None = None) -> None:
    """通用主流程：按 SOURCES 逐城装载 → 提取 → 写分片。"""
    W.WORK_DIR.mkdir(parents=True, exist_ok=True)
    rows: list[dict] = []
    logs: list[dict] = []
    cities = W.target_cities([province])[province]
    print(f"[{province}] 目标城市 {len(cities)} 个：{' '.join(cities)}")

    for city in cities:
        cfg = sources.get(city)
        if not cfg:
            logs.append(dict(province=province, city_name=city,
                             note="本轮未定位到该市/州统计公报公开页面"))
            print(f"  - {city}: 无来源配置")
            continue
        year = cfg.get("year", 2025)
        text, method, chunks, eff_url, st = load_article(
            cfg["article"], province, city, year, logs,
            attach=cfg.get("attach", False), jsvar=cfg.get("jsvar"))
        if not text:
            print(f"  - {city}: 取得页面失败 HTTP {st}")
            continue
        text = W.clean_text(text)
        hits = extract(text, chunks, extra_rules)
        org = cfg.get("org", city + org_suffix)
        title = cfg.get("title", f"{year}年{city}国民经济和社会发展统计公报")
        scope_map = cfg.get("scope_map", {})
        logs.append(dict(province=province, city_name=city, year=year, url=eff_url,
                         http_status=st, bytes=len(text), extraction_method=method,
                         text_len=len(text), metrics_found=len(hits),
                         source_kind="extraction", note=cfg.get("note", "")))
        for metric, h in hits.items():
            if not h["scope_ok"]:
                continue
            rows.append(W.build_row(province, city, metric, h, source_title=title,
                                    source_url=eff_url, org=org, year=year,
                                    method=method + ("+page_mark_clean" if method.startswith("pdf") else ""),
                                    admin_scope=scope_map.get(metric, cfg.get("admin_scope", "全市"))))
        print(f"  + {city}: {method} text={len(text)} 指标={len(hits)} {sorted(hits)}")

    out = W.OUT_DIR / "v4_shards"
    W.write_rows(out / f"{out_stem}_metrics.csv", rows, W.FIELDS)
    W.write_rows(out / f"{out_stem}_log.csv", logs, W.LOG_FIELDS)
    print(f"[{province}] 写入 {len(rows)} 个单元格 -> {out / f'{out_stem}_metrics.csv'}")
