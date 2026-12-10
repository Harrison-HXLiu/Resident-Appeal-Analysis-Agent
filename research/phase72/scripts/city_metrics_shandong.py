"""RADS Phase 7.2 / 工作线B — 山东省 15 城官方统计指标采集适配器。

与陕西提取器完全独立：山东 16 个市统计局站点分属 4 套不同模板，
  A. 浙大同构「col/colXXXX/art/…」HTML 正文（济南、泰安、济宁、滨州、日照、东营、威海）
  B. 正文为公开附件 PDF / DOCX（青岛 DOCX，东营/聊城/淄博/日照/济宁/滨州/威海/德州/菏泽 PDF）
  C. 正文被包在页面内嵌的 JS 字符串 `var memo = "…"` 中（潍坊，JPAAS 模板）
  D. 列表由 JS 渲染、但文章详情页为静态 HTML（烟台、淄博）

来源全部为市统计局 / 市政府门户正式公开的《国民经济和社会发展统计公报》。
遇到 401/403/412 一律放弃并记录，不绕过任何访问控制。

输出：05_city_profiles/v4_shards/shandong_metrics.csv / shandong_log.csv
"""
from __future__ import annotations

import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import l6_extract_lib as L          # noqa: E402
import wb_common as W               # noqa: E402

PROVINCE = "山东省"
ORG_SUFFIX = "统计局"

# --------------------------------------------------------------------------
# 来源配置：article = 已人工定位到的《统计公报》详情页（2025 年优先，2024 年兜底）
#   attach=True  -> 正文在附件里（PDF/DOCX），需跟随页面附件链接
#   jsvar='memo' -> 正文在页面内嵌 JS 字符串变量里
# --------------------------------------------------------------------------
SOURCES: dict[str, dict] = {
    "济南市": dict(article="http://jntj.jinan.gov.cn/col/col18254/art/2026/art_7dc3135bb2209f961b3c65baa8ab3d2d.html"),
    "青岛市": dict(article="http://qdtj.qingdao.gov.cn/tongjisj/tjsj_tjgb/202604/t20260408_10556209.shtml", attach=True),
    "淄博市": dict(article="http://tj.zibo.gov.cn/gongkai/channel_c_5f9fa491ab327f36e4c13077_n_1605682680.3204/doc_69d4a9fb40b23975bdc7abd6.html", attach=True),
    "枣庄市": dict(article="http://stjj.zaozhuang.gov.cn/xwzx/tjgb/202604/t20260414_2268853.html"),
    "东营市": dict(article="http://dystjj.dongying.gov.cn/art/2026/3/30/art_36584_10288288.html", attach=True),
    "烟台市": dict(article="https://tjj.yantai.gov.cn/col/col117/art/2026/art_61a619eacfd44e5bbf80e45bf2cdd6d0.html"),
    "潍坊市": dict(article="https://tjj.weifang.gov.cn/55356/1306569853.html", jsvar="memo"),
    "济宁市": dict(article="http://tjj.jining.gov.cn/art/2026/4/1/art_6828_2707453.html", attach=True),
    "泰安市": dict(article="http://tjj.taian.gov.cn/art/2026/4/14/art_46885_10300829.html"),
    "威海市": dict(article="https://tjj.weihai.gov.cn/art/2025/4/14/art_13262_5352626.html",
                   year=2024,
                   note="2025 年公报正文为扫描件 PDF（无文本层，18 页 extract_text 均为空），"
                        "本轮不引入 OCR 以免数值失真；改用同源 2024 年公报（HTML 正文）"),
    "日照市": dict(article="http://tjj.rizhao.gov.cn/art/2026/4/9/art_30715_10275751.html", attach=True),
    "临沂市": dict(article="http://tjj.linyi.gov.cn/info/1065/15038.htm"),
    "德州市": dict(article="http://dztj.dezhou.gov.cn/n54289016/n54289061/n54289115/c99531086/content.html", attach=True),
    "聊城市": dict(article="http://tjj.liaocheng.gov.cn/channel_t_178_12980/doc_69c636d32235a88680622984.html", attach=True),
    "滨州市": dict(article="http://tj.binzhou.gov.cn/art/2026/3/20/art_163681_10208124.html", attach=True),
    "菏泽市": dict(article="http://www.heze.gov.cn/0530/2c908088819842f701819a29fa34002a/1919939418920296448.html",
                   attach=True, year=2024, org="菏泽市统计局"),
}

# --------------------------------------------------------------------------
# 山东公报模板专用提取规则
#   (指标, 归一化单位, [(标签正则, 原始单位, 标签与数值之间允许的最大非数字间隔)])
#   安全性质同 V3：间隔用 [^0-9。；！？;] 限定，绝不跨数字、绝不跨句。
# --------------------------------------------------------------------------
NUM = r"([0-9][0-9,]*(?:\.[0-9]+)?)"
GAP_CLS = r"[^0-9。；！？;]"
# 命中处若间隔含下列词，说明是「预计/突破/目标」等非核算值、增速描述或消费支出，跳过该处
GAP_BAD = re.compile(r"上年|调整为|同期|修订|突破|预计|力争|目标|规划|奋斗|左右|以上|同比|增长|下降|提高"
                     r"|消费|支出|收入比|储蓄|存款|中位数|户数")
# 间隔里出现「20XX年」说明该数值属于另一统计年度（常见于公报脚注的「经最终核实，2024年…」）
GAP_YEAR = re.compile(r"20[0-9]{2}\s*年")


def _lab(pats: list[str], neg_lookbehind: str | None = None) -> str:
    """把中文标签编译成容忍 PDF 换行拆字的正则（字间插入 \\s*）。"""
    parts = [r"\s*".join(re.escape(ch) for ch in p) for p in pats]
    core = "(?:" + "|".join(parts) + ")"
    if neg_lookbehind:
        core = f"(?<![{neg_lookbehind}])(?<![{neg_lookbehind}]\\s)" + core
    return core


# (指标, 归一化单位, 原始单位, 最大间隔, [标签…], 标签前是否禁止出现「人均」, 负向前瞻字符类)
SD_RULES = [
    ("gdp_yi", "亿元", "亿元", 34,
     ["地区生产总值", "全市生产总值", "生产总值"], True, None),
    ("gdp_per_capita_yuan", "元", "元", 30,
     ["人均地区生产总值", "人均生产总值"], False, None),
    ("permanent_pop_wan", "万人", "万人", 30,
     ["年末全市常住人口", "年末常住人口", "全市常住人口", "常住人口"], False, None),
    ("urban_income_yuan", "元", "元", 30,
     ["城镇居民人均可支配收入", "城镇常住居民人均可支配收入"], False, None),
    ("rural_income_yuan", "元", "元", 30,
     ["农村居民人均可支配收入", "农村常住居民人均可支配收入"], False, None),
    ("all_income_yuan", "元", "元", 30,
     ["全体居民人均可支配收入", "全市居民人均可支配收入", "城乡常住居民人均可支配收入",
      "全体人均可支配收入"], False, None),
    # 山东多市只写「居民人均可支配收入」；负向前瞻排除「城镇居民…」「农村居民…」
    ("all_income_yuan", "元", "元", 30,
     ["居民人均可支配收入"], False, "城镇农村"),
    ("registered_pop_wan", "万人", "万人", 30,
     ["年末全市户籍人口", "年末户籍人口", "全市户籍人口", "户籍人口", "户籍总人口"], False, None),
    ("urbanization_rate", "%", "%", 20,
     ["常住人口城镇化率", "全市常住人口城镇化率", "城镇化率"], False, None),
]

# 山东部分公报使用「城镇居民50467元」省略式（泰安），需单独规则
SD_ABBR_RULES = [
    ("urban_income_yuan", "元", "元", 8, ["城镇居民"]),
    ("rural_income_yuan", "元", "元", 8, ["农村居民"]),
]
# 淄博式「户籍人口总户数155.5万户，总人口426.2万人」
SD_HUKOU_RULE = (re.compile(r"户籍人口\s*总户数"), "万人", 40)

STRUCT_LABEL = re.compile(r"三次产业(?:结构|构成|之比|比例)")
STRUCT_TRIPLE = re.compile(
    r"([0-9]+(?:\.[0-9]+)?)\s*[：:∶]\s*([0-9]+(?:\.[0-9]+)?)\s*[：:∶]\s*([0-9]+(?:\.[0-9]+)?)")
SCOPE_BAD = re.compile(r"市辖区|市区|市本级|主城区")
FOOTNOTE_CHARS = "①②③④⑤⑥⑦⑧⑨⑩⑪⑫*＊※"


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
    # 山东公报极常见的「（1）」「［2］」式注号
    text = re.sub(r"(?<=[一-龥）)])[（(]\s*\d{1,2}\s*[）)]", "※", text)
    return text


def _make_hit(text: str, hit, unit: str, norm_unit: str, pattern: str, chunks) -> dict:
    raw = hit.group(2).replace(",", "")
    try:
        val = float(raw)
    except ValueError:
        return {}
    scope_win = text[max(0, hit.start() - 15):hit.end()]
    bad_scope = bool(SCOPE_BAD.search(scope_win))
    fn = any(ch in text[max(0, hit.start() - 3):hit.end() + 3] for ch in FOOTNOTE_CHARS)
    return {
        "value": val,
        "unit_original": unit,
        "unit_normalized": norm_unit,
        "raw_number": hit.group(2),
        "evidence": _ctx(text, hit.start(), hit.end()),
        "evidence_location": _located(chunks, hit.group(0)),
        "footnote_suspect": fn,
        "scope_ok": not bad_scope,
        "pattern": pattern,
    }


def extract(text: str, chunks) -> dict:
    text = preprocess(text)
    out: dict[str, dict] = {}

    for metric, norm_unit, unit, maxgap, labels, no_per_capita, neg_lb in SD_RULES:
        if metric in out:
            continue
        core = _lab(labels, neg_lb)
        pat = re.compile(rf"({core}){GAP_CLS}{{0,{maxgap}}}?({NUM})\s*({re.escape(unit)})")
        for m in pat.finditer(text):
            gap = text[m.end(1):m.start(2)]
            if GAP_BAD.search(gap) or GAP_YEAR.search(gap):
                continue
            if no_per_capita and "人均" in text[max(0, m.start() - 6):m.start()]:
                continue
            h = _make_hit(text, m, unit, norm_unit, f"{labels[0]} … {unit}", chunks)
            if h:
                out[metric] = h
                break

    # ---- 省略式「城镇居民50467元」「农村居民27976元」（仅当完整式未命中时启用）----
    for metric, norm_unit, unit, maxgap, labels in SD_ABBR_RULES:
        if metric in out:
            continue
        core = _lab(labels)
        pat = re.compile(rf"({core}){GAP_CLS}{{0,{maxgap}}}?({NUM})\s*({re.escape(unit)})")
        for m in pat.finditer(text):
            gap = text[m.end(1):m.start(2)]
            if GAP_BAD.search(gap) or GAP_YEAR.search(gap) or "人均" in gap:
                continue
            h = _make_hit(text, m, unit, norm_unit, f"{labels[0]}（省略式）… {unit}", chunks)
            if h:
                out[metric] = h
                break

    # ---- 「户籍人口总户数155.5万户，总人口426.2万人」----
    if "registered_pop_wan" not in out:
        lab, unit, maxgap = SD_HUKOU_RULE
        pat = re.compile(rf"({lab.pattern}){GAP_CLS}{{0,{maxgap}}}?总人口\s*({NUM})\s*({re.escape(unit)})")
        for m in pat.finditer(text):
            gap = text[m.end(1):m.start(2)]
            if GAP_YEAR.search(gap):
                continue
            h = _make_hit(text, m, unit, "万人", "户籍人口总户数 … 总人口 … 万人", chunks)
            if h:
                out["registered_pop_wan"] = h
                break

    # ---- 三次产业结构 a:b:c（取句内最后一组，规避「由上年 a:b:c 调整为 c:d:e」）----
    m = STRUCT_LABEL.search(text)
    if m:
        seg = text[m.end():m.end() + 180]
        cut = re.search(r"[。；]", seg)
        if cut:
            seg = seg[:cut.start()]
        triples = list(STRUCT_TRIPLE.finditer(seg))
        if triples:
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
    return out


# ------------------------------------------------------------------ crawl ----

def load_article(city: str, cfg: dict, log: list) -> tuple[str, str, str, str, int]:
    """返回 (text, method, chunks, effective_url, http_status)。"""
    url = cfg["article"]
    st, raw, ct = W.fetch(url)
    log.append(dict(province=PROVINCE, city_name=city, year=cfg.get("year", 2025), url=url,
                    http_status=st, bytes=len(raw), content_type=ct, source_kind="article_page"))
    if st != 200 or not raw:
        return "", "", [], url, st

    html = L.decode(raw)
    method = "html_text+tables"
    workdir = str(W.WORK_DIR / "lo")
    Path(workdir).mkdir(parents=True, exist_ok=True)

    # C. 正文在页面内嵌 JS 字符串里
    if cfg.get("jsvar"):
        payload = W.js_string_payload(html, cfg["jsvar"])
        if payload:
            body = L.strip_html(payload)
            tbl = L.html_tables_text(payload)
            text = body + ("\n[TABLES]\n" + tbl if tbl else "")
            return text, f"html(jsvar:{cfg['jsvar']})+tables", [("jsvar", body)], url, 200
        log.append(dict(province=PROVINCE, city_name=city, year=cfg.get("year", 2025), url=url,
                        http_status=200, bytes=len(raw), content_type=ct,
                        source_kind="article_page", note=f"未找到 JS 变量 {cfg['jsvar']}"))
        return "", "", [], url, 200

    # B. 正文在公开附件里
    if cfg.get("attach"):
        atts = W.find_attachments(html, url)
        for a in atts:
            ast, araw, act = W.fetch(a)
            log.append(dict(province=PROVINCE, city_name=city, year=cfg.get("year", 2025), url=a,
                            http_status=ast, bytes=len(araw), content_type=act,
                            source_kind="attachment"))
            if ast != 200 or not araw:
                continue
            txt, meth, chunks = L.to_text(a, araw, workdir)
            if txt and len(txt) > 500:
                return txt, meth + "+page_attach", chunks, a, 200
        log.append(dict(province=PROVINCE, city_name=city, year=cfg.get("year", 2025), url=url,
                        http_status=200, bytes=len(raw), content_type=ct,
                        source_kind="article_page", note="页面附件均未取得可解析正文"))

    # A/D. 正文直接在 HTML 里
    txt, meth, chunks = L.to_text(url, raw, workdir)
    return txt, meth, chunks, url, 200


def main() -> None:
    W.WORK_DIR.mkdir(parents=True, exist_ok=True)
    rows: list[dict] = []
    logs: list[dict] = []
    cities = W.target_cities([PROVINCE])[PROVINCE]
    print(f"[山东] 目标城市 {len(cities)} 个：{' '.join(cities)}")

    for city in cities:
        cfg = SOURCES.get(city)
        if not cfg:
            logs.append(dict(province=PROVINCE, city_name=city, note="本轮未定位到该市统计公报公开页面"))
            print(f"  - {city}: 无来源配置")
            continue
        text, method, chunks, eff_url, st = load_article(city, cfg, logs)
        if not text:
            print(f"  - {city}: 取得页面失败 HTTP {st}")
            continue
        text = W.clean_text(text)
        hits = extract(text, chunks)
        year = cfg.get("year", 2025)
        org = cfg.get("org", city + ORG_SUFFIX)
        title = f"{year}年{city}国民经济和社会发展统计公报"
        logs.append(dict(province=PROVINCE, city_name=city, year=year, url=eff_url,
                         http_status=st, bytes=len(text), extraction_method=method,
                         text_len=len(text), metrics_found=len(hits), source_kind="extraction",
                         note=cfg.get("note", "")))
        for metric, h in hits.items():
            if not h["scope_ok"]:
                continue        # 口径存疑（市辖区/市区/市本级）一律不入库
            rows.append(W.build_row(PROVINCE, city, metric, h, source_title=title,
                                    source_url=eff_url, org=org, year=year,
                                    method=method + ("+page_mark_clean" if method.startswith("pdf") else "")))
        print(f"  + {city}: {method} text={len(text)} 指标={len(hits)} {sorted(hits)}")

    out = W.OUT_DIR / "v4_shards"
    W.write_rows(out / "shandong_metrics.csv", rows, W.FIELDS)
    W.write_rows(out / "shandong_log.csv", logs, W.LOG_FIELDS)
    print(f"[山东] 写入 {len(rows)} 个单元格 -> {out/'shandong_metrics.csv'}")


if __name__ == "__main__":
    main()
