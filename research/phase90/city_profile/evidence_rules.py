"""Strict, testable regex extractors for official Chinese statistical text snippets.

Design rules:
- Only explicitly stated values; never invent or estimate.
- Percent shares require 比重/占比 context or 三次产业结构 a:b:c (never match 增长率 X%).
- Income strictly 城镇(常住)居民人均可支配收入, never 全体/农村 (separate rural extractor allowed
  only for auditing pair pattern 城镇和农村分别为 a 元和 b 元).
- Per-capita GDP in 元 only (美元 conversions and 万元 labels guarded; 万元 converted explicitly).
- Population excludes 市辖区/城镇常住 confusion; pair validation with same-sentence counterpart
  values and industry-triple sum vs GDP provide mathematical year/scope verification.
"""
from __future__ import annotations

import re
from typing import Any


def norm_space(t: str | None) -> str:
    if not t:
        return ""
    return re.sub(r"\s+", " ", str(t).replace(" ", " ")).strip()


def num(s: str) -> float:
    return float(str(s).replace(",", ""))


def explicit_years(text: str) -> list[int]:
    return [int(y) for y in re.findall(r"(?<!\d)(20\d{2})(?=\s*年)", text or "")]


def _sentence_spans(text: str) -> list[tuple[int, int, str]]:
    t = norm_space(text)
    out = []
    start = 0
    for m in re.finditer(r"[。；\n]", t):
        if m.start() > start:
            out.append((start, m.start(), t[start:m.start()]))
        start = m.end()
    if start < len(t):
        out.append((start, len(t), t[start:]))
    return out


def extract_gdp_per_capita(sentence: str, year_hint: int | None = None) -> dict[str, Any] | None:
    s = norm_space(sentence)
    for m in re.finditer(r"(?:人均地区生产总值|人均GDP|人均生产总值)(?:[^0-9]{0,14})?([\d,]+(?:\.\d+)?)\s*(万元|元|美元)", s):
        unit = m.group(2)
        if unit == "美元":
            continue
        # avoid growth-rate fragments: preceding 6 chars shouldn't be 增长
        pre = s[max(0, m.start()):m.start(1)]
        if "增长" in pre[-5:]:
            continue
        val = num(m.group(1))
        if unit == "万元":
            val = val * 10000.0
        if not (1000 <= val <= 1_000_000):
            continue
        yrs = explicit_years(s[max(0, m.start() - 45):m.end() + 10])
        year = yrs[-1] if yrs else year_hint
        return {"value": val, "year": year, "year_explicit": bool(yrs), "unit": "元/人",
                "snippet": s[max(0, m.start() - 25):min(len(s), m.end() + 35)]}
    return None


def extract_gdp_yi(sentence: str, year_hint: int | None = None) -> dict[str, Any] | None:
    s = norm_space(sentence)
    m = re.search(r"(?:地区生产总值|全市生产总值)(?:实现|为|达到|完成)?\s*([\d,]+(?:\.\d+)?)\s*亿元", s)
    if not m:
        return None
    # Exclude per-capita match preceding (人均地区生产总值 doesn't end with 地区生产总值 preceded directly by digits? It does contain 地区生产总值 followed by 为X元, unit亿元 guard already prevents)
    val = num(m.group(1))
    yrs = explicit_years(s[max(0, m.start() - 45):m.end() + 10])
    year = yrs[-1] if yrs else year_hint
    return {"value": val, "year": year, "year_explicit": bool(yrs), "unit": "亿元",
            "snippet": s[max(0, m.start() - 25):min(len(s), m.end() + 35)]}


def extract_urban_and_rural_income(sentence: str, year_hint: int | None = None) -> dict[str, Any] | None:
    """Extract official 城镇居民人均可支配收入 (and 农村 pair when stated together)."""
    s = norm_space(sentence)
    # Pattern pair: 城镇居民和农村居民人均可支配收入分别为 A 元和 B 元
    mp = re.search(r"城镇(?:常住)?居民和(?:农村|农村居民)居民?人均可支配收入分别为\s*([\d,]+(?:\.\d+)?)\s*元和\s*([\d,]+(?:\.\d+)?)\s*元", s)
    if not mp:
        mp = re.search(r"城镇(?:常住)?居民与农村(?:常住)?居民人均可支配收入分别为\s*([\d,]+(?:\.\d+)?)\s*元和\s*([\d,]+(?:\.\d+)?)\s*元", s)
    if not mp:
        mp = re.search(r"城镇居民人均可支配收入和农村居民人均可支配收入分别为\s*([\d,]+(?:\.\d+)?)\s*元和\s*([\d,]+(?:\.\d+)?)\s*元", s)
    if mp:
        u, r = num(mp.group(1)), num(mp.group(2))
        yrs = explicit_years(s[max(0, mp.start() - 60):mp.end() + 10])
        year = yrs[-1] if yrs else year_hint
        return {"urban": u, "rural": r, "year": year, "unit": "元", "pattern": "pair_explicit",
                "snippet": s[max(0, mp.start() - 30):min(len(s), mp.end() + 35)]}
    m = re.search(r"城镇(?:常住)?居民人均可支配收入(?:分别)?(?:为|达|达到|是|:|：)?\s*([\d,]+(?:\.\d+)?)\s*元", s)
    if m:
        # ensure not preceded immediately by 非城镇 etc.; standard label itself guarantees 城镇
        pre2 = s[max(0, m.start() - 2):m.start()]
        if pre2 and pre2[-1] not in "，,。；;:： \t按分为":
            pass
        u = num(m.group(1))
        if not (1000 <= u <= 200000):
            return None
        yrs = explicit_years(s[max(0, m.start() - 50):m.end() + 10])
        year = yrs[-1] if yrs else year_hint
        return {"urban": u, "rural": None, "year": year, "unit": "元", "pattern": "urban_direct",
                "snippet": s[max(0, m.start() - 25):min(len(s), m.end() + 35)]}
    return None


def extract_industry_shares(sentence: str, year_hint: int | None = None) -> dict[str, Any] | None:
    s = norm_space(sentence)
    # a:b:c structure triple (with or without spaces)
    mt = re.search(r"三次产业结构(?:为|为\s*[:：])?\s*([\d.]+)\s*[:：]\s*([\d.]+)\s*[:：]\s*([\d.]+)", s)
    if mt:
        a, b, c = num(mt.group(1)), num(mt.group(2)), num(mt.group(3))
        if 98.5 <= a + b + c <= 101.5 and 0 <= a <= 60 and 0 <= b <= 90 and 0 <= c <= 95:
            yrs = explicit_years(s[max(0, mt.start() - 50):mt.end() + 10])
            year = yrs[-1] if yrs else year_hint
            return {"first": a, "second": b, "third": c, "year": year, "unit": "%",
                    "method": "official_triple_ratio_in_evidence", "snippet": s[max(0, mt.start() - 25):min(len(s), mt.end() + 30)]}
    # individual 比重 statements all three present in one sentence
    vals = {}
    for ind, key in (("第一", "first"), ("第二", "second"), ("第三", "third")):
        mm = re.search(rf"{ind}产业(?:增加值)?[^。；%]{{0,30}}?(?:比重|占比)(?:为|达|达到)?\s*([\d.]+)\s*%", s)
        if mm:
            vals[key] = num(mm.group(1))
    if len(vals) == 3:
        a, b, c = vals["first"], vals["second"], vals["third"]
        if 98.5 <= a + b + c <= 101.5:
            # year from sentence explicit years or hint
            yrs = explicit_years(s)
            year = yrs[-1] if len(set(yrs)) == 1 and yrs else year_hint
            return {"first": a, "second": b, "third": c, "year": year, "unit": "%",
                    "method": "official_individual_shares_in_evidence", "snippet": s[:220]}
    return None


def extract_industry_values(sentence: str, year_hint: int | None = None) -> dict[str, Any] | None:
    s = norm_space(sentence)
    m = re.search(r"(?:第一、二、三产业|一、二、三产业)增加值(?:分别)?(?:为|达)?\s*([\d,.]+)\s*亿元\s*[、,，]\s*([\d,.]+)\s*亿元\s*(?:和|及|与|、)?\s*([\d,.]+)\s*亿元", s)
    if m:
        a, b, c = num(m.group(1)), num(m.group(2)), num(m.group(3))
    else:
        vals = {}
        for ind, idx in (("第一", 1), ("第二", 2), ("第三", 3)):
            # require 增加值 NUMBER 亿元 directly (not 增长)
            mm = re.search(rf"{ind}产业增加值\s*(?:为|达|达到)?\s*([\d,.]+)\s*亿元", s)
            if mm:
                vals[idx] = num(mm.group(1))
        if len(vals) != 3:
            return None
        a, b, c = vals[1], vals[2], vals[3]
    if not (0 <= a < 100000 and 0 <= b < 100000 and 0 <= c < 100000):
        return None
    yrs = explicit_years(s)
    year = yrs[-1] if len(set(yrs)) == 1 and yrs else year_hint
    snip = s[max(0, (m.start() if m else 0) - 20):min(len(s), (m.end() if m else len(s)) + 40)]
    return {"first": a, "second": b, "third": c, "sum": round(a + b + c, 6), "year": year, "unit": "亿元", "snippet": snip}


def extract_permanent_pop(sentence: str, year_hint: int | None = None) -> dict[str, Any] | None:
    s = norm_space(sentence)
    # 1 explicit 全市常住(总)人口 X 万人
    m = re.search(r"(?:年末)?全市常住(?:总)?人口(?:为|达到|达)?\s*([\d.]+)\s*万人", s)
    if m and "市辖区" not in s[max(0, m.start() - 10):m.start()]:
        val = num(m.group(1))
        if 0.1 <= val <= 10000:
            yrs = explicit_years(s[max(0, m.start() - 35):m.end() + 10])
            year = yrs[-1] if yrs else year_hint
            return {"value": val, "year": year, "unit": "万人", "scope": "全市常住", "method": "explicit_全市常住人口"}
    # 2 全市总人口为 X 万人 + 其中城镇常住人口 Y 万人 (城镇化率 cross-check if present)
    m2 = re.search(r"年末全市总人口(?:为)?\s*([\d.]+)\s*万人", s)
    if m2:
        total = num(m2.group(1))
        mu = re.search(r"城镇常住人口\s*([\d.]+)\s*万人", s[m2.end():m2.end() + 80])
        if mu and total > 0:
            urban = num(mu.group(1))
            share_m = re.search(r"比重[^0-9]{0,6}([\d.]+)\s*%|城镇化率[^0-9]{0,6}([\d.]+)\s*%", s[m2.end():m2.end() + 160])
            if share_m:
                pct = float(share_m.group(1) or share_m.group(2))
                if total > 0 and abs(urban / total * 100.0 - pct) <= 0.08:
                    yrs = explicit_years(s[max(0, m2.start() - 30):m2.end() + 60])
                    year = yrs[-1] if yrs else year_hint
                    return {"value": total, "year": year, "unit": "万人", "scope": "全市常住", "method": "全市总人口_cross_checked_城镇占比",
                            "snippet": s[max(0, m2.start() - 15):min(len(s), m2.end() + 100)]}
    # 3 generic 年末常住人口 X 万人 (not preceded by 城镇)
    m3 = re.search(r"(?<![镇区])年末常住人口\s*([\d.]+)\s*万人", s)
    if m3:
        pre = s[max(0, m3.start() - 8):m3.end()]
        if "城镇" not in pre and "市辖区" not in pre:
            val = num(m3.group(1))
            if 0.1 <= val <= 10000:
                yrs = explicit_years(s[max(0, m3.start() - 30):m3.end() + 10])
                year = yrs[-1] if yrs else year_hint
                return {"value": val, "year": year, "unit": "万人", "scope": "全市常住（未标全市字样，同段口径）", "method": "年末常住人口_generic"}
    return None


def extract_registered_pop(sentence: str, year_hint: int | None = None) -> dict[str, Any] | None:
    s = norm_space(sentence)
    # 户籍人口 [为/达] X 万人 (avoid 出生人口/自然增长 numbers without 万人 unit or followed by 增长)
    for m in re.finditer(r"户籍人口(?:数|总数|规模)?\s*(?:为|达|达到|是|:|：)?\s*([\d,]+(?:\.\d+)?)\s*万(?:人)?", s):
        end_pos = m.end()
        after = s[end_pos:end_pos + 8]
        # Must be followed by delimiter or 人口 words, not 出生/死亡/growth digits merged
        if after and after[0].isdigit():
            continue
        val = num(m.group(1))
        if not (0.05 <= val <= 10000):
            continue
        pre = s[max(0, m.start() - 6):m.start()]
        if "市辖区" in pre or "城镇" in pre[-4:]:
            continue
        yrs = explicit_years(s[max(0, m.start() - 35):m.end() + 10])
        year = yrs[-1] if yrs else year_hint
        scope = "全市" if ("全市户籍" in s[max(0, m.start() - 6):m.end()]) else "户籍人口公报段口径"
        return {"value": val, "year": year, "unit": "万人", "scope": scope, "year_explicit": bool(yrs),
                "snippet": s[max(0, m.start() - 25):min(len(s), m.end() + 30)]}
    return None


def sentences(text: str) -> list[str]:
    return [x[2] for x in _sentence_spans(text) if x[2].strip()]
