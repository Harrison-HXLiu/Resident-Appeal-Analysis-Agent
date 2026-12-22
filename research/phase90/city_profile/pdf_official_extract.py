"""Strict offline candidate extraction from official statistical bulletin PDF text.

Pure functions over already-extracted PDF page text (PyMuPDF done by caller). Never calls network.
Differences from line-based HTML splitter:
- joins CJK words broken by PDF hard line wraps;
- strips pure page-number footer/header lines and footnote bracket markers;
- splits industry triple sentences at full stops only (semicolons separate industries);
- verifies every industry value triple against same-year official GDP closure;
- handles 户籍总人口 and 户籍人口总户数…总人口 without ever confusing 户数 with 人口.
"""
from __future__ import annotations

import re
from typing import Any

try:
    from . import evidence_rules as base
except ImportError:
    import evidence_rules as base  # type: ignore


FOOTER_RE = re.compile(r"^\s*(?:[—–\-]\s*)?\d{1,3}(?:\s*[—–\-])?\s*$")


def clean_pdf_text(pages_text: list[str]) -> str:
    cleaned_pages: list[str] = []
    for ptxt in pages_text:
        lines = [ln for ln in (ptxt or "").splitlines()]
        while lines and FOOTER_RE.match(lines[0]) and len(lines[0].strip()) <= 10:
            lines.pop(0)
            break
        while lines and FOOTER_RE.match(lines[-1]) and len(lines[-1].strip()) <= 10:
            lines.pop()
            break
        while lines and not lines[-1].strip():
            lines.pop()
        cleaned_pages.append("\n".join(lines))
    t = "\n".join(cleaned_pages)
    t = re.sub(r"\[\d{1,2}\](?=\s*[\d\u4e00-\u9fff（(])", "", t)
    t = re.sub(r"(?<=[\u4e00-\u9fff])\s*\n\s*(?=[\u4e00-\u9fff])", "", t)
    t = re.sub(r"\s+", " ", t).strip()
    return t


def paragraph_sentences(clean_text: str) -> list[str]:
    out: list[str] = []
    for part in clean_text.split("。"):
        s = part.strip()
        if len(s) < 4:
            continue
        if len(s) <= 600:
            out.append(s)
        else:
            for sub in s.split("；"):
                sub = sub.strip()
                if len(sub) >= 4:
                    out.append(sub)
    return out


def title_year_of(title_hint: str, first_page_text: str) -> int | None:
    probe = (title_hint or "")[:80] + " " + (first_page_text or "")[:500]
    m = re.search(r"(20\d{2})\s*年\s*[^\n。]{0,25}(?:国民经济|统计公报|经济社会发展)", probe)
    if m:
        return int(m.group(1))
    m2 = re.search(r"(20\d{2})\s*年", probe[:120])
    return int(m2.group(1)) if m2 else None


def extract_gdp_total_yi(sentence: str, year_hint: int | None) -> dict[str, Any] | None:
    s = base.norm_space(sentence)
    m = re.search(
        r"(?<!人均)(?:全市)?地区生产总值\s*(?:（\s*GDP\s*）|\(\s*GDP\s*\))?\s*(?:实现|为|达到|完成)?\s*([\d,]+(?:\.\d+)?)\s*亿元",
        s,
    )
    if not m:
        return None
    val = base.num(m.group(1))
    if not (20 <= val <= 100000):
        return None
    window = s[max(0, m.start() - 18):m.end()]
    yrs = base.explicit_years(window)
    year = yrs[-1] if yrs else year_hint
    snip = s[max(0, m.start() - 25):min(len(s), m.end() + 30)]
    return {"value": val, "year": int(year) if year else None, "year_explicit": bool(yrs), "snippet": snip}


def extract_registered_pop_extended(sentence: str, year_hint: int | None) -> dict[str, Any] | None:
    r = base.extract_registered_pop(sentence, year_hint)
    if r:
        return r
    s = base.norm_space(sentence)
    for pat, kind in (
        (r"户籍总人口\s*(?:为|达|达到)?\s*([\d,]+(?:\.\d+)?)\s*万人", "registered_total_pop"),
        (r"户籍人口总户数\s*[\d,.]+\s*万户\s*[，,]\s*总人口\s*([\d,]+(?:\.\d+)?)\s*万人", "households_then_total_pop"),
    ):
        m = re.search(pat, s)
        if not m:
            continue
        pre = s[max(0, m.start() - 8):m.start()]
        if "市辖区" in pre or "城镇" in pre:
            continue
        val = base.num(m.group(1))
        if not (5 <= val <= 6000):
            continue
        yrs = base.explicit_years(s[max(0, m.start() - 25):m.end() + 5])
        year = yrs[-1] if yrs else year_hint
        scope = "全市户籍人口" if ("全市" in pre + m.group(0)[:6]) else "户籍人口公报段口径"
        snip = s[max(0, m.start() - 22):min(len(s), m.end() + 25)]
        return {
            "value": val, "year": int(year) if year else None, "unit": "万人",
            "scope": scope, "year_explicit": bool(yrs), "snippet": snip, "pattern": kind,
        }
    return None


def extract_industry_shares_extended(sentence: str, year_hint: int | None) -> dict[str, Any] | None:
    sh = base.extract_industry_shares(sentence, year_hint)
    if sh:
        return sh
    s = base.norm_space(sentence)
    if "三次产业结构调整为" in s:
        s2 = s.replace("三次产业结构调整为", "三次产业结构为")
        sh2 = base.extract_industry_shares(s2, year_hint)
        if sh2:
            # locate verbatim slice in original sentence around first numeric share value
            probe_num = f"{sh2['first']:g}"
            idx = s.find(probe_num)
            snip = s[max(0, idx - 28):min(len(s), idx + 45)] if idx >= 0 else s[:200]
            sh2["snippet"] = snip
            return sh2
    return None


def extract_official_pdf_candidates(
    pages_text: list[str],
    *,
    url: str,
    city_id: str,
    city_name: str,
    task_id: str,
    retrieved_at: str,
    source_org_hint: str | None = None,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    clean = clean_pdf_text(pages_text)
    p1 = pages_text[0] if pages_text else ""
    lines1 = [ln.strip() for ln in p1.splitlines() if ln.strip() and not FOOTER_RE.match(ln)][:8]
    title_p1 = " ".join(lines1)[:160]
    ty = title_year_of(title_p1, clean[:600])

    # City consistency gate: city core name must appear in title or first 1500 chars of bulletin body
    cores = [city_name] + ([city_name[:-1]] if city_name.endswith("市") and len(city_name) >= 3 else [])
    body_probe = title_p1 + " " + clean[:1500]
    city_ok = any(c and c in body_probe for c in cores)
    meta = {
        "clean_text_chars": len(clean), "title_p1": title_p1, "title_year": ty,
        "city_matches": city_ok, "method": "official_pdf_fitz_text",
    }
    if not city_ok or len(clean) < 1200 or ty is None:
        meta["skip_reason"] = "CITY_TEXT_OR_TITLE_YEAR_GATE_FAILED"
        return [], meta

    org_line = next((ln.strip() for ln in p1.splitlines()[:20] if "统计局" in ln and len(ln.strip()) < 40), "")
    source_org = source_org_hint or org_line or f"{city_name}官方统计公报发布机构"
    sents = paragraph_sentences(clean)

    gdp_by_year: dict[int, float] = {}
    gdp_snips: dict[int, str] = {}
    for s in sents:
        g = extract_gdp_total_yi(s, ty)
        if g and g.get("year") and g.get("value") is not None:
            y = int(g["year"])
            if 2015 <= y <= 2026:
                # keep non-explicit-title-year consistent first occurrence (headline GDP near top)
                if y not in gdp_by_year:
                    gdp_by_year[y] = g["value"]
                    gdp_snips[y] = g["snippet"]

    best: dict[tuple[str, int], dict[str, Any]] = {}

    def put(metric: str, year: Any, value: float, unit: str, scope: str, snip: str, year_basis: str, score: int, extra_basis: str = ""):
        if year is None:
            return
        try:
            y = int(year)
        except (TypeError, ValueError):
            return
        if y < 2015 or y > 2025:
            return
        # Snippet must be verbatim-verifiable in clean text after whitespace removal
        ns = re.sub(r"\s+", "", snip)
        if not ns or ns not in re.sub(r"\s+", "", clean):
            return
        key = (metric, y)
        rec = {
            "task_id": task_id, "city_id": str(city_id).zfill(6), "metric": metric,
            "reference_year": y, "value": float(value), "unit": unit, "scope": scope,
            "source_org": source_org, "source_url": url, "source_title": title_p1 or f"{city_name}{ty}年统计公报",
            "evidence_snippet": snip[:320], "extraction_method": "official_pdf_fitz_text",
            "year_basis": f"{year_basis}{extra_basis}", "score": score, "retrieved_at": retrieved_at,
        }
        if key not in best or score > best[key]["score"]:
            best[key] = rec

    # Emit official published GDP (亿元) into panel so downstream closure & derived checks use exact official GDP
    for y, gv in gdp_by_year.items():
        if y == ty:
            put("gdp_yi", y, gv, "亿元", "全市", gdp_snips[y], "pdf_explicit_or_title_year_gdp", 45)

    closed_triples = 0
    rejected_triples = 0
    for s in sents:
        eyrs = base.explicit_years(s)
        base_year = eyrs[-1] if eyrs else ty
        ybasis = "explicit_year_in_sentence" if eyrs else "bulletin_title_year_for_section"
        conflict = bool(eyrs and any(y != ty for y in eyrs))

        reg = extract_registered_pop_extended(s, base_year)
        if reg and reg.get("value") is not None:
            ry = int(reg["year"]) if reg.get("year") else base_year
            sc = 30 + (20 if "年末" in s else 0) + (20 if "全市" in s else 0) + (10 if reg.get("year_explicit") else 0) - (15 if not reg.get("year_explicit") and conflict else 0)
            put("registered_pop_wan", ry, reg["value"], "万人", reg.get("scope") or "户籍人口公报段口径", reg["snippet"], ybasis, sc)

        pm = base.extract_permanent_pop(s, base_year)
        if pm and pm.get("value") is not None:
            py = int(pm["year"]) if eyrs else base_year
            put("permanent_pop_wan", py, pm["value"], "万人", pm.get("scope") or "全市常住", pm.get("snippet") or s[:200], ybasis, 30 + (15 if "全市" in s else 0))

        inc = base.extract_urban_and_rural_income(s, base_year)
        if inc and inc.get("urban") is not None:
            uy = int(inc["year"]) if inc.get("year") else base_year
            put("urban_income_yuan", uy, inc["urban"], "元", "全市城镇", inc.get("snippet") or s[:200], ybasis, 35 + (10 if not conflict else 0))

        pg = base.extract_gdp_per_capita(s, base_year)
        if pg and pg.get("value") is not None:
            py2 = int(pg["year"]) if pg.get("year") else base_year
            put("gdp_per_capita_yuan", py2, pg["value"], "元/人", "全市", pg.get("snippet") or s[:200], ybasis, 35 + (10 if pg.get("year_explicit") else 0))

        iv = base.extract_industry_values(s, base_year)
        if iv:
            iy = int(iv["year"]) if iv.get("year") else base_year
            g = gdp_by_year.get(iy)
            if g is not None and abs(iv["sum"] - g) <= max(2.0, 0.015 * g):
                closed_triples += 1
                snip_iv = s[:300]
                for mk, val in (("first_industry_value_yi", iv["first"]), ("second_industry_value_yi", iv["second"]), ("third_industry_value_yi", iv["third"])):
                    put(mk, iy, val, "亿元", "全市", snip_iv, ybasis, 50, f"|sum_closure_verified_gdp_{g:g}")
            else:
                rejected_triples += 1

        sh = extract_industry_shares_extended(s, base_year)
        if sh:
            shy = int(sh["year"]) if sh.get("year") else base_year
            if 2015 <= shy <= 2025 and (sh.get("year") or eyrs or ty):
                for mk, val in (("first_industry_share", sh["first"]), ("second_industry_share", sh["second"]), ("third_industry_share", sh["third"])):
                    put(mk, shy, val, "%", "全市", sh.get("snippet") or s[:200], ybasis, 30)

    # Fallback derived industry shares from closed official triple over same-year official GDP when no direct shares for that year
    direct_share_years = {y for (m, y) in best if m == "second_industry_share"}
    derived_share_years = 0
    for s in sents:
        iv = base.extract_industry_values(s, ty)
        if not iv:
            continue
        iy = int(iv["year"]) if iv.get("year") else ty
        g = gdp_by_year.get(iy)
        if iy in direct_share_years or g is None or abs(iv["sum"] - g) > max(2.0, 0.015 * g):
            continue
        a_s, b_s, c_s = iv["first"] / g * 100.0, iv["second"] / g * 100.0, iv["third"] / g * 100.0
        snip_iv = s[:300]
        for mk, val in (("first_industry_share", a_s), ("second_industry_share", b_s), ("third_industry_share", c_s)):
            put(mk, iy, round(val, 4), "%", "全市", snip_iv, "derived_from_official_triple_over_same_year_gdp", 25, f"|derived_share_over_gdp_{g:g}")
        derived_share_years += 1

    meta["closed_triples_kept"] = closed_triples
    meta["nonclosing_triples_rejected"] = rejected_triples
    meta["derived_share_triples_from_closed_values"] = derived_share_years
    meta["gdp_by_year_used"] = dict(sorted(gdp_by_year.items()))
    return list(best.values()), meta
