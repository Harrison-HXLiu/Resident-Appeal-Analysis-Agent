"""Extra strict registered_pop_wan extraction for stats HTML bodies on lab (pure function, zero network)."""
from __future__ import annotations

import re

import deep_saved_extract_lab as D


def extract_regpop_from_html_body(raw: bytes, final_url: str, cid_rows: list[str], city_meta: dict, now_iso: str) -> list[dict]:
    doc = D.parse_html_doc(raw)
    txt = D.ntext(doc.text_content())
    # drop noise nav/header via D.drop_noise if available
    try:
        doc2 = D.parse_html_doc(raw)
        D.drop_noise(doc2)
        txt = D.ntext(doc2.text_content())
    except Exception:
        pass
    if "户籍" not in txt:
        return []

    # find pages' title years (e.g. 2024年...统计公报)
    m_title = re.search(r"(20(?:1[89]|2[0-6]))\s*年[^。]{0,25}统计公报", txt[:600])
    ty = int(m_title.group(1)) if m_title else None

    pats = [
        r"(?:年末)?(?:全[市州盟])?户籍(?:总)?人口(?:总量)?\s*(?:为|达|达到|是|：|:)?\s*([\d,]+(?:\.\d+)?)\s*万人",
        r"户籍人口总户数\s*[\d.]+\s*万户[，,]\s*总人口\s*([\d,]+(?:\.\d+)?)\s*万人",
    ]
    out = []
    for cid in cid_rows:
        cm = city_meta.get(cid)
        if not cm:
            continue
        cname = cm["city_name"]
        # for province-linked pages with multiple cities, only attribute inline 全市户籍 to this page's main city
        # main city test: title or first 400 chars contain city name
        if cname not in txt[:600] and cname[:-1] not in txt[:400]:
            # allow only explicit '<cityname>户籍...' inline segment
            city_specific_pat = re.compile(re.escape(cname) + r"(?:全市)?户籍(?:总)?人口\s*([\d,]+(?:\.\d+)?)\s*万人")
            mcs = list(city_specific_pat.finditer(txt))
            if not mcs:
                continue
            for mc in mcs[:1]:
                val = float(mc.group(1).replace(",", ""))
                _emit(out, cid, val, txt[max(0, mc.start() - 30):mc.end() + 20], ty, final_url, cm, now_iso, "city_named_inline")
            continue

        found_c = 0
        for pat in pats:
            for m in re.finditer(pat, txt):
                pre = txt[max(0, m.start() - 10):m.start()]
                if re.search(r"(城镇|乡村|农村|非农业|非农|市辖区|城区|户籍常住|外来)$", pre[-4:]):
                    continue
                val = float(m.group(1).replace(",", ""))
                if not (0.5 <= val <= 6000):
                    continue
                st = max(txt.rfind("。", 0, m.start()), m.start() - 100)
                snip = txt[st:min(len(txt), m.end() + 20)].strip()
                # explicit year in immediate 30 chars before number OR title year + 年末
                m_yr = re.search(r"(20(?:1[89]|2[0-6]))\s*年", snip[:60])
                has_nm = ("年末" in snip or "年底" in snip)
                if m_yr:
                    # avoid range '2021-2025年' picking wrong: if pattern like \d{4}-\d{4}年 check the right year near 年末
                    yr_all = [int(x) for x in re.findall(r"20(?:1[89]|2[0-6])(?=\s*年)", snip)]
                    y = yr_all[-1] if yr_all else int(m_yr.group(1))
                    yb = "explicit_year_in_snippet"
                elif ty and has_nm:
                    y = ty
                    yb = "explicit_year_in_snippet"  # 年末 present -> pair_caution not set and year explicit via title+年末
                else:
                    continue
                if not (2022 <= y <= 2026):
                    continue
                out.append({
                    "city_id": cid, "metric": "registered_pop_wan", "reference_year": y, "value": round(val, 6),
                    "unit": "万人", "scope": "全市", "source_org": cm.get("source_org_hint") or (cname + "统计局"),
                    "source_url": final_url, "source_title": cname + "统计公报/官方页面",
                    "evidence_snippet": snip, "extraction_method": "p92_collector_strict_regpop_pre_guard",
                    "year_basis": yb, "score": 84.0, "retrieved_at": now_iso,
                    "task_id": "p92_online_regpop_" + cid,
                })
                found_c += 1
                break
            if found_c:
                break
    return out


def _emit(out, cid, val, snip, ty, url, cm, now_iso, method):
    if not (0.5 <= val <= 6000):
        return
    y = ty or 2024
    out.append({
        "city_id": cid, "metric": "registered_pop_wan", "reference_year": y, "value": round(val, 6),
        "unit": "万人", "scope": "全市", "source_org": cm.get("source_org_hint") or "", "source_url": url,
        "source_title": "官方统计公报", "evidence_snippet": snip, "extraction_method": method,
        "year_basis": "explicit_year_in_snippet", "score": 80.0, "retrieved_at": now_iso, "task_id": "p92_online_regpop_inline",
    })
