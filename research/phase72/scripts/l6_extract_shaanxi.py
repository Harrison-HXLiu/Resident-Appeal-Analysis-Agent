"""RADS Phase 7.2 / Gate L6 — 陕西省 2025 年分市统计公报指标提取（真实官方数据）。

来源：陕西省统计局「各市」统计公报栏目
      https://tjj.shaanxi.gov.cn/tjsj/ndsj/tjgb/gs/
提取：地区生产总值、人均GDP、常住人口、城镇居民人均可支配收入、
      农村居民人均可支配收入、第二/第三产业增加值。
口径：数值与单位原样保留，并给出归一化值；未匹配项留空并记录原因。
"""
from __future__ import annotations

import json
import re
import time
import urllib.parse
import urllib.request
from pathlib import Path

import pandas as pd

OUT = Path(r"E:\居民政治诉求分析AGENT\02_ACTIVE\phase72_teacher_multilabel\05_city_profiles")
OUT.mkdir(parents=True, exist_ok=True)
BASE = "https://tjj.shaanxi.gov.cn/tjsj/ndsj/tjgb/gs/"
UA = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64)"}

PATTERNS = {
    # 关键：公报中 GDP 表述不统一（地区生产总值/实现生产总值/全市生产总值），且需避开「占生产总值比重」
    "gdp_yi": [r"(?:地区生产总值|实现生产总值|全市生产总值|全省生产总值)[^0-9]{0,16}?([0-9][0-9,\.]*)\s*亿元"],
    "gdp_per_capita_yuan": [r"人均(?:地区)?生产总值[^0-9]{0,16}?([0-9][0-9,\.]*)\s*元",
                             r"人均GDP[^0-9]{0,16}?([0-9][0-9,\.]*)\s*元"],
    "permanent_pop_wan": [r"年末常住人口[^0-9]{0,16}?([0-9][0-9,\.]*)\s*万人",
                           r"常住人口[^0-9]{0,16}?([0-9][0-9,\.]*)\s*万人"],
    "registered_pop_wan": [r"户籍人口[^0-9]{0,16}?([0-9][0-9,\.]*)\s*万人"],
    "urbanization_rate": [r"常住人口城镇化率[^0-9]{0,16}?([0-9][0-9,\.]*)\s*%"],
    "urban_income_yuan": [r"城镇居民人均可支配收入[^0-9]{0,16}?([0-9][0-9,\.]*)\s*元"],
    "rural_income_yuan": [r"农村居民人均可支配收入[^0-9]{0,16}?([0-9][0-9,\.]*)\s*元"],
    "all_income_yuan": [r"(?:全体)?居民人均可支配收入[^0-9]{0,16}?([0-9][0-9,\.]*)\s*元"],
    "first_industry_yi": [r"第一产业增加值[^0-9]{0,16}?([0-9][0-9,\.]*)\s*亿元"],
    "second_industry_yi": [r"第二产业增加值[^0-9]{0,16}?([0-9][0-9,\.]*)\s*亿元"],
    "third_industry_yi": [r"第三产业增加值[^0-9]{0,16}?([0-9][0-9,\.]*)\s*亿元"],
    "first_share": [r"第一产业增加值(?:占(?:地区)?生产总值)?比重(?:为)?[^0-9]{0,10}?([0-9][0-9,\.]*)\s*%"],
    "second_share": [r"第二产业增加值(?:占(?:地区)?生产总值)?比重(?:为)?[^0-9]{0,10}?([0-9][0-9,\.]*)\s*%"],
    "third_share": [r"第三产业增加值(?:占(?:地区)?生产总值)?比重(?:为)?[^0-9]{0,10}?([0-9][0-9,\.]*)\s*%"],
}


def get(url: str) -> tuple[int, str]:
    try:
        r = urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=30)
        raw = r.read(1_500_000)
        for enc in ("utf-8", "gbk", "gb18030"):
            try:
                return r.status, raw.decode(enc)
            except Exception:
                continue
        return r.status, raw.decode("utf-8", "ignore")
    except Exception as e:
        return getattr(e, "code", -1), ""


def strip_html(h: str) -> str:
    h = re.sub(r"(?is)<(script|style).*?</\1>", " ", h)
    h = re.sub(r"<[^>]+>", " ", h)
    h = h.replace("&nbsp;", " ")
    h = re.sub(r"\[\d+\]", " ", h)   # 去掉脚注标记（含数字会截断数值）
    return re.sub(r"\s+", " ", h)


def main() -> None:
    st, html = get(BASE)
    if st != 200:
        raise SystemExit(f"索引页不可达: {st}")
    links = []
    for m in re.finditer(r'<a[^>]+href="([^"]+)"[^>]*>(.*?)</a>', html, re.S | re.I):
        href = m.group(1)
        text = re.sub(r"<[^>]+>", "", m.group(2)).strip()
        if re.match(r"^\d{4}年.{0,12}市国民经济和社会发展统计公报$", text):
            links.append((text, urllib.parse.urljoin(BASE, href)))
    y2025 = [(t, u) for t, u in links if t.startswith("2025年")]
    print(f"index links={len(links)} 2025年={len(y2025)}")

    rows = []
    for title, url in y2025:
        city = re.match(r"^\d{4}年(.+?)市国民经济", title).group(1) + "市"
        status, page = get(url)
        rec = {"city_name": city, "reference_year": 2025, "source_title": title,
               "source_url": url, "http_status": status,
               "source_organization": "陕西省统计局",
               "extraction_method": "HTML 文本正则匹配 + 单位原样保留"}
        if status != 200 or not page:
            rec["missing_reason"] = f"抓取失败 status={status}"
            rows.append(rec)
            continue
        if url.lower().endswith(".pdf"):
            rec["missing_reason"] = "来源为 PDF，未做文本提取"
            rows.append(rec)
            continue
        text = strip_html(page)
        for k, pats in PATTERNS.items():
            val = None
            for p in pats:
                m = re.search(p, text)
                if m:
                    try:
                        val = float(m.group(1).replace(",", ""))
                    except ValueError:
                        val = None
                    if val is not None:
                        break
            rec[k] = val
        rec["missing_reason"] = None if rec.get("gdp_yi") else "未匹配到地区生产总值"
        rows.append(rec)
        print(f"{city}: GDP={rec.get('gdp_yi')} 人均={rec.get('gdp_per_capita_yuan')} "
              f"常住={rec.get('permanent_pop_wan')} 城镇收入={rec.get('urban_income_yuan')}")
        time.sleep(0.4)

    df = pd.DataFrame(rows)
    df.to_csv(OUT / "SHAANXI_2025_CITY_METRICS.csv", index=False, encoding="utf-8-sig")
    got = int(df["gdp_yi"].notna().sum()) if "gdp_yi" in df else 0
    summary = {
        "province": "陕西", "cities": int(len(df)), "year": 2025,
        "gdp_available": got,
        "urban_income_available": int(df["urban_income_yuan"].notna().sum()) if "urban_income_yuan" in df else 0,
        "rural_income_available": int(df["rural_income_yuan"].notna().sum()) if "rural_income_yuan" in df else 0,
        "permanent_pop_available": int(df["permanent_pop_wan"].notna().sum()) if "permanent_pop_wan" in df else 0,
        "source_index": BASE,
        "retrieved_at": pd.Timestamp.now().isoformat(),
    }
    (OUT / "SHAANXI_2025_EXTRACTION_SUMMARY.json").write_text(
        json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps(summary, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
