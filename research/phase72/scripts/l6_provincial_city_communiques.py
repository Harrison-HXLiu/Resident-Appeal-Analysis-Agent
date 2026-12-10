"""RADS Phase 7.2 / Gate L6 — 通用省级分市统计公报发现与提取。

不假设陕西模板适用于所有省份：逐省探测首页 → 定位「统计公报/统计年鉴」栏目 →
在栏目内匹配「{年份}年{市}市国民经济和社会发展统计公报」形态的链接 →
分别按 HTML / PDF / Excel 适配器提取。

同时补提陕西商洛（PDF）。
"""
from __future__ import annotations

import io
import json
import re
import time
import urllib.parse
import urllib.request
from pathlib import Path

import pandas as pd

OUT = Path(r"E:\居民政治诉求分析AGENT\02_ACTIVE\phase72_teacher_multilabel\05_city_profiles")
OUT.mkdir(parents=True, exist_ok=True)
UA = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64)"}

CITY_RE = re.compile(r"(\d{4})年\s*(.{1,12}?市)\s*国民经济和社会发展统计公报")
COL_RE = re.compile(r"统计公报|统计年鉴|统计数据|年度数据")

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


def get(url: str, timeout: int = 25) -> tuple[int, bytes]:
    try:
        r = urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=timeout)
        return r.status, r.read(2_000_000)
    except Exception as e:
        return getattr(e, "code", -1), b""


def decode(raw: bytes) -> str:
    for enc in ("utf-8", "gbk", "gb18030"):
        try:
            return raw.decode(enc)
        except Exception:
            continue
    return raw.decode("utf-8", "ignore")


def to_text(html: str) -> str:
    h = re.sub(r"(?is)<(script|style).*?</\1>", " ", html)
    h = re.sub(r"<[^>]+>", " ", h).replace("&nbsp;", " ")
    h = re.sub(r"\[\d+\]", " ", h)
    return re.sub(r"\s+", " ", h)


def links(html: str, base: str):
    out = []
    for m in re.finditer(r'<a[^>]+href="([^"#]+)"[^>]*>(.*?)</a>', html, re.S | re.I):
        href = m.group(1)
        text = re.sub(r"<[^>]+>", "", m.group(2))
        text = re.sub(r"\s+", " ", text).strip()
        if text:
            out.append((urllib.parse.urljoin(base, href), text))
    return out


def extract(text: str) -> dict:
    rec = {}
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
    return rec


def main() -> None:
    probe = pd.read_csv(OUT / "PROVINCIAL_STATS_SITE_PROBE.csv")
    probe["status_str"] = probe["status"].astype(str)
    hosts = probe[probe["status_str"] == "200"][["province", "host"]].values.tolist()

    log, found, results = [], [], []
    for prov, host in hosts:
        base = f"https://{host}/"
        st, raw = get(base)
        log.append({"province": prov, "stage": "home", "url": base, "status": st})
        if st != 200 or not raw:
            continue
        html = decode(raw)
        cols = [(u, t) for u, t in links(html, base) if COL_RE.search(t)][:8]
        for cu, ct in cols:
            st2, raw2 = get(cu)
            log.append({"province": prov, "stage": "column", "url": cu,
                        "status": st2, "title": ct})
            if st2 != 200 or not raw2:
                continue
            h2 = decode(raw2)
            for u, t in links(h2, cu):
                m = CITY_RE.search(t)
                if m:
                    found.append({"province": prov, "year": int(m.group(1)),
                                  "city": m.group(2), "title": t, "url": u})
            # 再进一层（很多栏目是分页/子栏目）
            for u2, t2 in links(h2, cu)[:6]:
                if COL_RE.search(t2) and u2 != cu:
                    st3, raw3 = get(u2)
                    log.append({"province": prov, "stage": "subcolumn", "url": u2,
                                "status": st3, "title": t2})
                    if st3 == 200 and raw3:
                        for u, t in links(decode(raw3), u2):
                            m = CITY_RE.search(t)
                            if m:
                                found.append({"province": prov, "year": int(m.group(1)),
                                              "city": m.group(2), "title": t, "url": u})
            time.sleep(0.3)
        time.sleep(0.5)

    fd = pd.DataFrame(found).drop_duplicates(subset=["url"]) if found else pd.DataFrame()
    if len(fd):
        fd = fd.sort_values(["province", "year"], ascending=[True, False])
    fd.to_csv(OUT / "PROVINCIAL_CITY_COMMUNIQUE_INDEX.csv", index=False, encoding="utf-8-sig")
    pd.DataFrame(log).to_csv(OUT / "PROVINCIAL_CRAWL_LOG_V2.csv", index=False,
                             encoding="utf-8-sig")
    print("provinces probed:", len(hosts), "| log:", len(log),
          "| city communiqués found:", len(fd))
    if len(fd):
        print(fd.groupby("province").size().to_string())

    # 取最新年份逐条提取
    if len(fd):
        latest = fd.groupby("province")["year"].max().rename("latest").reset_index()
        tgt = fd.merge(latest, on="province")
        tgt = tgt[tgt["year"] == tgt["latest"]]
        for _, r in tgt.iterrows():
            st, raw = get(r["url"])
            rec = {"province": r["province"], "city_name": r["city"],
                   "reference_year": int(r["year"]), "source_title": r["title"],
                   "source_url": r["url"], "http_status": st,
                   "source_organization": f"{r['province']}统计局",
                   "extraction_method": None}
            if st != 200 or not raw:
                rec["missing_reason"] = f"抓取失败 status={st}"
                results.append(rec)
                continue
            if r["url"].lower().endswith(".pdf"):
                try:
                    from pypdf import PdfReader
                    txt = " ".join((p.extract_text() or "") for p in
                                   PdfReader(io.BytesIO(raw)).pages)
                    rec["extraction_method"] = "PDF 文本层提取 + 正则"
                except Exception as e:
                    rec["missing_reason"] = f"PDF 解析失败 {type(e).__name__}"
                    results.append(rec)
                    continue
            else:
                txt = to_text(decode(raw))
                rec["extraction_method"] = "HTML 文本 + 正则"
            rec.update(extract(txt))
            rec["missing_reason"] = None if rec.get("gdp_yi") else "未匹配到地区生产总值"
            results.append(rec)
            time.sleep(0.3)

    res = pd.DataFrame(results)
    res.to_csv(OUT / "PROVINCIAL_CITY_METRICS.csv", index=False, encoding="utf-8-sig")
    if len(res):
        print("extracted rows:", len(res),
              "| gdp:", int(res["gdp_yi"].notna().sum()),
              "| urban income:", int(res["urban_income_yuan"].notna().sum()),
              "| pop:", int(res["permanent_pop_wan"].notna().sum()))


if __name__ == "__main__":
    main()
