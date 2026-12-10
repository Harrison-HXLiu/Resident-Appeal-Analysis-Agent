"""RADS L6 — 市统计局站点 → 该市统计公报文章 URL 自动发现（只读公开页面）。

用于「省统计局未开设分市公报汇总栏目」的省份：
  省局站点给出「设区市统计局」链接表 → 逐个市局站点限深 BFS →
  定位「统计公报」栏目 → 匹配「{年份}年{市}国民经济和社会发展统计公报」。

失败一律如实记录，不绕过任何访问控制；同主机、顺序请求、间隔 >=0.4s。
输出 05_city_profiles/CITY_BUREAU_COMMUNIQUE_INDEX.csv
"""
from __future__ import annotations

import re
import sys
import time
import urllib.parse
from collections import deque
from pathlib import Path

import pandas as pd

ROOT = Path(r"E:\居民政治诉求分析AGENT\02_ACTIVE\phase72_teacher_multilabel")
sys.path.insert(0, str(ROOT / "scripts"))
import l6_extract_lib as L  # noqa: E402

OUT = ROOT / "05_city_profiles"

COL_KW = re.compile(r"统计公报|年度公报|国民经济和社会发展统计公报")
TITLE_YEAR_FIRST = re.compile(
    r"^\s*(\d{4})\s*年\s*(.{1,16}?(?:市|州|盟|地区))\s*(?:国民经济|经济和社会)")
TITLE_CITY_FIRST = re.compile(
    r"^\s*(.{1,16}?(?:市|州|盟|地区))\s*(\d{4})\s*年\s*(?:国民经济|经济和社会)")
CLEAN = re.compile(r"[\u200b\u200c\u200d\ufeff\xa0\t]+")
SKIP_RE = re.compile(r"\.(pdf|doc|docx|xls|xlsx|zip|rar|jpg|png|gif|mp4|wmv|css|js)$", re.I)
MAX_PAGES = 45
MAX_DEPTH = 3


def clean(s: str) -> str:
    return CLEAN.sub("", s).strip()


def page_links(url: str):
    st, raw, ct = L.fetch(url, timeout=20)
    if st != 200 or not raw:
        return st, []
    html = L.decode(raw)
    out = []
    for m in re.finditer(r'<a[^>]+href=["\']([^"\']+)["\'][^>]*>(.*?)</a>', html, re.S | re.I):
        href = m.group(1).strip()
        if href.lower().startswith(("javascript:", "mailto:", "tel:", "#")):
            continue
        t = clean(re.sub(r"<[^>]+>", "", m.group(2)).replace("&nbsp;", " "))
        t = re.sub(r"\s+", " ", t)
        out.append((urllib.parse.urljoin(url, href), t))
    return 200, out


def discover(province: str, city: str, home: str) -> dict:
    host = urllib.parse.urlparse(home).netloc
    q = deque([(home, "", 0)])
    seen, cols, arts = set(), [], []
    while q and len(seen) < MAX_PAGES:
        url, _, depth = q.popleft()
        if url in seen or depth > MAX_DEPTH or SKIP_RE.search(url):
            continue
        if urllib.parse.urlparse(url).netloc != host:
            continue
        seen.add(url)
        st, links = page_links(url)
        time.sleep(0.4)
        if st != 200:
            continue
        for u, t in links:
            if not t:
                continue
            yr, ctok = None, None
            m = TITLE_YEAR_FIRST.match(t)
            if m:
                yr, ctok = int(m.group(1)), m.group(2)
            else:
                m = TITLE_CITY_FIRST.match(t)
                if m:
                    ctok, yr = m.group(1), int(m.group(2))
            if yr and ctok and "统计公报" in t and ctok[:2] == city[:2]:
                arts.append({"province": province, "city_token": ctok, "year": yr,
                             "title": t, "url": u, "source_organization": f"{city}统计局",
                             "index_url": url, "home": home})
            if depth < MAX_DEPTH and COL_KW.search(t) and len(t) < 30:
                cols.append(u)
                if u not in seen:
                    q.append((u, t, depth + 1))
        # 栏目页再多翻一层
        for u in cols[-4:]:
            if u not in seen:
                q.append((u, "", depth + 1))
    return {"province": province, "city": city, "home": home,
            "pages_crawled": len(seen), "articles": arts}


def main() -> None:
    sites = pd.read_csv(OUT / "CITY_BUREAU_SITES.csv")
    all_rows, summary = [], []
    for r in sites.itertuples():
        try:
            res = discover(r.province, r.city_name, r.home_url)
        except Exception as e:
            summary.append({"province": r.province, "city": r.city_name,
                            "home_url": r.home_url, "pages_crawled": 0,
                            "articles": 0, "error": f"{type(e).__name__}: {e}"})
            print(f"{r.province}/{r.city_name}: ERROR {type(e).__name__}")
            continue
        all_rows += res["articles"]
        summary.append({"province": r.province, "city": r.city_name,
                        "home_url": r.home_url, "pages_crawled": res["pages_crawled"],
                        "articles": len(res["articles"]), "error": ""})
        print(f"{r.province}/{r.city_name}: pages={res['pages_crawled']} "
              f"articles={len(res['articles'])}")
        time.sleep(0.5)

    df = pd.DataFrame(all_rows)
    if len(df):
        df = df.drop_duplicates(subset=["url"])
    df.to_csv(OUT / "CITY_BUREAU_COMMUNIQUE_INDEX.csv", index=False, encoding="utf-8-sig")
    pd.DataFrame(summary).to_csv(OUT / "CITY_BUREAU_DISCOVERY_LOG.csv", index=False,
                                 encoding="utf-8-sig")
    print("total article links:", len(df))


if __name__ == "__main__":
    main()
