"""RADS Phase 7.2 / Gate L6 — 省级统计年鉴/公报分市表自动发现。

对可访问的省统计局站点：
  1) 抓首页，找含「统计年鉴 / 统计公报 / 年鉴 / 公报」的栏目链接
  2) 进入栏目页，找标题含「市 / 分市 / 各市」且指向 xls/xlsx/html 的链接
  3) 记录全部发现 URL（不下载大文件），并对命中的表格页做一次抓取尝试
严格遵守：只访问公开页面、不绕过任何访问控制、不并发过载、失败如实记录。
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
PROBE = OUT / "PROVINCIAL_STATS_SITE_PROBE.csv"

UA = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64)"}
COL_KW = re.compile(r"统计年鉴|统计公报|年鉴|公报|统计数据")
TABLE_KW = re.compile(r"分市|各市|地市|市（|设区市|市区|分地区")
FILE_RE = re.compile(r"\.(xls|xlsx|csv)$", re.I)
MAX_PAGES = 25


def get(url: str, timeout: int = 20) -> tuple[int, str]:
    try:
        r = urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=timeout)
        raw = r.read(600_000)
        for enc in ("utf-8", "gbk", "gb18030"):
            try:
                return r.status, raw.decode(enc)
            except Exception:
                continue
        return r.status, raw.decode("utf-8", "ignore")
    except Exception as e:
        return getattr(e, "code", -1), ""


def links(html: str, base: str) -> list[tuple[str, str]]:
    out = []
    for m in re.finditer(r'<a[^>]+href="([^"#]+)"[^>]*>(.*?)</a>', html, re.S | re.I):
        href, text = m.group(1), re.sub(r"<[^>]+>", "", m.group(2))
        text = re.sub(r"\s+", " ", text).strip()
        if not text:
            continue
        out.append((urllib.parse.urljoin(base, href), text))
    return out


def main() -> None:
    probe = pd.read_csv(PROBE)
    probe["status_str"] = probe["status"].astype(str)
    hosts = probe[probe["status_str"] == "200"][["province", "host"]].values.tolist()
    rows, tables = [], []
    for prov, host in hosts:
        base = f"https://{host}/"
        st, html = get(base)
        rows.append({"province": prov, "stage": "home", "url": base, "status": st})
        if st != 200 or not html:
            continue
        cols = [(u, t) for u, t in links(html, base) if COL_KW.search(t)]
        cols = cols[:6]
        pages = 0
        for u, t in cols:
            if pages >= MAX_PAGES:
                break
            st2, h2 = get(u)
            pages += 1
            rows.append({"province": prov, "stage": "column", "url": u, "status": st2,
                         "title": t})
            if st2 != 200 or not h2:
                continue
            for u2, t2 in links(h2, u):
                if FILE_RE.search(u2) or TABLE_KW.search(t2):
                    tables.append({"province": prov, "page_title": t2, "url": u2,
                                   "is_file": bool(FILE_RE.search(u2))})
            time.sleep(0.3)
        time.sleep(0.5)

    pd.DataFrame(rows).to_csv(OUT / "PROVINCIAL_CRAWL_LOG.csv", index=False,
                              encoding="utf-8-sig")
    td = pd.DataFrame(tables)
    if len(td):
        td = td.drop_duplicates(subset=["url"])
    td.to_csv(OUT / "PROVINCIAL_TABLE_CANDIDATES.csv", index=False, encoding="utf-8-sig")
    print("provinces probed:", len(hosts), "| log rows:", len(rows),
          "| table candidates:", len(td))
    if len(td):
        print(td.groupby("province").size().to_string())


if __name__ == "__main__":
    main()
