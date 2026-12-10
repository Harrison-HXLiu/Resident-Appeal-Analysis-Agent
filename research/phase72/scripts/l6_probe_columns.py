"""RADS L6 — 省级统计局站点「统计公报/统计年鉴/分市数据」栏目结构探测（只读、公开页面）。

输出 .tmp/l6/<province>_home_links.txt，供人工/后续适配器判断各省栏目 URL 形态。
不绕过任何访问控制，不并发，单请求间隔 >=0.4s。
"""
from __future__ import annotations

import re
import sys
import time
import urllib.parse
import urllib.request
from pathlib import Path

import pandas as pd

ROOT = Path(r"E:\居民政治诉求分析AGENT\02_ACTIVE\phase72_teacher_multilabel")
OUT = ROOT / "05_city_profiles"
TMP = ROOT / ".tmp" / "l6"
TMP.mkdir(parents=True, exist_ok=True)

UA = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                    "(KHTML, like Gecko) Chrome/120.0 Safari/537.36"}
KW = re.compile(r"公报|年鉴|分市|各市|市州|设区市|地市|数据发布|统计数据|年度数据|月度数据|统计资料")


def get(url: str, timeout: int = 25) -> tuple[int, str]:
    try:
        r = urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=timeout)
        raw = r.read(1_500_000)
    except Exception as e:
        return getattr(e, "code", -1), ""
    for enc in ("utf-8", "gb18030", "gbk"):
        try:
            return 200, raw.decode(enc)
        except Exception:
            continue
    return 200, raw.decode("utf-8", "ignore")


def links(html: str, base: str) -> list[tuple[str, str]]:
    out = []
    for m in re.finditer(r'<a[^>]+href=["\']([^"\'#]+)["\'][^>]*>(.*?)</a>', html, re.S | re.I):
        href = m.group(1).strip()
        if href.startswith(("javascript:", "mailto:")):
            continue
        text = re.sub(r"<[^>]+>", "", m.group(2))
        text = re.sub(r"&nbsp;?", " ", text)
        text = re.sub(r"\s+", " ", text).strip()
        out.append((urllib.parse.urljoin(base, href), text))
    return out


def main() -> None:
    probe = pd.read_csv(OUT / "PROVINCIAL_STATS_SITE_PROBE.csv")
    only = sys.argv[1:] if len(sys.argv) > 1 else None
    for _, r in probe.iterrows():
        prov, host = r["province"], r["host"]
        if only and prov not in only:
            continue
        base = f"https://{host}/"
        st, html = get(base)
        lines = [f"# {prov} {base} status={st}"]
        if st == 200 and html:
            seen = set()
            for u, t in links(html, base):
                if not KW.search(t):
                    continue
                if (u, t) in seen:
                    continue
                seen.add((u, t))
                lines.append(f"{t}\t{u}")
        (TMP / f"{prov}_home_links.txt").write_text("\n".join(lines), encoding="utf-8")
        print(f"{prov}: status={st} links={len(lines)-1}")
        time.sleep(0.5)


if __name__ == "__main__":
    main()
