"""RADS L6 v3 — 链接发现辅助工具（只读公开页面）。

用法：
    python l6_v3_discover.py <url> [kw1,kw2,...] [--depth N]

打印该页面上文本或 href 中命中关键词的链接（用于定位「分市统计公报」栏目）。
不做任何写操作，不绕过访问控制；请求间隔 >=0.4s。
"""
from __future__ import annotations

import re
import sys
import time
import urllib.parse
from pathlib import Path

ROOT = Path(r"E:\居民政治诉求分析AGENT\02_ACTIVE\phase72_teacher_multilabel")
sys.path.insert(0, str(ROOT / "scripts"))
import l6_extract_lib as L  # noqa: E402


def links(url: str):
    st, raw, ct = L.fetch(url, timeout=25)
    if st != 200 or not raw:
        print(f"  !! {url} status={st} bytes={len(raw)}")
        return st, []
    html = L.decode(raw)
    out = []
    for m in re.finditer(r'<a[^>]+href=["\']([^"\']+)["\'][^>]*>(.*?)</a>', html, re.S | re.I):
        href = m.group(1).strip()
        if href.lower().startswith(("javascript:", "mailto:", "tel:", "#")):
            continue
        t = re.sub(r"<[^>]+>", "", m.group(2))
        t = re.sub(r"&nbsp;?", " ", t)
        t = re.sub(r"[\u200b\u200c\u200d\ufeff\xa0]+", "", t)
        t = re.sub(r"\s+", " ", t).strip()
        out.append((urllib.parse.urljoin(url, href), t))
    return st, out


def main():
    url = sys.argv[1]
    kws = sys.argv[2].split(",") if len(sys.argv) > 2 and not sys.argv[2].startswith("--") else ["统计公报"]
    depth = 0
    if "--depth" in sys.argv:
        depth = int(sys.argv[sys.argv.index("--depth") + 1])
    st, ls = links(url)
    print(f"[{st}] {url}  total_links={len(ls)}")
    seen = set()
    frontier = []
    for u, t in ls:
        key = (u, t)
        if key in seen:
            continue
        seen.add(key)
        blob = t + " " + u
        if any(k in blob for k in kws):
            print(f"  * {t[:60]!r} -> {u}")
            frontier.append((u, t))
    if depth:
        for u, t in frontier[:12]:
            time.sleep(0.4)
            print(f"--- sub {t[:40]!r} {u}")
            st2, ls2 = links(u)
            for u2, t2 in ls2:
                blob = t2 + " " + u2
                if any(k in blob for k in kws):
                    print(f"    - {t2[:70]!r} -> {u2}")


if __name__ == "__main__":
    main()
