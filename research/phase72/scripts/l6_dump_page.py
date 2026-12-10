"""RADS L6 — 抓取指定栏目页并列出其中的公报链接（调试/适配器编写辅助）。"""
from __future__ import annotations

import re
import sys
import time
import urllib.parse

sys.path.insert(0, r"E:\居民政治诉求分析AGENT\02_ACTIVE\phase72_teacher_multilabel\scripts")
import l6_extract_lib as L  # noqa: E402

KW = re.compile(r"公报|统计")


def dump(url: str, filt: str | None = None) -> None:
    st, raw, ct = L.fetch(url)
    print(f"# {url} status={st} bytes={len(raw)} ct={ct}")
    if st != 200 or not raw:
        return
    html = L.decode(raw)
    rx = re.compile(r'<a[^>]+href=["\']([^"\']+)["\'][^>]*>(.*?)</a>', re.S | re.I)
    for m in rx.finditer(html):
        t = re.sub(r"<[^>]+>", "", m.group(2))
        t = re.sub(r"&nbsp;?", " ", t)
        t = re.sub(r"\s+", " ", t).strip()
        if not t:
            continue
        if filt and filt not in t:
            continue
        if KW.search(t):
            print(f"{t[:90]}\t{urllib.parse.urljoin(url, m.group(1))}")


if __name__ == "__main__":
    for u in sys.argv[1:]:
        dump(u)
        time.sleep(0.4)
