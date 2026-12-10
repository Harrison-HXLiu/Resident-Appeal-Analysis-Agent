"""RADS L6 — 省级统计局「统计公报/统计年鉴/数据」栏目深度发现（只读公开页面）。

从各省首页的栏目入口出发，做限深 BFS（默认 3 层、每省上限 60 页），
把所有链接落盘到 .tmp/l6/<province>_links.tsv，供后续按省写适配器。
严格：同主机限制、顺序请求、间隔 >=0.4s、失败如实记录、不绕过任何访问控制。
"""
from __future__ import annotations

import re
import sys
import time
import urllib.parse
import urllib.request
from collections import deque
from pathlib import Path

import pandas as pd

ROOT = Path(r"E:\居民政治诉求分析AGENT\02_ACTIVE\phase72_teacher_multilabel")
OUT = ROOT / "05_city_profiles"
TMP = ROOT / ".tmp" / "l6"
TMP.mkdir(parents=True, exist_ok=True)

UA = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                    "(KHTML, like Gecko) Chrome/120.0 Safari/537.36"}
SEED_KW = re.compile(r"公报|年鉴|数据|统计资料|市州|分市|各市|设区市|地市")
FOLLOW_KW = re.compile(r"公报|年鉴|市|州|数据|更多|下一页|下页|next|list|index")
SKIP_RE = re.compile(r"\.(pdf|doc|docx|xls|xlsx|zip|rar|jpg|png|gif|mp4|wmv)$", re.I)
MAX_PAGES = 60
MAX_DEPTH = 3


def get(url: str, timeout: int = 20) -> tuple[int, str]:
    try:
        r = urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=timeout)
        raw = r.read(1_200_000)
    except Exception as e:
        return getattr(e, "code", -1), ""
    ctype = r.headers.get("Content-Type", "")
    if "html" not in ctype.lower() and "text" not in ctype.lower():
        return 200, ""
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
        if href.lower().startswith(("javascript:", "mailto:", "tel:")):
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
        if st != 200 or not html:
            print(f"{prov}: home status={st} -> skip")
            continue
        seeds = [(u, t) for u, t in links(html, base) if SEED_KW.search(t)]
        q = deque((u, t, 1) for u, t in seeds[:30])
        seen_pages, rows, page_log = set(), [], []
        while q and len(seen_pages) < MAX_PAGES:
            url, title, depth = q.popleft()
            if url in seen_pages or depth > MAX_DEPTH:
                continue
            host_ok = urllib.parse.urlparse(url).netloc.endswith(host.split(".")[-2] + "." +
                                                              host.split(".")[-1])
            if not host_ok or SKIP_RE.search(url):
                continue
            seen_pages.add(url)
            st2, h2 = get(url)
            page_log.append({"province": prov, "url": url, "title": title,
                             "depth": depth, "status": st2})
            time.sleep(0.4)
            if st2 != 200 or not h2:
                continue
            for u2, t2 in links(h2, url):
                rows.append({"province": prov, "from_page": url, "text": t2, "url": u2})
                if depth < MAX_DEPTH and FOLLOW_KW.search(t2 or "") and len(t2) < 40:
                    if not SKIP_RE.search(u2) and u2 not in seen_pages:
                        q.append((u2, t2, depth + 1))
        pd.DataFrame(rows).drop_duplicates(subset=["url"]).to_csv(
            TMP / f"{prov}_links.tsv", sep="\t", index=False, encoding="utf-8-sig")
        pd.DataFrame(page_log).to_csv(TMP / f"{prov}_pages.tsv", sep="\t", index=False,
                                      encoding="utf-8-sig")
        print(f"{prov}: pages={len(seen_pages)} links={len(rows)}")
        time.sleep(0.5)


if __name__ == "__main__":
    main()
