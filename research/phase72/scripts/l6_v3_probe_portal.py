"""RADS L6 v3 — 第二轮站点探测：市政府门户下的 /tjj/ 路径（只读、顺序、带间隔）。

第一轮用「tjj.<拼音>.gov.cn」子域模式，很多市统计局其实挂在市政府门户路径下
（例如 https://www.shantou.gov.cn/tjj/ ）。本脚本对尚未确定站点的城市尝试
  http(s)://www.<p>.gov.cn/tjj/ 、 http(s)://<p>.gov.cn/tjj/
输出 05_city_profiles/CITY_BUREAU_SITES_PROBE3_V3.csv
"""
from __future__ import annotations

import re
import sys
import time
from pathlib import Path

import pandas as pd

ROOT = Path(r"E:\居民政治诉求分析AGENT\02_ACTIVE\phase72_teacher_multilabel")
sys.path.insert(0, str(ROOT / "scripts"))
import l6_extract_lib as L  # noqa: E402
from l6_v3_probe_bureau_hosts import CANDS  # noqa: E402

OUT = ROOT / "05_city_profiles"


def main() -> None:
    provs = sys.argv[1].split(",") if len(sys.argv) > 1 and sys.argv[1] else list(CANDS)
    have = set()
    p = OUT / "CITY_BUREAU_SITES_V3.csv"
    if p.exists():
        have = set(pd.read_csv(p)["city_name"])
    rows = []
    for prov in provs:
        for city, prefixes in CANDS.get(prov, []):
            if city in have:
                continue
            hit = None
            for pre in prefixes:
                for host in (f"www.{pre}.gov.cn", f"{pre}.gov.cn"):
                    for scheme in ("https", "http"):
                        url = f"{scheme}://{host}/tjj/"
                        st, raw, ct = L.fetch(url, timeout=7)
                        time.sleep(0.15)
                        if st == 200 and raw and len(raw) > 2000:
                            txt = L.decode(raw)
                            m = re.search(r"(?is)<title[^>]*>(.*?)</title>", txt)
                            title = re.sub(r"\s+", " ", re.sub(r"<[^>]+>", "", m.group(1))).strip() if m else ""
                            core = re.sub(r"(市|州|盟|地区|自治州)$", "", city)[:2]
                            if core in title or core in txt[:4000]:
                                hit = url
                                break
                    if hit:
                        break
                if hit:
                    break
            print(f"{prov}/{city}: {hit or 'NOT FOUND'}", flush=True)
            rows.append({"province": prov, "city_name": city, "home_url": hit or "",
                         "note": "门户 /tjj/ 路径探测"})
    f = OUT / "CITY_BUREAU_SITES_PROBE3_V3.csv"
    pd.DataFrame(rows).to_csv(f, mode="a", header=not f.exists(), index=False,
                              encoding="utf-8-sig")
    print("written", f)


if __name__ == "__main__":
    main()
