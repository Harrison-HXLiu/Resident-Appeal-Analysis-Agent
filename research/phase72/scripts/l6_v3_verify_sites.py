"""RADS L6 v3 — 校验 CITY_BUREAU_SITES_V3.csv 中的 home_url 确实属于该城市统计局。

探测阶段用两字母缩写猜主机名，可能与外省/省级站点撞名（例如 tjj.zj.gov.cn 实为浙江省统计局）。
本脚本抓取首页，检查页面标题与正文前段是否出现该城市名（前两字），不匹配则标记为不可用。
输出 05_city_profiles/CITY_BUREAU_SITES_V3_VERIFIED.csv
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

OUT = ROOT / "05_city_profiles"


def main() -> None:
    df = pd.read_csv(OUT / "CITY_BUREAU_SITES_V3.csv")
    if len(sys.argv) > 1 and sys.argv[1] == "--probe-only":
        df = df[df["note"].fillna("").str.contains("探测")]
    rows = []
    for r in df.itertuples():
        city, url = r.city_name, r.home_url
        import concurrent.futures as cf
        with cf.ThreadPoolExecutor(1) as ex:
            fut = ex.submit(L.fetch, url, 10)
            try:
                st, raw, ct = fut.result(timeout=25)
            except Exception:
                st, raw, ct = -1, b"", ""
                print(f"  !! {url} 硬超时 25s", flush=True)
        time.sleep(0.2)
        if st != 200 or not raw:
            rows.append({**r._asdict(), "status": st, "ok": False,
                         "evidence": "首页不可达"})
            print(f"{r.province}/{city} {url} status={st} -> UNREACHABLE", flush=True)
            continue
        html = L.decode(raw)
        title = ""
        m = re.search(r"(?is)<title[^>]*>(.*?)</title>", html)
        if m:
            title = re.sub(r"\s+", " ", re.sub(r"<[^>]+>", "", m.group(1))).strip()
        body = L.strip_html(html)[:3000]
        blob = title + " " + body
        # 城市名两字前缀（去掉「市/州/盟/地区」后缀）
        core = re.sub(r"(市|州|盟|地区|自治州|自治县)$", "", city)
        core = core[:2] if len(core) >= 2 else core
        ok = core in blob
        # 明显撞名：页面自称是别的省/市统计局
        other = re.findall(r"([一-龥]{2,10}?(?:省|市|州|盟)统计局)", blob)
        other = [o for o in other if core not in o]
        rows.append({**r._asdict(), "status": st, "ok": ok,
                     "page_title": title[:80], "other_bureau": ";".join(sorted(set(other))[:3])})
        print(f"{r.province}/{city} {url} ok={ok} title={title[:40]!r} other={other[:2]}",
              flush=True)
    res = pd.DataFrame(rows)
    res.to_csv(OUT / "CITY_BUREAU_SITES_V3_VERIFIED.csv", index=False, encoding="utf-8-sig")
    bad = res[~res["ok"]]
    print(f"\nverified={len(res)} suspicious={len(bad)}")
    if len(bad):
        print(bad[["province", "city_name", "home_url", "page_title", "other_bureau"]]
              .to_string(index=False))


if __name__ == "__main__":
    main()
