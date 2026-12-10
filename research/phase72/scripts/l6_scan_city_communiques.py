"""RADS L6 — 在已知「统计公报」栏目页中筛查「市/州级统计公报」链接。

只读公开页面；用于判定哪些省统计局站点汇总了分市公报。
"""
from __future__ import annotations

import re
import sys
import time
import urllib.parse

sys.path.insert(0, r"E:\居民政治诉求分析AGENT\02_ACTIVE\phase72_teacher_multilabel\scripts")
import l6_extract_lib as L  # noqa: E402

CITY_GB = re.compile(r"(19|20)\d{2}\s*年.{0,14}?(市|州|盟|地区).{0,6}?(国民经济|经济和社会).{0,10}?统计公报")

COLUMNS = {
    "北京": "https://tjj.beijing.gov.cn/tjsj_31433/tjgb_31445/ndgb_31446/",
    "天津": "https://stats.tj.gov.cn/tjsj_52032/tjgb/",
    "河北": "https://tjj.hebei.gov.cn/hbstjj/sj/tjgb",
    "山西": "https://tjj.shanxi.gov.cn/tjsj/tjgb/",
    "内蒙古": "https://tj.nmg.gov.cn/tjyw/tjgb/",
    "辽宁": "https://tjj.ln.gov.cn/tjj/tjsj/tjgb/ndtjgb/",
    "黑龙江": "https://tjj.hlj.gov.cn/tjj/c106778/common_zfxxgk.shtml",
    "江苏": "https://tj.jiangsu.gov.cn/col/col87586/index.html",
    "浙江": "https://tjj.zj.gov.cn/col/col1229129205/index.html",
    "福建": "https://tjj.fujian.gov.cn/xxgk/tjgb/",
    "江西": "http://tjj.jiangxi.gov.cn/jxstjj/col/col38773/index.html",
    "河南": "https://tjj.henan.gov.cn/tjfw/tjgb/",
    "广东": "http://stats.gd.gov.cn/tjgb/index.html",
    "海南": "https://stats.hainan.gov.cn/tjgb/",
    "四川": "http://tjj.sc.gov.cn/scstjj/c112126/list.shtml",
    "贵州": "https://hgk.guizhou.gov.cn/publish/channels/c7/c7_1.html",
    "云南": "https://stats.yn.gov.cn/List21.aspx",
    "西藏": "https://tjj.xizang.gov.cn/xxgk/tjxx/tjgb/",
    "新疆": "https://tjj.xinjiang.gov.cn/tjj/xxfb/",
}


def scan(prov: str, url: str) -> None:
    st, raw, ct = L.fetch(url)
    print(f"===== {prov} {url} status={st} bytes={len(raw)}")
    if st != 200 or not raw:
        return
    html = L.decode(raw)
    hits = 0
    for m in re.finditer(r'<a[^>]+href=["\']([^"\']+)["\'][^>]*>(.*?)</a>', html, re.S | re.I):
        t = re.sub(r"<[^>]+>", "", m.group(2))
        t = re.sub(r"&nbsp;?", " ", t)
        t = re.sub(r"\s+", " ", t).strip()
        if CITY_GB.search(t):
            hits += 1
            print(f"  HIT {t[:80]}\t{urllib.parse.urljoin(url, m.group(1))}")
    if not hits:
        print("  (no city-level communique links)")


if __name__ == "__main__":
    only = sys.argv[1:]
    for p, u in COLUMNS.items():
        if only and p not in only:
            continue
        try:
            scan(p, u)
        except Exception as e:
            print(f"===== {p} ERROR {type(e).__name__} {e}")
        time.sleep(0.5)
