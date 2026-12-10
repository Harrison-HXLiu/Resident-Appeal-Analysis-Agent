"""RADS L6 — 在省统计局首页/数据页中查找「各市统计局网站」链接表（只读）。"""
from __future__ import annotations

import re
import sys
import time
import urllib.parse

sys.path.insert(0, r"E:\居民政治诉求分析AGENT\02_ACTIVE\phase72_teacher_multilabel\scripts")
import l6_extract_lib as L  # noqa: E402

PAGES = {
    "河北": ["https://tjj.hebei.gov.cn/", "https://tjj.hebei.gov.cn/hbstjj/sj/tjgb"],
    "内蒙古": ["https://tj.nmg.gov.cn/"],
    "辽宁": ["https://tjj.ln.gov.cn/tjj/tjsj/index.shtml"],
    "黑龙江": ["https://tjj.hlj.gov.cn/"],
    "江苏": ["https://tj.jiangsu.gov.cn/"],
    "浙江": ["https://tjj.zj.gov.cn/"],
    "江西": ["http://tjj.jiangxi.gov.cn/jxstjj/col/col38572/index.html"],
    "广东": ["http://stats.gd.gov.cn/tjsj186/index.html"],
    "广西": ["https://tjj.gxzf.gov.cn/"],
    "海南": ["https://stats.hainan.gov.cn/tjsu/"],
    "四川": ["http://tjj.sc.gov.cn/scstjj/c112126/list.shtml"],
    "贵州": ["http://stjj.guizhou.gov.cn/tjsj/"],
    "云南": ["https://stats.yn.gov.cn/"],
    "西藏": ["https://tjj.xizang.gov.cn/xxgk/tjxx/tjsj/"],
    "新疆": ["https://tjj.xinjiang.gov.cn/tjj/xxfb/"],
    "山东": ["http://www.stats-sd.gov.cn/"],
    "福建": ["https://tjj.fujian.gov.cn/tjgg/sjjs/"],
    "山西": ["https://tjj.shanxi.gov.cn/tjsj/"],
}

CITY_BUREAU = re.compile(r"[\u4e00-\u9fa5]{2,8}(?:市|州|盟|地区)统计局")


def main() -> None:
    for prov, urls in PAGES.items():
        for u in urls:
            st, raw, ct = L.fetch(u, timeout=20)
            if st != 200 or not raw:
                print(f"== {prov} {u} status={st}")
                continue
            h = L.decode(raw)
            hits = []
            for m in re.finditer(r'<a[^>]+href=["\']([^"\']+)["\'][^>]*>(.*?)</a>',
                                 h, re.S | re.I):
                t = re.sub(r"<[^>]+>", "", m.group(2))
                t = re.sub(r"\s+", " ", t).strip()
                if CITY_BUREAU.fullmatch(t) or (CITY_BUREAU.search(t) and len(t) < 14):
                    hits.append((t, urllib.parse.urljoin(u, m.group(1))))
            print(f"== {prov} {u} status=200 hits={len(hits)}")
            for t, link in hits[:25]:
                print(f"   {t}\t{link[:110]}")
            time.sleep(0.4)


if __name__ == "__main__":
    main()
