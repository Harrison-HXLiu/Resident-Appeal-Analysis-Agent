"""RADS L6 — 探测候选市统计局站点是否可达（只读、公开页面、不绕过任何访问控制）。

用于补齐省局链接表里缺的城市；只记录「确实返回 200 且页面自称统计局」的站点。
"""
from __future__ import annotations

import re
import sys
import time

sys.path.insert(0, r"E:\居民政治诉求分析AGENT\02_ACTIVE\phase72_teacher_multilabel\scripts")
import l6_extract_lib as L  # noqa: E402

CANDIDATES = [
    ("河北省", "秦皇岛市", ["http://tjj.qhd.gov.cn/", "https://tjj.qhd.gov.cn/"]),
    ("河北省", "唐山市", ["http://tjj.tangshan.gov.cn/", "https://tjj.tangshan.gov.cn/"]),
    ("河北省", "保定市", ["http://tjj.baoding.gov.cn/", "https://tjj.baoding.gov.cn/"]),
    ("河北省", "邯郸市", ["http://tjj.hd.gov.cn/", "https://tjj.hd.gov.cn/"]),
    ("河北省", "邢台市", ["http://tjj.xingtai.gov.cn/", "https://tjj.xingtai.gov.cn/"]),
    ("河北省", "廊坊市", ["http://tjj.lf.gov.cn/", "https://tjj.lf.gov.cn/"]),
    ("河北省", "衡水市", ["http://tjj.hengshui.gov.cn/", "https://tjj.hengshui.gov.cn/"]),
    ("福建省", "莆田市", ["http://tjj.putian.gov.cn/", "https://tjj.putian.gov.cn/"]),
    ("山西省", "吕梁市", ["http://tjj.lvliang.gov.cn/", "https://tjj.lvliang.gov.cn/"]),
    ("山西省", "运城市", ["http://tjj.yuncheng.gov.cn/", "https://tjj.yuncheng.gov.cn/"]),
    ("四川省", "德阳市", ["http://tjj.deyang.gov.cn/", "https://tjj.deyang.gov.cn/"]),
    ("四川省", "内江市", ["http://tjj.neijiang.gov.cn/", "https://tjj.neijiang.gov.cn/"]),
    ("四川省", "达州市", ["http://tjj.dazhou.gov.cn/", "https://tjj.dazhou.gov.cn/"]),
]


def main() -> None:
    for prov, city, urls in CANDIDATES:
        for u in urls:
            st, raw, ct = L.fetch(u, timeout=15)
            ok = False
            title = ""
            if st == 200 and raw:
                h = L.decode(raw)
                m = re.search(r"<title[^>]*>(.*?)</title>", h, re.S | re.I)
                title = re.sub(r"\s+", " ", m.group(1)).strip() if m else ""
                ok = ("统计" in title) or ("统计" in h[:5000])
            print(f"{prov}\t{city}\t{u}\t{st}\t{ok}\t{title[:60]}")
            if ok:
                break
            time.sleep(0.3)
        time.sleep(0.3)


if __name__ == "__main__":
    main()
