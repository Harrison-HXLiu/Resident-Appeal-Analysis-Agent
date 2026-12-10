"""RADS L6 v3 — 探测候选市统计局主机名（只读、顺序、带间隔、不绕过任何访问控制）。

对每个城市尝试若干常见子域模式，命中即记录 home_url，供 l6_v3_pipeline.py 使用。
输出 05_city_profiles/CITY_BUREAU_SITES_PROBE_V3.csv
"""
from __future__ import annotations

import sys
import time
from pathlib import Path

import pandas as pd

ROOT = Path(r"E:\居民政治诉求分析AGENT\02_ACTIVE\phase72_teacher_multilabel")
sys.path.insert(0, str(ROOT / "scripts"))
import l6_extract_lib as L  # noqa: E402

OUT = ROOT / "05_city_profiles"

# 省 -> [(主表城市名, [候选主机前缀...])]
CANDS = {
    "广东省": [("广州市", ["gz", "guangzhou"]), ("深圳市", ["sz", "shenzhen"]),
             ("珠海市", ["zhuhai", "zh"]), ("汕头市", ["shantou", "st"]),
             ("佛山市", ["fs", "foshan"]), ("韶关市", ["sg", "shaoguan"]),
             ("湛江市", ["zhanjiang", "zj"]), ("肇庆市", ["zhaoqing", "zq"]),
             ("江门市", ["jiangmen", "jm"]), ("茂名市", ["maoming", "mm"]),
             ("惠州市", ["huizhou", "hz"]), ("梅州市", ["meizhou", "mz"]),
             ("汕尾市", ["shanwei", "sw"]), ("河源市", ["heyuan", "hy"]),
             ("阳江市", ["yangjiang", "yj"]), ("清远市", ["qingyuan", "qy"]),
             ("东莞市", ["dg", "dongguan"]), ("潮州市", ["chaozhou", "cz"]),
             ("揭阳市", ["jieyang", "jy"]), ("云浮市", ["yunfu", "yf"])],
    "河南省": [("郑州市", ["zz", "zhengzhou"]), ("开封市", ["kf", "kaifeng"]),
             ("洛阳市", ["ly", "luoyang"]), ("平顶山市", ["pds", "pingdingshan"]),
             ("鹤壁市", ["hb", "hebi"]), ("焦作市", ["jz", "jiaozuo"]),
             ("许昌市", ["xc", "xuchang"]), ("漯河市", ["lh", "luohe"]),
             ("三门峡市", ["smx", "sanmenxia"]), ("南阳市", ["ny", "nanyang"]),
             ("商丘市", ["sq", "shangqiu"]), ("信阳市", ["xy", "xinyang"]),
             ("周口市", ["zk", "zhoukou"]), ("驻马店市", ["zmd", "zhumadian"])],
    "浙江省": [("杭州市", ["hz", "hangzhou"]), ("宁波市", ["nb", "ningbo"]),
             ("嘉兴市", ["jx", "jiaxing"]), ("湖州市", ["hu", "huzhou"]),
             ("绍兴市", ["sx", "shaoxing"]), ("金华市", ["jh", "jinhua"]),
             ("衢州市", ["qz", "quzhou"]), ("舟山市", ["zs", "zhoushan"]),
             ("台州市", ["tz", "taizhou"]), ("丽水市", ["ls", "lishui"])],
    "江西省": [("景德镇市", ["jdz", "jingdezhen"]), ("萍乡市", ["px", "pingxiang"]),
             ("九江市", ["jj", "jiujiang"]), ("新余市", ["xy", "xinyu"]),
             ("鹰潭市", ["yt", "yingtan"]), ("宜春市", ["yc", "yichun"]),
             ("抚州市", ["fz", "fuzhou"]), ("上饶市", ["sr", "shangrao"])],
    "黑龙江省": [("齐齐哈尔市", ["qqhr", "qiqihaer"]), ("鸡西市", ["jx", "jixi"]),
              ("鹤岗市", ["hg", "hegang"]), ("双鸭山市", ["sys", "shuangyashan"]),
              ("大庆市", ["dq", "daqing"]), ("伊春市", ["yc", "yichun"]),
              ("佳木斯市", ["jms", "jiamusi"]), ("七台河市", ["qth", "qitaihe"]),
              ("牡丹江市", ["mdj", "mudanjiang"]), ("黑河市", ["hh", "heihe"]),
              ("绥化市", ["sh", "suihua"]), ("大兴安岭地区", ["dxal", "daxinganling"])],
    "内蒙古自治区": [("呼和浩特市", ["hhht", "huhehaote"]), ("包头市", ["bt", "baotou"]),
                ("乌海市", ["wh", "wuhai"]), ("赤峰市", ["cf", "chifeng"]),
                ("通辽市", ["tl", "tongliao"]), ("鄂尔多斯市", ["eeds", "eerduosi"]),
                ("呼伦贝尔市", ["hlbe", "hulunbeier"]), ("巴彦淖尔市", ["byne", "bayannaoer"]),
                ("乌兰察布市", ["wlcb", "wulanchabu"]), ("锡林郭勒盟", ["xlgl", "xilinguole"]),
                ("阿拉善盟", ["als", "alashan"])],
    "云南省": [("昆明市", ["km", "kunming"]), ("曲靖市", ["qj", "qujing"]),
             ("玉溪市", ["yx", "yuxi"]), ("保山市", ["bs", "baoshan"]),
             ("昭通市", ["zt", "zhaotong"]), ("丽江市", ["lj", "lijiang"]),
             ("普洱市", ["pe", "puer"]), ("临沧市", ["lc", "lincang"]),
             ("楚雄彝族自治州", ["cx", "chuxiong"]), ("红河哈尼族彝族自治州", ["hh", "honghe"]),
             ("文山壮族苗族自治州", ["ws", "wenshan"]),
             ("西双版纳傣族自治州", ["xsbn", "xishuangbanna"]),
             ("大理白族自治州", ["dl", "dali"]),
             ("德宏傣族景颇族自治州", ["dh", "dehong"]),
             ("怒江傈僳族自治州", ["nj", "nujiang"]),
             ("迪庆藏族自治州", ["dq", "diqing"])],
    "河北省": [("秦皇岛市", ["qhd", "qinhuangdao"]), ("唐山市", ["ts", "tangshan"]),
             ("邯郸市", ["hd", "handan"]), ("邢台市", ["xt", "xingtai"]),
             ("保定市", ["bd", "baoding"]), ("廊坊市", ["lf", "langfang"]),
             ("衡水市", ["hs", "hengshui"])],
    "四川省": [("内江市", ["nj", "neijiang"]), ("达州市", ["dz", "dazhou"]),
             ("德阳市", ["dy", "deyang"])],
    "辽宁省": [("阜新市", ["fx", "fuxin"])],
}

PATTERNS = ["tjj.{p}.gov.cn", "tj.{p}.gov.cn", "stats.{p}.gov.cn", "tjj.{p}.gov.cn"]


def main() -> None:
    provs = sys.argv[1].split(",") if len(sys.argv) > 1 and sys.argv[1] else list(CANDS)
    rows = []
    for prov in provs:
        for city, prefixes in CANDS.get(prov, []):
            hit = None
            for p in prefixes:
                for pat in PATTERNS[:3]:
                    host = pat.format(p=p)
                    for scheme in ("http", "https"):
                        url = f"{scheme}://{host}/"
                        st, raw, ct = L.fetch(url, timeout=7)
                        time.sleep(0.15)
                        if st == 200 and raw and len(raw) > 2000:
                            hit = url
                            break
                    if hit:
                        break
                if hit:
                    break
            print(f"{prov}/{city}: {hit or 'NOT FOUND'}", flush=True)
            rows.append({"province": prov, "city_name": city,
                         "home_url": hit or "", "note": "主机名探测"})
    f = OUT / "CITY_BUREAU_SITES_PROBE_V3.csv"
    pd.DataFrame(rows).to_csv(f, mode="a", header=not f.exists(), index=False,
                              encoding="utf-8-sig")
    print("written", f)


if __name__ == "__main__":
    main()
