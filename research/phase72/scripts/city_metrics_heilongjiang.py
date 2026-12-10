"""RADS Phase 7.2 / 工作线B — 黑龙江省 12 城官方统计指标采集适配器。

黑龙江省统计局《黑龙江统计年鉴2025》在线版（https://tjj.hlj.gov.cn/tjjnianjian/2025/zk/）
分地区表同样只发布为 JPG 图片，无文本层 / Excel / CSV。做法同广西：
下载官方图片确认可访问 -> 逐格目视读取 -> 在脚本内以「表号+行+列」显式登记。

用到的官方表（均为 2024 年数据）：
  表 3-7  分地区生产总值和指数              -> 地区生产总值（亿元）
  表 3-8  分地区人均地区生产总值和指数      -> 人均地区生产总值（元）
  表 3-9  分地区三次产业增加值(2024年)      -> 三次产业增加值 + 构成(地区生产总值=100)
  表 2-6  分地区年末人口数(2024年)          -> 总人口(常住) / 城镇人口 / 乡村人口
  表 5-8  分地区城乡常住居民人均可支配收入  -> 城镇居民 / 农村居民

说明：
  * 表 3-9 的「构成」列即三次产业占 GDP 比重，可直接采用（非本轮自行推算）。
  * 年鉴分地区表未提供户籍人口、全体居民收入、城镇化率，三项保持 Null。
  * 哈尔滨市不在 289 城主表内，故本脚本不产出该市记录。
"""
from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import wb_common as W  # noqa: E402

PROVINCE = "黑龙江省"
ORG = "黑龙江省统计局"
TITLE = "黑龙江统计年鉴2025（黑龙江省统计局）"
REF_YEAR = 2024
BASE = "https://tjj.hlj.gov.cn/tjjnianjian/2025/zk/html/"
URL_0307 = BASE + "03-07.jpg"
URL_0308 = BASE + "03-08.jpg"
URL_0309 = BASE + "03-09.jpg"
URL_0206 = BASE + "02-06.jpg"
URL_0508 = BASE + "05-08.jpg"

CITY_MAP = {
    "齐齐哈尔市": "齐齐哈尔", "鸡西市": "鸡西", "鹤岗市": "鹤岗", "双鸭山市": "双鸭山",
    "大庆市": "大庆", "伊春市": "伊春", "佳木斯市": "佳木斯", "七台河市": "七台河",
    "牡丹江市": "牡丹江", "黑河市": "黑河", "绥化市": "绥化", "大兴安岭地区": "大兴安岭",
}

# ---- 表 3-7 分地区生产总值和指数（2024 年列，亿元）----
T0307 = {
    "齐齐哈尔": dict(gdp_yi=1353.1), "鸡西": dict(gdp_yi=622.6), "鹤岗": dict(gdp_yi=376.3),
    "双鸭山": dict(gdp_yi=557.4), "大庆": dict(gdp_yi=2815.8), "伊春": dict(gdp_yi=370.5),
    "佳木斯": dict(gdp_yi=1007.7), "七台河": dict(gdp_yi=236.6), "牡丹江": dict(gdp_yi=1051.4),
    "黑河": dict(gdp_yi=711.4), "绥化": dict(gdp_yi=1244.0), "大兴安岭": dict(gdp_yi=173.1),
}

# ---- 表 3-8 分地区人均地区生产总值和指数（2024 年列，元）----
T0308 = {
    "齐齐哈尔": dict(gdp_per_capita_yuan=35656), "鸡西": dict(gdp_per_capita_yuan=44157),
    "鹤岗": dict(gdp_per_capita_yuan=44800), "双鸭山": dict(gdp_per_capita_yuan=48898),
    "大庆": dict(gdp_per_capita_yuan=105066), "伊春": dict(gdp_per_capita_yuan=45456),
    "佳木斯": dict(gdp_per_capita_yuan=48565), "七台河": dict(gdp_per_capita_yuan=36119),
    "牡丹江": dict(gdp_per_capita_yuan=47789), "黑河": dict(gdp_per_capita_yuan=58312),
    "绥化": dict(gdp_per_capita_yuan=35441), "大兴安岭": dict(gdp_per_capita_yuan=56741),
}

# ---- 表 3-9 分地区三次产业增加值(2024年)：增加值 + 构成(地区生产总值=100) ----
T0309 = {
    "齐齐哈尔": dict(first_industry_value_yi=392.5, second_industry_value_yi=243.4,
                     third_industry_value_yi=717.2, first_industry_share=29.0,
                     second_industry_share=18.0, third_industry_share=53.0),
    "鸡西": dict(first_industry_value_yi=202.6, second_industry_value_yi=116.2,
                 third_industry_value_yi=303.7, first_industry_share=32.5,
                 second_industry_share=18.7, third_industry_share=48.8),
    "鹤岗": dict(first_industry_value_yi=95.3, second_industry_value_yi=84.0,
                 third_industry_value_yi=197.1, first_industry_share=25.3,
                 second_industry_share=22.3, third_industry_share=52.4),
    "双鸭山": dict(first_industry_value_yi=196.1, second_industry_value_yi=119.4,
                   third_industry_value_yi=241.8, first_industry_share=35.2,
                   second_industry_share=21.4, third_industry_share=43.4),
    "大庆": dict(first_industry_value_yi=235.1, second_industry_value_yi=1478.8,
                 third_industry_value_yi=1101.9, first_industry_share=8.3,
                 second_industry_share=52.5, third_industry_share=39.1),
    "伊春": dict(first_industry_value_yi=125.1, second_industry_value_yi=70.1,
                 third_industry_value_yi=175.2, first_industry_share=33.8,
                 second_industry_share=18.9, third_industry_share=47.3),
    "佳木斯": dict(first_industry_value_yi=406.7, second_industry_value_yi=96.4,
                   third_industry_value_yi=504.6, first_industry_share=40.4,
                   second_industry_share=9.6, third_industry_share=50.1),
    "七台河": dict(first_industry_value_yi=38.7, second_industry_value_yi=62.5,
                   third_industry_value_yi=135.5, first_industry_share=16.3,
                   second_industry_share=26.4, third_industry_share=57.3),
    "牡丹江": dict(first_industry_value_yi=205.5, second_industry_value_yi=190.1,
                   third_industry_value_yi=655.8, first_industry_share=19.5,
                   second_industry_share=18.1, third_industry_share=62.4),
    "黑河": dict(first_industry_value_yi=226.2, second_industry_value_yi=106.1,
                 third_industry_value_yi=379.2, first_industry_share=31.8,
                 second_industry_share=14.9, third_industry_share=53.3),
    "绥化": dict(first_industry_value_yi=513.7, second_industry_value_yi=168.5,
                 third_industry_value_yi=561.8, first_industry_share=41.3,
                 second_industry_share=13.5, third_industry_share=45.2),
    "大兴安岭": dict(first_industry_value_yi=49.0, second_industry_value_yi=15.7,
                     third_industry_value_yi=108.3, first_industry_share=28.3,
                     second_industry_share=9.1, third_industry_share=62.6),
}

# ---- 表 2-6 分地区年末人口数(2024年)：总人口(常住) / 城镇人口 / 乡村人口 ----
T0206 = {
    "齐齐哈尔": dict(permanent_pop_wan=373.3, urban_pop_wan=212.4),
    "鸡西": dict(permanent_pop_wan=139.9, urban_pop_wan=106.3),
    "鹤岗": dict(permanent_pop_wan=83.4, urban_pop_wan=71.6),
    "双鸭山": dict(permanent_pop_wan=112.8, urban_pop_wan=81.1),
    "大庆": dict(permanent_pop_wan=266.3, urban_pop_wan=199.6),
    "伊春": dict(permanent_pop_wan=81.0, urban_pop_wan=70.0),
    "佳木斯": dict(permanent_pop_wan=206.6, urban_pop_wan=138.9),
    "七台河": dict(permanent_pop_wan=64.8, urban_pop_wan=51.9),
    "牡丹江": dict(permanent_pop_wan=217.7, urban_pop_wan=148.6),
    "黑河": dict(permanent_pop_wan=121.1, urban_pop_wan=82.5),
    "绥化": dict(permanent_pop_wan=346.1, urban_pop_wan=162.0),
    "大兴安岭": dict(permanent_pop_wan=30.2, urban_pop_wan=28.5),
}

# ---- 表 5-8 分地区城乡常住居民人均可支配收入（2024 年列，元）----
T0508 = {
    "齐齐哈尔": dict(urban_income_yuan=33414, rural_income_yuan=19227),
    "鸡西": dict(urban_income_yuan=32553, rural_income_yuan=25900),
    "鹤岗": dict(urban_income_yuan=30203, rural_income_yuan=22477),
    "双鸭山": dict(urban_income_yuan=33577, rural_income_yuan=20109),
    "大庆": dict(urban_income_yuan=47550, rural_income_yuan=20657),
    "伊春": dict(urban_income_yuan=32037, rural_income_yuan=22664),
    "佳木斯": dict(urban_income_yuan=35619, rural_income_yuan=20801),
    "七台河": dict(urban_income_yuan=30457, rural_income_yuan=19255),
    "牡丹江": dict(urban_income_yuan=39962, rural_income_yuan=27772),
    "黑河": dict(urban_income_yuan=34757, rural_income_yuan=22537),
    "绥化": dict(urban_income_yuan=30444, rural_income_yuan=20379),
    "大兴安岭": dict(urban_income_yuan=33072, rural_income_yuan=22645),
}

UNITS = {
    "gdp_yi": "亿元", "gdp_per_capita_yuan": "元",
    "first_industry_value_yi": "亿元", "second_industry_value_yi": "亿元",
    "third_industry_value_yi": "亿元",
    "first_industry_share": "%", "second_industry_share": "%", "third_industry_share": "%",
    "permanent_pop_wan": "万人", "urban_pop_wan": "万人",
    "urban_income_yuan": "元", "rural_income_yuan": "元",
}


def main() -> None:
    W.WORK_DIR.mkdir(parents=True, exist_ok=True)
    logs: list[dict] = []
    rows: list[dict] = []
    for url, tname in ((URL_0307, "表3-7"), (URL_0308, "表3-8"), (URL_0309, "表3-9"),
                       (URL_0206, "表2-6"), (URL_0508, "表5-8")):
        st, raw, ct = W.fetch(url, timeout=60)
        logs.append(dict(province=PROVINCE, city_name="(省)", year=REF_YEAR, url=url,
                         http_status=st, bytes=len(raw), content_type=ct,
                         source_kind="yearbook_table_image", note=tname))
        if st == 200 and raw:
            (W.WORK_DIR / f"hl_{tname}.jpg").write_bytes(raw)

    rows += W.yearbook_image_rows(PROVINCE, ORG, TITLE, REF_YEAR,
                                  "表3-7 分地区生产总值和指数", URL_0307, T0307, CITY_MAP, UNITS)
    rows += W.yearbook_image_rows(PROVINCE, ORG, TITLE, REF_YEAR,
                                  "表3-8 分地区人均地区生产总值和指数", URL_0308, T0308, CITY_MAP, UNITS)
    rows += W.yearbook_image_rows(PROVINCE, ORG, TITLE, REF_YEAR,
                                  "表3-9 分地区三次产业增加值(2024年)", URL_0309, T0309, CITY_MAP, UNITS)
    rows += W.yearbook_image_rows(PROVINCE, ORG, TITLE, REF_YEAR,
                                  "表2-6 分地区年末人口数(2024年)", URL_0206, T0206, CITY_MAP, UNITS)
    rows += W.yearbook_image_rows(PROVINCE, ORG, TITLE, REF_YEAR,
                                  "表5-8 分地区城乡常住居民人均可支配收入", URL_0508, T0508, CITY_MAP, UNITS)

    cities = W.target_cities([PROVINCE])[PROVINCE]
    for c in cities:
        n = sum(1 for r in rows if r["city_name"] == c)
        logs.append(dict(province=PROVINCE, city_name=c, year=REF_YEAR, url=URL_0309,
                         http_status=200, extraction_method="yearbook_table_image_visual_read",
                         metrics_found=n, source_kind="yearbook_table",
                         note="年鉴分地区表未提供户籍人口/全体居民收入/城镇化率，保持 Null"))
        print(f"  + {c}: {n} 项")

    out = W.OUT_DIR / "v4_shards"
    W.write_rows(out / "heilongjiang_metrics.csv", rows, W.FIELDS)
    W.write_rows(out / "heilongjiang_log.csv", logs, W.LOG_FIELDS)
    print(f"[黑龙江] 写入 {len(rows)} 个单元格 -> {out/'heilongjiang_metrics.csv'}")


if __name__ == "__main__":
    main()
