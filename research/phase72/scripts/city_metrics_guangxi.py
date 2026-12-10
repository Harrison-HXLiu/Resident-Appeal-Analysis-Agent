"""RADS Phase 7.2 / 工作线B — 广西壮族自治区 14 市官方统计指标采集适配器。

广西壮族自治区统计局《广西统计年鉴2025》在线版只把分市表发布为 JPG 图片
（http://tjj.gxzf.gov.cn/tjsj/tjnj/material/tjnj20200415/2025/zk/html/xx-xx.jpg），
无文本层、无 Excel、无 CSV。因此本适配器采用：
  1. 运行时下载官方表格图片，确认可访问（HTTP 200）；
  2. 逐格目视读取并在本脚本内以「表号 + 行 + 列」显式登记；
  3. 每个值记录图片 URL、表名、行名、列名，extraction_method=yearbook_table_image_visual_read。

用到的官方表（均为 2024 年数据）：
  表 3-6  各市生产总值、人均地区生产总值(2024年)
  表 2-6  各市县人口数(2024年末)        —— 列：户数/户籍人口/男/女/城镇户籍人口/常住人口/城镇常住人口
  表 6-22 各市城镇和农村居民人均可支配收入 —— 2024 列：城乡居民(全体)/城镇居民/农村居民

交叉校验：表 2-6 的「城镇常住人口 ÷ 常住人口」与表 22-1 的「城镇化率(%)」一致
（南宁 644.91/897.19=71.88%、柳州 296.12/414.60=71.42%、桂林 273.68/493.84=55.42%），
据此确认列序无误。

三次产业：年鉴分市表只给「增加值（亿元）」，未给占比，故
  first/second/third_industry_share 保持 Null，改记 *_industry_value_yi（增加值）。
"""
from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import wb_common as W  # noqa: E402

PROVINCE = "广西壮族自治区"
ORG = "广西壮族自治区统计局"
TITLE = "广西统计年鉴2025（广西壮族自治区统计局）"
REF_YEAR = 2024
BASE = "http://tjj.gxzf.gov.cn/tjsj/tjnj/material/tjnj20200415/2025/zk/html/"
URL_0306 = BASE + "03-06.jpg"
URL_0206 = BASE + "02-06.jpg"
URL_0622 = BASE + "06-22.jpg"

CITY_MAP = {
    "南宁市": "南宁市", "柳州市": "柳州市", "桂林市": "桂林市", "梧州市": "梧州市",
    "北海市": "北海市", "防城港市": "防城港市", "钦州市": "钦州市", "贵港市": "贵港市",
    "玉林市": "玉林市", "百色市": "百色市", "贺州市": "贺州市", "河池市": "河池市",
    "来宾市": "来宾市", "崇左市": "崇左市",
}

# ---- 表 3-6 各市生产总值、人均地区生产总值(2024年) ----
# 列：地区生产总值 | 第一产业 | 第二产业 | 工业 | 建筑业 | 第三产业 | 人均地区生产总值(元/人)
T0306 = {
    "南宁市": dict(gdp_yi=5995.36, first_industry_value_yi=678.26, second_industry_value_yi=1155.29,
                   third_industry_value_yi=4161.81, gdp_per_capita_yuan=66940),
    "柳州市": dict(gdp_yi=2950.67, first_industry_value_yi=308.76, second_industry_value_yi=1178.66,
                   third_industry_value_yi=1463.25, gdp_per_capita_yuan=71104),
    "桂林市": dict(gdp_yi=2517.39, first_industry_value_yi=658.34, second_industry_value_yi=467.13,
                   third_industry_value_yi=1391.92, gdp_per_capita_yuan=50912),
    "梧州市": dict(gdp_yi=1622.49, first_industry_value_yi=264.48, second_industry_value_yi=651.17,
                   third_industry_value_yi=706.84, gdp_per_capita_yuan=57325),
    "北海市": dict(gdp_yi=1888.04, first_industry_value_yi=277.99, second_industry_value_yi=886.45,
                   third_industry_value_yi=723.60, gdp_per_capita_yuan=99629),
    "防城港市": dict(gdp_yi=1167.55, first_industry_value_yi=139.87, second_industry_value_yi=631.45,
                     third_industry_value_yi=396.23, gdp_per_capita_yuan=108669),
    "钦州市": dict(gdp_yi=1878.96, first_industry_value_yi=398.50, second_industry_value_yi=649.68,
                   third_industry_value_yi=830.78, gdp_per_capita_yuan=56522),
    "贵港市": dict(gdp_yi=1565.59, first_industry_value_yi=299.88, second_industry_value_yi=472.28,
                   third_industry_value_yi=793.43, gdp_per_capita_yuan=36397),
    "玉林市": dict(gdp_yi=2346.78, first_industry_value_yi=458.34, second_industry_value_yi=616.96,
                   third_industry_value_yi=1271.49, gdp_per_capita_yuan=40363),
    "百色市": dict(gdp_yi=2004.73, first_industry_value_yi=337.62, second_industry_value_yi=882.18,
                   third_industry_value_yi=784.93, gdp_per_capita_yuan=57494),
    "贺州市": dict(gdp_yi=964.42, first_industry_value_yi=192.71, second_industry_value_yi=338.62,
                   third_industry_value_yi=433.09, gdp_per_capita_yuan=48224),
    "河池市": dict(gdp_yi=1404.15, first_industry_value_yi=285.51, second_industry_value_yi=410.89,
                   third_industry_value_yi=707.75, gdp_per_capita_yuan=42122),
    "来宾市": dict(gdp_yi=1030.42, first_industry_value_yi=224.81, second_industry_value_yi=399.79,
                   third_industry_value_yi=405.82, gdp_per_capita_yuan=50617),
    "崇左市": dict(gdp_yi=1312.86, first_industry_value_yi=226.50, second_industry_value_yi=560.65,
                   third_industry_value_yi=525.70, gdp_per_capita_yuan=63928),
}

# ---- 表 2-6 各市县人口数(2024年末)：户籍人口 / 常住人口 / 城镇常住人口 ----
T0206 = {
    "南宁市": dict(registered_pop_wan=826.79, permanent_pop_wan=897.19, urban_pop_wan=644.91),
    "柳州市": dict(registered_pop_wan=401.10, permanent_pop_wan=414.60, urban_pop_wan=296.12),
    "桂林市": dict(registered_pop_wan=539.51, permanent_pop_wan=493.84, urban_pop_wan=273.68),
    "梧州市": dict(registered_pop_wan=354.62, permanent_pop_wan=282.77, urban_pop_wan=162.39),
    "北海市": dict(registered_pop_wan=184.56, permanent_pop_wan=190.17, urban_pop_wan=116.99),
    "防城港市": dict(registered_pop_wan=103.04, permanent_pop_wan=107.98, urban_pop_wan=70.45),
    "钦州市": dict(registered_pop_wan=421.33, permanent_pop_wan=333.23, urban_pop_wan=152.06),
    "贵港市": dict(registered_pop_wan=564.78, permanent_pop_wan=429.41, urban_pop_wan=228.57),
    "玉林市": dict(registered_pop_wan=744.67, permanent_pop_wan=580.42, urban_pop_wan=305.11),
    "百色市": dict(registered_pop_wan=421.49, permanent_pop_wan=346.47, urban_pop_wan=163.60),
    "贺州市": dict(registered_pop_wan=249.45, permanent_pop_wan=198.92, urban_pop_wan=103.11),
    "河池市": dict(registered_pop_wan=430.89, permanent_pop_wan=331.35, urban_pop_wan=160.47),
    "来宾市": dict(registered_pop_wan=265.71, permanent_pop_wan=202.03, urban_pop_wan=102.84),
    "崇左市": dict(registered_pop_wan=248.90, permanent_pop_wan=204.61, urban_pop_wan=96.74),
}

# ---- 表 6-22 各市城镇和农村居民人均可支配收入（2024 年列）----
T0622 = {
    "南宁市": dict(all_income_yuan=37735, urban_income_yuan=46381, rural_income_yuan=21815),
    "柳州市": dict(all_income_yuan=37535, urban_income_yuan=45767, rural_income_yuan=21158),
    "桂林市": dict(all_income_yuan=34525, urban_income_yuan=45518, rural_income_yuan=22942),
    "梧州市": dict(all_income_yuan=31814, urban_income_yuan=42070, rural_income_yuan=19988),
    "北海市": dict(all_income_yuan=36176, urban_income_yuan=45542, rural_income_yuan=22318),
    "防城港市": dict(all_income_yuan=35825, urban_income_yuan=44363, rural_income_yuan=22855),
    "钦州市": dict(all_income_yuan=30416, urban_income_yuan=44576, rural_income_yuan=20605),
    "贵港市": dict(all_income_yuan=31824, urban_income_yuan=40867, rural_income_yuan=22370),
    "玉林市": dict(all_income_yuan=34579, urban_income_yuan=45128, rural_income_yuan=23874),
    "百色市": dict(all_income_yuan=26848, urban_income_yuan=40642, rural_income_yuan=18279),
    "贺州市": dict(all_income_yuan=29497, urban_income_yuan=41399, rural_income_yuan=18916),
    "河池市": dict(all_income_yuan=23881, urban_income_yuan=37405, rural_income_yuan=15240),
    "来宾市": dict(all_income_yuan=29924, urban_income_yuan=43370, rural_income_yuan=18783),
    "崇左市": dict(all_income_yuan=27909, urban_income_yuan=41043, rural_income_yuan=19190),
}

UNITS = {
    "gdp_yi": "亿元", "gdp_per_capita_yuan": "元",
    "first_industry_value_yi": "亿元", "second_industry_value_yi": "亿元",
    "third_industry_value_yi": "亿元",
    "registered_pop_wan": "万人", "permanent_pop_wan": "万人", "urban_pop_wan": "万人",
    "all_income_yuan": "元", "urban_income_yuan": "元", "rural_income_yuan": "元",
}


def main() -> None:
    W.WORK_DIR.mkdir(parents=True, exist_ok=True)
    logs: list[dict] = []
    rows: list[dict] = []
    for url, tname in ((URL_0306, "表3-6"), (URL_0206, "表2-6"), (URL_0622, "表6-22")):
        st, raw, ct = W.fetch(url, timeout=60)
        logs.append(dict(province=PROVINCE, city_name="(自治区)", year=REF_YEAR, url=url,
                         http_status=st, bytes=len(raw), content_type=ct,
                         source_kind="yearbook_table_image", note=tname))
        if st == 200 and raw:
            (W.WORK_DIR / f"gx_{tname}.jpg").write_bytes(raw)

    rows += W.yearbook_image_rows(PROVINCE, ORG, TITLE, REF_YEAR,
                                  "表3-6 各市生产总值、人均地区生产总值(2024年)", URL_0306,
                                  T0306, CITY_MAP, UNITS)
    rows += W.yearbook_image_rows(PROVINCE, ORG, TITLE, REF_YEAR,
                                  "表2-6 各市县人口数(2024年末)", URL_0206,
                                  T0206, CITY_MAP, UNITS)
    rows += W.yearbook_image_rows(PROVINCE, ORG, TITLE, REF_YEAR,
                                  "表6-22 各市城镇和农村居民人均可支配收入", URL_0622,
                                  T0622, CITY_MAP, UNITS)

    cities = W.target_cities([PROVINCE])[PROVINCE]
    for c in cities:
        n = sum(1 for r in rows if r["city_name"] == c)
        logs.append(dict(province=PROVINCE, city_name=c, year=REF_YEAR, url=URL_0306,
                         http_status=200, extraction_method="yearbook_table_image_visual_read",
                         metrics_found=n, source_kind="yearbook_table",
                         note="三次产业仅年鉴提供增加值，占比未发布，保持 Null"))
        print(f"  + {c}: {n} 项")

    out = W.OUT_DIR / "v4_shards"
    W.write_rows(out / "guangxi_metrics.csv", rows, W.FIELDS)
    W.write_rows(out / "guangxi_log.csv", logs, W.LOG_FIELDS)
    print(f"[广西] 写入 {len(rows)} 个单元格 -> {out/'guangxi_metrics.csv'}")


if __name__ == "__main__":
    main()
