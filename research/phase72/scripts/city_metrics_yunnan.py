"""RADS Phase 7.2 / 工作线B — 云南省 16 州（市）官方统计指标采集适配器。

云南省统计局站点 https://stats.yn.gov.cn/ 的「统计年鉴」栏目公开提供
《2025云南统计年鉴》整本 ZIP（内含 Excel 分篇表），是**省级统计局正式公开**的分州（市）数据。

本适配器与山东/陕西提取器完全不同：不解析任何市州统计公报 HTML，而是
  1. 下载省统计局公开的年鉴 ZIP（不绕过任何访问控制，站点直接提供下载）；
  2. 用 openpyxl 读取分州（市）Excel 表；
  3. 按「289 城主表城市名 → 年鉴表内简称」映射逐格取值，每个值都记录
     来源 URL（年鉴发布页 + ZIP 直链）、表号、行名、列名与该行原文。

取值表（均为 2024 年数据，年鉴 2025 版）：
  表 2-6  各州市生产总值（2024年）      -> GDP、三次产业构成、人均生产总值
  表 15-2 各州市人口数及构成（2024年）  -> 年末常住人口、城镇常住人口
  表 18-12 各州市县城乡常住居民人均可支配收入（2024年） -> 城镇/农村居民人均可支配收入

硬规则：表中没有的指标（全体居民收入、户籍人口、城镇化率）一律留空，不做任何推算。
"""
from __future__ import annotations

import io
import re
import sys
import zipfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import wb_common as W  # noqa: E402

PROVINCE = "云南省"
ORG = "云南省统计局"

YEARBOOK_PAGE = "https://stats.yn.gov.cn/zwgk/zfxxgk/fdzdgknr/tjsj/tjnj/202605/t20260507_3052633.html"
YEARBOOK_ZIP = "https://stats.yn.gov.cn/zwgk/zfxxgk/fdzdgknr/tjsj/tjnj/202605/P020260723540390408353.zip"
YEARBOOK_TITLE = "2025云南统计年鉴（云南省统计局）"
REF_YEAR = 2024

XLSX_GDP = "2025云南统计年鉴/2.国民经济核算/二、国民经济核算(1-8).xlsx"
XLSX_POP = "2025云南统计年鉴/15.人口与就业/十五、人口与就业(1-41).xlsx"
XLSX_INC = "2025云南统计年鉴/18.县域经济概况/十八、县域经济概况(1-50).xlsx"
SHEET_GDP = "2-6各州市生产总值（2024年）"
SHEET_POP = "15-2各州市人口数及构成（2024年）"
SHEET_INC = "18-12各州市县城乡常住居民人均可支配收入（2024年）"
SHEET_INC2 = "18-12各州市县城乡常住居民人均可支配收入（2024年）续表"

# 289 城主表城市名 -> 年鉴「州市」层级行名（去掉表内全角空格后比对）
CITY_KEY = {
    "昆明市": "昆明市", "曲靖市": "曲靖市", "玉溪市": "玉溪市", "保山市": "保山市",
    "昭通市": "昭通市", "丽江市": "丽江市", "普洱市": "普洱市", "临沧市": "临沧市",
    "楚雄彝族自治州": "楚雄州", "红河哈尼族彝族自治州": "红河州",
    "文山壮族苗族自治州": "文山州", "西双版纳傣族自治州": "西双版纳州",
    "大理白族自治州": "大理州", "德宏傣族景颇族自治州": "德宏州",
    "怒江傈僳族自治州": "怒江州", "迪庆藏族自治州": "迪庆州",
}
# 2-6 / 15-2 表内只写「昆明」「楚雄」等无后缀简称
BARE = {k: v.rstrip("市州") for k, v in CITY_KEY.items()}


def _norm(s: str) -> str:
    return re.sub(r"\s+", "", str(s or ""))


def _num(s):
    s = str(s).replace(",", "").strip()
    if not re.fullmatch(r"-?\d+(\.\d+)?", s):
        return None
    return float(s)


def _rows(ws):
    out = []
    for r in ws.iter_rows(values_only=True):
        cells = [("" if c is None else str(c).strip()) for c in r]
        if any(cells):
            out.append(cells)
    return out


def _evidence(cells, idx, col_label):
    return " | ".join(c for c in cells[:12] if c)[:400]


def main() -> None:
    import openpyxl

    W.WORK_DIR.mkdir(parents=True, exist_ok=True)
    cache = W.WORK_DIR / "yn_nj2025.zip"
    logs: list[dict] = []
    rows: list[dict] = []

    if cache.exists():
        raw = cache.read_bytes()
        logs.append(dict(province=PROVINCE, city_name="(省)", url=YEARBOOK_ZIP, http_status=200,
                         bytes=len(raw), source_kind="yearbook_zip_cache"))
    else:
        st, raw, ct = W.fetch(YEARBOOK_ZIP, timeout=240)
        logs.append(dict(province=PROVINCE, city_name="(省)", url=YEARBOOK_ZIP, http_status=st,
                         bytes=len(raw), content_type=ct, source_kind="yearbook_zip"))
        if st != 200 or not raw:
            print(f"[云南] 年鉴 ZIP 下载失败 HTTP {st}")
            W.write_rows(W.OUT_DIR / "v4_shards" / "yunnan_log.csv", logs, W.LOG_FIELDS)
            return
        cache.write_bytes(raw)

    z = zipfile.ZipFile(io.BytesIO(raw))

    def sheet(path, name):
        wb = openpyxl.load_workbook(io.BytesIO(z.read(path)), data_only=True, read_only=True)
        ws = wb[name]
        rr = _rows(ws)
        wb.close()
        return rr

    gdp_rows = sheet(XLSX_GDP, SHEET_GDP)
    pop_rows = sheet(XLSX_POP, SHEET_POP)
    inc_rows = sheet(XLSX_INC, SHEET_INC) + sheet(XLSX_INC, SHEET_INC2)

    def emit(city, metric, value, unit, table, row_label, col_label, evidence):
        rows.append({
            "province": PROVINCE, "city_name": city, "metric": metric,
            "value": value, "raw_number": str(value), "unit_original": unit,
            "unit_normalized": unit, "reference_year": REF_YEAR,
            "source_title": YEARBOOK_TITLE, "source_url": YEARBOOK_PAGE,
            "source_organization": ORG, "admin_scope": "全市",
            "extraction_method": "yearbook_zip+openpyxl",
            "evidence_location": f"{table} · 行「{row_label}」 · 列「{col_label}」",
            "evidence_snippet": evidence, "footnote_suspect": False,
            "match_rule": f"excel_cell:{table}", "retrieved_at": W.now(),
        })

    cities = W.target_cities([PROVINCE])[PROVINCE]
    print(f"[云南] 目标城市 {len(cities)} 个")

    for city in cities:
        key = CITY_KEY.get(city)
        bare = BARE.get(city)
        if not key:
            logs.append(dict(province=PROVINCE, city_name=city, note="未在年鉴分州市表中找到对应行"))
            print(f"  - {city}: 无映射")
            continue
        got = 0

        # ---- 表 2-6：GDP / 三次产业构成 / 人均生产总值 ----
        for r in gdp_rows:
            if _norm(r[0]) != bare:
                continue
            ev = _evidence(r, 0, "")
            for metric, col, unit in (("gdp_yi", 2, "亿元"),
                                      ("first_industry_share", 9, "%"),
                                      ("second_industry_share", 10, "%"),
                                      ("third_industry_share", 11, "%"),
                                      ("gdp_per_capita_yuan", 12, "元")):
                if col >= len(r):
                    continue
                v = _num(r[col])
                if v is None:
                    continue
                colname = {"gdp_yi": "生产总值（亿元）",
                           "first_industry_share": "三次产业构成·第一产业(%)",
                           "second_industry_share": "三次产业构成·第二产业(%)",
                           "third_industry_share": "三次产业构成·第三产业(%)",
                           "gdp_per_capita_yuan": "人均生产总值(元)"}[metric]
                emit(city, metric, v, unit, "表2-6 各州市生产总值（2024年）", _norm(r[0]), colname, ev)
                got += 1
            break

        # ---- 表 15-2：常住人口 / 城镇常住人口 ----
        for r in pop_rows:
            if _norm(r[0]) != bare:
                continue
            ev = _evidence(r, 0, "")
            for metric, col, unit, colname in (("permanent_pop_wan", 2, "万人", "总人口(万人)"),
                                               ("urban_pop_wan", 5, "万人", "城镇人口(万人)")):
                if col >= len(r):
                    continue
                v = _num(r[col])
                if v is None:
                    continue
                emit(city, metric, v, unit, "表15-2 各州市人口数及构成（2024年）", _norm(r[0]), colname, ev)
                got += 1
            break

        # ---- 表 18-12：城镇 / 农村居民人均可支配收入（双栏版面：左块名在 0 列，右块名在 5 列）----
        for r in inc_rows:
            for base in (0, 5):
                if base + 3 >= len(r):
                    continue
                if _norm(r[base]) != key:
                    continue
                ev = _evidence(r, base, "")
                for metric, col in (("urban_income_yuan", base + 2), ("rural_income_yuan", base + 3)):
                    v = _num(r[col]) if col < len(r) else None
                    if v is None:
                        continue
                    colname = "城镇" if metric == "urban_income_yuan" else "农村"
                    emit(city, metric, v, "元",
                         "表18-12 各州市县城乡常住居民人均可支配收入（2024年）",
                         _norm(r[base]), f"{colname}(元)", ev)
                    got += 1
        logs.append(dict(province=PROVINCE, city_name=city, year=REF_YEAR, url=YEARBOOK_PAGE,
                         http_status=200, extraction_method="yearbook_zip+openpyxl",
                         metrics_found=got, source_kind="yearbook_table",
                         note="全体居民收入/户籍人口/城镇化率年鉴分州市表未提供，保持 Null"))
        print(f"  + {city}: {got} 项")

    out = W.OUT_DIR / "v4_shards"
    W.write_rows(out / "yunnan_metrics.csv", rows, W.FIELDS)
    W.write_rows(out / "yunnan_log.csv", logs, W.LOG_FIELDS)
    print(f"[云南] 写入 {len(rows)} 个单元格 -> {out/'yunnan_metrics.csv'}")


if __name__ == "__main__":
    main()
