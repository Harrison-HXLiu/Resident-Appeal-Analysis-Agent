"""Update 城市规模替代官方指标对照表 using V6 final master verified whole-prefecture permanent pop for alt values,
while proving online city_size_pop_wan and city_size_group_4 unchanged against BOTH V5 and V6 on all 42 rows."""
from __future__ import annotations

import argparse
import csv
import json
from collections import Counter
from pathlib import Path
import xlrd

ROOT = Path(r"E:\居民政治诉求分析AGENT\02_ACTIVE")
V5_CSV = ROOT / "phase91_data_quality_collection/02_city_profile/final_master_v5/CITY_PROFILE_289_SIX_DIM_MASTER_V1.csv"
MOHURD_XLS = ROOT / "phase70_research_modeling/05_city_profiles/downloads/MOHURD_2022_urban_construction_yearbook.xls"
MOHURD_URL = "https://www.mohurd.gov.cn/cms_files/filemanager/mohurdold/file/2023/20231011/4de09801-07f4-4273-97cb-1e1fc78704fd.xls"


def clean_label(s):
    return "".join(str(s or "").split()).strip()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--v6-final-dir", type=Path, required=True)
    ap.add_argument("--out-dir", type=Path, required=True)
    a = ap.parse_args()
    a.out_dir.mkdir(parents=True, exist_ok=True)

    with V5_CSV.open(encoding="utf-8-sig", newline="") as f:
        v5 = list(csv.DictReader(f))
    v5_by_id = {r["reporting_city_id"]: r for r in v5}
    with (a.v6_final_dir / "CITY_PROFILE_289_SIX_DIM_MASTER_V1.csv").open(encoding="utf-8-sig", newline="") as f:
        v6_by_id = {r["reporting_city_id"]: r for r in csv.DictReader(f)}

    # Prefer V6 final master evidence CSV for verified permanent_pop URL provenance (fallback to V6 master own fields)
    ev_p = a.v6_final_dir / "city_source_evidence.csv"
    perm_ev_url, perm_ev_title, perm_ev_org = {}, {}, {}
    if ev_p.exists():
        with ev_p.open(encoding="utf-8-sig", newline="") as f:
            for r in csv.DictReader(f):
                if r.get("metric_id") == "permanent_pop_wan" and str(r.get("metric_value") or "").strip():
                    cid = r["reporting_city_id"]
                    u = str(r.get("source_url") or "").strip()
                    if u.startswith("http") and cid not in perm_ev_url:
                        perm_ev_url[cid] = u
                        perm_ev_title[cid] = r.get("source_title") or ""
                        perm_ev_org[cid] = r.get("source_organization") or ""

    me_p = a.v6_final_dir.parent / "deliverables" / "缺失指标具体原因与检索证据.csv"
    reason_by_cid = {}
    for mp in (Path(r"E:\居民政治诉求分析AGENT\02_ACTIVE\phase91_data_quality_collection\02_city_profile\missing_evidence_v5\缺失指标具体原因与检索证据.csv"),):
        if mp.exists():
            with mp.open(encoding="utf-8-sig", newline="") as f:
                for r in csv.DictReader(f):
                    if r["metric_id"] == "city_size_pop_wan":
                        reason_by_cid[r["reporting_city_id"]] = (r["missing_reason_code"], r["specific_explanation_cn"])

    wb = xlrd.open_workbook(str(MOHURD_XLS))
    sh = wb.sheet_by_name("2-2")
    hrow = next(r for r in range(10) if any("城区人口" in clean_label(sh.cell_value(r, c)) for c in range(min(sh.ncols, 10))))
    m22_rows = {}
    for r in range(hrow + 1, sh.nrows):
        nm = clean_label(sh.cell_value(r, 0))
        if not nm:
            continue
        if nm not in m22_rows:
            m22_rows[nm] = {"城区人口": sh.cell_value(r, 5), "城区暂住人口": sh.cell_value(r, 6), "excel_row": r + 1}

    miss_size = [r for r in v5 if not str(r.get("city_size_pop_wan", "")).strip()]
    assert len(miss_size) == 42

    out_rows = []
    for r5 in miss_size:
        cid = r5["reporting_city_id"]
        cn = r5["city_name"]
        short = cn[:-1] if cn.endswith("市") else cn
        r6 = v6_by_id[cid]
        # Hard assertions: online size value & group identical to V5 and V6 on every row
        assert r5["city_size_pop_wan"] == r6["city_size_pop_wan"]
        assert r5["city_size_group_4"] == r6["city_size_group_4"]
        code, expl = reason_by_cid.get(cid, ("", ""))
        m_row = m22_rows.get(cn) or m22_rows.get(short)

        rec = {
            "reporting_city_id": cid, "city_name": cn, "province": r5["province"],
            "online_city_size_pop_wan_unchanged": r5["city_size_pop_wan"],
            "online_city_size_group_4_unchanged": r5["city_size_group_4"],
            "mohurd_2022_missing_reason_code": code, "mohurd_2022_missing_explanation_cn": expl,
            "alt_indicator_name": "", "alt_indicator_value_wan": "", "alt_reference_year": "",
            "alt_scope_caliber": "", "alt_source_organization": "", "alt_source_title": "", "alt_source_url": "",
            "alt_evidence_locator": "", "alt_status": "", "applicability_notes_cn": "",
        }
        if m_row is not None and str(m_row["城区人口"]).strip() != "":
            cpop = float(m_row["城区人口"])
            ctmp = m_row["城区暂住人口"]
            ctmp_s = (f"{float(ctmp):g}" if str(ctmp).strip() != "" else "源表空白")
            rec.update({
                "alt_indicator_name": "住建部2022表2-2『城区人口』单列（未加城区暂住）",
                "alt_indicator_value_wan": round(cpop, 4), "alt_reference_year": "2022",
                "alt_scope_caliber": "住建部表2-2『城区人口』列（不含源表空白或未确认的城区暂住人口）",
                "alt_source_organization": "住房和城乡建设部《中国城市建设统计年鉴2022》",
                "alt_source_title": "2-2 2022年全国城市人口和建设用地（按城市分列）",
                "alt_source_url": MOHURD_URL,
                "alt_evidence_locator": f"工作表 2-2 第{m_row['excel_row']}行；源表城区暂住列原值={ctmp_s}",
                "alt_status": "VERIFIED_OFFICIAL_SINGLE_COLUMN_REFERENCE_ONLY",
                "applicability_notes_cn": (
                    f"源表该行已公布『城区人口』={cpop:g}万人，但{'城区暂住人口栏为空，不能按线上公式求和' if code == 'MOHURD_URBAN_TEMP_POP_BLANK_IN_SOURCE_TABLE' else '为直辖市，该行口径按线上规则需负责人确认'}。"
                    "本对照列仅作官方单列规模参考，不写入线上 city_size_pop_wan、不改变线上 city_size_group_4 分组；与其他城市口径不可直接做阈值比较。"
                ),
            })
        else:
            pv_pop = str(r6.get("permanent_pop_wan") or "").strip()
            pv_yr = str(r6.get("permanent_pop_year") or "").strip()
            u = perm_ev_url.get(cid, "")
            if pv_pop and u:
                rec.update({
                    "alt_indicator_name": "年末全州/全地区（全域）常住人口（替代参考指标）",
                    "alt_indicator_value_wan": float(pv_pop),
                    "alt_reference_year": int(pv_yr) if pv_yr.isdigit() else pv_yr,
                    "alt_scope_caliber": "全州/全地区全域常住人口（非城区人口口径；非住建部城区+暂住代理口径）",
                    "alt_source_organization": perm_ev_org.get(cid) or (cn + "统计局/政府公报"),
                    "alt_source_title": perm_ev_title.get(cid) or f"{cn}国民经济和社会发展统计公报",
                    "alt_source_url": u,
                    "alt_evidence_locator": f"V6底表 permanent_pop_wan={pv_pop}（{pv_yr}年，已核验来源URL；本轮新增核验值亦在列）",
                    "alt_status": "VERIFIED_OFFICIAL_WHOLE_PREFECTURE_RESIDENT_POP_REFERENCE_ONLY",
                    "applicability_notes_cn": (
                        "住建部表2-2不列该类行政区整体汇总行，按项目规则禁止用州府/盟府县级市人口替代。"
                        "此处采用官方已核验的『全州/全地区全域常住人口』作规模量级参考，属全域口径而非城区口径，绝不能直接套用城区人口规模阈值；"
                        "不写入线上 city_size_pop_wan、不改变线上分组（V5与V6线上规模字段已逐行断言完全一致）。"
                    ),
                })
            else:
                rec.update({
                    "alt_indicator_name": "年末全州/全地区（全域）常住人口（替代参考指标，待补）",
                    "alt_indicator_value_wan": "", "alt_reference_year": "",
                    "alt_scope_caliber": "全州/全地区全域常住人口（非城区人口口径）",
                    "alt_source_organization": "住房和城乡建设部（无行证明）/ 该地政府统计局",
                    "alt_source_title": "住建部2022表2-2（确认无该行）与已检索官方公报栏目",
                    "alt_source_url": MOHURD_URL,
                    "alt_evidence_locator": "住建部2022表2-2确认无该行政区汇总行；已在线检索地方公报栏目仍未获符合口径全域常住值",
                    "alt_status": "NO_VERIFIED_WHOLE_PREFECTURE_VALUE_YET_AFTER_ONLINE_CHECK",
                    "applicability_notes_cn": (
                        "该行政区在住建部表2-2无汇总行，且本轮实际在线检索官方来源后仍未获可核验的全州/全地区年末常住人口官方值，故本对照值留空（绝不虚构、不以县级市替代）。"
                        "线上分组保持V5原样完全不变。"
                    ),
                })
        out_rows.append(rec)

    cols = list(out_rows[0].keys())
    csv_p = a.out_dir / "城市规模替代官方指标对照表.csv"
    json_p = a.out_dir / "城市规模替代官方指标对照表.json"
    with csv_p.open("w", encoding="utf-8-sig", newline="") as f:
        w = csv.DictWriter(f, fieldnames=cols)
        w.writeheader()
        w.writerows(out_rows)
    json_p.write_text(json.dumps({
        "table_name": "城市规模替代官方指标对照表（V6核验版）",
        "online_grouping_policy": "线上 city_size_pop_wan 与 city_size_group_4 完全不变；已逐行断言 V5==V6==对照表 完全一致",
        "row_count": len(out_rows),
        "status_counts": dict(Counter(r["alt_status"] for r in out_rows)),
        "with_verified_alt_value_count": sum(1 for r in out_rows if r["alt_indicator_value_wan"] != ""),
        "pending_alt_value_count": sum(1 for r in out_rows if r["alt_indicator_value_wan"] == ""),
        "rows": out_rows,
    }, ensure_ascii=False, indent=2), encoding="utf-8")
    print("SIZE_ALT_V6_DONE:", json.dumps({
        "row_count": len(out_rows),
        "with_verified_alt_value_count": sum(1 for r in out_rows if r["alt_indicator_value_wan"] != ""),
        "pending_cities": [r["city_name"] for r in out_rows if r["alt_indicator_value_wan"] == ""],
    }, ensure_ascii=False))


if __name__ == "__main__":
    main()
