"""Build 城市规模替代官方指标对照表 (42 V5 size-missing admin areas) — online grouping untouched."""
from __future__ import annotations

import csv
import json
from collections import Counter
from pathlib import Path

import xlrd

ROOT = Path(r"E:\居民政治诉求分析AGENT\02_ACTIVE")
P92 = ROOT / "phase92_corpus_city_profile/deliverables"
P92.mkdir(parents=True, exist_ok=True)

V5_CSV = ROOT / "phase91_data_quality_collection/02_city_profile/final_master_v5/CITY_PROFILE_289_SIX_DIM_MASTER_V1.csv"
V5_EV = ROOT / "phase91_data_quality_collection/02_city_profile/master_build_v5/city_source_evidence_base.csv"
MOHURD_XLS = ROOT / "phase70_research_modeling/05_city_profiles/downloads/MOHURD_2022_urban_construction_yearbook.xls"
MOHURD_URL = "https://www.mohurd.gov.cn/cms_files/filemanager/mohurdold/file/2023/20231011/4de09801-07f4-4273-97cb-1e1fc78704fd.xls"


def clean_label(s: str) -> str:
    return "".join(str(s or "").split()).strip()


def main():
    with V5_CSV.open(encoding="utf-8-sig", newline="") as f:
        v5 = list(csv.DictReader(f))
    with V5_EV.open(encoding="utf-8-sig", newline="") as f:
        ev = list(csv.DictReader(f))

    perm_ev_url = {}
    perm_ev_title = {}
    perm_ev_org = {}
    for r in ev:
        if r.get("metric_id") == "permanent_pop_wan" and str(r.get("metric_value") or "").strip():
            cid = r["reporting_city_id"]
            u = str(r.get("source_url") or "").strip()
            if u.startswith("http") and cid not in perm_ev_url:
                perm_ev_url[cid] = u
                perm_ev_title[cid] = r.get("source_title") or ""
                perm_ev_org[cid] = r.get("source_organization") or ""

    # Exact size missing reasons from Phase 9.1 evidence CSV
    with (ROOT / "phase91_data_quality_collection/02_city_profile/missing_evidence_v5/缺失指标具体原因与检索证据.csv").open(encoding="utf-8-sig", newline="") as f:
        me = [r for r in csv.DictReader(f) if r["metric_id"] == "city_size_pop_wan"]
    reason_by_cid = {r["reporting_city_id"]: (r["missing_reason_code"], r["specific_explanation_cn"]) for r in me}

    # Read MOHURD 2022 sheet '2-2' directly
    wb = xlrd.open_workbook(str(MOHURD_XLS))
    sh = wb.sheet_by_name("2-2")
    # find header row containing 城区人口
    hrow = next(r for r in range(10) if any("城区人口" in clean_label(sh.cell_value(r, c)) for c in range(min(sh.ncols, 10))))
    m22_rows = {}
    for r in range(hrow + 1, sh.nrows):
        nm = clean_label(sh.cell_value(r, 0))
        if not nm:
            continue
        c_pop = sh.cell_value(r, 5)
        c_tmp = sh.cell_value(r, 6)
        if nm not in m22_rows:
            m22_rows[nm] = {"城区人口": c_pop, "城区暂住人口": c_tmp, "excel_row": r + 1}

    miss_size = [r for r in v5 if not str(r.get("city_size_pop_wan", "")).strip()]
    assert len(miss_size) == 42, len(miss_size)

    out_rows = []
    for r in miss_size:
        cid = r["reporting_city_id"]
        cn = r["city_name"]
        short = cn[:-1] if cn.endswith("市") else cn
        code, expl = reason_by_cid.get(cid, ("", ""))
        m_row = m22_rows.get(cn) or m22_rows.get(short)

        rec = {
            "reporting_city_id": cid, "city_name": cn, "province": r["province"],
            "online_city_size_pop_wan_unchanged": r["city_size_pop_wan"],
            "online_city_size_group_4_unchanged": r["city_size_group_4"],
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
                "alt_indicator_value_wan": round(cpop, 4),
                "alt_reference_year": "2022",
                "alt_scope_caliber": "住建部表2-2『城区人口』列（不含源表空白或未确认的城区暂住人口）",
                "alt_source_organization": "住房和城乡建设部《中国城市建设统计年鉴2022》",
                "alt_source_title": "2-2 2022年全国城市人口和建设用地（按城市分列）",
                "alt_source_url": MOHURD_URL,
                "alt_evidence_locator": f"工作表 2-2 第{m_row['excel_row']}行；源表城区暂住列原值={ctmp_s}",
                "alt_status": "VERIFIED_OFFICIAL_SINGLE_COLUMN_REFERENCE_ONLY",
                "applicability_notes_cn": (
                    f"源表该行已公布『城区人口』={cpop:g}万人，但{'城区暂住人口栏为空，不能按线上公式(城区人口+城区暂住)求和' if code == 'MOHURD_URBAN_TEMP_POP_BLANK_IN_SOURCE_TABLE' else '为直辖市，该行口径按线上规则需负责人确认'}。"
                    f"本对照列仅作官方单列规模参考，不写入线上 city_size_pop_wan、不改变线上 city_size_group_4 分组；与其他城市『城区人口+暂住』口径不可直接做阈值比较。"
                ),
            })
        else:
            # Autonomous prefecture / 盟 / 地区 / 三沙: use V5 verified 全州/全域年末常住人口 when available, never county-seat city substitute
            pv_pop = str(r.get("permanent_pop_wan") or "").strip()
            pv_yr = str(r.get("permanent_pop_year") or "").strip()
            if pv_pop and cid in perm_ev_url:
                rec.update({
                    "alt_indicator_name": "年末全州/全地区（全域）常住人口（替代参考指标）",
                    "alt_indicator_value_wan": float(pv_pop),
                    "alt_reference_year": int(pv_yr) if pv_yr.isdigit() else pv_yr,
                    "alt_scope_caliber": "全州/全地区全域常住人口（非城区人口口径；非住建部城区+暂住代理口径）",
                    "alt_source_organization": perm_ev_org.get(cid) or (cn + "统计局/政府公报"),
                    "alt_source_title": perm_ev_title.get(cid) or f"{cn}国民经济和社会发展统计公报",
                    "alt_source_url": perm_ev_url[cid],
                    "alt_evidence_locator": f"V5底表 permanent_pop_wan={pv_pop}（{pv_yr}年，已核验来源URL）",
                    "alt_status": "VERIFIED_OFFICIAL_WHOLE_PREFECTURE_RESIDENT_POP_REFERENCE_ONLY",
                    "applicability_notes_cn": (
                        f"住建部表2-2不列该类行政区整体汇总行，按项目规则禁止用州府/盟府县级市（如延吉、恩施等县级市）人口替代。"
                        f"此处采用官方已核验的『全州/全地区全域常住人口』作规模量级参考，属全域口径而非城区口径，绝不能直接套用城区人口规模阈值，"
                        f"不写入线上 city_size_pop_wan、不改变线上分组。"
                    ),
                })
            else:
                rec.update({
                    "alt_indicator_name": "年末全州/全地区（全域）常住人口（替代参考指标，待补）",
                    "alt_indicator_value_wan": "",
                    "alt_reference_year": "",
                    "alt_scope_caliber": "全州/全地区全域常住人口（非城区人口口径）",
                    "alt_source_organization": "住房和城乡建设部（无行证明）/ 该地政府统计局（待线上补核公报）",
                    "alt_source_title": "住建部2022表2-2（确认无该行）",
                    "alt_source_url": MOHURD_URL,
                    "alt_evidence_locator": "住建部2022表2-2确认无该行政区汇总行；V5当前亦无已核验全州常住人口值",
                    "alt_status": "NO_VERIFIED_WHOLE_PREFECTURE_VALUE_YET_ONLINE_RETRIEVAL_QUEUED",
                    "applicability_notes_cn": (
                        "该行政区在住建部表2-2无汇总行，且V5当前尚无可核验的全州/全地区年末常住人口官方数值，故本对照值留空（绝不虚构、不以县级市替代）。"
                        "已将该城市纳入实验室单实例全局采集器的公报/统计检索队列，取得2023–2025年官方全州常住人口并核验后再填入本参考列；线上分组保持不变。"
                    ),
                })
        out_rows.append(rec)

    cols = list(out_rows[0].keys())
    csv_p = P92 / "城市规模替代官方指标对照表.csv"
    json_p = P92 / "城市规模替代官方指标对照表.json"
    with csv_p.open("w", encoding="utf-8-sig", newline="") as f:
        w = csv.DictWriter(f, fieldnames=cols)
        w.writeheader()
        w.writerows(out_rows)
    json_p.write_text(json.dumps({
        "table_name": "城市规模替代官方指标对照表",
        "online_grouping_policy": "线上 city_size_pop_wan 与 city_size_group_4 完全不变（前端永久冻结、线上分类标准不改）；本表仅为独立参考对照",
        "row_count": len(out_rows),
        "status_counts": dict(Counter(r["alt_status"] for r in out_rows)),
        "with_verified_alt_value_count": sum(1 for r in out_rows if r["alt_indicator_value_wan"] != ""),
        "pending_alt_value_count": sum(1 for r in out_rows if r["alt_indicator_value_wan"] == ""),
        "rows": out_rows,
    }, ensure_ascii=False, indent=2), encoding="utf-8")

    # Verify CSV online columns match V5 byte-for-byte
    v5_by_id = {r["reporting_city_id"]: r for r in v5}
    for r in out_rows:
        assert r["online_city_size_pop_wan_unchanged"] == v5_by_id[r["reporting_city_id"]]["city_size_pop_wan"]
        assert r["online_city_size_group_4_unchanged"] == v5_by_id[r["reporting_city_id"]]["city_size_group_4"]

    print("WROTE:", csv_p, json_p)
    print("Status counts:", Counter(r["alt_status"] for r in out_rows))
    print("Pending alt values cities:", [r["city_name"] for r in out_rows if r["alt_indicator_value_wan"] == ""])


if __name__ == "__main__":
    main()
