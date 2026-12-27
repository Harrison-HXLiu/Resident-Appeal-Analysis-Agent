"""Build independent supplementary annex workbook for four statistical methods x dataset versions (offline, isolated output).

Does NOT touch deliverables/ or any of the 15 core workbooks. Uses small CSVs in data_ref/four_methods_matrix/.
"""
import json
from pathlib import Path

import pandas as pd

W = Path(r"E:\居民政治诉求分析AGENT\02_ACTIVE\phase10_2026_research")
SRC = W / "data_ref" / "four_methods_matrix"
OUT_DIR = W / "outputs" / "post_round2_expansion_20261226" / "prebuilt_annex_candidates"
OUT_DIR.mkdir(parents=True, exist_ok=True)
OUT_X = OUT_DIR / "四套统计方法与多版本敏感性扩展附表.xlsx"

s = json.loads((SRC / "summary_four_methods_and_cities.json").read_text(encoding="utf-8"))
sf_sum = json.loads((SRC / "stat5_source_file_summary.json").read_text(encoding="utf-8")) if (SRC / "stat5_source_file_summary.json").is_file() else {}

readme_rows = [
    ("文件性质", "独立研究补充附表候选（未写入正式 deliverables，供 12-30 统一快照后审核并入）"),
    ("四套统计方法（≠数据集版本）", "①全部留言合并：各城市有标签留言直接汇总求占比；②城市等权：先算各城市内部一级/二级占比再对城市取简单平均（纳入阈值为城市样本>=100条，与既有 s05b 一致）；③固定可比城市面板：仅保留在 2019、2021、2023、2025 四个基准年各有标签样本均>=100 条的同一批城市，观察跨期变化；④质量筛选样本：剔除已确认的 17 个严重非重复异常城市（与既有 s05b 排除清单逐城一致，含三亚、深圳、潮州等）。固定城市权重对照见年度变化三项分解页。"),
    ("六套数据集版本视图（≠统计方法）", "V1 原始历史口径 elig 289（含跨文件重复）；V2 高置信去重代表 289；V2.1E 去重代表候选 289（从 C1 全集按 message_id 一对一对齐筛选，非 C2 子集）；地理修正 C3 V2 代表 289（强证据异地归位后的 city_adcode）；329 扩展 V2 代表；329 扩展 V2.1E 代表候选。主报告对比以原始与 V2 为主，V2.1E 为推荐后续研究候选与敏感性控制（不默认使用 V2.1）。"),
    ("对齐与分母纪律", "全部映射与筛选均按稳定 message_id 进行（V2.1E 映射 4,582,548 行 message_id 唯一性断言通过），绝不在跨文件间按 rid_idx 位置套布尔掩码；主题份额只在 l1/l2 非空记录内部计算，各列分子分母同口径；月度求和=年度求和全部硬断言通过；同比仅使用同年匹配窗口（2024→2025 完整年、2025 M1–M4→2026 M1–M4 共同覆盖窗、2025 M1–M5→2026 M1–M5 同比匹配窗），绝不拿 2026 不完整 H2 数据对比 2025 全年。"),
    ("标签体系说明", "本表主题占比基于历史归档已发布标签 phase41-taxonomy-1.1.0（18 个一级 c01–c18、133 个映射中观测 132 个非空二级，c18s01 为 0 行），与甲方确认的 DeepSeek/正式契约 18 L1 / 158 活跃 L2（T 编码）属于不同体系，不混用。在线新采集候选均为 PENDING_ANNOTATION 未标注记录，未混入本表任何主题份额。"),
    ("基线复现校验", f"住房(c01)四方法基线复现值 {s['baseline_reproduction_check']['repro_values_c01_housing_pct']} vs 既有附表 {s['baseline_reproduction_check']['expected_sheet_values']}，断言通过={s['baseline_reproduction_check']['pass']}"),
    ("非289 5城的来源文件集中度", "；".join(
        f"{cn}第一大源文件占 {d.get('top1_source_file_share_pct_stats_elig')}%（共 {d.get('distinct_source_file_ids')} 个源文件）"
        for cn, d in sf_sum.items()
    ) + "。口径提示：“源文件”指 source_file_id，与 07 表中 platform_key 平台口径不同（单平台占比可达 100% 但源文件可多至 3 个）；逐城源文件 Top15 明细见 09 表。"),
]

with pd.ExcelWriter(OUT_X, engine="openpyxl") as xw:
    pd.DataFrame(readme_rows, columns=["项目", "口径与规则说明"]).to_excel(xw, sheet_name="00 口径与方法说明", index=False)

    vm_rows = []
    for view, meta in s["four_methods_view_metas_compact"].items():
        vm_rows.append({
            "数据集版本视图": view, "有标签样本量N": meta["全部留言合并有标签样本量" if "全部留言合并有标签样本量" in meta else "全部留言合并有标签样本数"],
            "城市等权纳入城市数_>=100": meta["城市等权纳入城市数_>=100有标签"],
            "固定面板纳入城市数": meta["固定面板纳入城市数_2019_2021_2023_2025各>=100"],
            "质量筛选保留城市数": meta["质量筛选保留城市数"],
            "四方法共同Top10二级数_满分10": meta["四方法共同Top10二级事项数_满分10"],
            "四方法共同Top10二级事项": "、".join(meta["四方法共同Top10二级事项"]),
            "二级排名极差中位数": meta["二级事项排名极差中位数"], "二级最大排名极差": meta["二级事项最大排名极差"],
        })
    pd.DataFrame(vm_rows).to_excel(xw, sheet_name="01 六版本四方法元信息", index=False)

    pd.read_csv(SRC / "four_methods_l1_all_versions.csv").to_excel(xw, sheet_name="02 一级主题四方法全量", index=False)
    pd.read_csv(SRC / "four_methods_l2_all_versions.csv").to_excel(xw, sheet_name="03 二级主题四方法全量", index=False)
    pd.read_csv(SRC / "annual_change_direction_4methods_all_versions.csv").to_excel(xw, sheet_name="04 年度方向四方法对比", index=False)
    pd.read_csv(SRC / "annual_decomposition_all_versions.csv").to_excel(xw, sheet_name="05 年度变化三项分解", index=False)
    pd.read_csv(SRC / "sensitivity5_cities_across_versions.csv").to_excel(xw, sheet_name="06 五敏感城市跨版本", index=False)
    pd.read_csv(SRC / "stat5_non289_quality_and_matched_yoy.csv").to_excel(xw, sheet_name="07 五扩展城质量与同比", index=False)
    pd.read_csv(SRC / "stat5_non289_annual.csv").to_excel(xw, sheet_name="08 五扩展城年度分布", index=False)
    pd.read_csv(SRC / "stat5_non289_source_files_top15.csv").to_excel(xw, sheet_name="09 五扩展城来源文件Top15", index=False)
    pd.read_csv(SRC / "city_reconciliation_289_329_337_copy.csv").to_excel(xw, sheet_name="10 337对平与8零单位全表", index=False)

import openpyxl
wb = openpyxl.load_workbook(OUT_X, read_only=True)
names = wb.sheetnames
assert all(len(n) <= 31 for n in names), names
rows_info = {ws.title: ws.max_row for ws in wb.worksheets}
wb.close()
print("ANNEX_BUILT", str(OUT_X), OUT_X.stat().st_size, "sheets:", rows_info)
