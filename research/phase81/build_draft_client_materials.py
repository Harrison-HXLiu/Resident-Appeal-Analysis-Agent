#!/usr/bin/env python3
"""Build DRAFT client-facing Excel workbooks for Phase 8.1 (clearly marked draft, not final acceptance).
Uses only aggregate tables/phrases from Phase 8.1 preliminary outputs; no raw resident text.
"""
from __future__ import annotations

import csv
import json
from pathlib import Path

import pandas as pd
from openpyxl import Workbook
from openpyxl.styles import Alignment, Border, Font, PatternFill, Side
from openpyxl.utils import get_column_letter

ACTIVE81 = Path(__file__).resolve().parents[3]
PROJECT = ACTIVE81.parents[1]
OUT = PROJECT / "03_DELIVERY/RADS_PHASE81/07_DRAFT_CLIENT_MATERIALS"
OUT.mkdir(parents=True, exist_ok=True)
DRAFT = "草稿·非最终验收（DRAFT_NOT_FINAL）；数据为阶段性 AI 辅助初步结果，非人工金标；正式结论与标签调整由甲方确认。"

HEAD_FILL = PatternFill("solid", fgColor="333333")
HEAD_FONT = Font(name="微软雅黑", size=10, bold=True, color="FFFFFF")
BODY_FONT = Font(name="微软雅黑", size=9.5)
DRAFT_FONT = Font(name="微软雅黑", size=10, bold=True, color="9C0006")
THIN = Side(style="thin", color="D9D9D9")
BORDER = Border(left=THIN, right=THIN, top=THIN, bottom=THIN)


def style_sheet(ws, widths=None, freeze="A2", autofilter=True, wrap_cols=None):
    if ws.max_row >= 1:
        for c in range(1, ws.max_column + 1):
            cell = ws.cell(row=1, column=c)
            cell.fill = HEAD_FILL; cell.font = HEAD_FONT
            cell.alignment = Alignment(horizontal="center", vertical="center", wrap_text=True)
        ws.row_dimensions[1].height = 28
    for r in range(2, ws.max_row + 1):
        for c in range(1, ws.max_column + 1):
            cell = ws.cell(row=r, column=c)
            cell.font = BODY_FONT; cell.border = BORDER
            cell.alignment = Alignment(vertical="top", wrap_text=(wrap_cols is None or c in wrap_cols))
    if widths:
        for i, w in enumerate(widths, 1):
            ws.column_dimensions[get_column_letter(i)].width = w
    if freeze:
        ws.freeze_panes = freeze
    if autofilter and ws.max_row >= 2:
        ws.auto_filter.ref = f"A1:{get_column_letter(ws.max_column)}{ws.max_row}"


def add_df_sheet(wb, name, df, widths=None, wrap_cols=None, freeze="A2"):
    ws = wb.create_sheet(name)
    ws.append(list(df.columns))
    for row in df.itertuples(index=False):
        ws.append(["" if (isinstance(v, float) and pd.isna(v)) else (v.item() if hasattr(v, "item") else v) for v in row])
    style_sheet(ws, widths=widths, wrap_cols=wrap_cols, freeze=freeze)
    return ws


def add_note_sheet(wb, title, notes):
    ws = wb.active; ws.title = "说明"
    ws.append([title]); ws["A1"].font = Font(name="微软雅黑", size=13, bold=True)
    ws.append(["状态", DRAFT]); ws["B2"].font = DRAFT_FONT; ws["B2"].alignment = Alignment(wrap_text=True, vertical="top")
    ws.append([])
    for n in notes:
        ws.append([n])
        ws.cell(row=ws.max_row, column=1).alignment = Alignment(wrap_text=True, vertical="top")
        ws.cell(row=ws.max_row, column=1).font = BODY_FONT
    ws.column_dimensions["A"].width = 28; ws.column_dimensions["B"].width = 110
    ws["A2"].alignment = Alignment(wrap_text=True, vertical="top"); ws.row_dimensions[2].height = 42
    for r in range(4, ws.max_row + 1):
        ws.row_dimensions[r].height = 30
    return ws


def load_json(p): return json.load(open(p, encoding="utf-8"))
def load_csv(p, **kwargs): return pd.read_csv(p, **kwargs)


def main():
    tax = load_json(ACTIVE81 / "02_taxonomy/TAXONOMY_V01.json")
    S12 = ACTIVE81 / "07_empirical/study12_full100k"
    s1 = load_json(S12 / "STUDY1_COVERAGE_S80K.json")
    s2 = load_json(S12 / "STUDY2_DISTRIBUTION_S80K.json")
    s1p = load_json(S12 / "STUDY1_COVERAGE_P20K.json")
    s2p = load_json(S12 / "STUDY2_DISTRIBUTION_P20K.json")
    s12sum = load_json(S12 / "STUDY12_FULL100K_SUMMARY.json")
    s1rev = load_json(ACTIVE81 / "07_empirical/study1_review_v1/STUDY1_TRIAGE_REVIEW_V1.json")
    e3 = load_json(ACTIVE81 / "07_empirical/study3_expanded_100k/STUDY3_EXPANDED_V1.json")
    m3 = load_json(ACTIVE81 / "07_empirical/study3_full100k_matrix/STUDY3_FULL100K_MULTI_ISSUE_MATRIX_V1.json")
    e3_pairs = load_csv(ACTIVE81 / "07_empirical/study3_expanded_100k/STUDY3_EXPANDED_WITHIN_L1_PAIRS.csv")
    a2c = load_json(ACTIVE81 / "07_empirical/attr_consistency_v1/ATTR_AI_CONSISTENCY_V1.json")
    a2c_rg = a2c["by_sampling_group"].get("WITH_REPLY_TEXT", {}).get("response_mode_exact_set", 0.0)
    obr = load_json(ACTIVE81 / "07_empirical/study2_overbroad_review/STUDY2_OVERBROAD_REVIEW_V1.json")
    s4x = load_json(ACTIVE81 / "07_empirical/study4_expanded_100k/STUDY4_OPEN_TOPICS_EXPANDED_V1.json")
    ea = load_json(ACTIVE81 / "07_empirical/error_analysis_holdout533/ERROR_ANALYSIS_V2EXPAND_HOLDOUT533_V1.json")
    rca = load_json(ACTIVE81 / "05_attributes/raw_category_audit/ATTRIBUTE_RAW_CATEGORY_AUDIT_V1.json")
    f100 = load_json(ACTIVE81 / "00_control/remote_evidence/full100k/full100k_v2_summary.json")
    s3 = load_json(ACTIVE81 / "07_empirical/study3_v2/STUDY3_OVERLAP_V1.json")
    s4 = load_json(ACTIVE81 / "07_empirical/study4_v2m/STUDY4_OPEN_TOPICS_V1.json")
    s5 = load_json(ACTIVE81 / "07_empirical/study5_v2/STUDY5_HIERARCHY_V1.json")
    attr = load_json(ACTIVE81 / "00_control/remote_evidence/ATTR_AI_full1200.json")
    rt = load_json(ACTIVE81 / "05_attributes/RESPONSE_TIME_AUDIT_V1.json")
    l2_dist = load_csv(S12 / "STUDY2_L2_DISTRIBUTION_S80K.csv")
    l1_dist = load_csv(S12 / "STUDY2_L1_DISTRIBUTION_S80K.csv")
    l2_dist_p = load_csv(S12 / "STUDY2_L2_DISTRIBUTION_P20K.csv")
    l1_dist_p = load_csv(S12 / "STUDY2_L1_DISTRIBUTION_P20K.csv")
    city_l1 = load_csv(S12 / "STUDY2_CITY_L1_SHARE_S80K.csv", index_col=0)
    city_top = load_csv(S12 / "STUDY2_CITY_TOP20_L2_SHARE_S80K.csv", index_col=0)
    city_sum = load_csv(S12 / "STUDY2_CITY_SUMMARY_S80K.csv")
    spatial = load_csv(S12 / "STUDY2_SPATIAL_CONCENTRATION_S80K.csv")
    s3_pairs = load_csv(ACTIVE81 / "07_empirical/study3_v2/STUDY3_WITHIN_L1_OVERLAP_PAIRS.csv")
    s5_pairs = load_csv(ACTIVE81 / "07_empirical/study5_v2/STUDY5_L1_BOUNDARY_PAIRS.csv")
    s5_cross_p = ACTIVE81 / "07_empirical/study5_v2/STUDY5_NEW_CROSS_L1_MULTI_ISSUE.csv"
    s5_cross = load_csv(s5_cross_p) if s5_cross_p.exists() else None
    s4_pq = ACTIVE81 / "07_empirical/study4_v2m/STUDY4_OPEN_TOPICS.parquet"
    s4_new = pd.read_parquet(s4_pq) if s4_pq.exists() else None
    plat = load_csv(ACTIVE81 / "05_attributes/RESPONSE_TIME_BY_PLATFORM.csv").head(30)
    cov_l1 = pd.DataFrame(s1["per_l1"])
    cov_l1_p = pd.DataFrame(s1p["per_l1"])

    # ---------- Workbook 1: taxonomy ----------
    wb = Workbook()
    add_note_sheet(wb, "居民政策诉求主题标签体系（V0.1 实证基线）— 草稿", [
        "结构：18 个一级领域 / 158 个二级事项 / 0 个三级标签；T001–T160 为稳定内部 ID，原表未使用 T022、T028。",
        "一级确认：L01 稳定 ID 保留，名称统一为“住房及服务”；其余一级不变。",
        "二级标签以《居民政策诉求主题标签体系 V0.1.xlsx》为固定实证研究基线；本工作簿为标签清单草稿，可直接编辑/筛选。",
        "本文件为草稿版，最终版须结合甲方确认及完整实证结果发布；不含模型名称、工程状态等内部信息于标签正文。",
    ])
    add_df_sheet(wb, "一级标签", pd.DataFrame([{"一级ID": x["l1_id"], "一级标签": x["l1_name"], "二级数": x["l2_count"]} for x in tax["l1"]]), widths=[10, 26, 10])
    l2_rows = [{"二级ID": x["l2_id"], "一级ID": x["l1_id"], "一级标签": x["l1_name"], "二级事项": x["l2_name"], "定义与纳入范围": x["definition"],
                "排除或转判范围": x["exclusion_or_transfer"], "边界规则编号": x["boundary_rule_ids"], "处理方式": x["handling"], "实证状态": x["empirical_status"]} for x in tax["l2"]]
    add_df_sheet(wb, "二级标签", pd.DataFrame(l2_rows), widths=[9, 8, 20, 24, 50, 44, 12, 16, 18], wrap_cols={4, 5, 6})
    add_df_sheet(wb, "分类边界", pd.DataFrame(tax["boundary_rules"]), widths=[8, 22, 12, 34, 16, 26, 30])
    wb.save(OUT / "DRAFT_01_居民政策诉求主题标签体系_V0.1.xlsx")

    # ---------- Workbook 2: empirical evaluation data ----------
    wb = Workbook()
    add_note_sheet(wb, "二级标签评估数据与图表 — 草稿", [
        "全量样本：100,000 条真实留言 = 城市分层样本 80,000 条（45 城，每城约 1,777 条，S80K）+ 专项补样 20,000 条（304 城，P20K）；两层分别统计，均不代表全国自然比例。本工作簿“覆盖性统计/一级分布/二级分布/城市*”默认展示 S80K 分层样本，并另列 P20K 专项补样工作表；混合 10 万总体仅作描述性汇总。",
        "分类结果来自覆盖扩展 v2 适配器（训练覆盖 132/158 个二级，含 46 个类别的 AI 候选确认伪标签，非人工金标）；全量 10 万条受约束推理解析率与层级合法率 100%，端到端吞吐 6.63 条/秒，GPU 加权平均利用率 89.18%，峰值显存 27.59 GiB。",
        "置信度与校准为研究候选，非行政标准。实验一另附 1,000 条 AI 辅助独立复核（基座模型可见原预测标签；非人工金标，非总体比例样本）：正常匹配 83.3%、二级未覆盖 14.5%（其中 42 条提示同属一级内有更合适二级、103 条无同属二级可选）、边界歧义 1.1%、多主题 0.8%、信息不足 0.3%，一级判断正确率 95.7%。",
        "实验三基于 300 条基础 AI 标注 + 1,000 条低置信富集扩展同事项歧义标注（alt 9.6%；低置信 12.8% / 较高置信 6.4%；多主题 6.6%；80 对）+ 全量 10 万条次要议题跨一级组合矩阵（2,445 行跨一级、113 对；模型次要议题≠同事项歧义）；实验四基于 225 条基础 + 990 条扩展开放归纳（v2 类别级提示词；NEW 11.8%）；实验五复用 Phase 7.3 698 条模型辅助复核 + 新样本跨一级次要议题（v2 适配器）；另附 v2expand 错误分析（AI 参考 holdout533：跨一级 50.9%、同二级内 49.1%，政务/城市管理/教育误判最高）。",
        "全部为阶段性 AI 辅助初步证据，非人工金标；最终结论与标签调整由甲方确认。",
    ])
    add_df_sheet(wb, "覆盖性统计", cov_l1, widths=[8, 20, 8, 10, 12, 12, 14, 12, 14, 12, 14, 14])
    add_df_sheet(wb, "覆盖性统计P20K", cov_l1_p, widths=[8, 20, 8, 10, 12, 12, 14, 12, 14, 12, 14, 14])
    big_classes = s2["potential_overbroad_l2_flags"]["classes"]
    summary_rows = [
        {"指标": "全量推理样本量", "数值": f100["rows"]}, {"指标": "全量分片完整(10/10)", "数值": f100["complete_100k"]},
        {"指标": "全量解析成功率", "数值": f100["parse_rate"]}, {"指标": "全量层级合法率", "数值": f100["legal_l2_rate"]},
        {"指标": "全量端到端吞吐(条/秒)", "数值": f100["samples_per_s_end_to_end"]}, {"指标": "全量生成吞吐(条/秒)", "数值": f100["samples_per_s_generation"]},
        {"指标": "GPU加权平均利用率(%)", "数值": f100["gpu_mean_util_pct_weighted"]}, {"指标": "峰值显存(GiB)", "数值": f100["peak_alloc_gib_max"]},
        {"指标": "S80K 分层样本量", "数值": s2["sample"]["n"]}, {"指标": "S80K 城市数", "数值": s2["sample"]["cities"]},
        {"指标": "S80K 解析成功率", "数值": s1["parse_ok_rate"]}, {"指标": "S80K 层级合法率", "数值": s1["legal_l2_rate"]},
        {"指标": "S80K 低置信条数(mean logprob<-0.05)", "数值": s1["low_confidence_triage"]["low_conf_rows"]},
        {"指标": "S80K 低置信比例", "数值": s1["low_confidence_triage"]["low_conf_rate"]},
        {"指标": "S80K 带次要议题条数", "数值": s1["secondary_triage"]["rows_with_secondary"]},
        {"指标": "S80K 带次要议题比例", "数值": s1["secondary_triage"]["rate"]},
        {"指标": "S80K 活跃二级类别数", "数值": s2["l2_active_classes"]}, {"指标": "体系二级总数", "数值": s2["l2_taxonomy_classes"]},
        {"指标": "S80K 零支持二级数", "数值": s2["l2_zero_support_classes"]}, {"指标": "S80K 低频(1-3条)二级数", "数值": s2["l2_low_support_le3_classes"]},
        {"指标": "S80K 可能过宽筛查数", "数值": len(big_classes)},
        {"指标": "P20K 专项补样量", "数值": s2p["sample"]["n"]}, {"指标": "P20K 城市数", "数值": s2p["sample"]["cities"]},
        {"指标": "P20K 低置信比例", "数值": s1p["low_confidence_triage"]["low_conf_rate"]},
        {"指标": "P20K 带次要议题比例", "数值": s1p["secondary_triage"]["rate"]},
        {"指标": "P20K 活跃二级类别数", "数值": s2p["l2_active_classes"]}, {"指标": "P20K 零支持二级数", "数值": s2p["l2_zero_support_classes"]},
        {"指标": "AI复核样本量", "数值": s1rev["sample"]["n"]}, {"指标": "AI复核 正常匹配", "数值": s1rev["triage_rates_among_parsed"]["NORMAL_MATCH"]},
        {"指标": "AI复核 二级未覆盖", "数值": s1rev["triage_rates_among_parsed"]["L2_UNCOVERED"]},
        {"指标": "AI复核 二级未覆盖-同属一级有更合适二级", "数值": s1rev["uncovered_breakdown"]["with_alt_existing_l2"]},
        {"指标": "AI复核 二级未覆盖-无同属二级可选", "数值": s1rev["uncovered_breakdown"]["without_alt"]},
        {"指标": "AI复核 边界歧义", "数值": s1rev["triage_rates_among_parsed"]["BOUNDARY_AMBIGUOUS"]},
        {"指标": "AI复核 多主题", "数值": s1rev["triage_rates_among_parsed"]["MULTI_TOPIC"]},
        {"指标": "AI复核 信息不足", "数值": s1rev["triage_rates_among_parsed"]["INSUFFICIENT_INFO"]},
        {"指标": "AI复核 一级判断正确率", "数值": s1rev["l1_correct_rate_among_reviewed"]},
    ]
    add_df_sheet(wb, "评估总览", pd.DataFrame(summary_rows), widths=[44, 20])
    tri_rows = []
    for cat, cnt in s1rev["triage_counts"].items():
        tri_rows.append({"分组": "总体(1,000)", "类别": cat, "条数": cnt, "比例": cnt / s1rev["sample"]["n"]})
    for band, d in s1rev["by_conf_band"].items():
        bn = sum(d.values())
        for cat, cnt in d.items():
            tri_rows.append({"分组": f"置信度带 {band} (n={bn})", "类别": cat, "条数": cnt, "比例": cnt / bn})
    add_df_sheet(wb, "实验一AI复核", pd.DataFrame(tri_rows), widths=[36, 24, 10, 12])
    add_df_sheet(wb, "一级分布", l1_dist, widths=[8, 22, 8, 12, 10, 10, 10, 18, 12, 12, 12, 14, 12])
    add_df_sheet(wb, "二级分布", l2_dist, widths=[8, 20, 8, 24, 8, 12, 12, 10, 14, 12, 14])
    add_df_sheet(wb, "一级分布P20K", l1_dist_p, widths=[8, 22, 8, 12, 10, 10, 10, 18, 12, 12, 12, 14, 12])
    add_df_sheet(wb, "二级分布P20K", l2_dist_p, widths=[8, 20, 8, 24, 8, 12, 12, 10, 14, 12, 14])
    ws = wb.create_sheet("城市一级占比")
    ws.append(["城市"] + list(city_l1.columns))
    for idx, row in city_l1.iterrows():
        ws.append([idx] + [round(float(v), 4) for v in row.tolist()])
    style_sheet(ws, widths=[16] + [9] * len(city_l1.columns))
    ws = wb.create_sheet("城市Top20二级占比")
    ws.append(["城市"] + list(city_top.columns))
    for idx, row in city_top.iterrows():
        ws.append([idx] + [round(float(v), 4) for v in row.tolist()])
    style_sheet(ws, widths=[16] + [9] * len(city_top.columns))
    add_df_sheet(wb, "城市摘要", city_sum, widths=[12, 8, 12, 10, 12, 10, 10, 22, 12, 12, 16, 10, 14, 2])
    add_df_sheet(wb, "空间集中度", spatial, widths=[10, 26, 8, 8, 10, 14, 16, 16, 18, 16, 16])
    # overlap
    add_df_sheet(wb, "重叠标注汇总", pd.DataFrame([
        {"指标": "标注样本数", "数值": s3["n"]}, {"指标": "城市数", "数值": s3["cities"]}, {"指标": "解析率", "数值": s3["parse_ok_rate"]},
        {"指标": "存在同事项合理替代候选条数", "数值": s3["rows_with_alt_candidates"]}, {"指标": "替代候选比例", "数值": s3["alt_candidate_rate"]},
        {"指标": "多主题=是条数", "数值": s3["multi_issue_yes"]}, {"指标": "多主题比例", "数值": s3["multi_issue_yes_rate"]},
        {"指标": "一级内重叠对数", "数值": s3["within_l1_pairs"]},
    ]), widths=[34, 16])
    add_df_sheet(wb, "一级内重叠对", s3_pairs, widths=[8, 20, 10, 22, 10, 22, 12, 18, 14])
    e3_rows = []
    for band_name, d in [("总体(1,000)", e3["overall"]), ("低置信组(500)", e3["by_conf_band"]["low"]), ("较高置信组(500)", e3["by_conf_band"]["high"])]:
        e3_rows.append({"分组": band_name, **d})
    add_df_sheet(wb, "重叠扩展汇总", pd.DataFrame(e3_rows), widths=[16, 8, 12, 16, 14, 12, 14, 16, 14])
    add_df_sheet(wb, "一级内重叠对扩展", e3_pairs, widths=[8, 20, 10, 22, 10, 22, 12, 12, 12, 18, 14])
    add_df_sheet(wb, "跨一级次要组合Top", pd.DataFrame(m3["top_cross_l1"]), widths=[8, 18, 8, 20, 10, 18, 18, 8, 8])
    add_df_sheet(wb, "一级内次要组合Top", pd.DataFrame(m3["top_within_l1_secondary"]), widths=[8, 22, 8, 22, 8, 10, 18, 8, 8])
    # open topics
    add_df_sheet(wb, "开放主题v2高频", pd.DataFrame([{"开放类别": x["open_theme"], "出现次数": x["count"], "主要预测一级": json.dumps(x["top_pred_l1"], ensure_ascii=False)} for x in s4["stage_a"]["top_themes"]]), widths=[26, 10, 28])
    add_df_sheet(wb, "开放主题v2映射", pd.DataFrame([
        {"指标": "开放归纳样本数", "数值": s4["sample"]["n"]}, {"指标": "开放短语总数", "数值": s4["stage_a"]["total_phrases"]},
        {"指标": "互异类别数", "数值": s4["stage_a"]["distinct_themes"]}, {"指标": "映射到现有二级", "数值": s4["stage_b"]["mapped_to_v01"]},
        {"指标": "NEW 候选", "数值": s4["stage_b"]["new"]}, {"指标": "现有标签映射率", "数值": s4["stage_b"]["mapped_rate_among_parsed"]},
    ]), widths=[28, 16])
    add_df_sheet(wb, "开放主题扩展Top", pd.DataFrame([{"开放类别": x["open_theme"], "出现次数": x["count"], "主要预测一级": json.dumps(x["top_pred_l1"], ensure_ascii=False)} for x in s4x["stage_a"]["top_themes"]]), widths=[26, 10, 28])
    add_df_sheet(wb, "误差分析-一级混淆", pd.DataFrame(ea["top_l1_confusions"]), widths=[8, 20, 8, 20, 8])
    add_df_sheet(wb, "误差分析-二级混淆", pd.DataFrame(ea["top_l2_confusions"]), widths=[8, 24, 8, 24, 8, 8])
    # hierarchy
    add_df_sheet(wb, "层级边界复核", pd.DataFrame([{"一级对": x["l1_pair"], "一级A": x["l1_a_name"], "一级B": x["l1_b_name"], "复核条数": x["n"], "歧义条数": x["ambiguous_count"], "歧义率": x["ambiguous_rate"], "多主题条数": x["multi_count"], "主要理由": json.dumps(x["top_reasons"], ensure_ascii=False)[:180]} for x in s5["top_boundary_pairs"]]), widths=[14, 18, 18, 10, 10, 10, 10, 60])
    if s5_cross is not None:
        add_df_sheet(wb, "跨一级多主题组合", s5_cross, widths=[8, 20, 8, 20, 14])
    wb.save(OUT / "DRAFT_02_二级标签评估数据与图表.xlsx")

    # ---------- Workbook 3: improvement suggestions (research leads only) ----------
    wb = Workbook()
    add_note_sheet(wb, "二级标签完善建议清单 — 草稿（研究线索，非最终调整）", [
        "本清单仅汇总实证研究中的筛查线索与待复核项，不构成标签增删合并结论；一切调整以甲方最终确认为准。",
        "所有证据为阶段性 AI 辅助初步结果；标注为“待复核”的条目均有证据不足或模型覆盖限制。",
        "证据来源：全量100K S80K/P20K 分布、实验一AI语义复核（1,000条）、Wave12过宽类内部结构AI复核（8类×40条）、Wave13实验三扩展同事项歧义标注（1,000条，alt 9.6%）、实验四开放归纳、实验五698条复核；均为AI辅助/模型统计，非人工金标。",
    ])
    overbroad = pd.DataFrame([{
        "一级ID": x["l1_id"], "一级": x["l1_name"], "二级ID": x["l2_id"], "二级事项": x["l2_name"], "样本数": x["count"],
        "占全部有效": round(x["share_of_all_valid"], 4), "占所属一级": round(x["share_within_l1"], 4),
        "建议类型": "颗粒度复核（可能过宽）", "证据说明": f"全量10万之 S80K 分层样本内 count={x['count']} 且占所属一级 {x['share_within_l1']*100:.1f}%；需检查内部是否含多个独立议题（AI 初步筛查）",
        "内部结构AI复核(抽40条)": (f"在范围内 {obr['classes'][x['l2_id']]['in_scope_rate']*100:.1f}%（{obr['classes'][x['l2_id']]['scope_counts'].get('否', 0)} 条范围外）；互异子短语 {obr['classes'][x['l2_id']]['distinct_subissues']}（未同义合并，仅上限）" if x["l2_id"] in obr["classes"] else ""),
        "处理建议": "待复核：优先做内部议题结构与边界人工复核，暂不拆分"
    } for x in s2["potential_overbroad_l2_flags"]["classes"]])
    add_df_sheet(wb, "可能过宽待复核", overbroad, widths=[8, 18, 8, 22, 8, 10, 12, 18, 42, 32])
    zero_low = []
    zero_ids = {x["l2_id"] for x in s2["zero_support_l2"]}
    for x in l2_dist.to_dict("records"):
        if x["count"] == 0:
            zero_low.append({"一级ID": x["l1_id"], "一级": x["l1_name"], "二级ID": x["l2_id"], "二级事项": x["l2_name"], "样本数": 0, "状态": "零支持",
                             "建议类型": "覆盖复核（当前分类模型无训练支持）", "处理建议": "待复核：补充真实标注后再评估，不能据此判定应删除；需人工核验定义与语料支持"})
        elif x["count"] <= 3:
            zero_low.append({"一级ID": x["l1_id"], "一级": x["l1_name"], "二级ID": x["l2_id"], "二级事项": x["l2_name"], "样本数": x["count"], "状态": "低频(1-3条)",
                             "建议类型": "低频复核", "处理建议": "待复核：核查研究价值与真实语料支持，不以类别均衡为目标"})
    add_df_sheet(wb, "零支持与低频", pd.DataFrame(zero_low), widths=[8, 18, 8, 22, 8, 12, 26, 52])
    if s4_new is not None:
        new_df = s4_new[s4_new["mapped_status"] == "NEW"][["sample_id", "city", "open_phrases", "open_reason", "mapped_status"]].copy()
        new_df.columns = ["样本ID", "城市", "开放类别短语", "开放归纳依据", "映射状态"]
        new_df["建议类型"] = "潜在新增/扩展定义线索（AI 开放归纳）"
        new_df["处理建议"] = "待复核：同义合并后由人工判断为新类、现有类扩展定义或个案噪声；不直接新增标签"
        add_df_sheet(wb, "新增主题候选线索", new_df, widths=[10, 12, 30, 42, 12, 28, 60])
    ppt = pd.DataFrame([{"一级对": x["l1_pair"], "一级A": x["l1_a_name"], "一级B": x["l1_b_name"], "复核条数": x["n"], "歧义条数": x["ambiguous_count"], "歧义率": round(x["ambiguous_rate"], 4), "线索": "边界复核优先", "处理建议": "待复核：形成有真实文本证据的归属规则"} for x in s5["top_boundary_pairs"][:20]])
    add_df_sheet(wb, "一级边界复核线索", ppt, widths=[14, 18, 18, 10, 10, 10, 16, 40])
    ov_src = e3_pairs.sort_values("co_occurrence_count", ascending=False).head(40).to_dict("records")
    ov = pd.DataFrame([{"一级": x["l1_name"], "二级A": f"{x['l2_a']} {x['l2_a_name']}", "二级B": f"{x['l2_b']} {x['l2_b_name']}", "同事项重叠次数": x["co_occurrence_count"], "低置信": x["low_conf_count"], "较高置信": x["high_conf_count"], "子集分母": x["denominator_primary_count_in_subset"], "比例": round(x["rate_among_primary_rows"], 4) if x.get("rate_among_primary_rows") is not None else None, "处理建议": "待复核：核查定义是否重叠/歧义（扩展1,000条AI零样本标注，非人工金标）"} for x in ov_src])
    add_df_sheet(wb, "二级重叠线索", ov, widths=[18, 22, 22, 10, 8, 8, 8, 8, 40])
    wb.save(OUT / "DRAFT_03_二级标签完善建议清单.xlsx")

    # ---------- Workbook 4: four-dim attributes ----------
    wb = Workbook()
    add_note_sheet(wb, "居民诉求四维属性分类体系 — 草稿", [
        "四维：诉求性质、情感倾向、政府回应效率、政府回应方式；与主题分类独立版本管理。正式取值以甲方最终确认为准。",
        "试标：1,200 条候选样本（45 城、600/300/300 三组）零样本 AI 辅助标注，非人工金标；回应效率为确定性时间字段计算，非模型预测。",
        "不推断居民个人政治态度、心理状态、敏感身份或建立个人画像；不得将投诉直接等同负面。",
        "回应方式仅依据政府回复正文；无回复文本强制“不适用”；承诺措施不等于已解决。",
    ])
    add_df_sheet(wb, "诉求性质规范", pd.DataFrame([
        {"取值": "投诉", "定义": "要求纠正已发生的问题、处理不满意结果或追责整改", "示例": "欠薪要求追讨、噪音扰民要求查处整改、物业乱收费要求退费"},
        {"取值": "咨询", "定义": "询问政策规定、办理流程、材料、条件、标准、时效", "示例": "医保缴费截止时间、不动产证办理材料"},
        {"取值": "建议", "定义": "提出改进方案、政策意见、规划设计建议", "示例": "延长路口绿灯时长、增设公交线路"},
        {"取值": "求助", "定义": "请求政府或部门提供具体帮助、救助或解决现实困难", "示例": "大病临时救助、困难家庭帮扶、就业援助"},
        {"取值": "表扬", "定义": "对部门、工作人员、政策或办理结果表达肯定、感谢、赞扬", "示例": "感谢窗口人员耐心办理、表扬快速修路"},
        {"取值": "举报", "定义": "提供具体违法违规线索，要求依法查处或追责", "示例": "企业偷排污水、违建、干部违纪线索"},
        {"取值": "其他", "定义": "有明确表达目的但无法归入以上类型", "示例": "纯观点陈述、无法归类的综合表达"},
        {"取值": "未知", "定义": "文本无效、截断、过短或意图无法判断", "示例": "空文本、仅标点、无对象"},
    ]), widths=[10, 50, 46])
    add_df_sheet(wb, "情感倾向规范", pd.DataFrame([
        {"取值": "正面", "定义": "对具体事项/服务/政策执行有明确肯定、满意、感谢或赞扬", "示例": "工作人员耐心解释，问题当天解决，非常感谢"},
        {"取值": "中性", "定义": "事实陈述、信息询问或客观描述，无明确正负评价", "示例": "请问今年医保缴费截止到几号？"},
        {"取值": "负面", "定义": "对具体事项/服务/政策执行有明确不满、批评、抱怨或失望", "示例": "楼道垃圾半年没人清，多次反映无人处理，非常失望"},
        {"取值": "混合", "定义": "对同一事项/服务明确同时表达正面与负面评价", "示例": "态度很好，但问题拖了一个月仍未解决"},
        {"取值": "未知", "定义": "信息不足、截断或无法识别评价倾向", "示例": "空文本、无效文本"},
    ]), widths=[10, 54, 46])
    add_df_sheet(wb, "回应方式规范", pd.DataFrame([
        {"取值": "政策解释", "定义": "引用法律法规/政策文件，解释依据、适用条件、办理标准或政策口径", "典型线索": "根据《…办法》第…条，您的情况属于…"},
        {"取值": "转交处理", "定义": "告知已转交/转办/交办其他部门、属地单位或建议向其他机构反映", "典型线索": "已转交区住建局办理、请向市场监管部门咨询"},
        {"取值": "调查核实", "定义": "说明已开展/将开展调查、核查、现场检查或要求补充事实材料", "典型线索": "已安排执法人员现场核查、需提供具体地址以便核实"},
        {"取值": "办理说明", "定义": "说明办理流程、当前阶段、所需材料、受理条件或不能办理的原因/依据", "典型线索": "需先经街道初审，再报区级审批"},
        {"取值": "承诺措施", "定义": "承诺后续采取行动、整改、协调或给出计划/时限，未说明已完成具体处置", "典型线索": "将督促物业限期整改、下一步将会同相关部门研究"},
        {"取值": "已采取措施", "定义": "明确说明已经完成的具体处置、整改、维修、查处、退款、调解等结果", "典型线索": "已修复破损井盖、已责令企业停产整改并立案"},
        {"取值": "其他", "定义": "有回复正文但不属于以上类型（如仅问候、空泛表态）", "典型线索": "您好，感谢您的留言。"},
        {"取值": "未知", "定义": "回复正文缺失/乱码/截断，无法判断", "典型线索": "空回复、乱码"},
        {"取值": "不适用", "定义": "没有可用回复正文（未回复）", "典型线索": "无回复文本"},
    ]), widths=[14, 54, 42])
    vd = rt["valid_duration_pairs"]["duration_summary_nonnegative"]
    eff_rows = [
        {"指标": "分析记录数（去重）", "数值": rt["rows_after_dedup"]}, {"指标": "发布时间覆盖率", "数值": rt["message_time"]["coverage_raw_pct"]},
        {"指标": "回复时间原始覆盖率", "数值": rt["reply_time"]["coverage_raw_pct"]}, {"指标": "无可用回复条数", "数值": rt["reply_time"]["no_usable_reply"]},
        {"指标": "未来日期异常（回复）", "数值": rt["reply_time"]["no_usable_reply_future_anomaly"]},
        {"指标": "负时差条数（剔除）", "数值": rt["valid_duration_pairs"]["negative_duration_rows_excluded"]},
        {"指标": "有效非负时长样本", "数值": vd["n"]}, {"指标": "中位数（天）", "数值": vd["median_days"]}, {"指标": "P75（天）", "数值": vd["p75_days"]},
        {"指标": "P90（天）", "数值": vd["p90_days"]}, {"指标": "1天内回复比例(%)", "数值": vd["within_1d_pct"]}, {"指标": "3天内(%)", "数值": vd["within_3d_pct"]},
        {"指标": "7天内(%)", "数值": vd["within_7d_pct"]}, {"指标": "30天内(%)", "数值": vd["within_30d_pct"]},
        {"指标": "观察截止", "数值": "2026-12-14 23:59:59（库内存在 2027-07-31 等未来日期异常，已单列剔除）"},
    ]
    add_df_sheet(wb, "回应效率方法与基线", pd.DataFrame(eff_rows), widths=[30, 70])
    add_df_sheet(wb, "回应效率平台统计", plat, widths=[34, 10, 12, 12, 12, 12, 12, 14, 14, 12, 12, 12, 12, 12, 12])
    attr_dist = [{"维度": "诉求性质", "取值": k, "篇数/次数": v} for k, v in attr["nature_distribution"].items()] + [{"维度": "情感倾向", "取值": k, "篇数/次数": v} for k, v in attr["sentiment_distribution"].items()] + [{"维度": "回应方式(多标签)", "取值": k, "篇数/次数": v} for k, v in attr["response_mode_top"]]
    add_df_sheet(wb, "属性AI试标分布", pd.DataFrame(attr_dist), widths=[18, 18, 12])
    ct = []
    for sent, d in attr["complaint_as_negative_crosstab"].items():
        for nat, cnt in d.items():
            ct.append({"情感倾向": sent, "诉求性质": nat, "条数": cnt})
    add_df_sheet(wb, "性质x情感交叉", pd.DataFrame(ct), widths=[12, 12, 10])
    add_df_sheet(wb, "试标限制与复核", pd.DataFrame([
        {"事项": "标注来源", "说明": "Qwen3.5-9B 零样本 AI 辅助试标，非人工金标；1,200 条 parse 100%，7.22 条/秒；需人工验证与一致性评价"},
        {"事项": "回应方式不适用", "说明": "289 条判不适用，其中 170 条无回复文本已确定性强制；另有 119 条有回复文本被模型判不适用（短/非实质回复），需人工复核"},
        {"事项": "AI重测一致性（非人工）", "说明": f"改写提示词/选项乱序重测：性质一致率 {a2c['nature']['exact_agreement']*100:.1f}%（κ={a2c['nature']['cohen_kappa']:.2f}）；情感 {a2c['sentiment']['exact_agreement']*100:.1f}%（κ={a2c['sentiment']['cohen_kappa']:.2f}）；回应方式集合完全一致 {a2c['response_mode']['exact_set_agreement']*100:.1f}%（Jaccard {a2c['response_mode']['mean_jaccard']:.2f}）；有回复文本组回应方式一致仅 {a2c_rg*100:.1f}%。AI-AI 非人工一致性；回应方式需细化规则与人工复核。"},
        {"事项": "平台原始类别混合", "说明": f"1,200 条中 raw_category 缺失/UNKNOWN {rca['raw_type_counts']['UNKNOWN']}（46.1%）；有值 {rca['among_rows_with_raw_category']['n_non_unknown']} 条中性质类 68.2%、主题类 26.6%、渠道/其他 5.3%（{rca['distinct_raw_categories_non_unknown']} 种）；41 平台中 {rca['platform_mixing']['platforms_mixing_nature_and_topic']} 个同时混合性质与主题类；性质类与 AI 性质一致率 {rca['nature_like_vs_ai_pass1']['exact_agreement']*100:.1f}%（κ={rca['nature_like_vs_ai_pass1']['cohen_kappa']:.2f}）。保留平台原始类别字段，不直接当诉求性质。"},
        {"事项": "双字段限制", "说明": "现有仓库仅一个回复时间字段，无法区分首次有效回复与最新回复；回应效率为平台回复时间-留言时间"},
        {"事项": "观察窗口", "说明": "以 2026-12-14 为观察截止；近期无回复消息右删失，平台/年份暴露时间不同，跨平台比较需谨慎"},
        {"事项": "正式取值", "说明": "性质/情感/回应方式的正式取值与分类规范以甲方最终确认为准"},
    ]), widths=[18, 110])
    wb.save(OUT / "DRAFT_04_居民诉求四维属性分类体系.xlsx")
    print("DRAFT workbooks written to", OUT)
    for p in sorted(OUT.glob("*.xlsx")):
        print(p.name, p.stat().st_size)


if __name__ == "__main__":
    main()
