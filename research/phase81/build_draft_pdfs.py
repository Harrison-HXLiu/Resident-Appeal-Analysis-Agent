#!/usr/bin/env python3
"""Generate DRAFT client PDF reports for Phase 8.1 using reportlab + Windows Chinese fonts.
Clearly marked DRAFT_NOT_FINAL on every page; uses only aggregate results no raw resident text.
"""
from __future__ import annotations

import json
from pathlib import Path

import pandas as pd
from reportlab.lib import colors
from reportlab.lib.pagesizes import A4
from reportlab.lib.styles import ParagraphStyle
from reportlab.lib.units import cm
from reportlab.pdfbase import pdfmetrics
from reportlab.pdfbase.ttfonts import TTFont
from reportlab.platypus import BaseDocTemplate, Frame, PageTemplate, Paragraph, Spacer, Table, TableStyle

ACTIVE81 = Path(__file__).resolve().parents[3]
PROJECT = ACTIVE81.parents[1]
OUT = PROJECT / "03_DELIVERY/RADS_PHASE81/07_DRAFT_CLIENT_MATERIALS"
OUT.mkdir(parents=True, exist_ok=True)
pdfmetrics.registerFont(TTFont("SimSun", "C:/Windows/Fonts/simsun.ttc", subfontIndex=0))
pdfmetrics.registerFont(TTFont("SimHei", "C:/Windows/Fonts/simhei.ttf"))
BODY, HEAD = "SimSun", "SimHei"
PAGE_W, PAGE_H = A4
MARGIN = 1.7 * cm
FRAME_W = PAGE_W - 2 * MARGIN
DRAFT_TEXT = "草稿 · 非最终验收（DRAFT_NOT_FINAL）"
title_s = ParagraphStyle("t", fontName=HEAD, fontSize=16.5, leading=24, alignment=1, spaceAfter=8)
sub_s = ParagraphStyle("sub", fontName=BODY, fontSize=9.5, leading=14, alignment=1, textColor=colors.HexColor("#9C0006"), spaceAfter=10)
h1 = ParagraphStyle("h1", fontName=HEAD, fontSize=12, leading=18, spaceBefore=10, spaceAfter=4)
body = ParagraphStyle("b", fontName=BODY, fontSize=9.3, leading=15, firstLineIndent=18, wordWrap="CJK", spaceAfter=3)
bullet = ParagraphStyle("bu", fontName=BODY, fontSize=9.2, leading=14.5, wordWrap="CJK", spaceAfter=2, leftIndent=10)
cell = ParagraphStyle("c", fontName=BODY, fontSize=7.8, leading=11, wordWrap="CJK")
head_s = ParagraphStyle("hs", fontName=HEAD, fontSize=7.8, leading=10.5, alignment=1, wordWrap="CJK")
cap = ParagraphStyle("cap", fontName=BODY, fontSize=7.6, leading=10.5, alignment=1, spaceAfter=6, textColor=colors.HexColor("#555555"))
GRID = colors.HexColor("#D0D0D0"); HBG = colors.HexColor("#EFEFEF")
TS = TableStyle([("GRID", (0, 0), (-1, -1), 0.4, GRID), ("BACKGROUND", (0, 0), (-1, 0), HBG), ("VALIGN", (0, 0), (-1, -1), "TOP"),
                 ("LEFTPADDING", (0, 0), (-1, -1), 3), ("RIGHTPADDING", (0, 0), (-1, -1), 3), ("TOPPADDING", (0, 0), (-1, -1), 2.5), ("BOTTOMPADDING", (0, 0), (-1, -1), 2.5)])


def P(t, s=body): return Paragraph(str(t), s)


def tbl(header, rows, widths):
    data = [[P(h, head_s) for h in header]] + [[P(str(c), cell) for c in r] for r in rows]
    t = Table(data, colWidths=widths, repeatRows=1, hAlign="LEFT"); t.setStyle(TS); return t


def on_page(canv, doc):
    canv.saveState()
    canv.setFont(HEAD, 8.5); canv.setFillColor(colors.HexColor("#9C0006"))
    canv.drawString(MARGIN, PAGE_H - 1.05 * cm, DRAFT_TEXT)
    canv.setFont(BODY, 7.5); canv.setFillColor(colors.HexColor("#666666"))
    canv.drawRightString(PAGE_W - MARGIN, PAGE_H - 1.05 * cm, "RADS Phase 8.1 · 内部研究草稿")
    canv.setStrokeColor(colors.HexColor("#BBBBBB")); canv.setLineWidth(0.4)
    canv.line(MARGIN, PAGE_H - 1.25 * cm, PAGE_W - MARGIN, PAGE_H - 1.25 * cm)
    canv.setFont(BODY, 7.5); canv.setFillColor(colors.HexColor("#777777"))
    canv.drawCentredString(PAGE_W / 2, 0.8 * cm, f"草稿·非最终验收 · 第 {doc.page} 页")
    canv.restoreState()


def build(path, story):
    doc = BaseDocTemplate(str(path), pagesize=A4, leftMargin=MARGIN, rightMargin=MARGIN, topMargin=1.5 * cm, bottomMargin=1.4 * cm,
                          title=path.stem, author="RADS Phase 8.1 Draft")
    frame = Frame(MARGIN, 1.35 * cm, FRAME_W, PAGE_H - 2.9 * cm, id="f", leftPadding=0, rightPadding=0, topPadding=0, bottomPadding=0)
    doc.addPageTemplates([PageTemplate(id="main", frames=[frame], onPage=on_page)])
    doc.build(story)


def main():
    tax = json.load(open(ACTIVE81 / "02_taxonomy/TAXONOMY_V01.json", encoding="utf-8"))
    S12 = ACTIVE81 / "07_empirical/study12_full100k"
    s1 = json.load(open(S12 / "STUDY1_COVERAGE_S80K.json", encoding="utf-8"))
    s2 = json.load(open(S12 / "STUDY2_DISTRIBUTION_S80K.json", encoding="utf-8"))
    s1p = json.load(open(S12 / "STUDY1_COVERAGE_P20K.json", encoding="utf-8"))
    s2p = json.load(open(S12 / "STUDY2_DISTRIBUTION_P20K.json", encoding="utf-8"))
    s1rev = json.load(open(ACTIVE81 / "07_empirical/study1_review_v1/STUDY1_TRIAGE_REVIEW_V1.json", encoding="utf-8"))
    f100 = json.load(open(ACTIVE81 / "00_control/remote_evidence/full100k/full100k_v2_summary.json", encoding="utf-8"))
    obr = json.load(open(ACTIVE81 / "07_empirical/study2_overbroad_review/STUDY2_OVERBROAD_REVIEW_V1.json", encoding="utf-8"))
    hcl = json.load(open(ACTIVE81 / "07_empirical/study4_hidden_cluster_check/STUDY4_HIDDEN_CLUSTER_CHECK_V1.json", encoding="utf-8"))
    e3 = json.load(open(ACTIVE81 / "07_empirical/study3_expanded_100k/STUDY3_EXPANDED_V1.json", encoding="utf-8"))
    m3 = json.load(open(ACTIVE81 / "07_empirical/study3_full100k_matrix/STUDY3_FULL100K_MULTI_ISSUE_MATRIX_V1.json", encoding="utf-8"))
    a2c = json.load(open(ACTIVE81 / "07_empirical/attr_consistency_v1/ATTR_AI_CONSISTENCY_V1.json", encoding="utf-8"))
    pl = a2c["response_mode"]["per_label"]
    a2c_rg = a2c["by_sampling_group"].get("WITH_REPLY_TEXT", {}).get("response_mode_exact_set", 0.0)
    s4x = json.load(open(ACTIVE81 / "07_empirical/study4_expanded_100k/STUDY4_OPEN_TOPICS_EXPANDED_V1.json", encoding="utf-8"))
    ea = json.load(open(ACTIVE81 / "07_empirical/error_analysis_holdout533/ERROR_ANALYSIS_V2EXPAND_HOLDOUT533_V1.json", encoding="utf-8"))
    rca = json.load(open(ACTIVE81 / "05_attributes/raw_category_audit/ATTRIBUTE_RAW_CATEGORY_AUDIT_V1.json", encoding="utf-8"))
    e3top = "、".join(f"{x['l2_a_name']}—{x['l2_b_name']} {x['co_occurrence_count']}" for x in e3["top_within_l1_pairs"][:4])
    m3top = "、".join(f"{x['l1_a_name']}—{x['l1_b_name']} {x['row_count']}" for x in m3["top_cross_l1"][:3])
    s3 = json.load(open(ACTIVE81 / "07_empirical/study3_v2/STUDY3_OVERLAP_V1.json", encoding="utf-8"))
    s4 = json.load(open(ACTIVE81 / "07_empirical/study4_v2m/STUDY4_OPEN_TOPICS_V1.json", encoding="utf-8"))
    s5 = json.load(open(ACTIVE81 / "07_empirical/study5_v2/STUDY5_HIERARCHY_V1.json", encoding="utf-8"))
    ev = json.load(open(ACTIVE81 / "00_control/remote_evidence/EVAL_v2expand_val479_constrained.json", encoding="utf-8"))
    attr = json.load(open(ACTIVE81 / "00_control/remote_evidence/ATTR_AI_full1200.json", encoding="utf-8"))
    rt = json.load(open(ACTIVE81 / "05_attributes/RESPONSE_TIME_AUDIT_V1.json", encoding="utf-8"))
    l1df = pd.read_csv(S12 / "STUDY2_L1_DISTRIBUTION_S80K.csv")
    l2df = pd.read_csv(S12 / "STUDY2_L2_DISTRIBUTION_S80K.csv")
    plat = pd.read_csv(ACTIVE81 / "05_attributes/RESPONSE_TIME_BY_PLATFORM.csv").head(10)
    big = s2["potential_overbroad_l2_flags"]["classes"]
    big_txt = "、".join(f"{x['l2_id']} {x['l2_name']}（占所属一级 {x['share_within_l1']*100:.1f}%）" for x in big[:4])
    rev = s1rev; revn = rev["sample"]["n"]; rc = rev["triage_counts"]
    band_tot = {k: sum(v.values()) for k, v in rev["by_conf_band"].items()}
    band_unc = {k: v.get("L2_UNCOVERED", 0) for k, v in rev["by_conf_band"].items()}
    ptop = s2p["top10_l2"][:3]
    city_rel = pd.read_csv(S12 / "STUDY2_CITY_SUMMARY_S80K.csv")
    city_rel = city_rel[city_rel["reliable_city_estimate"] == True].sort_values("top_l2_share", ascending=False)
    city_txt = "、".join(f"{r['city']} {r['top_l2_share']*100:.1f}%（{r['top_l2_id']}）" for r in city_rel.head(3).to_dict("records"))
    x5 = s5.get("new_sample_cross_l1_multi_issue", {})
    x5_txt = "、".join(f"{p['l1_a_name']}—{p['l1_b_name']} {p['multi_issue_row_count']}" for p in x5.get("top_pairs", [])[:5])
    focus_txt = "；".join(f"{r['l1_a_name']}—{r['l1_b_name']} {r['n']}/{r['ambiguous_count']}" for r in s5["top_boundary_pairs"][:4])

    # ================= PDF 1 =================
    st = [P("二级标签体系实证评估报告", title_s), P("草稿 · 非最终验收版 ｜ 2026-12-15 ｜ 18 个一级领域 / 158 个二级事项", sub_s)]
    st += [P("一、研究目标与标签基线", h1),
           P("以甲方最新《居民政策诉求主题标签体系 V0.1》为固定实证基线（18 个一级领域、158 个二级事项、0 个三级标签；L01 稳定 ID 保留并统一更名为“住房及服务”；T001–T160 为稳定内部 ID，原表未使用 T022、T028），不开展新旧版本对照。围绕覆盖性、分布与颗粒度、重叠性、开放式主题发现、层级合理性五项实验，以真实居民留言检验体系能否完整、清晰、稳定地描述实际诉求。"),
           P("本报告为阶段性草稿：数据来自全量 100,000 条真实留言的分层设计样本（80,000 条 45 城分层 + 20,000 条 304 城专项补样）与 AI 辅助标注，并非人工金标；结论仅作研究线索，不构成正式标签调整，最终二级分类由甲方依据完整实证结果确定。")]
    st += [P("二、数据与评价方法", h1),
           P(f"研究样本：全量 100,000 条真实留言，按设计分为两层分别统计：①城市分层样本 {s2['sample']['n']:,} 条，覆盖 {s2['sample']['cities']} 个城市（每城约 1,777 条，{s2['sample']['provinces']} 个省级地区、{s2['sample']['platforms']} 个平台键）；②专项补样 {s2p['sample']['n']:,} 条，覆盖 {s2p['sample']['cities']} 个城市（{s2p['sample']['provinces']} 个省级地区、{s2p['sample']['platforms']} 个平台键）。两层均非全国自然概率样本，分层配额与补样设计决定其合计比例不代表全国自然分布；41/45 个分层城市仅依赖单一平台，城市差异混入平台来源效应。"),
           P(f"分类与复核：使用 Qwen3.5-9B 监督微调模型（覆盖扩展 v2 适配器；训练覆盖 132/158 个二级，其中 46 个类别使用 AI 候选确认伪标签、非人工金标）对全量 10 万条进行受约束结构化推理（10×10,000 分片；解析率 {f100['parse_rate']*100:.1f}%，层级合法率 {f100['legal_l2_rate']*100:.1f}%；端到端 {f100['samples_per_s_end_to_end']:.2f} 条/秒，峰值显存 {f100['peak_alloc_gib_max']:.2f} GiB，GPU 加权平均利用率 {f100['gpu_mean_util_pct_weighted']:.1f}%）。在 479 条教师验证划分上：一级准确率 {ev['l1_accuracy']:.4f}（Macro-F1 {ev['l1_macro_f1']:.4f}），二级准确率 {ev['l2_accuracy']:.4f}（Macro-F1 {ev['l2_macro_f1']:.4f}），次要议题 F1 {ev['secondary_f1']:.4f}。拒识最低 20% 低置信样本后，接受集约 80% 样本的二级准确率 {ev['confidence_calibration']['reject_lowest_quantile_curves'][2]['l2_accuracy_accepted']:.4f}。"),
           P("方法边界：受约束输出只在 158 个合法二级内选择，无法直接观察“未覆盖、分类边界歧义、信息不足或模型不确定”；低置信与次要议题输出仅作为人工/独立语义复核线索，其他类为零不能证明分类完整。")]
    st += [P("三、实验一：二级标签覆盖性验证（全量 10 万样本 + AI 辅助语义复核）", h1),
           P(f"城市分层样本（80,000 条）：全部 80,000 条均给出合法二级；平均对数概率低于 -0.05 的低置信 {s1['low_confidence_triage']['low_conf_rows']:,} 条（{s1['low_confidence_triage']['low_conf_rate']*100:.2f}%）；带独立次要议题 {s1['secondary_triage']['rows_with_secondary']:,} 条（{s1['secondary_triage']['rate']*100:.2f}%），其中跨一级次要 {s1['secondary_triage']['rows_with_cross_l1_secondary']:,} 条。样本中活跃二级 {s2['l2_active_classes']}/{s2['l2_taxonomy_classes']}，零支持 {s2['l2_zero_support_classes']} 个（v2 训练覆盖 132/158；其余 26 个二级仍无监督训练样本覆盖，属于模型覆盖缺口，而非真实语料中不存在）。专项补样（20,000 条，304 城）：低置信 {s1p['low_confidence_triage']['low_conf_rate']*100:.2f}%、带次要议题 {s1p['secondary_triage']['rate']*100:.2f}%、活跃二级 {s2p['l2_active_classes']}/{s2p['l2_taxonomy_classes']}。"),
           tbl(["一级领域", "样本数", "合法二级率", "低置信率", "带次要议题率", "活跃二级"], [[r["l1_name"], r["n"], (f"{r['legal_l2_rate']*100:.1f}%" if r["legal_l2_rate"] is not None else "—"), (f"{r['low_conf_rate']*100:.1f}%" if r["low_conf_rate"] is not None else "—"), (f"{r['has_secondary_rate']*100:.1f}%" if r["has_secondary_rate"] is not None else "—"), r["active_l2_classes"]] for r in s1["per_l1"]], [4.2 * cm, 1.8 * cm, 2.4 * cm, 2.2 * cm, 2.8 * cm, 2.0 * cm]),
           P("表 1  各一级领域覆盖性初筛（S80K 城市分层样本，n=80,000；分母为该一级样本数）。", cap),
           P(f"独立语义复核线索（AI 辅助，非人工金标）：由基座 Qwen3.5-9B（不加载适配器）对按置信度分层抽取的 {revn:,} 条预测进行零样本复核（低置信 400、中置信 200、高置信 300、带次要议题补抽 100；{rev['sample']['cities']} 城；非总体比例样本）。复核结果：正常匹配 {rc['NORMAL_MATCH']:,} 条（{rc['NORMAL_MATCH']/revn*100:.1f}%），一级明确但二级未覆盖 {rc['L2_UNCOVERED']:,} 条（{rc['L2_UNCOVERED']/revn*100:.1f}%；其中 {rev['uncovered_breakdown']['with_alt_existing_l2']} 条给出同属该一级的更合适二级标签、提示漏判或未训练类，{rev['uncovered_breakdown']['without_alt']} 条无同属二级可选），分类边界歧义 {rc['BOUNDARY_AMBIGUOUS']} 条（{rc['BOUNDARY_AMBIGUOUS']/revn*100:.1f}%），真实多主题 {rc['MULTI_TOPIC']} 条（{rc['MULTI_TOPIC']/revn*100:.1f}%），信息不足 {rc['INSUFFICIENT_INFO']} 条（{rc['INSUFFICIENT_INFO']/revn*100:.1f}%）；一级判断正确率 {rev['l1_correct_rate_among_reviewed']*100:.1f}%。分置信度看，“二级未覆盖”判定在高置信组为 {band_unc['high_ge_-0.02']}/{band_tot['high_ge_-0.02']}（{band_unc['high_ge_-0.02']/band_tot['high_ge_-0.02']*100:.1f}%），中置信组 {band_unc['mid_-0.05_to_-0.02']}/{band_tot['mid_-0.05_to_-0.02']}（{band_unc['mid_-0.05_to_-0.02']/band_tot['mid_-0.05_to_-0.02']*100:.1f}%），低置信组 {band_unc['low_lt_-0.05']}/{band_tot['low_lt_-0.05']}（{band_unc['low_lt_-0.05']/band_tot['low_lt_-0.05']*100:.1f}%）。该复核由模型完成且复核者可见原预测标签，仅作人工复核线索，不构成标签调整依据。")]
    st += [P("四、实验二：分布与颗粒度验证（全量 10 万样本之 S80K 分层样本）", h1),
           P(f"表 2 列出 S80K 分层样本内占比最高的二级标签。全量筛查显示 {len(big)} 个二级满足“count≥max(15, 0.1%有效) 且占所属一级≥30%”的可能过宽线索（如 {big_txt} 等），提示需进一步检查这些类别内部是否包含多个具有独立研究价值的事项。专项补样 P20K（304 城）头部结构为：" + "、".join(f"{x['l2_id']} {x['l2_name']} {x['share_of_all_valid']*100:.2f}%" for x in ptop) + "，与分层样本存在差异，说明城市与平台构成对分布影响明显。"),
           tbl(["一级", "二级事项", "数量", "占全部有效", "占所属一级"], [[r["l1_name"], f"{r['l2_id']} {r['l2_name']}", r["count"], f"{r['share_of_all_valid']*100:.2f}%", f"{r['share_within_l1']*100:.1f}%"] for r in l2df.head(10).to_dict("records")], [4.0 * cm, 5.5 * cm, 1.5 * cm, 2.4 * cm, 2.4 * cm]),
           P("表 2  S80K 分层样本内 Top 10 二级标签分布（非全国比例）。", cap),
           P(f"筛查线索：{len(big)} 个二级满足“count≥max(15, 0.1%有效) 且占所属一级≥30%”的可能过宽条件；低频（1–3 条）{s2['l2_low_support_le3_classes']} 个；零支持 {s2['l2_zero_support_classes']} 个（其中 26 个仍无训练支持）。高低频仅作筛查，不以类别均衡为调整目标。城市层面（S80K，每城 n≥1,700）：{city_txt}，但须结合平台来源差异解读。"),
           P(f"过宽类别内部结构 AI 复核（8 类各抽 40 条 S80K 高置信留言，基座模型按该标签定义归纳子事项并判断是否在范围内；AI 辅助、非人工金标）：总体在定义范围内 {obr['overall']['scope_counts'].get('是', 0)}/{obr['overall']['parsed']}（{obr['overall']['scope_counts'].get('是', 0)/max(1, obr['overall']['parsed'])*100:.1f}%），范围外 {obr['overall']['scope_counts'].get('否', 0)} 条；互异子事项短语 {obr['overall']['distinct_subissues']} 个（未同义合并，仅作上限）。分类别看：T146 社区养老服务仅 {obr['classes']['T146']['in_scope_rate']*100:.1f}% 在范围内（{obr['classes']['T146']['out_of_scope_count']}/40 条为高龄津贴申领、老年人优待证办理、养老资格认证等）、T063 医院服务 {obr['classes']['T063']['in_scope_rate']*100:.1f}%、T143 婚姻登记 {obr['classes']['T143']['in_scope_rate']*100:.1f}%，提示边界或定义范围需优先人工复核；T092 噪音扰民内部可见商业/施工/广场舞等子事项，但须同义合并与人工标注后再判断是否拆分，本轮不据此调整标签。")]
    st += [P("五、实验三：标签重叠性验证（300 条基础 + 1,000 条扩展 AI 标注 + 全量 10 万次要组合矩阵）", h1),
           P(f"在 45 城分层抽取 {s3['n']} 条，对同一具体事项的合理替代二级候选、多主题与歧义原因进行独立标注（不使用 Top2 概率或 Embedding 相似度代替重叠性）。同一事项存在合理替代候选 {s3['rows_with_alt_candidates']} 条（{s3['alt_candidate_rate']*100:.1f}%），多主题=是 {s3['multi_issue_yes']} 条（{s3['multi_issue_yes_rate']*100:.1f}%），一级内重叠对 {s3['within_l1_pairs']} 个。"),
           tbl(["一级", "二级 A", "二级 B", "共现次数", "子集分母", "比例"], [[r["l1_name"], f"{r['l2_a']} {r['l2_a_name']}", f"{r['l2_b']} {r['l2_b_name']}", r["co_occurrence_count"], r["denominator_primary_count_in_subset"], f"{(r['rate_among_primary_rows'] or 0)*100:.1f}%"] for r in s3["top_within_l1_pairs"][:8]], [2.8 * cm, 4.1 * cm, 4.1 * cm, 1.6 * cm, 1.8 * cm, 1.8 * cm]),
           P("表 3  同一事项一级内重叠对（AI 辅助零样本标注，子集较小，需人工复核）。", cap),
           P(f"零样本标注下替代候选率偏低（{s3['alt_candidate_rate']*100:.1f}%，{s3['rows_with_alt_candidates']}/{s3['n']} 条），提示模型对边界重叠判定偏保守或多数留言主诉求单一；该结果用于筛出复核线索，不宜直接推断整体不存在标签重叠，仍需人工标注验证。"),
           P(f"扩展同事项歧义标注（S80K 抽 1,000 条：低置信 500 + 较高置信 500；基座模型零样本，AI 辅助非人工金标；比例非总体估计）：存在合理替代二级候选 {e3['overall']['rows_with_alt_candidates']}/{e3['overall']['n']}（{e3['overall']['alt_candidate_rate']*100:.1f}%，两条候选 {e3['overall']['rows_alt_ge2']} 条）；低置信组 {e3['by_conf_band']['low']['alt_candidate_rate']*100:.1f}% 高于较高置信组 {e3['by_conf_band']['high']['alt_candidate_rate']*100:.1f}%；多主题=是 {e3['overall']['multi_issue_yes']} 条（{e3['overall']['multi_issue_yes_rate']*100:.1f}%）；形成一级内重叠对 {e3['within_l1_pairs']} 个（覆盖 {e3['pred_l1_with_any_alt']} 个一级），主要对：{e3top}。另据全量 10 万条次要议题预测构建跨一级多主题组合矩阵：带任意次要议题 {m3['counts']['rows_with_any_secondary']:,} 行（{m3['counts']['rate_any_secondary']*100:.2f}%），其中跨一级 {m3['counts']['rows_with_cross_l1_secondary']:,} 行（{m3['counts']['rate_cross_l1_secondary']*100:.2f}%）、一级内次要 {m3['counts']['rows_with_within_l1_secondary']:,} 行；跨一级组合 {m3['cross_l1_distinct_pairs']} 对，Top：{m3top}。模型次要标签表示独立附加议题，与同一事项歧义严格区分；逐条歧义线索需人工复核。")]
    st += [P("六、实验四：开放式主题发现（225 条，v2 类别级提示词）", h1),
           P(f"固定分类与开放式发现为两条独立路径：归纳阶段不向模型提供任何现有二级标签名称及定义，要求忽略个案细节提炼可复用议题类别；映射阶段再将类别短语映射回 V0.1 标签或标记 NEW。共归纳 {s4['stage_a']['total_phrases']} 个类别短语、{s4['stage_a']['distinct_themes']} 个互异类别（仍存在同义与长尾单例，需人工合并）。"),
           P(f"映射结果：{s4['stage_b']['mapped_to_v01']}/{s4['sample']['n']}（{s4['stage_b']['mapped_rate_among_parsed']*100:.1f}%）映射到现有二级标签，{s4['stage_b']['new']} 条（{s4['stage_b']['new']*100/s4['sample']['n']:.1f}%）判为 NEW 候选。重复出现的开放类别包括：噪音扰民（3）、公积金转移、虚假宣传、拖欠工资、欠薪讨薪、夜间施工噪音、养老金补缴、公交线路优化、校园周边安全（各 2）。NEW 候选示例：政策更新滞后、国企法务律师申请、农村自建房服务、快递理赔纠纷、财政信息公开、陪护假政策、亲子鉴定咨询、非遗名录查询、特种行业许可等，需人工判断是新类还是现有类的扩展定义。"),
           P("说明：初版个案短句式提示词（245 条短语全部互异、映射 84.9%、34 条 NEW）已归档对照；提示词粒度显著影响开放归纳结果，正式研究需采用类别级归纳并经同义合并与人工语义复核。历史 252 聚类 / 93,637 条向量保留归档，本轮未在计算节点重跑。"),
           P(f"隐藏状态嵌入聚类效度核查（基座模型末层末 token 隐藏状态，仅输入原文、不提供标签；抽 3,000 条 S80K 高置信样本）：KMeans k=30 轮廓系数 {hcl['kmeans_hidden']['30']['silhouette_cosine']:.3f}、NMI(一级) {hcl['kmeans_hidden']['30']['nmi_l1']:.3f}、ARI(一级) {hcl['kmeans_hidden']['30']['ari_l1']:.3f}，10 近邻同一级比例 {hcl['knn10']['l1_neighbor_same_rate']*100:.1f}%（多数类基线 {hcl['knn10']['l1_majority_baseline_share']*100:.1f}%），整体一致性低于字符 n-gram TF-IDF 基线（k=30 NMI {hcl['tfidf_kmeans']['30']['nmi_l1']:.3f}）。结果表明生成模型隐藏状态仅呈局部近邻信号、全局聚类效度偏弱，不能假定其为高质量 Embedding；开放主题发现仍以独立提示词归纳 + 人工同义合并复核为主路径。"),
           P(f"扩展开放归纳（S80K 990 条 = 45 城×22，含原 225 条样本的全部行；同一类别级提示词；AI 辅助非人工金标）：阶段 A 归纳 {s4x['stage_a']['total_phrases']:,} 个短语、{s4x['stage_a']['distinct_themes']:,} 个互异短语（≥3 次 {s4x['stage_a']['themes_ge3']} 个、≥5 次 {s4x['stage_a']['themes_ge5']} 个）；Top：噪音扰民 21、公共设施维护 11、占道经营 10、政府信息公开 9、公积金提取 8、施工扰民 7、拖欠工资 7、欠薪讨薪 7（同义未合并）。阶段 B 映射现有二级 {s4x['stage_b']['mapped_to_v01']}/{s4x['sample']['n']}（{s4x['stage_b']['mapped_rate_among_parsed']*100:.1f}%）、NEW {s4x['stage_b']['new']} 条（{s4x['stage_b']['new']/s4x['sample']['n']*100:.1f}%），与 225 条结果一致；NEW 候选仍需同义合并与人工语义复核。")]
    st += [P("七、实验五：一级与二级层级合理性验证", h1),
           P(f"复用上一轮 698 条结构化复核（模型辅助，非人工金标）：其中 {s5['rows_with_l1_pair_fields']} 条含明确一级候选对，{s5['ambiguous_true_total']} 条判为歧义（占含候选对条目的 {s5['ambiguous_rate_among_rows_with_pair']*100:.1f}%），{s5['multi_true']} 条多主题，共 {s5['distinct_l1_pairs']} 个一级对；其余 {s5['rows_without_explicit_pair']} 条缺明确一级对字段，需新版定向补充。"),
           tbl(["一级对", "复核条数", "歧义条数", "歧义率"], [[r["l1_pair"].replace("↔", "—"), r["n"], r["ambiguous_count"], f"{r['ambiguous_rate']*100:.1f}%"] for r in s5["top_boundary_pairs"][:10]], [5.0 * cm, 2.6 * cm, 2.6 * cm, 2.2 * cm]),
           P("表 4  一级边界复核线索（按复核条数排序）。", cap),
           P(f"重点边界（一级对 n / 歧义数）：{focus_txt}。新版 2,250 条样本另有 {x5.get('rows_with_cross_l1_secondary', 0)} 行给出跨一级独立次要议题（v2 适配器预测），Top 组合：{x5_txt}。")]
    st += [P("八、阶段性结论与完善建议线索（待复核）", h1),
           P(f"（1）覆盖性：26 个二级标签仍无训练覆盖，需补充真实标注后再评价，不宜据此认定应删除；AI 辅助语义复核提示“二级未覆盖”占复核样本 {rc['L2_UNCOVERED']/revn*100:.1f}%，其中 {rev['uncovered_breakdown']['with_alt_existing_l2']} 条提示同属一级内存在更合适二级（漏判/未训练类）、{rev['uncovered_breakdown']['without_alt']} 条无同属二级可选，均需人工复核确认；（2）颗粒度：{len(big)} 个可能过宽二级应优先开展内部议题结构与边界复核，暂不拆分；（3）重叠性：识别出的少量同事项重叠对与边界对需人工复核，形成真实文本证据支撑的归属规则；（4）开放主题：v2 类别级提示词的 NEW 候选需同义合并和人工语义复核；（5）层级边界：住房及服务与城市管理、交通出行与城市管理、城市规划建设与更新与城市管理等为优先复核组合。"),
           P(f"模型错误分析（AI 参考 holdout533，非人工金标）：v2expand 的 {ea['overall']['l2_error_count']} 条二级不一致中跨一级 {ea['error_categories']['WRONG_L1']} 条（{ea['error_category_rates_among_l2_errors']['WRONG_L1']*100:.1f}%）、同二级内错配 {ea['error_categories']['SAME_L1_WRONG_L2']} 条（{ea['error_category_rates_among_l2_errors']['SAME_L1_WRONG_L2']*100:.1f}%）；参考一级 L2 准确率最低为政务服务 {ea['by_gold_l1'][0]['l2_accuracy']*100:.1f}%、城市管理 {ea['by_gold_l1'][1]['l2_accuracy']*100:.1f}%、教育 {ea['by_gold_l1'][2]['l2_accuracy']*100:.1f}%；被漏判最多二级：通用证照申领与办理 23、市政设施与道路附属设施维护 14；错误预测最集中于 职业资格 13、户籍户政 8。建议人工补标/复核优先关注这些类别与边界（均为与 AI 参考不一致，非人工确认错误）。"),
           P("统一限制：本报告全部基于阶段性 AI 辅助证据与全量 10 万样本的分层设计（80,000 条 45 城分层样本 + 20,000 条 304 城专项补样），非人工金标、非全国自然比例；需完成人工抽检、独立测试集评价与重点线索人工复核后，方可形成正式《二级标签体系实证评估报告》并提交甲方决策。")]
    build(OUT / "DRAFT_05_二级标签体系实证评估报告.pdf", st)

    # ================= PDF 2 =================
    vd = rt["valid_duration_pairs"]["duration_summary_nonnegative"]
    st = [P("政府回应效率与回应方式研究报告", title_s), P("草稿 · 非最终验收版 ｜ 2026-12-15 ｜ 回应效率确定性计算 + 回应方式 AI 辅助试标", sub_s)]
    st += [P("一、研究范围与数据口径", h1),
           P(f"回应效率分析对象为仓库有效去重记录 {rt['rows_after_dedup']:,} 条，覆盖 {rt['cities']} 个城市、{rt['platforms']} 个平台。观察截止时间设为 {rt['observation_cutoff']}。库内存在晚于截止日的异常日期（如 2027-07-31），已作为异常日期单列并从时长与删失统计中剔除。"),
           P("重要数据限制：现有仓库每条留言只有一个回复时间字段，无法区分“首次有效回复”与“最新回复”；本报告仅将平台提供的回复时间与留言时间之差作为回应时长，不宣称其为首次有效回应。日期级时间按日粒度 00:00 差值处理，不做小时级跨平台精度比较。"),
           P(f"平台原始类别核查（1,200 条候选样本）：raw_category 缺失/UNKNOWN {rca['raw_type_counts']['UNKNOWN']} 条（46.1%）；有值 {rca['among_rows_with_raw_category']['n_non_unknown']} 条中性质类 68.2%、主题类 26.6%、渠道/其他 5.3%（{rca['distinct_raw_categories_non_unknown']} 种取值）；41 个平台中 {rca['platform_mixing']['platforms_mixing_nature_and_topic']} 个同时混合性质与主题类。性质类原始类别与 AI 性质判断一致率仅 {rca['nature_like_vs_ai_pass1']['exact_agreement']*100:.1f}%（κ={rca['nature_like_vs_ai_pass1']['cohen_kappa']:.2f}；主要差异 求助→投诉 26、咨询→投诉 23、建议→投诉 19）。因此保留平台原始类别字段，但不直接作为诉求性质；性质判定按模型/人工口径独立统计。"),
           P("回应效率不使用大模型猜测时间，也不擅自设定统一行政办理标准；快慢分档仅作为研究候选（≤1 天、1–3 天、3–7 天、7–30 天、>30 天），速度不等于问题解决质量。")]
    st += [P("二、回应效率确定性结果", h1),
           tbl(["指标", "结果", "分母/说明"], [
               ["留言时间覆盖率", f"{rt['message_time']['coverage_raw_pct']:.2f}%", "全部去重分析记录"],
               ["回复时间原始覆盖率", f"{rt['reply_time']['coverage_raw_pct']:.2f}%", "全部去重分析记录"],
               ["无可用回复", f"{rt['reply_time']['no_usable_reply']:,} 条（{rt['reply_time']['no_usable_reply_pct']:.2f}%）", "缺失/无效回复或回复日期异常"],
               ["负时差（回复早于留言）", f"{rt['valid_duration_pairs']['negative_duration_rows_excluded']:,} 条", "剔除出时长统计，单独登记"],
               ["有效非负时长样本", f"{vd['n']:,} 条", "留言与回复日期均有效、非未来日期、时长≥0"],
               ["回应时长中位数", f"{vd['median_days']:.2f} 天", "有效非负时长样本"],
               ["P75 / P90 / P99", f"{vd['p75_days']:.2f} / {vd['p90_days']:.2f} / {vd['p99_days']:.2f} 天", "有效非负时长样本"],
               ["1 / 3 / 7 / 30 天内回复比例", f"{vd['within_1d_pct']:.2f}% / {vd['within_3d_pct']:.2f}% / {vd['within_7d_pct']:.2f}% / {vd['within_30d_pct']:.2f}%", "有效非负时长样本"],
           ], [4.4 * cm, 5.2 * cm, 6.2 * cm]),
           P("表 1  回应效率确定性统计（2026-12-14 观察截止）。", cap),
           P("平台可比性：不同平台有效时长中位数与 7 天内回复比例差异明显（详见《居民诉求四维属性分类体系.xlsx》平台统计工作表）；近期无回复消息靠近观察截止存在右删失，老平台/年份暴露窗口更长，跨平台比较须披露分母、时间精度与观察窗口。"),
           tbl(["平台键", "记录数", "回复覆盖率", "中位天数", "P75", "P90", "7天内", "30天内"], [[r["platform_key"][:28], r["rows"], f"{r['reply_coverage_pct']:.1f}%", (f"{r['median_days']:.1f}" if pd.notna(r["median_days"]) else "—"), (f"{r['p75_days']:.1f}" if pd.notna(r["p75_days"]) else "—"), (f"{r['p90_days']:.1f}" if pd.notna(r["p90_days"]) else "—"), (f"{r['within_7d_pct']:.1f}%" if pd.notna(r["within_7d_pct"]) else "—"), (f"{r['within_30d_pct']:.1f}%" if pd.notna(r["within_30d_pct"]) else "—")] for r in plat.to_dict("records")], [3.6 * cm, 1.4 * cm, 1.9 * cm, 1.6 * cm, 1.3 * cm, 1.3 * cm, 1.5 * cm, 1.7 * cm]),
           P("表 2  前 10 平台回应效率对比（覆盖/时长均按各平台分母）。", cap)]
    st += [P("三、政府回应方式与四维属性试标", h1),
           P("四维属性包括诉求性质、情感倾向、政府回应效率与政府回应方式；回应方式与主题分类独立版本管理。回应方式仅依据实际政府回复正文判定，允许多标签并存；没有可用回复正文时保持“未知/不适用”，不从居民留言推断政府回应，不将承诺处理视为已经解决。"),
           P(f"在 1,200 条四维专项候选样本（45 城，含 600 条有回复文本、300 条无回复文本、300 条时间异常/缺失分层）上完成零样本 AI 辅助试标（非人工金标）：格式解析成功率 {attr['parse_ok_rate']*100:.0f}%，速度 {attr['samples_per_s']:.2f} 条/秒。"),
           tbl(["维度", "取值分布"], [
               ["诉求性质（单选）", "、".join(f"{k} {v}" for k, v in attr["nature_distribution"].items())],
               ["情感倾向（单选）", "、".join(f"{k} {v}" for k, v in attr["sentiment_distribution"].items())],
               ["回应方式（多标签）", "、".join(f"{k} {v}" for k, v in attr["response_mode_top"])],
           ], [3.6 * cm, 12.2 * cm]),
           P("表 3  1,200 条四维属性试标分布（AI 辅助，非人工金标）。", cap),
           P(f"说明：1,200 条样本中 {attr['no_reply_text_rows']} 条无回复文本，已确定性强制“不适用”；回应方式为“不适用”的共 289 条，其中 119 条虽存在回复文本但被模型判为不适用（多为短回复或非实质性回复），需人工复核。诉求性质与情感倾向交叉显示：557 条投诉中 540 条判负面、9 条混合、6 条中性、2 条正面，未将投诉简单等同于负面。"),
           P(f"标注稳定性检验（AI 重测，非人工一致性）：对 1,200 条以改写提示词、选项顺序重排与行顺序打乱方式重跑第二遍（基座 Qwen3.5-9B 零样本，解析率 100%）：诉求性质一致率 {a2c['nature']['exact_agreement']*100:.1f}%（κ={a2c['nature']['cohen_kappa']:.2f}），情感倾向 {a2c['sentiment']['exact_agreement']*100:.1f}%（κ={a2c['sentiment']['cohen_kappa']:.2f}）；政府回应方式多标签集合完全一致率仅 {a2c['response_mode']['exact_set_agreement']*100:.1f}%（平均 Jaccard {a2c['response_mode']['mean_jaccard']:.2f}），其中调查核实 κ={pl['调查核实']['binary_kappa']:.2f}、政策解释 κ={pl['政策解释']['binary_kappa']:.2f} 较稳，办理说明 κ={pl['办理说明']['binary_kappa']:.2f}、转交处理 κ={pl['转交处理']['binary_kappa']:.2f}、已采取措施 κ={pl['已采取措施']['binary_kappa']:.2f} 对提示词敏感（有回复文本组回应方式集合一致仅 {a2c_rg*100:.1f}%）。说明诉求性质/情感具中等稳定性，回应方式单遍 AI 试标不足以直接作为正式标注，需细化取值规则并由人工复核；AI-AI 重测不等于人工一致性。"),
           P("限制：情感倾向只针对具体事项、公共服务或政策执行的明确评价，不推断居民个人政治态度、心理状态或敏感身份，不建立个人画像；正式取值与分类规范以甲方最终确认为准。")]
    st += [P("四、结论与待完成事项", h1),
           P("（1）回应效率：全量去重记录中位回应时长约 3.88 天，7 天内观察回复比例 71.44%，30 天内 96.30%；负时差、缺失与异常日期已分别登记；因单一回复时间字段限制，不能声称首次/最新回复口径。（2）回应方式：试标显示政策解释、办理说明、承诺措施与调查核实为主，但需人工抽检评价分类质量，并复核“有回复但不适用”样本。（3）下一步：完成 800–1,500 条四维专项样本的人工验证或独立抽检、回应方式一致性评价、平台可比性报告与最终规范定稿。")]
    build(OUT / "DRAFT_06_政府回应效率与回应方式研究报告.pdf", st)
    print("PDF drafts written:")
    for p in sorted(OUT.glob("*.pdf")):
        print(p.name, p.stat().st_size)


if __name__ == "__main__":
    main()
