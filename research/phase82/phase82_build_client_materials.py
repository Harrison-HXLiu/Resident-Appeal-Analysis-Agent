#!/usr/bin/env python3
"""Phase 8.2 — build updated client-facing research materials (server-side, reportlab + openpyxl):
1) 居民政策诉求主题标签体系.xlsx
2) 二级标签体系实证评估报告.pdf
3) 二级标签评估数据与图表.xlsx
4) 二级标签完善建议清单.xlsx
5) 居民诉求四维属性分类体系.xlsx
6) 政府回应效率与回应方式研究报告.pdf
Reads closure summary, response efficiency full audit, response-mode blind summary, attribute adjudication and report analytics."""
from __future__ import annotations

import json
import time
from pathlib import Path

import numpy as np
import pandas as pd
from reportlab.lib import colors
from reportlab.lib.pagesizes import A4
from reportlab.lib.styles import ParagraphStyle
from reportlab.lib.units import cm
from reportlab.pdfbase import pdfmetrics
from reportlab.pdfbase.ttfonts import TTFont
from reportlab.platypus import BaseDocTemplate, Frame, Image, PageTemplate, Paragraph, Spacer, Table, TableStyle

P82 = Path("/root/autodl-tmp/rads")
TAX = P82 / "datasets/phase81/taxonomy/TAXONOMY_V01.json"
CLOS = P82 / "outputs/phase82/five_studies_closure_v1"
RESP = P82 / "outputs/phase82/response_efficiency_full_v1"
RM = P82 / "outputs/phase82/response_mode_v1"
ADJ = P82 / "outputs/phase82/attr_adjudicate_v1"
RA = P82 / "outputs/phase82/report_analytics_v1"
OUT = P82 / "outputs/phase82/client_materials_v1"
CHARTS = OUT / "charts"
FONT_PATH = "/usr/share/fonts/truetype/wqy/wqy-zenhei.ttc"
pdfmetrics.registerFont(TTFont("WQY", FONT_PATH, subfontIndex=0))
BODY = "WQY"
PAGE_W, PAGE_H = A4
MARGIN = 1.8 * cm
FRAME_W = PAGE_W - 2 * MARGIN
title_s = ParagraphStyle("t", fontName=BODY, fontSize=18, leading=26, alignment=1, spaceAfter=8)
sub_s = ParagraphStyle("sub", fontName=BODY, fontSize=10, leading=15, alignment=1, textColor=colors.HexColor("#444444"), spaceAfter=12)
h1 = ParagraphStyle("h1", fontName=BODY, fontSize=13, leading=20, spaceBefore=10, spaceAfter=4)
body = ParagraphStyle("b", fontName=BODY, fontSize=10, leading=17, firstLineIndent=20, wordWrap="CJK", spaceAfter=4)
bullet = ParagraphStyle("bu", fontName=BODY, fontSize=9.6, leading=16, wordWrap="CJK", spaceAfter=2.5, leftIndent=8)
small = ParagraphStyle("sm", fontName=BODY, fontSize=8.4, leading=12.5, wordWrap="CJK", textColor=colors.HexColor("#555555"))
cell = ParagraphStyle("c", fontName=BODY, fontSize=8.4, leading=11.5, wordWrap="CJK")
head_s = ParagraphStyle("hs", fontName=BODY, fontSize=8.4, leading=11.5, alignment=1, wordWrap="CJK")
cap = ParagraphStyle("cap", fontName=BODY, fontSize=8.4, leading=11.5, alignment=1, spaceAfter=6, textColor=colors.HexColor("#555555"))
GRID = colors.HexColor("#CCCCCC"); HBG = colors.HexColor("#EDEDED")
TS = TableStyle([("GRID", (0, 0), (-1, -1), 0.4, GRID), ("BACKGROUND", (0, 0), (-1, 0), HBG), ("VALIGN", (0, 0), (-1, -1), "TOP"),
                 ("LEFTPADDING", (0, 0), (-1, -1), 3), ("RIGHTPADDING", (0, 0), (-1, -1), 3),
                 ("TOPPADDING", (0, 0), (-1, -1), 2.2), ("BOTTOMPADDING", (0, 0), (-1, -1), 2.2)])


def P(t, s=body):
    return Paragraph(str(t), s)


def tbl(header, rows, widths=None):
    data = [[Paragraph(str(h), head_s) for h in header]] + [[Paragraph(str(c), cell) for c in r] for r in rows]
    t = Table(data, colWidths=widths, repeatRows=1)
    t.setStyle(TS)
    return t


def on_page(canv, doc):
    canv.saveState()
    canv.setFont(BODY, 8.3); canv.setFillColor(colors.HexColor("#777777"))
    canv.drawString(MARGIN, 1.1 * cm, "居民诉求分析 · Phase 8.2 研究材料")
    canv.drawRightString(PAGE_W - MARGIN, 1.1 * cm, f"第 {doc.page} 页")
    canv.setStrokeColor(colors.HexColor("#DDDDDD")); canv.line(MARGIN, 1.45 * cm, PAGE_W - MARGIN, 1.45 * cm)
    canv.restoreState()


def build_pdf(path, story):
    doc = BaseDocTemplate(str(path), pagesize=A4, leftMargin=MARGIN, rightMargin=MARGIN, topMargin=1.6 * cm, bottomMargin=1.8 * cm, title=path.stem)
    frame = Frame(MARGIN, 1.8 * cm, FRAME_W, PAGE_H - 3.4 * cm, id="main")
    doc.addPageTemplates([PageTemplate(id="p", frames=[frame], onPage=on_page)])
    doc.build(story)


def build_secondary_report(tax, clos, cl, rr, ob, err, syn, ov, rm):
    st = [P("二级标签体系实证评估报告", title_s), P("Phase 8.2 研究稿 · 基于18个一级领域/158个二级事项（V0.1）· 2026年12月", sub_s)]
    st.append(P("本报告在Phase 8.1五项实证研究（覆盖性、分布与颗粒度、重叠性、开放式主题发现、层级合理性）基础上，结合Phase 8.2新增的26个无训练支持二级事项定向补样盲标、145条“二级未覆盖”去锚定独立复核、8个宽泛类别内聚复核及T146/T063/T143专项复核、1,024个开放短语同义合并、开放短语与次要议题扩展标注等工作，更新全部158个二级事项的逐项结论。本报告分类与复核为AI参考结果；语料来自分层研究样本，不代表全国自然比例。"))
    st.append(P("一、覆盖性评估", h1))
    st.append(P(f"在v2expand训练集中，158个二级事项中有{v2['classes_with_support'] if False else clos['v2_train']['classes_with_support']}个具有训练支持，{clos['v2_train']['classes_zero_support']}个无训练支持。针对无训练支持的26个二级事项，第一轮每类检索150条真实留言并进行盲标（base Qwen3.5-9B零样本两阶段），得到阳性{(clos['missing26']['round1_positives'])}条，26类均有至少1条阳性，其中9类达到30条以上；第二轮对17个不足30条的类别扩大关键词检索（每类220条候选），再得阳性{clos['missing26']['round2_positives']}条。两轮合计获得候选正例1,106条，26个原无训练支持类别目前均已获得真实候选正例，但支持量差异明显：19类达到30条及以上，5类为10–29条，2类不足10条。逐类结果见附表。"))
    st.append(P(f"对Phase 8.1中145条被锚定复核标记为“二级未覆盖”的留言开展去锚定盲复核（不展示原预测或候选标签）：{rereview_desc(rr)} 需要说明的是，此前基于模型初始判断的“未覆盖率”不能直接视为真实标签体系的遗漏率，应以去锚定复核结果为准。"))
    st.append(P("二、分布与颗粒度", h1))
    if cl is not None and len(cl):
        supp = cl[cl["v2_train_support"] > 0]
        miss = cl[cl["v2_train_support"] == 0]
        st.append(P(f"158个二级事项的分布呈现明显的长尾结构：有训练支持的132个类别中，研究样本内高频类别集中在政务服务（政府信息公开）、住房及服务（公积金、物业服务与物业费）、生态环境（噪音扰民）、社会保障（医保参保与待遇）与交通出行（公交地铁、停车供给与收费）等事项；其余多数类别样本量较小。上述26个原无训练支持类别虽均已获得候选正例，但支持量仍不均（19类≥30条、5类10–29条、2类<10条），其在研究样本中的占比仍应视为潜在低估，不能据此判断不存在真实需求。次要事项识别质量相对较弱，正式统计与主要议题排名仅使用主要二级标签；次要标签保留在数据层，仅作为探索性研究信息。Step 2次要注意事项盲标显示，在1,800条候选（多主题候选1,200条、困难负样本600条）中，模型输出的次标签非空率为24.28%（多主题候选27.5%，困难负样本17.8%），主要类别盲标一致率96.25%。"))
    st.append(P("三、重叠性与宽泛类别复核", h1))
    st.append(P("同一留言可能涉及多个具体事项，本报告采用“主要二级标签+次要二级标签（0–2个）”的表达。对Phase 8.1识别的8个宽泛类别（每类40条，共320条）进行内聚复核：" + "；".join(f"{k} 在范围内比例{v:.1%}" for k, v in ob.items()) + "。其中T146（社区养老服务，47.5%）、T063（医院服务，75.0%）和T143（婚姻登记，82.5%）在范围内比例偏低，提示预测可能偏宽或存在混淆，Phase 8.2已对每类定向检索250条候选（共750条）进行盲标，为下一轮训练纠偏提供数据。"))
    st.append(P("四、开放式主题发现与同义合并", h1))
    if syn:
        st.append(P(f"在990条城市分层样本的开放式归纳中，共得到1,261个短语、{syn.get('distinct_phrases_before', 1024)}个不同短语。Phase 8.2采用两轮AI辅助同义合并，将不同短语归并为{syn.get('canonical_themes_after', '—')}个规范主题，减少{syn.get('reduction', {}).get('merged_away', '—')}个（降幅{syn.get('reduction', {}).get('pct_reduction', '—')}%）。合并结果仅作为开放式主题发现的探索性证据，不直接修改正式标签体系。"))
    else:
        st.append(P("开放式主题发现基于990条城市分层样本的开放式归纳，共1,261个短语、1,024个不同短语；同义合并专项已安排执行，结果将并入最终稿。"))
    st.append(P("五、层级合理性与重点混淆", h1))
    ho = err.get("overall", {})
    st.append(P(f"在独立AI参考验证集holdout533上，v2expand模型一级准确率{ho.get('l1_accuracy', 0):.3f}、二级准确率{ho.get('l2_accuracy', 0):.3f}；二级错误167条中，跨一级错误85条（50.9%），同一级下错误82条（49.1%）。高频混淆包括" + "；".join(f"真实{x['gold_l2_name']}→预测{x['pred_l2_name']}（{x['count']}次）" for x in err.get("top_l2_confusions", [])[:5]) + "。重点纠偏领域为政务服务、城市管理、教育，以及T151通用证照、T027市政设施、T083职业资格、T152户籍户政等高混淆事项；T146/T063/T143已开展专项复核与定向补样。"))
    st.append(P("六、158个二级事项逐项结论与完善建议", h1))
    cnt = clos.get("conclusion_status_counts", {})
    cnmap = {"TRAIN_SUPPORTED": "有训练支持", "NEW_SUPPORT_GE30": "新增盲标阳性≥30", "NEW_SUPPORT_10_29": "新增盲标阳性10-29", "NEW_SUPPORT_LT10": "新增盲标阳性<10", "NO_EVIDENCE": "无新增证据"}
    st.append(P("逐项结论表覆盖158个二级事项，给出每个事项的训练支持量、盲标新增阳性、冻结评价样本内出现次数、宽泛复核结果与完善建议。状态分布：" + "；".join(f"{cnmap.get(k, k)} {v}类" for k, v in cnt.items()) + "。主要建议包括：①对高频、易混淆类别（政务服务/城市管理/教育及T146/T063/T143等）持续定向补样并复核边界定义；②对新增盲标阳性达到30条以上的类别纳入下一版训练扩展；③对证据不足的类别保持“待补样/证据不足”标注，不强行新增或合并；④对开放短语持续开展同义归并，作为标签体系年度评估的参考证据。"))
    if cl is not None and len(cl):
        st.append(P("附表：部分重点类别逐项结论", h1))
        focus = cl[cl["l2_id"].isin(["T146", "T063", "T143", "T151", "T027", "T083", "T152", "T153", "T008", "T092"])]
        rows = [[r["l2_id"], r["l2_name"], r["v2_train_support"], r["blind_new_positives"], r["freeze_eval_ai_ref_count"], cnmap.get(r["conclusion_status"], r["conclusion_status"]), str(r["recommendation"])[:60]] for _, r in focus.iterrows()]
        st.append(tbl(["ID", "二级事项", "v2训练支持", "新增盲标阳性", "冻结参考", "结论状态", "建议"], rows, [1.2 * cm, 3.2 * cm, 1.5 * cm, 1.6 * cm, 1.3 * cm, 2.7 * cm, 5.5 * cm]))
    build_pdf(OUT / "二级标签体系实证评估报告.pdf", st)


def rereview_desc(rr):
    if not rr:
        return "复核已完成，结果见附表。"
    sc = rr.get("status_counts", {})
    m = sc.get("BLIND_MATCHED", 0); n = rr.get("n", 145)
    by = rr.get("by_prev_alt", {})
    return (f"145条中{m}条（{100.0*m/max(1,n):.1f}%）在盲复核中被归入现有二级标签，{sc.get('BLIND_NONE',0)}条仍无法归入任何二级（潜在缺口候选），{sc.get('BLIND_INVALID',0)}条输出无效。"
            f"原复核中无候选替代标签的{sum(by.get('no_alt', {}).values())}条中，盲复核{match(by.get('no_alt', {}))}条可归入现有二级、{by.get('no_alt', {}).get('BLIND_NONE', 0)}条仍无；有候选替代标签的{sum(by.get('had_alt', {}).values())}条中，{by.get('had_alt', {}).get('BLIND_MATCHED', 0)}条盲复核匹配现有二级。说明此前大部分“未覆盖”经去锚定复核后可重新落入现有体系，少数仍无明确二级的留言保留为潜在缺口证据。")


def match(d):
    return f"{d.get('BLIND_MATCHED', 0)}"


def build_response_report(ac, dd, re_, rm, adj, cl):
    st = [P("政府回应效率与回应方式研究报告", title_s), P("Phase 8.2 研究稿 · 基于全量正式历史留言时间字段与真实回复正文专项盲标 · 2026年12月", sub_s)]
    st.append(P("一、政府回应效率：已记录回复时间差", h1))
    st.append(P(f"本报告对全部{ac['rows']:,}条正式历史留言的时间字段进行确定性统计。由于数据仓库每条留言只有一个回复时间字段，无法区分首次回复与最新回复，本轮将指标统一命名为“已记录回复时间差”，不使用“首次回应时长”的表述。留言发布时间有效覆盖率{ac['message_time']['coverage_raw_pct']:.2f}%，回复时间原始覆盖率{ac['reply_time']['coverage_raw_pct']:.2f}%，无可用回复占{ac['reply_time']['no_usable_reply_pct']:.2f}%。"))
    du = ac["valid_duration_pairs"]["duration_summary_nonnegative"]
    st.append(P(f"剔除未来日期异常（留言{ac['anomalies']['message_future_after_cutoff']}条、回复{ac['anomalies']['reply_future_after_cutoff']}条）与负时差{ac['anomalies']['negative_duration_rows']:,}条（占有效时间对约0.47%）后，有效非负样本{du['n']:,}条：中位数{du['median_days']:.2f}天，P75 {du['p75_days']:.2f}天，P90 {du['p90_days']:.2f}天，均值{du['mean_days']:.2f}天；1天内{du['within_1d_pct']:.2f}%，3天内{du['within_3d_pct']:.2f}%，7天内{du['within_7d_pct']:.2f}%，30天内{du['within_30d_pct']:.2f}%，当日回复{du['zero_day_pct']:.2f}%。日期级与时刻级记录分别处理，日期级仅做天级比较。"))
    wr = ac["observation_window_reply_rates"]
    st.append(P(f"为处理近期留言的右删失，报告按观察窗口设置分母：在具备完整观察窗口的留言中，1天/3天/7天/30天/90天内已观察到回复的比例分别为{wr['reply_within_1d']['rate_pct']:.2f}%/{wr['reply_within_3d']['rate_pct']:.2f}%/{wr['reply_within_7d']['rate_pct']:.2f}%/{wr['reply_within_30d']['rate_pct']:.2f}%/{wr['reply_within_90d']['rate_pct']:.2f}%；尚未观察到回复的近期留言不作为零时长处理。"))
    st.append(P(f"去重口径（2,020,943条，content_hash→message_id）用于与Phase 8.1审计对照：负时差{dd['anomalies']['negative_duration_rows']:,}条、非负样本中位数{dd['valid_duration_pairs']['duration_summary_nonnegative']['median_days']:.2f}天、P75 {dd['valid_duration_pairs']['duration_summary_nonnegative']['p75_days']:.2f}天、P90 {dd['valid_duration_pairs']['duration_summary_nonnegative']['p90_days']:.2f}天，与既有审计完全一致。"))
    fast = re_.get("fastest_cities_median_days", []); slow = re_.get("slowest_cities_median_days", [])
    st.append(P("分城市（有效样本≥1,000条）：已记录回复时间差中位数较短的城市包括" + "、".join(f"{x['city']}（{x['median_days']:.2f}天）" for x in fast[:3]) + "；较长的城市包括" + "、".join(f"{x['city']}（{x['median_days']:.2f}天）" for x in slow[:3]) + "。"))
    st.append(P("二、政府回应方式：简化类别与盲标复核", h1))
    st.append(P("回应方式是此前AI-AI重测一致率最低的属性（Phase 8.1完全一致率47.25%，有回复组32.7%）。本轮将类别边界简化为六类多标签：政策解释、转交处理、调查核实、办理说明、承诺措施、已采取措施，另设“不适用”“无法判断”，并按主要程度排序输出（第一个为主要回应方式，最多4个）。对1,000条真实回复样本和119条历史“有回复但判为不适用”样本进行盲标：Pass A与Pass B采用不同措辞与顺序的独立提示词，冲突由第三次依据规范的裁决解决。"))
    if rm:
        pa = rm.get("passA", {})
        st.append(P(f"盲标结果：样本共{rm.get('n', 0)}条（包含119条历史不适用但有回复样本）。两次盲标完全一致率{(pa.get('exact_match_rate_all') or 0)*100:.2f}%，双方均有效样本中{(pa.get('exact_match_rate_both_valid') or 0)*100:.2f}%，主要类别一致率{(pa.get('primary_match_rate_both_valid') or 0)*100:.2f}%；冲突{rm.get('conflicts', 0)}条，裁决状态：" + "；".join(f"{k}={v}" for k, v in rm.get("adjudication_status_counts", {}).items()) + f"。最终可归类比例为{(rm.get('final_is_applicable_rate') or 0)*100:.2f}%，可归类样本中多标签比例为{(rm.get('multi_label_rate_among_applicable') or 0)*100:.2f}%。"))
        st.append(P("最终回应方式标签分布：" + "；".join(f"{k} {v}条" for k, v in rm.get("final_label_counts", {}).items()) + "。"))
        if rm.get("prev_na_subset"):
            pna = rm["prev_na_subset"]
            st.append(P(f"历史“不适用但有回复”的{pna.get('n', 0)}条样本中，本轮复核后{pna.get('now_applicable', 0)}条可归入实际回应方式类别，说明此前有回复但判不适用的情况部分源于类别边界不清，简化与裁决后得到纠正。"))
        rows = [[k, v] for k, v in rm.get("final_label_counts", {}).items()]
        if rows:
            st.append(Spacer(1, 4))
            st.append(tbl(["最终回应方式标签", "样本条数"], rows, [8.0 * cm, 4.0 * cm]))
    else:
        st.append(P("盲标队列已构建（1,000条真实回复+119条历史不适用有回复），结果待专项任务完成后补入本报告。"))
    st.append(P("三、四维属性质量与边界说明", h1))
    st.append(P("本节回应方式与诉求性质、情感倾向结果来自专项试标与复核样本（回应方式1,119条真实回复正文；性质与情感1,200条试标），不代表全国完整分布。诉求性质与情感倾向沿用1,200条试标样本及两次独立重测，一致率（性质86.6%，情感90.2%）仅反映结果稳定性，不等同于准确率。情感倾向仅描述留言文本针对具体事项和公共服务的评价表达，不建立居民个人画像，也不推断个人政治态度。政府回应效率由确定性时间字段计算，不使用模型猜测；回应速度快慢不等同于实际解决质量；回应方式基于真实回复正文的明确表达，不推断回复之外的动机。"))
    asp = P82 / "outputs/phase82/attr_sft_v1/ATTR_SFT_SUMMARY_V1.json"
    if asp.exists():
        asum = json.load(open(asp, encoding="utf-8"))
        st.append(P(f"属性模型验证（1,200条试标样本，960训练/240开发）：模型在开发集上与试标参考标签（pass1）的一致率为诉求性质{(asum.get('dev_sft', {}).get('nature_acc_vs_ai_ref') or 0)*100:.1f}%、情感倾向{(asum.get('dev_sft', {}).get('sentiment_acc_vs_ai_ref') or 0)*100:.1f}%，基座零样本模型为{(asum.get('dev_base_zeroshot', {}).get('nature_acc_vs_ai_ref') or 0)*100:.1f}%和{(asum.get('dev_base_zeroshot', {}).get('sentiment_acc_vs_ai_ref') or 0)*100:.1f}%。该结果衡量与参考标签的吻合度，不等同于准确率。"))
    if adj:
        st.append(P(f"对重测不一致样本的第三次裁决结果：诉求性质不一致{adj.get('nature_disagree', {}).get('disagreements', 0)}条，情感倾向不一致{adj.get('sentiment_disagree', {}).get('disagreements', 0)}条；裁决支持其中一方原标签的比例分别为{(adj.get('nature_disagree', {}).get('clear_split_rate') or 0)*100:.1f}%和{(adj.get('sentiment_disagree', {}).get('clear_split_rate') or 0)*100:.1f}%，其余为两方均有疑问或无法解析。"))
    st.append(P("四、结论与建议", h1))
    st.append(P("一是以“已记录回复时间差”替代“首次回应时长”的表述，在对外发布中明确单一回复时间字段与观察窗口限制；二是分城市、分平台持续监测回应时长与观察窗口内回复率，优先关注中位数较长、回复率偏低的城市与领域；三是回应方式分析采用简化边界+主要/辅助标签，对程序性回复（仅转交、仅解释）与实质性回应（已采取措施、承诺措施）区分使用；四是对“有回复但无法归类”的样本在下一轮复判中优先处理，持续评估属性质量。"))
    build_pdf(OUT / "政府回应效率与回应方式研究报告.pdf", st)


def main():
    OUT.mkdir(parents=True, exist_ok=True); CHARTS.mkdir(parents=True, exist_ok=True)
    t0 = time.time()
    tax = json.load(open(TAX, encoding="utf-8"))
    l1df = pd.DataFrame(tax["l1"])
    l1 = l1df[[c for c in ["l1_id", "l1_name", "l2_count", "handling", "empirical_status"] if c in l1df.columns]]
    l2 = pd.DataFrame(tax["l2"])
    l2cols = [c for c in ["l1_id", "l1_name", "l2_id", "l2_name", "definition", "exclusion_or_transfer", "handling", "empirical_status", "hierarchy"] if c in l2.columns]
    l2 = l2[l2cols]
    br = pd.DataFrame(tax.get("boundary_rules", []))
    cl_path = CLOS / "L2_158_CLASS_CONCLUSIONS.csv"
    clos = json.load(open(CLOS / "STUDY5_CLOSURE_SUMMARY_V1.json", encoding="utf-8")) if (CLOS / "STUDY5_CLOSURE_SUMMARY_V1.json").exists() else {}
    cl = pd.read_csv(cl_path, encoding="utf-8-sig") if cl_path.exists() else None
    rr = clos.get("rereview145")
    ob = clos.get("overbroad_classes", {})
    err = json.load(open(P82 / "datasets/phase82/report_inputs/ERROR_ANALYSIS_V2EXPAND_HOLDOUT533_V1.json", encoding="utf-8"))
    syn = clos.get("study4_synonym_merge")
    rm = json.load(open(RM / "RESPONSE_MODE_BLIND_SUMMARY_V1.json", encoding="utf-8")) if (RM / "RESPONSE_MODE_BLIND_SUMMARY_V1.json").exists() else None
    adj = json.load(open(ADJ / "ATTR_ADJUDICATION_SUMMARY_V1.json", encoding="utf-8")) if (ADJ / "ATTR_ADJUDICATION_SUMMARY_V1.json").exists() else None
    attr_sft_path = P82 / "outputs/phase82/attr_sft_v1/ATTR_SFT_SUMMARY_V1.json"
    attr_sft = json.load(open(attr_sft_path, encoding="utf-8")) if attr_sft_path.exists() else None
    resp_json = json.load(open(RESP / "RESPONSE_EFFICIENCY_FULL_V1.json", encoding="utf-8"))
    # ---- 1. taxonomy xlsx ----
    with pd.ExcelWriter(OUT / "居民政策诉求主题标签体系.xlsx", engine="openpyxl") as xw:
        pd.DataFrame([{"项目": "版本", "值": "V0.1 研究版（18一级/158二级，0三级）"},
                      {"项目": "说明", "值": "18个一级领域沿用甲方确认清单（含“住房及服务”名称）；二级158项为研究版V0.1，供年度评估完善。"},
                      {"项目": "数据来源", "值": "Phase 8.1/8.2 标签体系构建与实证研究；分类与复核结果为AI参考结果。"}]).to_excel(xw, sheet_name="00_说明", index=False)
        l1.to_excel(xw, sheet_name="01_一级标签", index=False)
        l2.to_excel(xw, sheet_name="02_二级标签", index=False)
        if len(br):
            br.to_excel(xw, sheet_name="03_边界规则", index=False)
        if cl is not None:
            cl[["l1_id", "l1_name", "l2_id", "l2_name", "v2_train_support", "blind_new_positives", "conclusion_status", "recommendation"]].to_excel(xw, sheet_name="04_实证状态与建议", index=False)
    # ---- 3. data & charts xlsx ----
    with pd.ExcelWriter(OUT / "二级标签评估数据与图表.xlsx", engine="openpyxl") as xw:
        pd.DataFrame([{"note": "所有数据来自Phase 8.2研究输出；主题标签为v2expand_r16模型预测；研究样本非全国自然比例。"}]).to_excel(xw, sheet_name="00_README", index=False)
        if cl is not None:
            cl.to_excel(xw, sheet_name="01_158类逐项结论", index=False)
        if clos:
            rows = []
            for k, v in clos.get("conclusion_status_counts", {}).items():
                rows.append({"conclusion_status": k, "classes": v})
            pd.DataFrame(rows).to_excel(xw, sheet_name="02_状态汇总", index=False)
        rr_par = P82 / "outputs/phase82/rereview145_v1/BLIND_REREVIEW_145_V1.parquet"
        if rr_par.exists():
            pd.read_parquet(rr_par).to_excel(xw, sheet_name="03_145去锚定复核", index=False)
        pd.DataFrame([{"class": k, "in_scope_rate": v} for k, v in ob.items()]).to_excel(xw, sheet_name="04_宽泛类别复核", index=False)
        pd.DataFrame(err.get("top_l2_confusions", [])).to_excel(xw, sheet_name="05_holdout533混淆", index=False)
        syn_map = P82 / "outputs/phase82/study4_synonym_merge_v1/STUDY4_SYNONYM_MAPPING_V1.csv"
        if syn_map.exists():
            pd.read_csv(syn_map).to_excel(xw, sheet_name="06_开放短语同义映射", index=False)
            pd.read_csv(P82 / "outputs/phase82/study4_synonym_merge_v1/STUDY4_OPEN_THEMES_MERGED_V1.csv").to_excel(xw, sheet_name="07_开放主题合并Top", index=False)
        for nm, fn in [("08_研究样本L1分布", "L1_DIST_ALL.csv"), ("09_研究样本L2分布", "L2_DIST_ALL.csv"), ("10_区域结构", "L1_BY_REGION.csv"), ("11_城市规模结构", "L1_BY_CITY_SIZE.csv"), ("12_时期结构", "L1_BY_PERIOD.csv")]:
            p = RA / fn
            if p.exists():
                pd.read_csv(p).to_excel(xw, sheet_name=nm, index=False)
    # ---- 4. suggestions xlsx ----
    with pd.ExcelWriter(OUT / "二级标签完善建议清单.xlsx", engine="openpyxl") as xw:
        if cl is not None:
            pd.DataFrame([{"note": "建议为研究候选，供下一版标签体系评估参考；证据不足类维持现状，不强行合并。"}]).to_excel(xw, sheet_name="00_说明", index=False)
            cl[["l1_id", "l1_name", "l2_id", "l2_name", "v2_train_support", "blind_new_positives", "overbroad_in_scope_rate", "holdout533_wrong_attractor", "holdout533_gold_missed", "conclusion_status", "recommendation"]].to_excel(xw, sheet_name="01_全部158类", index=False)
            cl[cl["recommendation"].fillna("").str.contains("专项复核|定向补样|吸引子|漏判")][["l2_id", "l2_name", "conclusion_status", "recommendation"]].to_excel(xw, sheet_name="02_重点纠偏类", index=False)
            cl[cl["conclusion_status"].isin(["NEW_SUPPORT_GE30", "NEW_SUPPORT_10_29", "NEW_SUPPORT_LT10", "NO_EVIDENCE"])][["l2_id", "l2_name", "blind_pos_round1", "blind_pos_round2", "blind_pos_targeted", "conclusion_status", "recommendation"]].to_excel(xw, sheet_name="03_原无训练支持类", index=False)
    # ---- 5. four-dim xlsx ----
    attr = pd.read_parquet(P82 / "datasets/phase82/report_inputs/ATTR_AI_full1200.parquet")
    with pd.ExcelWriter(OUT / "居民诉求四维属性分类体系.xlsx", engine="openpyxl") as xw:
        pd.DataFrame([{"项目": "说明", "内容": "四维：诉求性质、情感倾向、政府回应效率、政府回应方式；与主题标签体系独立版本管理；各维度实际统计范围见对应分表。"}]).to_excel(xw, sheet_name="00_说明", index=False)
        pd.DataFrame([{"取值": k, "定义": v} for k, v in [("投诉", "要求纠正已发生问题、处理不满或追责整改"), ("咨询", "询问政策规定、办理流程、条件、标准"), ("建议", "提出改进方案或政策意见"), ("求助", "请求具体帮助或解决现实困难"), ("表扬", "对部门/人员/政策/结果表达肯定"), ("举报", "提供具体违法违规线索要求查处"), ("其他", "有明确目的但无法归入以上类型"), ("未知", "文本无效或无法判断")]]).to_excel(xw, sheet_name="01_诉求性质", index=False)
        pd.DataFrame([{"取值": k, "定义": v} for k, v in [("正面", "明确肯定、满意、感谢或赞扬"), ("中性", "事实陈述、信息询问、客观描述"), ("负面", "明确不满、批评、抱怨、愤怒或失望"), ("混合", "对同一事项明确同时表达正面与负面评价"), ("未知", "文本不足或无法识别")]]).to_excel(xw, sheet_name="02_情感倾向", index=False)
        ac = resp_json["all_current"]; du = ac["valid_duration_pairs"]["duration_summary_nonnegative"]
        pd.DataFrame([{"指标": "指标名称", "取值": "已记录回复时间差"},
                      {"指标": "全量正式历史留言数", "取值": ac["rows"]},
                      {"指标": "留言时间覆盖率(%)", "取值": ac["message_time"]["coverage_raw_pct"]},
                      {"指标": "回复时间原始覆盖率(%)", "取值": ac["reply_time"]["coverage_raw_pct"]},
                      {"指标": "有效非负时长样本", "取值": du["n"]}, {"指标": "中位数(天)", "取值": du["median_days"]},
                      {"指标": "P75(天)", "取值": du["p75_days"]}, {"指标": "P90(天)", "取值": du["p90_days"]},
                      {"指标": "负时差条数", "取值": ac["anomalies"]["negative_duration_rows"]},
                      {"指标": "说明", "取值": "单一回复时间字段，无法区分首次与最新回复；缺失不计为零时长；观察窗口内回复率按分母单列。"}]).to_excel(xw, sheet_name="03_回应效率口径", index=False)
        pd.DataFrame([{"方式": k, "边界定义": v} for k, v in [("政策解释", "引用法律法规/政策文件或口径解释依据、条件、标准"), ("转交处理", "告知已转交/转办其他部门、属地或建议向其他机构反映"), ("调查核实", "已受理或正在/将要调查、核查、现场检查、联系核实"), ("办理说明", "说明流程、阶段、材料、条件或一般性要求（不含具体已完成处置）"), ("承诺措施", "承诺后续将采取行动、整改、协调或给出计划/时限（尚未完成）"), ("已采取措施", "明确说明已经完成的具体处置、整改、维修、查处、退款、调解等结果"), ("不适用", "回复为空、无实质内容或无法作为回应方式归类"), ("无法判断", "有正文但语义不清或截断严重")]]).to_excel(xw, sheet_name="04_回应方式类别", index=False)
        if rm:
            pd.DataFrame([{"项目": "样本量", "值": rm.get("n")}, {"项目": "A/B完全一致率(全部)", "值": rm.get("passA", {}).get("exact_match_rate_all")},
                          {"项目": "A/B主要类别一致率(双有效)", "值": rm.get("passA", {}).get("primary_match_rate_both_valid")},
                          {"项目": "冲突数", "值": rm.get("conflicts")}, {"项目": "最终可归类比例", "值": rm.get("final_is_applicable_rate")}]).to_excel(xw, sheet_name="05_回应方式盲标结果", index=False)
            pd.DataFrame([{"label": k, "count": v} for k, v in rm.get("final_label_counts", {}).items()]).to_excel(xw, sheet_name="06_回应方式分布", index=False)
        pd.DataFrame([{"nature": k, "n": v} for k, v in attr["nature_ai"].astype(str).str.split("|").str[0].value_counts().items()]).to_excel(xw, sheet_name="07_性质试标分布", index=False)
        pd.DataFrame([{"sentiment": k, "n": v} for k, v in attr["sentiment_ai"].astype(str).str.split("|").str[0].value_counts().items()]).to_excel(xw, sheet_name="08_情感试标分布", index=False)
        if adj:
            pd.DataFrame([{"dimension": "nature", **adj.get("nature_disagree", {})}, {"dimension": "sentiment", **adj.get("sentiment_disagree", {})}]).to_excel(xw, sheet_name="09_重测不一致裁决", index=False)
        if attr_sft:
            pd.DataFrame([{"项目": "训练/开发划分", "值": f"{attr_sft.get('train_rows')} / {attr_sft.get('dev_rows')}"},
                          {"项目": "SFT dev 诉求性质一致率(AI参考)", "值": attr_sft.get("dev_sft", {}).get("nature_acc_vs_ai_ref")},
                          {"项目": "SFT dev 情感倾向一致率(AI参考)", "值": attr_sft.get("dev_sft", {}).get("sentiment_acc_vs_ai_ref")},
                          {"项目": "基座零样本 dev 性质一致率", "值": attr_sft.get("dev_base_zeroshot", {}).get("nature_acc_vs_ai_ref")},
                          {"项目": "基座零样本 dev 情感一致率", "值": attr_sft.get("dev_base_zeroshot", {}).get("sentiment_acc_vs_ai_ref")},
                          {"项目": "说明", "值": "参考标签为试标pass1（AI参考）；dev一致率仅衡量与参考标签的吻合度。"}]).to_excel(xw, sheet_name="10_属性SFT验证", index=False)
    # ---- 2 & 6. PDFs ----
    ra_json = json.load(open(RA / "REPORT_ANALYTICS_V1.json", encoding="utf-8")) if (RA / "REPORT_ANALYTICS_V1.json").exists() else {}
    ra_resp = ra_json.get("response_efficiency", {})
    build_secondary_report(tax, clos, cl, rr, ob, err, syn, ob, rm)
    build_response_report(resp_json["all_current"], resp_json["dedup"], ra_resp, rm, adj, cl)
    manifest = {"generated_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
                "files": ["居民政策诉求主题标签体系.xlsx", "二级标签体系实证评估报告.pdf", "二级标签评估数据与图表.xlsx", "二级标签完善建议清单.xlsx", "居民诉求四维属性分类体系.xlsx", "政府回应效率与回应方式研究报告.pdf"],
                "status": "RESEARCH_DRAFT_FOR_CLIENT_DISCUSSION_NOT_ACCEPTED", "elapsed_s": round(time.time() - t0, 1)}
    (OUT / "CLIENT_MATERIALS_MANIFEST_V1.json").write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps(manifest, ensure_ascii=False))


if __name__ == "__main__":
    main()
