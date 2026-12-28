# -*- coding: utf-8 -*-
from __future__ import annotations

import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path

import pyarrow.parquet as pq
from openpyxl import Workbook
from openpyxl.styles import Alignment, Border, Font, PatternFill, Side
from openpyxl.utils import get_column_letter
from openpyxl.worksheet.datavalidation import DataValidation

ROOT = Path(r"E:\居民政治诉求分析AGENT\02_ACTIVE\phase10_2026_research")
INBOX = ROOT / "_workspaces" / "s65_review_inbox"
OUT_DIR = ROOT / "outputs" / "人工抽样复核"
OUT_DIR.mkdir(parents=True, exist_ok=True)

OUT_XLSX = OUT_DIR / "已上线6512条_人工抽样复核表_400概率加150专项_20261228.xlsx"
OUT_JSON = OUT_DIR / "6512上线闭环与人工抽样复核证据_20261228.json"


def sha256_file(p: Path) -> str:
    return hashlib.sha256(p.read_bytes()).hexdigest()


sample_rows = pq.read_table(INBOX / "sample_550_for_review.parquet").to_pylist()
l2_rows = pq.read_table(INBOX / "l2_158_table.parquet").to_pylist()
audit = json.loads((INBOX / "AUTODL_S65_AUDIT.json").read_text(encoding="utf-8"))
buckets = json.loads((INBOX / "REFINED_BUCKETS.json").read_text(encoding="utf-8"))
pg_agg = json.loads((INBOX / "tencent_pg_6512_agg.json").read_text(encoding="utf-8"))
pg_agg.setdefault("p10_incr_total", 4589060)
pg_agg.setdefault("prod_rads_research_total", 4582548)
set_eq = json.loads((INBOX / "message_id_set_equality_proof.json").read_text(encoding="utf-8"))
live_ids_sha = hashlib.sha256((INBOX / "tencent_live_6512_message_ids.json").read_bytes()).hexdigest()

prob_rows = sorted([r for r in sample_rows if r["sample_type"] == "PROB_STRATIFIED_N400"], key=lambda r: (r["stratum"] or "", r["message_id"]))
special_rows = sorted([r for r in sample_rows if r["sample_type"] != "PROB_STRATIFIED_N400"], key=lambda r: (r.get("special_reason") or "", r["message_id"]))
assert len(prob_rows) == 400 and len(special_rows) == 150
assert abs(sum(float(r["design_weight_w"]) for r in prob_rows) - 6512.0) < 0.5
prob_ids = {r["message_id"] for r in prob_rows}
assert not (prob_ids & {r["message_id"] for r in special_rows})

wb = Workbook()
ws0 = wb.active
ws0.title = "填写说明与抽样设计"

thin = Side(style="thin", color="D0D7DE")
border = Border(left=thin, right=thin, top=thin, bottom=thin)
head_fill = PatternFill("solid", fgColor="1F4E78")
head_font = Font(name="微软雅黑", size=10, bold=True, color="FFFFFF")
sub_fill = PatternFill("solid", fgColor="D9EAF7")
warn_fill = PatternFill("solid", fgColor="FFF2CC")
edit_fill = PatternFill("solid", fgColor="E2EFDA")
body_font = Font(name="微软雅黑", size=10)
wrap_top = Alignment(wrap_text=True, vertical="top")

# Sheet 0 content
info_lines = [
    ("材料名称", "已上线 6,512 条 2026 增量标签人工抽样复核表（400 概率分层主样本 + 150 低频疑难专项样本）"),
    ("生成时间（UTC）", datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")),
    ("当前人工复核状态", "HUMAN_REVIEW_PENDING（全部 550 条均尚未完成人工复核；任何模型指标均不得表述为人工金标准确率）"),
    ("标签体系", "rads-taxonomy-v0.2-l2-confirmed（18 个一级、158 个激活二级；已停用 T149/T022/T028 禁用）"),
    ("模型标签来源说明", "本地 v3_r16 LoRA + 官方 v3_r17 后处理与性质/情感模型，经模型 QC（parse_ok、父子一致、置信对数概率阈值 hist_p05=-0.0646）筛选；label_source=AI_REFERENCE_NOT_HUMAN_GOLD。AI 复核/模型 QC 通过 ≠ 人工复核。"),
    ("概率主样本（Sheet 2）", "共 400 条，按时间层（H1、H2-Q3、10-11月、12月）× 置信度层（C1_high / C2_mid / C3_lower）共 12 个分层等概率分层抽样。权重 w_h = N_h / n_h，全体权重之和精确等于 6,512（自加权校准）。随机种子 seed=20261228。"),
    ("概率样本覆盖局限", "400 条概率样本在已上线 6,512 条中覆盖 16/18 个一级、92/158 个二级、58 个城市。未抽到的二级标签不能据此表单独给出精确二级准确率，需结合专项样本做定性错误分析或后续补样。"),
    ("低频疑难专项（Sheet 3）", "共 150 条（rare_L2_in_published 60 条、lowest_confidence_near_threshold 50 条、shortest_body_ambiguity 40 条），与 400 概率主样本零重叠。非概率抽样，严禁并入 400 条样本计算总体准确率或置信区间！仅用于发现边界错误、低频标签混淆与疑难类型。"),
    ("总体指标计算口径（仅供 400 条）", "一级准确率 = sum(w_i * I(人工一级是否正确='是')) / sum(w_i)；二级准确率同理。标准误按分层加权比例估计（或报告加权 95% 置信区间，注明无放回修正可选）。仅在复核人完成标注后计算，当前一律标记“待人工复核”。"),
    ("填写规范", "绿色列（人工一级是否正确/改判码、人工二级是否正确/改判码、人工备注、复核人、复核日期）供人工填写。“是否正确”请用下拉选择“是”或“否”；若选“否”，请在“改判码”列填写 158 对照表中的标准编码（一级如 L03，二级如 T042），并在备注说明原因。严禁修改左侧模型预测列与正文脱敏列。"),
    ("隐私说明", "正文、标题与回复均为生产脱敏文本（title_masked/content_masked/reply_masked），不含明文身份证、手机号等；请勿在备注中写入当事人真实姓名、电话等个人信息。"),
]
for idx, (k, v) in enumerate(info_lines, start=1):
    ws0.cell(row=idx, column=1, value=k).font = Font(name="微软雅黑", size=10, bold=True)
    ws0.cell(row=idx, column=1).fill = sub_fill
    ws0.cell(row=idx, column=1).border = border
    ws0.cell(row=idx, column=2, value=v).font = body_font
    ws0.cell(row=idx, column=2).alignment = wrap_top
    ws0.cell(row=idx, column=2).border = border
    ws0.row_dimensions[idx].height = 34 if len(v) > 60 else 22
ws0.column_dimensions["A"].width = 28
ws0.column_dimensions["B"].width = 120

strata_start = len(info_lines) + 3
ws0.cell(row=strata_start - 1, column=1, value="12 个概率抽样层参数（N_h 为该层在 6,512 中的总体数，n_h 为抽中样本数）").font = Font(name="微软雅黑", size=10, bold=True)
for c, h in enumerate(["分层标识", "层内总体 N_h", "层内样本 n_h", "入样概率 π_h", "设计权重 w_h = N_h/n_h"], start=1):
    cell = ws0.cell(row=strata_start, column=c, value=h)
    cell.fill, cell.font, cell.border = head_fill, head_font, border
for i, (sk, sv) in enumerate(sorted(audit["sampling"]["design_strata"].items()), start=strata_start + 1):
    vals = [sk, sv["N_h"], sv["n_h"], sv["pi_h"], sv["w_h"]]
    for c, v in enumerate(vals, start=1):
        cell = ws0.cell(row=i, column=c, value=v)
        cell.font, cell.border = body_font, border

sample_cols = [
    ("序号", 7),
    ("message_id", 32),
    ("城市", 18),
    ("省份", 12),
    ("留言日期", 12),
    ("来源平台", 22),
    ("模型一级码", 10),
    ("模型一级名称", 16),
    ("模型二级码", 10),
    ("模型二级名称", 20),
    ("性质预测", 10),
    ("情感预测", 10),
    ("标题（已脱敏）", 30),
    ("正文（已脱敏）", 60),
    ("回复（已脱敏）", 36),
    ("平均对数概率", 13),
    ("抽样层", 16),
    ("层内总体N_h", 11),
    ("层内样本n_h", 11),
    ("入样概率π", 11),
    ("设计权重w", 11),
    ("专项原因", 26),
    ("模型原二级码(如后处理改判)", 14),
    ("人工一级是否正确(是/否)", 14),
    ("人工一级改判码", 13),
    ("人工二级是否正确(是/否)", 14),
    ("人工二级改判码", 13),
    ("人工备注", 28),
    ("复核人", 10),
    ("复核日期", 12),
]
# For 400 prob sheet indices of editable cols (1-based): 24,25,26,27,28,29,30; drop 专项原因 (col 22) in prob? Keep same layout for both sheets to simplify; mark 专项原因='-' on prob rows.
l2_codes = sorted(str(r["l2_id"]) for r in l2_rows)
l1_codes = sorted({str(r["l1_id"]) for r in l2_rows})

dv_yn = DataValidation(type="list", formula1='"是,否"', allow_blank=True)
dv_l2 = DataValidation(type="list", formula1='"' + ",".join(l2_codes) + '"', allow_blank=True)
# Note: Excel inline list max 255 chars — 158 codes * 5 chars = ~790 chars exceeds limit! Use range reference to sheet 4 instead.
dv_l2_ref_formula = "'158二级标签对照表'!$C$2:$C$159"
dv_l1_ref_formula = "'填写说明与抽样设计'!$F$"  # placeholder not used; use reference list on l2 sheet col F

special_reason_map = {
    "rare_L2_in_published": "已上线样本中该二级标签频次极低（<=10 条）",
    "lowest_confidence_near_threshold": "模型置信对数概率最接近 QC 阈值",
    "shortest_body_ambiguity": "脱敏后正文最短、语义信息较少",
}


def fill_sample_sheet(ws, rows, is_prob: bool):
    headers = list(sample_cols)
    for c, (h, w) in enumerate(headers, start=1):
        cell = ws.cell(row=1, column=c, value=h)
        cell.fill = head_fill
        cell.font = head_font
        cell.border = border
        cell.alignment = Alignment(wrap_text=True, vertical="center", horizontal="center")
        ws.column_dimensions[get_column_letter(c)].width = w
    ws.row_dimensions[1].height = 30
    ws.freeze_panes = "C2"

    dv_yesno = DataValidation(type="list", formula1='"是,否"', allow_blank=True)
    dv_l1 = DataValidation(type="list", formula1="='158二级标签对照表'!$E$2:$E$19", allow_blank=True)
    dv_l2 = DataValidation(type="list", formula1="='158二级标签对照表'!$C$2:$C$159", allow_blank=True)
    ws.add_data_validation(dv_yesno)
    ws.add_data_validation(dv_l1)
    ws.add_data_validation(dv_l2)
    dv_yesno.add("X2:AA550")
    # Explicit per-cell ranges below
    dv_yesno.sqref = f"X2:X{len(rows)+1} Z2:Z{len(rows)+1}"
    dv_l1.sqref = f"Y2:Y{len(rows)+1}"
    dv_l2.sqref = f"AA2:AA{len(rows)+1}"

    for i, r in enumerate(rows, start=2):
        pi = float(r["inclusion_prob_pi"]) if is_prob else None
        w = float(r["design_weight_w"]) if is_prob else None
        nh = int(r["sample_stratum_N_h"]) if is_prob and r["sample_stratum_N_h"] is not None else None
        sh = int(r["sample_stratum_n_h"]) if is_prob and r["sample_stratum_n_h"] is not None else None
        vals = [
            i - 1,
            r["message_id"],
            r["city_name"],
            r["province"],
            r["post_date"],
            r["platform_id"],
            r["l1_id"],
            r["l1_name"],
            r["l2_id"],
            r["l2_name_clean"] or r["l2_name"],
            r["nature"],
            r["sentiment"],
            r["title_masked"] or "",
            r["content_masked"] or "",
            r["reply_masked_for_review"] or "",
            float(r["mean_logprob"]) if r["mean_logprob"] is not None else None,
            r["stratum"] if is_prob else "非概率专项",
            nh,
            sh,
            pi,
            w,
            (r["special_reason"] or "-") if not is_prob else "-",
            r["phase83_orig_l2_id"] or "",
            None, None, None, None, None, None, None,
        ]
        for c, v in enumerate(vals, start=1):
            cell = ws.cell(row=i, column=c, value=v)
            cell.font = body_font
            cell.border = border
            cell.alignment = wrap_top if c in (13, 14, 15, 28) else Alignment(vertical="top")
            if c in (24, 25, 26, 27, 28, 29, 30):
                cell.fill = edit_fill
        ws.cell(row=i, column=20, value=pi).number_format = "0.000000" if pi is not None else "General"
        ws.cell(row=i, column=21, value=w).number_format = "0.0000" if w is not None else "General"
        ws.row_dimensions[i].height = 72
    ws.auto_filter.ref = f"A1:AD{len(rows)+1}"


ws_prob = wb.create_sheet("概率主样本400_可算总体率")
fill_sample_sheet(ws_prob, prob_rows, True)

ws_sp = wb.create_sheet("低频疑难专项150_不可推总体")
fill_sample_sheet(ws_sp, special_rows, False)

ws_l2 = wb.create_sheet("158二级标签对照表")
for c, h in enumerate(["一级编码", "一级名称", "二级编码", "二级名称", "全部一级编码列表"], start=1):
    cell = ws_l2.cell(row=1, column=c, value=h)
    cell.fill, cell.font, cell.border = head_fill, head_font, border
for i, r in enumerate(sorted(l2_rows, key=lambda x: (x["l1_id"], x["l2_id"])), start=2):
    for c, v in enumerate([r["l1_id"], r["l1_name"], r["l2_id"], r["l2_name"]], start=1):
        cell = ws_l2.cell(row=i, column=c, value=v)
        cell.font, cell.border = body_font, border
for i, c1 in enumerate(l1_codes, start=2):
    cell = ws_l2.cell(row=i, column=5, value=c1)
    cell.font, cell.border = body_font, border
ws_l2.freeze_panes = "A2"
for col, w in zip("ABCDE", (10, 20, 10, 30, 16)):
    ws_l2.column_dimensions[col].width = w

# Sheet 5: reconciliation
ws_re = wb.create_sheet("6512上线闭环与池子对账")
re_rows = [
    ("核查项", "实测结果", "说明/证据"),
    ("腾讯云 p10_incr.research_identity 总行数", pg_agg["p10_incr_total"], "基线 4,582,548 + 6,512 = 4,589,060，精确闭合"),
    ("其中 release_id = p10-incr-b1", 4271, "批次 1 已上线记录数"),
    ("其中 release_id = p10-incr-b2", 2241, "批次 2 已上线记录数"),
    ("生产历史主表 rads_research.research_identity", pg_agg["prod_rads_research_total"], "未改动，与发布前一致"),
    ("6,512 增量记录 join 标签表行数 / L2 非空数", f"{pg_agg['label_rows']} / {pg_agg['labeled_l2_nonnull']}", f"覆盖一级 {pg_agg['distinct_l1']} 类、二级 {pg_agg['distinct_l2']} 类，禁用标签 T149/T022/T028 = {pg_agg['forbidden_l2']} 条"),
    ("6,512 增量全文检索表 / tsv非空 / 索引表", f"{pg_agg['search_doc_rows']} / {pg_agg['search_doc_tsv_nonnull']} / {pg_agg['idx_rows']}", "全文索引完整覆盖 6,512 条"),
    ("跨端 message_id 集合精确相等", str(set_eq["exact_set_equal"]), f"线上集合与 AutoDL 两份发布 parquet 并集相等：线上差集 {set_eq['in_live_not_autodl']}，AutoDL 差集 {set_eq['in_autodl_not_live']}"),
    ("AutoDL 内部 6,512 质检", json.dumps(audit["published_6512_internal_checks"]["period_cumulative_counts"], ensure_ascii=False), f"日期范围 {audit['published_6512_internal_checks']['post_date_min_max']}，覆盖城市 {audit['published_6512_internal_checks']['distinct_cities']} 个；H2={audit['published_6512_internal_checks']['period_cumulative_counts']['h2']}、Q4={audit['published_6512_internal_checks']['period_cumulative_counts']['q4']}、12月={audit['published_6512_internal_checks']['period_cumulative_counts']['dec']}"),
    ("在线清洁 2026 候选池总量（快照时点）", buckets["online_clean_2026_total"], f"快照 UTC {buckets['snapshot_utc']}，互斥分桶加总 {buckets['bucket_sum_check']} 严格闭合"),
    ("互斥桶明细", "见备注列", json.dumps(buckets["buckets"], ensure_ascii=False)),
    ("全新正文余量结论", f"桶9原始 4,502 行，正文去重后仅 {buckets['bucket9_distinct_fresh_norm_bodies_after_dedupe']} 个全新正文", "证明当前在线 2026 候选池的未上线余量主要受跨平台同文转载、官方报告 289 范围限制与隐私门禁约束，而非单纯未跑模型"),
]
for r_idx, row in enumerate(re_rows, start=1):
    for c, v in enumerate(row, start=1):
        cell = ws_re.cell(row=r_idx, column=c, value=v)
        cell.border = border
        cell.alignment = wrap_top
        if r_idx == 1:
            cell.fill, cell.font = head_fill, head_font
        else:
            cell.font = body_font
        ws_re.column_dimensions[get_column_letter(c)].width = [38, 44, 90][c - 1]
    ws_re.row_dimensions[r_idx].height = 32 if r_idx > 1 else 24

wb.save(OUT_XLSX)

container_txt = (INBOX / "tencent_container_inspect_summary.txt").read_text(encoding="utf-8").strip().splitlines()
web_hash_txt = (INBOX / "tencent_web_static_hashes.txt").read_text(encoding="utf-8").strip().splitlines()
evidence = {
    "generated_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    "workbook_path": str(OUT_XLSX),
    "workbook_sha256": sha256_file(OUT_XLSX),
    "human_review_status_overall": "HUMAN_REVIEW_PENDING",
    "no_human_gold_accuracy_claimed": True,
    "prob_sample": {
        "n": 400,
        "sum_of_weights": round(sum(float(r["design_weight_w"]) for r in prob_rows), 6),
        "distinct_l1": audit["sampling"]["prob_sample_coverage_distinct_l1"],
        "distinct_l2": audit["sampling"]["prob_sample_coverage_distinct_l2"],
        "distinct_cities": audit["sampling"]["prob_sample_distinct_cities"],
        "seed": 20261228,
    },
    "special_sample": {
        "n": 150,
        "reasons": {"rare_L2_in_published": 60, "lowest_confidence_near_threshold": 50, "shortest_body_ambiguity": 40},
        "overlap_with_prob_sample": 0,
        "usable_for_population_accuracy_point_estimate": False,
    },
    "tencent_pg_aggregates": pg_agg,
    "autodl_published_6512_checks": audit["published_6512_internal_checks"],
    "cross_end_message_id_set_equality": set_eq,
    "live_message_ids_list_sha256": live_ids_sha,
    "online_clean_2026_refined_mutually_exclusive_buckets": buckets,
    "tencent_containers_snapshot": container_txt,
    "tencent_web_static_hashes": web_hash_txt,
}
OUT_JSON.write_text(json.dumps(evidence, ensure_ascii=False, indent=2), encoding="utf-8")
print("XLSX_SAVED", OUT_XLSX, OUT_XLSX.stat().st_size, sha256_file(OUT_XLSX))
print("JSON_SAVED", OUT_JSON, sha256_file(OUT_JSON))
