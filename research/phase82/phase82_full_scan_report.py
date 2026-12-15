#!/usr/bin/env python3
"""Phase 8.2 — produce the final national full-scan report (Markdown + JSON) from finalized outputs.
Safe to run on partial results (clearly marks PARTIAL)."""
from __future__ import annotations

import json
import time
from pathlib import Path

BASE = Path("/root/autodl-tmp/rads/outputs/phase82/national_rescan_v2_2026")


def load(p):
    try:
        return json.load(open(p, encoding="utf-8"))
    except Exception:
        return None


def main():
    man = load(BASE / "FULL_SCAN_MANIFEST_V1.json") or {}
    prog = load(BASE / "FULL_SCAN_PROGRESS_V1.json") or {}
    fin = load(BASE / "FULL_SCAN_FINALIZED_V1.json") or {}
    summ = load(BASE / "FULL_SCAN_SUMMARY_V1.json") or {}
    stats = load(BASE / "full_scan_stats_v1/FULL_SCAN_STATS_V1.json") or {}
    cq = load(BASE / "full_scan_city_quarter_v1/CITY_QUARTER_SUMMARY_V1.json") or {}
    pilot = load(BASE / "RESCAN_10K_SUMMARY_V1.json") or {}
    qc_anchor = load(BASE / "qc_review_v1/QC_500_REVIEW_SUMMARY_V1.json") or {}
    qc_blind = load(BASE / "qc_blind_v1/QC_BLIND_COMPARE_V1.json") or {}
    rows = int(summ.get("rows", prog.get("rows_done", 0)))
    complete = bool(rows == 1992550)
    status = "COMPLETE" if complete else "PARTIAL_IN_PROGRESS"
    lines = []
    lines.append("# 全国居民诉求候选重扫技术报告（national_rescan_v2_2026）")
    lines.append("")
    lines.append(f"生成时间：{time.strftime('%Y-%m-%d %H:%M:%S %Z')} ｜ 状态：**{status}** ｜ 标签：SFT v3_r16 约束推理（AI 参考，非人工金标）")
    lines.append("")
    lines.append("## 1. 范围与路线")
    lines.append(f"- 范围：全国去重候选池 1,992,550 行（349 城；4,582,548 正式历史 → 过滤 4,526,991 → 去重池 1,992,550）。")
    lines.append(f"- 路线：{man.get('route', 'SFT v3_r16 constrained')}；分片：{man.get('n_shards')} 片 × 约 {man.get('shard_rows')} 行（可续跑，skips 已完成分片）。")
    lines.append(f"- 进度：已完成 {prog.get('n_shards_done', 'n/a')}/{prog.get('n_shards_total', man.get('n_shards', 'n/a'))} 片，已处理 {rows:,}/{int(man.get('total_rows', 1992550)):,} 行（{100.0*rows/max(1,int(man.get('total_rows',1992550))):.4f}%）。")
    if prog.get("samples_per_s"):
        lines.append(f"- 吞吐：累计 {prog.get('samples_per_s')} 条/秒（首片 6.14 条/秒，预估全程约 90h）；解析率 {prog.get('parse_rate_done')}，合法二级率 {prog.get('legal_l2_rate_done')}。")
    lines.append("")
    lines.append("## 2. 结果汇总")
    if summ:
        lines.append(f"- 聚合状态：{summ.get('status')}；行数 {summ.get('rows'):,}；解析率 {summ.get('parse_rate')}；合法二级率 {summ.get('legal_l2_rate')}；活跃 L1 {summ.get('active_l1')}；活跃 L2 {summ.get('active_l2')}；次标签非空 {summ.get('secondary_nonempty')}（{100.0*float(summ.get('secondary_nonempty_rate', 0)):.2f}%）。")
    if stats:
        top1 = "；".join(f"{x['l1_name']} {x['share_pct']}%" for x in stats.get("l1_distribution_top5", [])[:5])
        top2 = "；".join(f"{x['l2_name']} {x['share_pct']}%" for x in stats.get("l2_distribution_top10", [])[:10])
        lines.append(f"- 一级领域 Top5：{top1}。")
        lines.append(f"- 二级事项 Top10：{top2}。")
        lines.append(f"- 覆盖：{stats.get('cities')} 城市 / {stats.get('platforms')} 平台 / {stats.get('quarters')} 个季度。")
    if cq:
        lines.append(f"- 城市×季度聚合（≥30 行）：{cq.get('eligible_city_quarters')} 个城市-季度组合，涉及 {cq.get('cities_eligible')} 城；状态 {cq.get('status')}。")
    lines.append("")
    lines.append("## 3. 质量核验（10K 试点 + 500 QC）")
    if pilot:
        lines.append(f"- 10K 试点：parse/legal {pilot.get('parse_rate')}/{pilot.get('legal_l2_rate')}，active L2 {pilot.get('active_l2')}，次标签非空 {pilot.get('secondary_nonempty')}，总量 {pilot.get('elapsed_s_total')}s。")
    if qc_anchor:
        lines.append(f"- 锚定 QC（可见预测）：SUPPORT {qc_anchor.get('review_status_counts', {}).get('SUPPORT')}/500 = {100.0*float(qc_anchor.get('ai_reference_support_rate', 0)):.1f}%。")
    if qc_blind:
        lines.append(f"- 去锚定盲复核（基座，不显示预测）：L1 一致 {100.0*float(qc_blind.get('blind_vs_sft', {}).get('l1_agreement_rate', 0)):.1f}% / L2 一致 {100.0*float(qc_blind.get('blind_vs_sft', {}).get('l2_agreement_rate', 0)):.1f}%；锚定膨胀约 24pp；两者均为 AI 参考，非人工金标。")
    lines.append("")
    lines.append("## 4. 结论与限制")
    lines.append("- 全量扫描是候选标签重扫（AI 参考），不等于人工金标或甲方验收；解析/合法率仅表示约束输出格式合法，不代表标签语义正确率。")
    lines.append("- 10K 盲复核一致率（L1 75.8% / L2 66.45%）低于 dev/freeze 指标，原因包括基座审查模型能力较弱、样本为 hash 随机而非分层；真实准确率仍需人工金标验证。")
    lines.append("- 次要议题预测率较低（试点 4.13%），次要 F1 弱；v6 过采样实验未带来显著提升。")
    lines.append("- 冻结集 v1 指标（v3_r16）：L1 .8336 / L2 .6717 / macro-F1 .5709 / 次要 F1 .1281；未达挑战目标。")
    if not complete:
        lines.append("- **本报告为部分结果（PARTIAL），全量扫描仍在后台运行；禁止将本报告表格当作全量最终统计对外发布。**")
    lines.append("")
    lines.append("## 5. 产物路径")
    for k, v in [("manifest", "FULL_SCAN_MANIFEST_V1.json"), ("progress", "FULL_SCAN_PROGRESS_V1.json"), ("summary", "FULL_SCAN_SUMMARY_V1.json"),
                 ("stats", "full_scan_stats_v1/"), ("city_quarter", "full_scan_city_quarter_v1/"), ("finalized", "FULL_SCAN_FINALIZED_V1.json")]:
        lines.append(f"- {k}: {BASE / v}")
    out = {"schema": "rads-national-full-scan-report-v1", "generated_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"), "status": status,
           "rows": rows, "expected_rows": 1992550, "complete": complete, "manifest": man, "progress": prog, "finalized": fin,
           "summary": summ, "stats_top": {k: stats.get(k) for k in ["status", "rows", "parse_rate", "legal_l2_rate", "active_l1", "active_l2", "cities", "platforms", "quarters", "secondary_nonempty_rate", "l1_distribution_top5", "l2_distribution_top10"]} if stats else None,
           "city_quarter": cq or None}
    (BASE / "FULL_SCAN_REPORT_V1.json").write_text(json.dumps(out, ensure_ascii=False, indent=2), encoding="utf-8")
    (BASE / "FULL_SCAN_REPORT_V1.md").write_text("\n".join(lines) + "\n", encoding="utf-8")
    print(json.dumps({"status": status, "rows": rows, "complete": complete}, ensure_ascii=False))


if __name__ == "__main__":
    main()
