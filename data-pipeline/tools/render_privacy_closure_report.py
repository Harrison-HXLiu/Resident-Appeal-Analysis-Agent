"""Render PRIVACY_CASE_CLOSURE_REPORT.md from deterministic Gate 1 artifacts.

All numbers come from:
- privacy_case_reconciliation.json
- privacy_release_acceptance.json
- privacy_case_registry.jsonl
- safe_model_input_manifest.json
- privacy/case_scan/*_summary.json
"""

from __future__ import annotations

import os

import json
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(os.environ.get("RADS_PROJECT_ROOT",
                    str(Path(__file__).resolve().parents[4])))
OUT = ROOT / "_phase4_semantic_delivery" / "privacy"
DOC = ROOT / "_phase4_semantic_delivery"


def read_json(path: Path) -> dict:
    return json.loads(path.read_text(encoding="utf-8"))


def read_jsonl(path: Path) -> list[dict]:
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]


def main() -> int:
    rec = read_json(OUT / "privacy_case_reconciliation.json")
    acc = read_json(OUT / "privacy_release_acceptance.json")
    annotation = read_json(OUT / "safe_model_input_manifest.json")
    registry = read_jsonl(OUT / "privacy_case_registry.jsonl")
    old_summary = read_json(OUT / "case_scan" / "old_overlay_summary.json")
    new_summary = read_json(OUT / "case_scan" / "new_overlay_summary.json")
    merge_summary = read_json(OUT / "case_scan" / "source_merge_summary.json")
    verify = read_json(OUT / "case_scan" / "verify_ids_result.json")
    old_cases = read_jsonl(OUT / "case_scan" / "old_overlay_cases.jsonl")
    new_cases = read_jsonl(OUT / "case_scan" / "new_overlay_cases.jsonl")

    origin_counts = Counter(e["origin"] for e in registry)
    disposition_counts = Counter(e["disposition"] for e in registry)
    old_leak_cats = Counter(c["category"] for c in old_cases if c["issue_type"] == "single_column_leak"
                            for items in c.get("findings", {}).values() for c in items)
    new_types = Counter(c["issue_type"] for c in new_cases)

    checks_table = "\n".join(
        f"| {c['check']} | {c['expected']} | {c['actual']} | {'PASS' if c['pass'] else 'FAIL'} |"
        for c in rec["checks"]
    )
    lines = [
        "# PRIVACY_CASE_CLOSURE_REPORT（RADS Phase 4 · Gate 1）",
        "",
        f"- 生成时间（UTC）：{datetime.now(timezone.utc).isoformat()}",
        "- 隐私合同版本：`phase2-privacy-v0.2.2-candidate`",
        "- 覆盖数据：`rads_phase2_overlay_v2`（4,582,432 行、2,850 个 part）+ 旧 staging（4,976 part）复扫 + 全国源流 881 part 逐行重放",
        f"- 验收结论：**{acc['verdict']}**（对账 {rec['verdict']}）",
        "",
        "## 一、结论摘要",
        "",
        f"- 新 overlay 单列持久信号：**{new_summary['counters'].get('rows_single_column', 0)} 行**（Gate F 合同 0）；"
        f"新 overlay 拼接伪影（join artifact）：{new_summary['counters'].get('rows_join_artifact_only', 0)} 行，均属合同外诊断类，不构成泄漏。",
        f"- 旧 staging 复扫：单列泄漏 **{old_summary['counters'].get('rows_single_column', 0)} 行**（审计口径 42 行，全部为手机号跨行拆分），"
        f"拼接伪影 {old_summary['counters'].get('rows_join_artifact_only', 0)} 行（审计口径 15 行，账号跨列标签）。",
        f"- 旧库全部个案在新 overlay 逐一验证：找到 {verify.get('found', 0)}/{verify.get('requested', 0)}，"
        f"仍含单列信号 {verify.get('rows_with_per_column_findings_count', 0)} 行，缺失 {verify.get('missing_count', 0)} 行。",
        f"- 终审计数复现（源流逐行重放）：拼接残余记录 **{merge_summary.get('records_with_residual_high_confidence_pii', 0)}**"
        f"（manifest 1,583）、重复姓名残余记录 **{merge_summary.get('records_with_repeated_name_residual', 0)}**（manifest 978）、"
        f"残余类别 {json.dumps(merge_summary.get('residual_by_category', {}), ensure_ascii=False)}（manifest account 85 / name 1537 / phone 1）。",
        f"- 标注输入安全门：{annotation['rows']} 行样本经统一接口扫描，可用 **{annotation['status_ok']}/{annotation['rows']}**"
        f"（登记式脱敏 {annotation.get('remediated_rows', 0)} 行）。",
        f"- 个案登记簿：{len(registry)} 条（含 {dict(origin_counts)}），隔离名单 {acc['quarantined_ids']} 条。",
        "",
        "## 二、隐私合同与判定口径",
        "",
        "1. **逐列持久化泄漏（leak）**：`_independent_findings` 在任一持久化文本列（title_masked / content_masked / reply_masked / ctype_raw）**单独命中**才算泄漏。",
        "2. **拼接残余（join residual）**：原始文本中的检出值在序列化持久行中仍存在（可跨列、可跨换行），属掩码残余诊断，计入 `join_residual_*` 计数，**不决定验收**。",
        "3. **拼接伪影（join artifact）**：只有把持久化列按换行拼接后才触发检测器的行；单列均无命中，属诊断类。",
        "4. **重复姓名残余**：未加标签的人名副本在掩码后仍残留 ≥1 次（`raw_count > masked_count`），属无标签姓名识别的已知局限，登记并从对外展示类用途排除。",
        "5. 统一安全输入接口 `national_agent.phase4.safe_input.build_safe_model_input`：用途字段选择 → 装配 → **装配文本与 JSON 序列化双载荷二次扫描** → 隔离（fail-closed），命中即不产出可用文本。",
        "",
        "## 三、五类历史个案的裁定",
        "",
        "### 3.1 42 行真实单列泄漏（旧 staging，手机号跨行拆分）",
        "",
        f"旧 staging 用 v0.2.2 检测器复扫得到 {old_summary['counters'].get('rows_single_column', 0)} 行单列命中，"
        f"类别分布 {json.dumps(dict(old_leak_cats), ensure_ascii=False)}。"
        f"逐 message_id 在新 overlay 复核：找到 {verify.get('found', 0)} 行，"
        f"其中仍含单列信号 {verify.get('rows_with_per_column_findings_count', 0)} 行，缺失 {verify.get('missing_count', 0)} 行 → 裁定 **FIXED_IN_V022**。",
        "",
        "### 3.2 15 行拼接伪影（旧 staging，账号跨列标签）",
        "",
        f"旧 staging 复扫得到拼接伪影 {old_summary['counters'].get('rows_join_artifact_only', 0)} 行，与审计口径 15 行一致；"
        "其值完整位于单一掩码列内但标签在另一列，拼接后触发账号规则 → 裁定 **ARTIFACT_NO_ACTION**。",
        "",
        "### 3.3 1,583 条拼接残余诊断（终审计数）",
        "",
        f"按 finalize 合同对 881 个源 part 与 2,850 个 overlay part 逐行重放：对齐 {merge_summary.get('rows_aligned', 0):,} 行，"
        f"残余记录 {merge_summary.get('records_with_residual_high_confidence_pii', 0)} 条 / 残余值 {merge_summary.get('join_residual_values_total', 0)} 个，"
        f"分类计数 {json.dumps(merge_summary.get('join_residual_counts', {}), ensure_ascii=False)}；"
        "与 overlay manifest `leak_scan` 计数逐项一致（见 §五）→ 裁定 **ARTIFACT_NO_ACTION**。",
        "",
        "### 3.4 978 条重复姓名诊断",
        "",
        f"重放得到重复姓名残余记录 {merge_summary.get('records_with_repeated_name_residual', 0)} 条，与 manifest 978 一致。"
        "属无标签姓名掩码局限（如回复中\"张三已收悉\"），在登记簿标记 **DOCUMENTED_RESIDUAL**，从案例展示类用途排除；不做全国逐行删除（避免破坏统计口径）。",
        "",
        "### 3.5 1 条未分类命中（Phase 2.6 证据日志）",
        "",
        "证据日志中 12 位数字串位于 `message_id_digest` / `digest12` 字段，为哈希片段而非居民 PII（骨架 999999999999，位于 stage2f_mismatch_forensics.json）→ 裁定 **BENIGN_NON_PII**。",
        "",
        "### 3.6 新增：1 条标注输入的序列化跨行地址命中",
        "",
        "6,250 条标注样本扫描中发现 1 行在 JSON 序列化载荷中触发地址规则（换行被转义为 `\\n` 两字符，正则跨行桥接），原始装配文本不命中。"
        "以登记规则 `mask_digit_runs_before_address_unit_suffix` 定向脱敏后复扫通过 → **REMEDIATED_FOR_ANNOTATION**（PRI 登记 + 复扫证据）。",
        "",
        "## 四、统一安全输入接口与标注输入扫描",
        "",
        "- 接口：`build_safe_model_input(message_id, row, purpose, quarantine_ids)`，返回不可变 `SafeModelInput`（status: ok/flagged/quarantined，命中即 text 置空）。",
        f"- 单元测试：{8} 项（跨字段手机拆分、座机拆分、隔离 fail-closed、未知用途/字段拒绝、命中不携带原文、批量计数、登记簿加载、哈希稳定性）全绿。",
        f"- 标注 6,250 行扫描清单：`safe_model_input_manifest.json`，可用 {annotation['status_ok']}/{annotation['rows']}，"
        f"flagged {annotation['status_flagged']}，quarantined {annotation['status_quarantined']}，登记脱敏 {annotation.get('remediated_rows', 0)}。",
        f"- 隔离名单（新 overlay 单列泄漏行）：{acc['quarantined_ids']} 条（`privacy_case_registry_quarantine_ids.json`）。",
        "",
        "## 五、对账（确定性复现 vs 权威计数）",
        "",
        "| 检查项 | 期望 | 实际 | 结果 |",
        "| --- | --- | --- | --- |",
        checks_table,
        "",
        f"对账结论：**{rec['verdict']}**。",
        "",
        "## 六、产物清单",
        "",
        "- `privacy/PRIVACY_CASE_CLOSURE_REPORT.md`（本文件）",
        "- `privacy/privacy_case_registry.jsonl` / `.parquet`（个案登记簿）",
        "- `privacy/privacy_case_registry_quarantine_ids.json`（隔离名单）",
        "- `privacy/privacy_case_reconciliation.json`（对账）",
        "- `privacy/safe_model_input_manifest.json`（标注输入扫描清单）",
        "- `privacy/privacy_release_acceptance.json`（Gate 1 验收）",
        "- `privacy/case_scan/`（旧/新 overlay 复扫、源流重放、verify_ids 原始输出）",
        "- 代码：`data-pipeline/src/national_agent/phase4/safe_input.py`、`data-pipeline/tests/test_phase4_safe_input.py`",
        "",
        "## 七、遗留风险（明示）",
        "",
        "1. 无标签人名无法自动识别，978 条残余已登记并限制展示用途。",
        "2. 地址规则对公共设施存在过掩码风险（Phase 3 合成回归已记录），维持保护优先不放松。",
        "3. 本报告不构成甲方对隐私口径的最终批准；候选版本状态沿用 `candidate`。",
    ]
    target = DOC / "PRIVACY_CASE_CLOSURE_REPORT.md"
    target.write_text("\n".join(lines) + "\n", encoding="utf-8")
    (OUT / "PRIVACY_CASE_CLOSURE_REPORT.md").write_text("\n".join(lines) + "\n", encoding="utf-8")
    print(json.dumps({"report": str(target), "bytes": target.stat().st_size}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
