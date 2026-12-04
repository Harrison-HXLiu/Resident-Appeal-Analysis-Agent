from __future__ import annotations

import csv
import hashlib
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
CLOSURE = ROOT / "_phase26_quality_closure"
OUT = CLOSURE / "PHASE26_MASTER_REPORT.md"


def load(name: str) -> dict:
    return json.loads((CLOSURE / name).read_text(encoding="utf-8"))


def load_optional(name: str) -> dict:
    path = CLOSURE / name
    return json.loads(path.read_text(encoding="utf-8")) if path.is_file() else {}


def csv_rows(path: Path) -> list[dict]:
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        return list(csv.DictReader(handle))


def choose_final_status(progress: dict, required_technical: list[bool], failed: bool) -> str:
    if failed:
        return "FAIL"
    if progress.get("blockers") or not all(required_technical):
        return "BLOCKED"
    return "DATA_FOUNDATION_TECHNICAL_READY_PENDING_APPROVAL"


def final_regression_ready(regression: dict) -> bool:
    tests = regression.get("tests")
    return (
        regression.get("status") == "PASS"
        and regression.get("returncode") == 0
        and regression.get("xml_from_current_run") is True
        and all(regression.get(key) == 0 for key in ("failed", "errors", "skipped"))
        and isinstance(tests, int)
        and not isinstance(tests, bool)
        and tests >= 492
        and regression.get("excluded") == []
    )


def main() -> None:
    progress = load("PHASE26_PROGRESS.json")
    d2 = load("d2_acceptance.json")
    overlay = load_optional("overlay_rc2_acceptance.json")
    gate6 = load("gate6_pilot/pilot_foundation_validation.json")
    rows = load("ROW_COUNT_DISCREPANCY.json")
    admin = load("admin_mapping_validation.json")
    scenarios = csv_rows(ROOT / "_phase25_overnight/dedupe/dedupe_scenario_summary.csv")
    national = [row for row in scenarios if row["scope"] == "national"]
    readiness = csv_rows(CLOSURE / "gate6_pilot/city_quarter_report_readiness.csv")
    chapter_rows = csv_rows(CLOSURE / "gate6_pilot/report_chapter_availability.csv")
    available = [row for row in readiness if row["availability_status"] in {"READY_FOR_DESCRIPTIVE_ANALYSIS", "PARTIAL_COVERAGE"}]
    rc2_path = ROOT / "warehouse/phase2_candidate/rc2/rads-v1.0-rc2-candidate/acceptance_report.json"
    rc2 = json.loads(rc2_path.read_text(encoding="utf-8")) if rc2_path.is_file() else {}
    sys.path.insert(0, str(CLOSURE / "tools"))
    import rc2_reader

    verification_path = CLOSURE / "rc2_deep_verification.json"
    try:
        if not rc2_path.with_name("manifest.json").is_file():
            verification = {"status": "NOT_RUN", "reason": "RC2_MANIFEST_MISSING", "deep": True}
        else:
            verification = rc2_reader.verify(rc2_path.with_name("manifest.json"), deep=True)
    except (OSError, ValueError, KeyError) as exc:
        verification = {"status": "FAIL", "error": str(exc), "deep": True}
    verification["verified_at_utc"] = datetime.now(timezone.utc).isoformat()
    verification["manifest_sha256"] = hashlib.sha256(rc2_path.with_name("manifest.json").read_bytes()).hexdigest() if rc2_path.with_name("manifest.json").is_file() else None
    verification["acceptance_report_sha256"] = hashlib.sha256(rc2_path.read_bytes()).hexdigest() if rc2_path.is_file() else None
    verification_path.write_text(json.dumps(verification, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    try:
        final_regression = json.loads((CLOSURE / "logs/final_regression.json").read_text(encoding="utf-8"))
    except (OSError, ValueError):
        final_regression = {"status": "NOT_RUN"}
    excluded_text = "; ".join(
        f"{item.get('path')}（{item.get('reason')}）" for item in final_regression.get("excluded", [])
    ) or "无"
    try:
        gate7_matrix = json.loads((CLOSURE / "gate7_regression_matrix.json").read_text(encoding="utf-8"))
    except (OSError, ValueError):
        gate7_matrix = {"status": "NOT_RUN"}
    try:
        protected_audit = json.loads((CLOSURE / "protected_assets_final_audit.json").read_text(encoding="utf-8"))
    except (OSError, ValueError):
        protected_audit = {"status": "NOT_RUN"}
    gate7_requirements = gate7_matrix.get("requirements", [])
    gate7_valid = (
        gate7_matrix.get("status") == "PASS" and len(gate7_requirements) == 16
        and all(
            item.get("status") == "PASS" and isinstance(item.get("evidence"), list)
            and bool(item.get("evidence"))
            and all(test.get("executed") is True and test.get("passed") is True for test in item.get("evidence", []))
            for item in gate7_requirements
        )
    )
    protected_valid = protected_audit.get("status") == "PASS" and bool(protected_audit.get("checks")) and all(
        value is True for value in protected_audit.get("checks", {}).values()
    )
    required_technical = [
        d2.get("status") == "PASS", overlay.get("status") == "PASS",
        gate6.get("status") == "PASS", rc2.get("technical_acceptance_status") == "PASS",
        verification.get("status") == "PASS" and verification.get("deep") is True,
        final_regression_ready(final_regression),
        gate7_valid, protected_valid,
        progress.get("gates", {}).get("Gate 7", {}).get("status") == "COMPLETE",
        progress.get("gates", {}).get("Gate 9", {}).get("status") == "COMPLETE",
        all(
            progress.get("gates", {}).get(gate, {}).get("status") == "COMPLETE"
            for gate in ("Gate 0", "Gate 1", "Gate 2", "Gate 3", "Gate 4", "Gate 5", "Gate 6", "Gate 7", "Gate 8", "Gate 9")
        ),
    ]
    failed = verification.get("status") == "FAIL" or any(document.get("status") in {"FAIL", "FAILED"} for document in (d2, overlay, gate6, rc2, final_regression, gate7_matrix, protected_audit)) or any(
        value.get("status") in {"FAIL", "FAILED"}
        for value in progress.get("gates", {}).values()
    )
    final_status = choose_final_status(progress, required_technical, failed)
    scenario_lines = "\n".join(
        f"| {row['scenario_id']} | {row['promoted_tiers'] or '无'} | {int(row['d1_records']):,} | {int(row['scenario_removed_records']):,} | {int(row['records_after_scenario']):,} |"
        for row in national
    )
    readiness_lines = "\n".join(
        f"| {row['report_city']} | {row['quarter']} | {int(row['current_message_identities']):,} | {row['availability_status']} | {row['comparability_status']} |"
        for row in readiness if row["report_city_code"] in {"320500", "110000", "310000"}
    )
    blocked_chapters = "\n".join(f"- {row['chapter']}：{row['generation_status']}；{row['reason_or_limit']}" for row in chapter_rows if row["generation_status"] != "READY")
    pilot_scenario_lines = "\n".join(
        f"| {row['report_city']} | {row['quarter']} | {int(row['current_message_identities']):,} | "
        f"{int(row['candidate_d2_reduction_s1_source_key_sum'] or 0):,} | "
        f"{int(row['candidate_d2_reduction_s2_source_key_sum'] or 0):,} | "
        f"{int(row['candidate_d2_reduction_s3_source_key_sum'] or 0):,} |"
        for row in readiness if row["report_city_code"] in {"320500", "110000", "310000"}
    )
    overlay_status = overlay.get("status", "NOT_RUN")
    overlay_complete = overlay_status == "PASS" and overlay.get("new_rows") == 4582432
    overlay_checkpoint = progress.get("gates", {}).get("Gate 5", {}).get("preserved_checkpoint", {})
    overlay_blocked_answer = (
        f"未完成。全国任务在 {overlay_checkpoint.get('completed_tasks', 0)}/922 个任务、"
        f"{overlay_checkpoint.get('completed_sources', 0)}/881 个源文件、"
        f"{overlay_checkpoint.get('rows_written', 0):,}/4,582,432 行时因后台命令工具超时被终止；"
        "partial staging 已保留，但无 manifest、无正式输出、无独立验收，不能声称新版规则已实际完成全国应用。"
        "当前run window已于13:29:39进入finalization预留期，ResourceGuard要求保留1800秒，"
        "在未授权延长deadline前不能诚实续跑并完成最终对账。"
        "已生成partial checkpoint清单，登记4,976个part的字节数/SHA256/行数、统一schema及剩余49个任务，见 logs/overlay_partial_checkpoint_manifest.json。"
    )
    answers = [
        ("前任Agent的代码是否完整接管？", "是。以 phase25-data-hardening / 0547113 为基线，建立恢复提交 1a94d58 和 phase26-quality-closure 分支；接管审查见 TAKEOVER_REVIEW.md。"),
        ("两个曾损坏的测试文件是否经过独立审查？", "是。独立审查对象为 test_phase25_dedupe.py 与 test_phase25_incremental.py：前者 UTF-8、导入和 37 个测试函数均有效；后者存在导入位置、重复导入和显式 src bootstrap 等结构清理项，未发现 skip/xfail 或弱化断言。详见 TAKEOVER_REVIEW.md，后续修复均纳入回归。"),
        ("磁盘空间读数差异是否查明？", "已核验当前 E:/C:/D: 实测值；历史 33.07 GiB 与 269.8 GiB 不能由当前三块盘直接复现，判定为不同时间或卷/统计口径，未用于当前预算。"),
        ("ResourceGuard是否具备运行中保护？", "已实现物理内存、系统Commit、进程树、输出盘、临时盘、GPU、deadline、写入前磁盘保留线和JSONL监控；最终运行证据以 RESOURCE_GUARD_REVIEW.md 与 resource_monitor.jsonl 为准。"),
        ("D2全国analysis是否完成？", f"验收状态 {d2.get('status', 'NOT_RUN')}；RUN_STATUS、五阶段、七交付物、S0–S3及来源谱系均由 d2_acceptance.json 记录。"),
        ("之前缺失的七个产物是否全部生成？", "是" if d2.get("checks", {}).get("all_seven_deliverables_plus_gate1_summary") else "尚未全部验收。名单：FILE_LINEAGE_REPORT.md、file_overlap_matrix.csv、source_lineage_graph.json、dedupe_candidate_tiers.csv、dedupe_scenario_summary.csv、city_quarter_dedupe_impact.csv、dedupe_review_priority.csv。"),
        ("不同去重情景的全国及城市数据量分别是多少？", "全国情景如下；城市/季度/来源文件明细见 city_quarter_dedupe_impact.csv 与 dedupe_scenario_summary.csv。所有减少量均为候选情景，不自动应用。\n\n| 情景 | 晋级层级 | D1 | 候选减少 | 情景后 |\n|---|---|---:|---:|---:|\n" + scenario_lines + "\n\n苏州、北京、上海试点城市季度如下；S1–S3列为候选减少量，情景后量等于D1减对应列，完整全国城市季度表见CSV。\n\n| 城市 | 季度 | D1当前身份 | S1候选减少 | S2候选减少 | S3候选减少 |\n|---|---|---:|---:|---:|---:|\n" + pilot_scenario_lines),
        ("是否发现新的错误身份合并？", "未执行任何自动合并；A/B/C/U均为待复核候选。URL跨平台/城市强身份组单列复核，不能以文本相同推断同一居民或错误合并。"),
        ("19,778,712与20,111,212的差异来自哪里？", f"机器支持的四表合计 {rows.get('authoritative_rows', 19778712):,}，由 classification_input {rows.get('datasets', {}).get('classification_input', {}).get('rows_actual', 4582432):,}、current_message_index {rows.get('datasets', {}).get('current_message_index', {}).get('rows_actual', 4582548):,}、history_versions {rows.get('datasets', {}).get('history_versions', {}).get('rows_actual', 5306866):,} 和 standard_observations {rows.get('datasets', {}).get('standard_observations', {}).get('rows_actual', 5306866):,} 组成，四表行数与各自 manifest 全部一致。20,111,212 仅出现在历史叙述/进度文档，差 {rows.get('difference_rows', 332500):,} 行没有第五表、manifest 或逐行桥接支持，属于未证实的叙述口径不一致，不能解释为清洗损失，也不得作为实测行数。"),
        ("是否发现新的严重数据质量问题？", "已核验日期、文本、回复、部门、身份与行数质量；严重问题及数量见 GATE3_QUALITY_CLOSURE.md。无正式主题分类，不得把弱标签当正式结果。"),
        ("官方行政区划及报告统计城市关系是否明确？", f"候选映射验收 {admin.get('status', 'NOT_RUN')}；363内部键、357候选官方码键、337个不同官方码，6个未解析键保留待人工确认。来源城市、实际行政单位、官方码和报告统计城市分字段管理。"),
        ("最新脱敏规则是否实际应用到全国分类输入？", f"新版规则 {', '.join(overlay.get('privacy_versions', [])) or 'NOT_RUN'}；overlay验收 {overlay_status}；实际写入 {overlay.get('new_rows', 0):,} 行。已实际使用v0.2.1对带地址标签字段遮蔽至句末，修复真实源文件中超过120字住址后的门牌楼栋残余，并非仅升级版本号。15字段、双哈希逐行重算、原始标准 observations 全量脱敏规则重放、881个源文件独立子进程峰值记录、全量持久化PII扫描与键对账见 overlay_rc2_acceptance.json。" if overlay_complete else overlay_blocked_answer),
        ("新旧脱敏数据的差异及残余风险是什么？", f"相对candidate-001分类输入，标题/正文脱敏文本变化 {overlay.get('title_content_masked_text_changed', 0):,} 行；新增回复脱敏及模型输入身份；独立持久化PII信号 {overlay.get('independent_persisted_pii_records', 'NOT_RUN')} 条。privacy_version_diff.csv、privacy_quality_summary.json、privacy_review_candidates及两份隐私报告均由同一次全量审计生成。残余风险：复杂姓名、无门牌地址、图片/附件、拆分书写仍需受控人工复核，规则通过不是合规认证。" if overlay_complete else "无法验收。partial staging 不是正式新版脱敏数据，七项隐私证据产物未生成；不得把部分行数当作全国差异或零PII证据。残余风险仍包括复杂姓名、无门牌地址、图片/附件、拆分书写及跨字段组合信息，规则通过也不等于合规认证。"),
        ("本地GPU实验是否具有实际质量收益？", "已检查PyTorch/CUDA/Transformers可用性并执行确定性规则合成边界回归；全国新版规则独立重放尚未完成，不能把partial staging称为全国重放通过。未验证经授权本地中文NER模型，1,000条标注样本、10,000条吞吐量及CPU/GPU对比均为NOT_RUN。未执行全国正式主题分类或付费模型调用，不能声称本地GPU实验提升了正式分类质量。"),
        ("哪些城市及季度已经具备报告数据基础？", f"全国矩阵覆盖 {gate6.get('scope', {}).get('city_quarters', len(readiness))} 个城市季度、{len(gate6.get('scope', {}).get('cities', {}))} 个候选行政码；其中 {len(available)} 个达到描述分析或部分覆盖。苏州市、北京市、上海市场景如下；完整矩阵见 city_quarter_report_readiness.csv。NO_DATA 不等于零诉求。\n\n| 城市 | 季度 | 当前身份 | 可用性 | 可比性 |\n|---|---|---:|---|---|\n" + readiness_lines),
        ("哪些研究指标暂时无法可靠计算？", "\n".join(blocked_chapters)),
        ("数据清洗与存储是否可以正式交接其他开发人员？", f"RC2总体验收 {rc2.get('acceptance_status', 'NOT_RUN')}，技术验收 {rc2.get('technical_acceptance_status', 'NOT_RUN')}；本次RC2深校验 {verification.get('status')}（deep={verification.get('deep')}，校验资产/文件 {verification.get('checked_assets', 0)}）。仅在D2、overlay、报告基础、回归和RC2深校验全部通过后，才可作技术交接。业务规则仍为candidate/pending_approval。"),
        ("后续分类和研究报告还需要哪些业务确认？", "需确认主题标签15/18表内不一致、正式分类模型与版本、D2情景采用、6个未解析城市键、报告城市归并、人口分母、最小样本、部门归一、公开案例审批及缺季度呈现规则。"),
        ("当前是否仍需要租用服务器或调用API？", "当前资产与确定性治理不需要。正式主题分类若获批准，再评估本地8GB显存可行性；不得擅自租服务器、调用付费API或上传居民数据。"),
        ("实际测试结果、Git提交、数据版本及未完成事项是什么？", f"最终回归状态 {final_regression.get('status', 'NOT_RUN')}：{final_regression.get('tests', 0)} 项，通过 {final_regression.get('passed', 0)}，失败 {final_regression.get('failed', '未知')}，错误 {final_regression.get('errors', '未知')}，跳过 {final_regression.get('skipped', '未知')}；排除项：{excluded_text}。Gate 7 十六项证据矩阵状态 {gate7_matrix.get('status', 'NOT_RUN')}，合成增量 real_incremental=0、18 场景、故障注入和并发冲突结果以该矩阵为准。基线0547113、恢复1a94d58、最终本地提交 {progress.get('gates', {}).get('Gate 9', {}).get('commit', 'NOT_RUN')}（未推送远程）。数据版本：rads-v1.0-rc2-candidate（组合候选，NOT_PUBLISHED）。未完成项：{'; '.join(progress.get('blockers', [])) or '无'}；任何NOT_RUN/FAIL不得静默省略。"),
    ]
    lines = ["# Phase 2.6 主验收报告", "", f"生成时间：{datetime.now(timezone.utc).isoformat()}", f"最终状态：**{final_status}**", "",
             "> 本报告只依据本地产物、命令输出和测试证据。候选分析不自动发布，公开回复不等于办结，留言量不等于居民比例。", "",
             "## 二十项问答", ""]
    for index, (question, answer) in enumerate(answers, 1):
        lines.extend([f"### {index}. {question}", "", answer, ""])
    lines.extend(["## Gate状态", "", "| Gate | 状态 | 验收 |", "|---|---|---|"])
    for gate, value in progress.get("gates", {}).items():
        lines.append(f"| {gate} | {value.get('status', 'NOT_RUN')} | {value.get('acceptance_status', '见进度证据')} |")
    lines.extend(["", "## 未完成与限制", "", *[f"- {item}" for item in progress.get("blockers", [])],
                  "- 正式主题分类未执行；所有业务审批保持pending。", "- 本报告不替代受控数据访问审批。", ""])
    OUT.write_text("\n".join(lines), encoding="utf-8")
    print(json.dumps({"status": final_status, "report": str(OUT)}, ensure_ascii=False))


if __name__ == "__main__":
    main()
