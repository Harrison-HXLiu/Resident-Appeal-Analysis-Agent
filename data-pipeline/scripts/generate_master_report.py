from __future__ import annotations

import csv
import json
import os
import xml.etree.ElementTree as ET
from collections import Counter
from pathlib import Path
from typing import Any

import polars as pl

ROOT = Path(os.getenv("RADS_PROJECT_ROOT", Path(__file__).resolve().parents[2]))
EVIDENCE = ROOT / "_phase1_evidence"


def load_json(relative: str) -> Any:
    return json.loads((ROOT / relative).read_text(encoding="utf-8-sig"))


def csv_rows(relative: str) -> list[dict[str, str]]:
    with (ROOT / relative).open(encoding="utf-8-sig", newline="") as handle:
        return list(csv.DictReader(handle))


def fmt_int(value: Any) -> str:
    return f"{int(value):,}" if value is not None else "n/a"


def main() -> None:
    baseline = load_json("_phase1_evidence/baseline/phase0_baseline_review.json")
    pipeline = load_json("_phase1_evidence/pipeline/run_summary.json")
    version_history = load_json("_phase1_evidence/pipeline/version_history.json")
    dataset = load_json("_phase1_evidence/classification/dataset_manifest.json")
    training = load_json("_phase1_evidence/classification/model_training.json")
    throughput = load_json("_phase1_evidence/classification/throughput_benchmark.json")
    api = load_json("_phase1_evidence/api/build_summary.json")
    api_release = load_json("warehouse/gold_api/release.json")
    api_tests = load_json("_phase1_evidence/api/test_summary.json")
    api_schema = load_json("_phase1_evidence/api/schema_validation.json")
    env = load_json("_phase1_evidence/environment_baseline.json")
    date_anomalies = load_json("_phase1_evidence/pipeline/date_anomaly_summary.json")
    idempotency = load_json("_phase1_evidence/pipeline/idempotency_validation.json")
    recovery = load_json("_phase1_evidence/pipeline/recovery_validation.json")
    acceptance_path = EVIDENCE / "tests" / "phase1_acceptance.json"
    acceptance = load_json(acceptance_path.relative_to(ROOT).as_posix()) if acceptance_path.exists() else {}
    junit_path = EVIDENCE / "tests/pytest_results.xml"
    junit_suite = ET.parse(junit_path).getroot().find("testsuite") if junit_path.exists() else None
    test_counts = junit_suite.attrib if junit_suite is not None else {}
    registries = {name: csv_rows(f"warehouse/manifests/{name}.csv") for name in (
        "source_file_registry", "platform_registry", "city_registry", "department_registry",
        "source_city_mapping", "mapping_conflicts", "mapping_review_queue",
    )}
    adapters = csv_rows("_phase1_evidence/collection/adapter_registry.csv")
    adapter_results = csv_rows("_phase1_evidence/collection/adapter_validation_results.csv")
    static_pass = sum(r["static_status"] == "PASS_STATIC" for r in adapter_results)
    blocked = sum(r["access_status"] == "BLOCKED" for r in adapter_results)
    source_roles = Counter(r["source_role"] for r in registries["source_file_registry"])
    mapping_status = Counter(r["mapping_status"] for r in registries["source_file_registry"])
    province_missing = sum(not r["province_name"] for r in registries["city_registry"])
    official_pending = sum(r.get("official_code_status") == "pending_official_code" for r in registries["city_registry"])
    perf = pipeline["performance"]
    recon = pipeline["reconciliation"]
    dedupe = pipeline["dedupe_reasons"]
    identity = pipeline["identity_key_types"]
    coverage = pipeline["mapping_coverage"]
    raw = baseline["raw_file_manifest"]
    cutoff_as_of = str(api.get("observation_cutoff", {}).get("as_of", "9999"))
    cutoff_year, cutoff_month = int(cutoff_as_of[:4]), int(cutoff_as_of[5:7])
    cutoff_quarter = f"{cutoff_year}-Q{(cutoff_month - 1) // 3 + 1}"
    latest_rows = (
        pl.read_parquet(ROOT / "warehouse/gold_api/city_quarter/city_quarter.parquet")
        .filter((pl.col("quarter") != "unknown_quarter") & (pl.col("quarter") <= cutoff_quarter) & (pl.col("report_status") == "descriptive"))
        .group_by("quarter")
        .agg(pl.col("effective_records").sum().alias("records"))
        .sort("quarter", descending=True)
        .head(5)
        .to_dicts()
    )
    latest_quarter = latest_rows[0]["quarter"] if latest_rows else "unknown_quarter"
    latest_records = int(latest_rows[0]["records"]) if latest_rows else 0
    backend_rows = []
    for backend in throughput.get("backends", []):
        for measurement in backend.get("measurements", []):
            if measurement.get("requested_rows") == 100000 and measurement.get("status") == "measured":
                rps = float(measurement["rps"])
                backend_rows.append((backend["backend"], backend.get("model_version", ""), rps,
                                     latest_records / rps / 3600, pipeline["current_records"] / rps / 3600,
                                     measurement.get("peak_rss_mb")))
    gate3 = "完成（试点；正式分类未启动）" if dataset.get("input_scope") == "pipeline_full" and recon.get("difference") == 0 else "进行中/待全量重跑"
    gate7 = "完成" if acceptance.get("ok") else "待最终验收"
    lines: list[str] = []
    add = lines.append
    add("# Phase 1 全国数据工厂与苏州版整合主报告")
    add("")
    add("> 生成日期：2026-12-01（Asia/Shanghai）  ")
    add(f"> 项目根：`{ROOT}`  ")
    add("> 唯一解释器：`<approved-python>`；`PYTHONNOUSERSITE=1`。")
    add("")
    add("## 1. 执行摘要")
    add("")
    add(f"Phase 1 已交付独立 Git 工程 `national-agent/`、全国 warehouse、候选分类试点、增量采集框架、确定性统计与只读 API。正式全量流水线处理 **{fmt_int(pipeline['source_files'])} 个文件**，观察记录 **{fmt_int(pipeline['observations'])}**，当前身份 **{fmt_int(pipeline['current_records'])}**；输入输出差额 **{fmt_int(recon.get('difference'))}**。")
    add("")
    add("**未启动**全国正式语义分类、全国批量在线采集、付费 API、大模型下载或外部数据上传。Embedding 因无本地模型保持 BLOCKED；DeepSeek 因无离线授权/端点保持 BLOCKED；10 个采集适配器均保持 BLOCKED。")
    add("")
    add("| Gate | 状态 | 核心结果 |")
    add("|---|---|---|")
    add("| 0 基线/上游 | 完成 | 888 文件 SHA256；上游 commit/许可证/依赖/测试审查 |")
    add(f"| 1 主数据/映射 | 完成（有待复核项） | {fmt_int(len(registries['source_file_registry']))} 文件、{fmt_int(len(registries['platform_registry']))} 平台、{fmt_int(len(registries['city_registry']))} 城市键、{fmt_int(len(registries['department_registry']))} 部门 |")
    add(f"| 2 全量流水线 | {'完成' if recon.get('difference') == 0 else '待核对'} | {fmt_int(pipeline['observations'])} 观察 / {fmt_int(pipeline['current_records'])} 当前 / {fmt_int(recon.get('quarantined_errors'))} 隔离 |")
    add(f"| 3 分类试点 | {gate3} | 18 类候选、{fmt_int(dataset.get('candidate_rows_after_content_dedupe'))} 样本、{fmt_int(dataset.get('review_candidates_actual_rows'))} 人工候选、真实 10k/100k 吞吐 |")
    add(f"| 4 增量采集 | 框架完成/在线 BLOCKED | {static_pass}/10 静态通过，{blocked}/10 BLOCKED |")
    add("| 5 统计/报告契约 | 完成 | 比例 0–1、delta_pp、覆盖/版本/状态字段 |")
    add("| 6 只读 API | 完成 | 6 接口；仅预计算 gold；不扫 raw、不调 LLM |")
    add(f"| 7 测试/对账 | {gate7} | 单元/集成/幂等/恢复/Schema/泄露/源完整性 |")
    add("")
    add("## 2. Gate 0：基线与苏州上游")
    add("")
    add(f"- 原始清单：**{fmt_int(raw['rows'])} 行 / {fmt_int(raw['total_hashed_bytes'])} 字节**；正式处理 **{fmt_int(raw['formal_processing_files'])} 文件 / {fmt_int(raw['formal_processing_bytes'])} 字节**；2 个备份仅哈希溯源。")
    add(f"- 清单 SHA256：`{raw['sha256']}`。")
    add("- 8,196 字节差异已解释为 `data/.DS_Store`；物理 data 4,466,827,379 字节，排除后 4,466,819,183 字节。")
    add("- Phase0 城市规范化缺陷已修复：苏州/杭州不再被 strip“州”，阿克苏地区不再被 strip“区”；映射版本 `mapping-v0.2`。")
    add("- 上游快照 commit `80bb25c10dd6d82ded0ff1c2bf1d42804ac467bc`；无 LICENSE 且 API `license=null`，当前仅内部设计参考，不复制/再分发上游代码或苏州原始数据。")
    add("- 上游 pytest 因 SQLAlchemy 缺失收集失败（exit 2，0 tests）；19 个 Python 文件编译通过，7 项补充验证通过，不冒充完整测试通过。")
    add("- 证据：[BASELINE_AND_UPSTREAM_REVIEW.md](BASELINE_AND_UPSTREAM_REVIEW.md)、[baseline review](baseline/phase0_baseline_review.md)、[upstream review](upstream/UPSTREAM_REVIEW.md)、[raw SHA256](../warehouse/manifests/raw_file_sha256.csv)。")
    add("")
    add("## 3. Gate 1：全国主数据与地域映射")
    add("")
    add("| 清单 | 行数 | 说明 |")
    add("|---|---:|---|")
    for name, rows in registries.items():
        add(f"| `{name}.csv` | {fmt_int(len(rows))} | {name} |")
    add("")
    add(f"- 来源角色：{dict(source_roles)}。")
    add(f"- 文件映射状态：{dict(mapping_status)}；review queue **{fmt_int(len(registries['mapping_review_queue']))}** 项。")
    add("- 最终 registry 与 Phase0 初始维度的差异已量化：部门由35,077转为current规范化部门33,837（全部5,306,866条观测仍保留，非空部门5,023,382）；冲突712/review467比初始多2，来自最终省份清理新增2个省组标签文件。见 `pipeline/manifest_update_explanation.json`，非丢行。")
    add(f"- 城市键 **{fmt_int(len(registries['city_registry']))}** 个；省份空值 {province_missing}；官方区划码待确认 {official_pending}。当前为 `internal_stable_v1`，不伪装 GB/T 2260。")
    add("- 平台、来源城市、诉求发生地、居民所在地分字段管理；未知保留 `unknown`。路径声称、记录字段、确认、未知分别标注。")
    add("- 证据：`../warehouse/manifests/`、[registry summary](pipeline/registry_build_summary.json)、[mapping conflicts](../warehouse/manifests/mapping_conflicts.csv)、[review queue](../warehouse/manifests/mapping_review_queue.csv)。")
    add("")
    add("## 4. Gate 2：全量标准化、去重与版本")
    add("")
    add(f"- 正式输入：{fmt_int(pipeline['source_files'])} 文件 / {fmt_int(perf['input_bytes'])} 字节；备份排除见 [backup_exclusion.json](pipeline/backup_exclusion.json)。")
    add(f"- Pipeline `{version_history.get('current_pipeline_version', 'n/a')}`；reader semantics `{version_history.get('reader_semantics_version', 'xlsx-duplicate-header-first-nonempty-v1')}` 修复8个XLSX/8,554条完全同名重复表头记录，保留唯一列键并取first_nonempty，不再静默覆盖首列。")
    add(f"- 身份键安全：`original_link` 全局；`platform_message_id` 按 `platform_key+source_city_code+id` 作用域隔离；JSONL wrapper 容器键不再作为平台强标识；无强标识回退 `source_file_id+raw_hash`。")
    add("- URL身份：`original_link_raw`保留源URL；`original_link`仅去fragment与已知跟踪参数，保留`id`等查询参数。无稳定路径/ID的链接回退平台ID，避免不同留言因去query误合并。")
    add("- 版本优先级：`source_rank DESC, source_file_id ASC, source_order ASC`，即高优先级来源优先、同优先级按稳定文件ID与行序确定canonical；这是确定性来源优先级，不冒充按时间的最新版。")
    add(f"- Silver 观察：**{fmt_int(pipeline['observations'])}**；身份：**{fmt_int(pipeline['identities'])}**；当前版本：**{fmt_int(pipeline['current_records'])}**。")
    add(f"- 对账：Phase0 expected {fmt_int(recon.get('phase0_expected_records'))}，silver actual {fmt_int(recon.get('silver_actual_records'))}，difference {fmt_int(recon.get('difference'))}，quarantine {fmt_int(recon.get('quarantined_errors'))}。")
    add(f"- 去重原因：{dedupe}。")
    add(f"- 身份键类型：{identity}。无强标识时使用 `source_file_id+raw_hash`；跨文件相同文本只形成候选组，不自动合并。")
    fallback_identities = int(identity.get("source_raw_hash", {}).get("identities", 0))
    fallback_share = fallback_identities / int(pipeline["identities"]) if pipeline.get("identities") else 0.0
    add(f"- 因此{fmt_int(pipeline['current_records'])}等current/identity计数是当前管线内稳定身份数，**不是全国跨文件唯一留言数**：{fallback_share:.1%}身份使用文件内raw_hash回退，可能低估跨文件重复。正式全国唯一数需额外人工/模型复核候选内容组，不得直接宣称。")
    add(f"- 候选内容组：{coverage.get('identity_and_candidate_groups', {})}。")
    add(f"- 耗时 **{perf['elapsed_sec']:.1f}s**，ingest {perf['ingest_elapsed_sec']:.1f}s，dedupe/finalize {perf['dedupe_finalize_elapsed_sec']:.1f}s，吞吐 {perf['records_per_sec']:.1f} records/s；采样峰值 RSS {perf['peak_memory_sampled_mb']:.1f} MiB。")
    add(f"- 输出 {fmt_int(perf['output_bytes'])} 字节：{perf['output_bytes_by_layer']}。")
    add("- `releases/current_message_index`仅含稳定ID、版本与聚合指针，不含原始`title/body/reply_body/source_file_path`；原始文本仅保留在本地Silver/Enriched（未对外提供），分类pilot仅含脱敏文本。")
    add(f"- Gold：{pipeline['gold']['city_quarter_rows']} 城市季度行、{pipeline['gold']['map_index_rows']} 地图城市行。")
    add("- 证据：[run summary](pipeline/run_summary.json)、[reconciliation](pipeline/input_output_reconciliation.json)、[file reconciliation](pipeline/file_reconciliation.csv)、[performance](pipeline/performance.json)、[validation](pipeline/validation.json)。")
    add("")
    add("## 5. Gate 3：候选分类体系与真实基准")
    add("")
    add("- 18 个一级名称与顺序原样采用；`phase1-candidate-0.1.0`，全部 `pending_approval`。苏州13类映射保留 `source_topic`，不覆盖原生分类。")
    add(f"- 真实抽样输入 `{dataset.get('input_scope')}`：扫描 {fmt_int(dataset.get('rows_scanned'))}，跳过非当前 {fmt_int(dataset.get('skipped_noncurrent_versions'))}，跳过未来日期 {fmt_int(dataset.get('skipped_future_dates'))}，候选 {fmt_int(dataset.get('candidate_rows_after_content_dedupe'))} 条；train/validation/test/review = {dataset.get('rows')}。")
    add("- 抽样要求 `is_current is True`；缺列/Null显式失败。训练入口要求所有行 `split=train`，`pilot_all`混合split不得用于训练。")
    add(f"- 人工测试候选 {fmt_int(dataset.get('review_candidates_actual_rows'))} 条，全部 `pending_review`、`is_gold=false`；身份组和 content_hash 跨 split 重叠均为 0。")
    add(f"- 弱标签训练：{[(m['kind'], m['rows'], m['features'], m['fit_seconds']) for m in training.get('models', [])]}。")
    add("")
    add("| backend | model_version | 100k rps | 最新季度估算秒 | 全量估算小时 | peak RSS MiB |")
    add("|---|---|---:|---:|---:|---:|")
    for backend, model_version, rps, latest_hours, full_hours, rss in backend_rows:
        add(f"| {backend} | `{model_version}` | {rps:.1f} | {latest_hours * 3600:.1f} | {full_hours:.2f} | {rss} |")
    add("")
    add(f"- 最新有效季度 **{latest_quarter}**，未分类有效记录 **{fmt_int(latest_records)}**；API cutoff 为 {str(api.get('observation_cutoff', {}).get('as_of', ''))[:10]}，含future的季度均为 invalid_current，不进入上表估算。上述估算仅按规则/弱标签 TF-IDF 吞吐外推，不是正式分类承诺。")
    add(f"- 日期质量：{fmt_int(date_anomalies.get('future_date_observations'))}条Silver观测含未来日期标志，其中future_message_date {fmt_int(date_anomalies.get('future_message_date_observations'))}条、future_reply_date {fmt_int(date_anomalies.get('future_reply_date_observations'))}条（current canonical future_message {fmt_int(api_release.get('future_date_records'))}条），最大源日期{api_release.get('max_observed_message_date', date_anomalies.get('max_observed_message_date'))}；Silver保留原值并打quality flag。API observation_cutoff采用非future最大日期{str(api.get('observation_cutoff', {}).get('as_of', ''))[:10]}，并公开max_observed_message_date与future_date_records，未擅自截断或删除原始观测。")
    add("- 所有基准 `accuracy_claimed=false`；弱标签只测管线。Embedding `BLOCKED_NO_LOCAL_MODEL`；DeepSeek `BLOCKED`。GPU：RTX 4060 Laptop 8GB、CUDA 12.1 可用，但未用于无模型 Embedding。")
    add("- 证据：[classification report](classification/CLASSIFICATION_BENCHMARK_REPORT.md)、[dataset manifest](classification/dataset_manifest.json)、[model training](classification/model_training.json)、[throughput](classification/throughput_benchmark.json)。")
    add("")
    add("## 6. Gate 4：增量采集框架")
    add("")
    add(f"- 10 个不同结构候选适配器；静态通过 **{static_pass}/10**，授权阻塞 **{blocked}/10**。未联网、未在线验证、未运行全国采集。")
    add("- 统一 source spec、fail-closed 授权门禁、默认 NoNetworkTransport、串行单城、限速、有界重试、JSONL 事件/输出、原子 year_stream checkpoint、当前年永远重采、历史回复重叠刷新、覆盖不妄断。")
    add("- 南京旧问题已隔离：当前年不因 year checkpoint 跳过，历史回复变更可输出新版本。")
    add("- 分页未完成、total未知、窗口外/future污染均降为PARTIAL；运行时授权撤销立即BLOCKED，不重试、不跨年、不写输出/checkpoint。")
    add("- 证据：[collection report](collection/UPDATE_PIPELINE_REPORT.md)、[adapter registry](collection/adapter_registry.csv)、[validation](collection/adapter_validation_results.csv)、[blockers](collection/access_blockers.csv)。")
    add("")
    add("## 7. Gate 5–6：统计、报告契约与只读 API")
    add("")
    add(f"- 当前 API 快照 `{api.get('data_snapshot_id')}`；城市 {fmt_int(api.get('counts', {}).get('cities'))}、城市季度 {fmt_int(api.get('counts', {}).get('city_quarter_rows'))}、descriptive {fmt_int(api.get('counts', {}).get('descriptive_reports'))}、invalid_current {fmt_int(api.get('counts', {}).get('invalid_current_reports'))}、unavailable {fmt_int(api.get('counts', {}).get('unavailable_reports'))}、full {fmt_int(api.get('counts', {}).get('full_reports'))}。")
    add("- 契约包含 report period、observation cutoff、snapshot、source coverage、statistics/taxonomy/model version、classification coverage/counts/status、report status/unavailable reason、benchmark denominator、comparison reason。")
    add("- 所有 share 为 `[0,1]`，变化为 `delta_pp`；未分类不进入议题占比；扫描为零不等于零诉求。")
    add("- 六接口：`/api/v1/map-index`、`/api/v1/cities`、`/api/v1/cities/{city_code}/quarters`、`/api/v1/cities/{city_code}/reports/{quarter}`、`/api/v1/data-release`、`/health`。启动一次加载 gold，请求不读文件、不分类、不调 LLM。")
    add(f"- API 测试：{api_tests.get('tests', 'pending')} 项，失败 {api_tests.get('failures', 'pending')}，错误 {api_tests.get('errors', 'pending')}；Schema 检查 `{api_schema.get('all_api_checks_passed')}`，示例 `{api_schema.get('all_examples_valid')}`；root 独立六接口 smoke 全为200。")
    add("- 证据：[API.md](api/API.md)、[contracts](api/contracts/)、[examples](api/examples/)、[API test summary](api/test_summary.json)、[schema validation](api/schema_validation.json)。")
    add("")
    add("## 8. Gate 7：测试、恢复与验收")
    add("")
    add(f"- 最终验收：`{acceptance.get('ok', 'pending')}`；必需文件齐全 `{acceptance.get('all_required_present', 'pending')}`；敏感模式命中 `{len(acceptance.get('sensitive_pattern_hits', []))}`；Git 敏感路径 `{acceptance.get('git_tracked_sensitive_paths', 'pending')}`。")
    raw_check = acceptance.get("raw_manifest", {})
    add(f"- 原始源独立复核：{fmt_int(raw_check.get('independently_rehashed_files'))} 个文件重新计算 SHA256，缺失 {len(raw_check.get('missing_files', []))}，哈希不一致 {len(raw_check.get('sha256_mismatches', []))}；warehouse 临时文件 {len(acceptance.get('warehouse_tmp_files', []))}。")
    add(f"- 幂等重放：{fmt_int(idempotency.get('output_files_compared'))} 个输出文件/{fmt_int(idempotency.get('output_bytes_compared'))} 字节哈希不变，{fmt_int(idempotency.get('skipped_records'))} 条记录全部跳过，`passed={idempotency.get('passed')}`。恢复：损坏checkpoint重处理4文件、缺输出重建1文件/跳过3文件，`passed={recovery.get('passed')}`。")
    add(f"- 自动化测试：{test_counts.get('tests', 'pending')} 项，失败 {test_counts.get('failures', 'pending')}，错误 {test_counts.get('errors', 'pending')}，跳过 {test_counts.get('skipped', 'pending')}；CPU-only。")
    add("- 测试覆盖：隐私、Schema/契约、流水线、去重版本、幂等、Windows 原子写、恢复、分类防泄漏、采集门禁、统计确定性、API 404/422/503、只读边界、JSON Schema、真实输入输出对账与吞吐。")
    add("- 证据：`tests/pytest_results.xml`、`tests/pytest_output.txt`、`tests/phase1_acceptance.json`、`pipeline/idempotency_validation.json`、`pipeline/recovery_validation.json`。")
    add("- 最终只读代码审计发现并修复了去重来源方向、URL query误合并、release隐私列、API未来日期聚合与快照健壮性、采集分页/授权/窗口状态、DeepSeek导入与拒识阈值、分类抽样/训练输入约束等风险；复现与逐项验证见 [FINAL_CODE_AUDIT.md](code_audit/FINAL_CODE_AUDIT.md)。")
    add("")
    add("## 9. 环境、依赖与阻塞")
    add("")
    add(f"- Python：`{env['python']}`；NumPy {env['packages']['numpy']['version']}、scikit-learn {env['packages']['sklearn']['version']}、PyTorch {env['packages']['torch']['version']}、CUDA {env['gpu']['cuda_version']}、设备 {env['gpu']['device_name']}。")
    add("- 用户已用 `python -s` 独立执行 GPU 检查，确认上述 PyTorch/CUDA/RTX 4060 环境；结果见 `environment/user_gpu_verification.json`。2026-12-01 14:37–16:37 按用户要求暂停全部 GPU 工作负载，本阶段仅用 CPU。")
    add("- 缺失：SQLAlchemy、llama-index 系列、docx2txt；未安装/升级。上游完整集成测试仍受阻。")
    add("- 默认 user-site 会导致 NumPy/sklearn 二进制冲突；Phase1 使用 `PYTHONNOUSERSITE=1` + 项目低优先级 `sitecustomize.py` 回退缺失纯 Python 包。")
    add("- 许可证/数据权利、官方区划码、候选标签定义、人工金标准、平台书面授权、Embedding 本地模型、DeepSeek 离线端点/预算均待 Owner 确认。")
    add("- 残余运维风险：API当前面向本机受控使用，data-release含相对来源路径/哈希；生产对外发布前应泛化错误信息并过滤内部元数据。`audit_date`复用前需显式更新。")
    add("")
    add("## 10. 关键路径与 Owner 确认事项")
    add("")
    add("1. 确认18类候选定义、二级边界与苏州13类映射；建立独立人工金标准并双人复核。")
    add("2. 确认上游代码/数据复用许可或书面授权；否则继续保持独立实现与内部参考。")
    add("3. 提供官方行政区划码/边界表，替换 `internal_stable_v1` 并复核 path claim。")
    add("4. 确认平台采集授权、频率、字段留存与 robots/条款边界；授权前保持10/10 BLOCKED。")
    add("5. 确认是否提供本地 Embedding 模型与 DeepSeek 离线端点/API预算；未确认前不下载、不调用。")
    add("6. 确认正式清洗规则、来源优先级、有效留言标准与版本保留策略后，才可启动全国正式语义分类。")
    add("")
    add("## 11. 边界声明")
    add("")
    add("- 未修改 `data/`、`__MACOSX/`、`_phase0_audit/`、`_upstream/`。")
    add("- 未安装/升级依赖，未调用付费 API，未下载大模型，未上传原始数据/凭据/数据库。")
    add("- 未启动全国正式语义分类或全国批量在线采集。")
    add("- 本报告中的分类性能均为管线吞吐，不是准确率；sample/full 口径以 manifest 的 `input_scope` 为准。")
    add("")
    add("## 12. 交付索引")
    add("")
    add("- 工程：[`national-agent/`](../national-agent/)、[`OPERATIONS.md`](../national-agent/docs/OPERATIONS.md)、[`UPSTREAM_NOTICE.md`](../national-agent/UPSTREAM_NOTICE.md)")
    add("- 数据：[`warehouse/`](../warehouse/)、[`DATA_DICTIONARY.md`](../warehouse/DATA_DICTIONARY.md)、[`manifests/`](../warehouse/manifests/)")
    add("- 证据：[`baseline/`](baseline/)、[`upstream/`](upstream/)、[`pipeline/`](pipeline/)、[`classification/`](classification/)、[`collection/`](collection/)、[`api/`](api/)、[`tests/`](tests/)")
    add("")
    out = EVIDENCE / "PHASE1_MASTER_REPORT.md"
    out.write_text("\n".join(lines) + "\n", encoding="utf-8")
    print(out)


if __name__ == "__main__":
    main()
