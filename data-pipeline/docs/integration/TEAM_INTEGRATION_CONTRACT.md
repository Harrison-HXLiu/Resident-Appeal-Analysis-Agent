# Phase 3 团队集成契约 v1.0.0

- 接口版本：`phase3-team-interface-1.0.0`
- 状态：`PARTIAL_READY`（7 项已实现；增量采集入库、清洗校验为边界内契约接口，不执行真实采集/清洗）
- 运行方式：本地 Python 模块 + 本地 CLI，不提供网络服务
- 数据边界：仅 RC2 非语义描述统计与弱标签试点；正式全国分类、黄金标签、对外报告均未授权

## 1. 九项能力

| # | 能力 | 入口 | 状态 |
|---|---|---|---|
| 1 | 增量采集入库 | `register_incremental_batch` / `ingest-batch` | `CONTRACT_ONLY`：仅校验合成批次并登记任务，不采集、不落原始文本 |
| 2 | 清洗校验 | `clean_and_validate_batch` / `clean` | `CONTRACT_ONLY`：返回清洗边界状态，不执行 Phase 2.6 清洗 |
| 3 | 候选版本查询 | `list_candidate_versions` / `candidates` | `IMPLEMENTED` |
| 4 | 分类输入导出 | `export_classification_inputs` / `export-inputs` | `IMPLEMENTED`：仅脱敏字段，写受控本地目录 |
| 5 | 分类结果回写 | `writeback_classification_results` / `writeback` | `IMPLEMENTED`：仅弱标签试点结果 |
| 6 | 统计查询 | `query_metric` / `metric` | `IMPLEMENTED`：全国/省/市，季度切片 |
| 7 | 城市季度事实包 | `get_city_quarter_fact_pack` / `city-pack` | `IMPLEMENTED` |
| 8 | 全国事实包 | `get_national_fact_pack` / `national-pack` | `IMPLEMENTED` |
| 9 | 任务/质量状态 | `get_task_status`、`get_quality_status` / `task`、`quality` | `IMPLEMENTED` |

## 2. 调用方式

### 2.1 Python

```python
from national_agent.interfaces import query_metric
result = query_metric("current_message_identities", "city", "320500", "2025-Q4")
```

### 2.2 CLI

```powershell
$env:PYTHONNOUSERSITE = "1"
$env:PYTHONPATH = "src"
$PY = "<approved PulseWeave interpreter>"  # local absolute path stays out of the repository
& $PY -s -X utf8 scripts/team_interface.py metric `
  --metric current_message_identities --region-type city --region-id 320500 --period 2025-Q4
```

统一响应：

```json
{"status": "ok", "interface_version": "phase3-team-interface-1.0.0", "data": {}}
```

错误响应：

```json
{"status": "error", "error_code": "MISSING_ARTIFACT", "message": "...", "detail": "..."}
```

JSON Schema：`schemas/interface_response.schema.json`。CLI 退出码：`0` 成功，`1` 业务错误，`2` 异常/参数错误。

## 3. 字段字典

### 3.1 响应信封

| 字段 | 类型 | 说明 |
|---|---|---|
| `status` | string | `ok` 或 `error` |
| `interface_version` | string | 固定接口版本 |
| `data` | object | 成功时的载荷 |
| `error_code` | string | 错误码，见第 4 节 |
| `message` / `detail` | string | 错误说明，不含敏感信息 |

### 3.2 任务对象

| 字段 | 类型 | 说明 |
|---|---|---|
| `task_id` | string | 请求规范 JSON 的 SHA256 前 16 位 |
| `task_type` | string | `incremental_batch_validation` |
| `status` | string | `VALIDATED_AWAITING_PIPELINE` / `REJECTED_SCHEMA` |
| `record_count` | integer | 批次记录数 |
| `schema_errors` | array | 最多 20 条校验错误 |
| `cleaning_status` | string | 固定 `NOT_EXECUTED_PHASE3_BOUNDARY` |
| `raw_text_stored` | boolean | 恒为 `false` |
| `created_at` | string | UTC 时间戳 |

### 3.3 分类输入导出

| 字段 | 类型 | 说明 |
|---|---|---|
| `export_id` | string | 导出文件 SHA256 前 16 位 |
| `rows` | integer | 行数 |
| `fields` | array | 固定 8 个脱敏/哈希字段 |
| `privacy_version` | array | 输入隐私版本 |
| `status` | string | `PILOT_EXPORT_PENDING_APPROVAL` |
| `contains_masked_resident_text` | boolean | 恒为 `true`；脱敏文本仍是受控数据 |
| `contains_raw_text` | boolean | 恒为 `false` |
| `sensitive_handling` | string | 固定 `CONTROLLED_LOCAL_FILE_ONLY` |

CLI 必须显式传入 `--confirm-masked-local-export`，否则返回 `UNAUTHORIZED_DATA`。

### 3.4 分类结果回写

必需列：`message_id`、`topic_l1_id`、`classification_status`、`model_version`、`taxonomy_version`、`weak_label_only`、`is_gold`。

| 字段 | 类型 | 约束 |
|---|---|---|
| `result_id` | string | 结果文件 SHA256 前 16 位 |
| `rows` | integer | 行数 |
| `status` | string | `PILOT_WRITEBACK_ACCEPTED` |
| `weak_label_only` | boolean | 恒为 `true` |
| `is_gold` | boolean | 恒为 `false` |

拒绝条件：`is_gold=true`、`weak_label_only` 非全真、`formal_national_classification_authorized=true`、`taxonomy_version != phase3-candidate-1.0.0`、缺列。

### 3.5 统计查询

| 字段 | 类型 | 说明 |
|---|---|---|
| `metric_id` | string | 目录中的指标 ID |
| `region_type` | string | `national` / `province` / `city` |
| `region_id` | string/null | 省名称、2 位省前缀或 6 位城市代码 |
| `period` | string/null | `YYYY-Qn`；为空表示全期 |
| `value` | number/null | 指标值；`NO_DATA` 时为 null |
| `denominator` | number/null | 分母；当前为当前身份量 |
| `status` | string | `AVAILABLE` / `NO_DATA` / `NOT_AVAILABLE` |
| `unavailable_reason` | string/null | 不可用原因 |
| `statistics_version` | string | 统计引擎版本 |
| `taxonomy_version` | string | 候选分类版本 |
| `approval_status` | string | `PENDING_APPROVAL_DESCRIPTIVE_ONLY` |

### 3.6 事实包

城市季度与全国事实包字段见：

- `_phase3_classification_statistics/report_fact_packs/CITY_QUARTER_REPORT_CONTRACT.md`
- `_phase3_classification_statistics/report_fact_packs/NATIONAL_REPORT_CONTRACT.md`
- `schemas/report_fact_pack.schema.json`

### 3.7 质量状态

| 字段 | 说明 |
|---|---|
| `quality` | 缺失城市/日期/类型、未来日期、重复、截止日 |
| `validation` | 全国与省/市/年/季/月对账、ID 唯一性 |
| `unavailable_metrics` | 不可用指标及原因 |
| `statistics_version` | 统计引擎版本 |
| `overlay_status` | `BUILT_NOT_PUBLISHED` |
| `approval_status` | `PENDING_APPROVAL` |

## 4. 错误码

| 错误码 | 含义 |
|---|---|
| `INVALID_REQUEST` | 参数缺失、类型错误、未知命令 |
| `SCHEMA_VALIDATION_FAILED` | 批次记录不满足 canonical ingest schema |
| `MISSING_ARTIFACT` | 任务、统计结果或输入文件不存在 |
| `UNAUTHORIZED_DATA` | 请求包含非合成原始/居民文本，或未确认受控导出 |
| `VERSION_MISMATCH` | 分类结果列或 taxonomy 版本不符合契约 |
| `NOT_AVAILABLE` | 指标在 RC2 中不可用 |
| `FORMAL_OUTPUT_FORBIDDEN` | 试图写入黄金标签、正式全国分类或正式报告 |

## 5. 分母与不可用状态

- 所有计数分母为 `current_message_identities`（按 `message_id` 去重的当前身份）。
- `original_observations` 不可分离，禁止作为留言量。
- 城市样本占比不是人口占比；公开回复不是实际办结。
- 不可用指标必须返回 `value=null` 与显式状态，禁止以 0 代替：
  - `UNAVAILABLE_MISSING_PLATFORM_FIELD`
  - `UNAVAILABLE_MISSING_DEPARTMENT_FIELD`
  - `UNAVAILABLE_MISSING_REPLY_DATE`
  - `UNAVAILABLE_NOT_SEPARABLE_IN_RC2`
  - `PENDING_APPROVAL`
  - `S1_AVAILABLE_S2_S3_NOT_APPROVED`

## 6. 安全与授权

1. 不接收真实居民标题、正文、回复；合成批次仅登记校验任务，原文不落盘。
2. 分类输入导出仅含脱敏文本与哈希，写本地受控目录，不通过网络返回正文。
3. 回写拒绝黄金标签和正式全国分类标志。
4. 响应不包含绝对路径、凭证、审计内部信息。
5. 无网络服务、无外部 API、无大模型调用。
6. 所有正式发布、报告审批与标签批准保持人工关口。

## 7. 合成请求

`docs/integration/SYNTHETIC_REQUESTS.json` 提供：

- 合法合成批次与非法缺字段批次；
- 弱标签回写示例；
- 全国/市/省/不可用指标查询；
- 城市事实包参数；
- 错误触发说明。

## 8. 版本与幂等

- 任务 ID 由请求规范 JSON 确定性生成，同一请求重复提交得到同一任务 ID。
- 导出/回写 ID 由文件内容 SHA256 前 16 位生成。
- 事实包 `snapshot_id` 绑定 Overlay 路径、去重版本与分类体系版本。
- 版本不匹配时返回 `VERSION_MISMATCH`，不做静默降级。

## 9. 验收证据

- `tests/test_phase3_interfaces.py`：4 项测试，覆盖 9 项能力、错误码、无文本泄漏与 CLI。
- `schemas/interface_response.schema.json`：响应 JSON Schema。
- `schemas/ingest_batch.schema.json`：批次输入 Schema。
- `schemas/classification_result.schema.json`：分类结果 Schema。
- 状态：`PARTIAL_READY`，因第 1、2 项为边界内契约接口；其余 7 项已实现并通过测试。
