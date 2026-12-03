# Phase-2 Task-8 数据交接运行手册

## 1. 安全前提

- 仅 CPU/离线；Python 显式使用项目批准的 3.11 解释器（本实验环境为 PulseWeave 环境）。
- 设置 `$env:PYTHONNOUSERSITE='1'` 与 `PYTHONPATH`；测试可设置 `PYTEST_DISABLE_PLUGIN_AUTOLOAD=1`。
- 不运行全国在线采集，不绕过授权、TLS、频率或访问限制。
- 本目录批次全部 synthetic/demo，不得作为真实统计证据。

## 2. 采集批次

1. 输出 canonical Task-8 JSONL/Parquet：`source_id/platform_id/external_id/source_url/province/city/city_code/post_date/title/content/reply_date/reply/dept/ctype_raw/collected_at/batch_id/coverage/status/count/synthetic`。
2. `validate_batch(path)`，仅 `valid=true` 可继续。
3. `load_batch(path)` 取得 canonical records。
4. root 自行 normalize、identity、content_hash/version merge；本模块不代替这些步骤。
5. 原子写 silver 后再更新 checkpoint；PARTIAL/FAILED/BLOCKED 不得标完整覆盖。

`file_sha256` 由校验器返回文件级哈希；记录级 `sha256` 可选，不得混淆。

## 3. 分类回写

1. current index 可为 `datasets/current_message_index` Parquet 目录。
2. 输入 canonical `message_id/content_hash/topic_l1_id/topic_l2_id/classification_status/confidence/model_version/taxonomy_version/classified_at`。
3. `load_classification_results` 后调用 `validate_classification_results`。
4. 仅 `accepted_rows` 可写分类 Parquet；`rejected_rows` 写审计报告，不得把 rejected 当有效结果。
5. 拒绝 hash/version 不匹配、重复、过期、未关联、非法置信度；错误证据不含原文。

## 4. 离线复现

```powershell
$env:PYTHONNOUSERSITE='1'
$env:PYTHONPATH='src'
$env:PYTEST_DISABLE_PLUGIN_AUTOLOAD='1'
& python -m pytest tests/test_phase2_contracts.py -q
```

## 5. 预期

- 采集 valid JSONL/Parquet：VALID；missing/anomalous/failed：INVALID。
- 分类 valid 与 legacy_alias：VALID；stale/duplicate/expired/unmatched：REVIEW_REQUIRED。
- 机器可读结果：[validation_report.json](<validation_report.json>)。

## 6. 故障处理

- 文件读失败：检查路径、UTF-8、Parquet 完整性；禁止联网补数。
- SHA256 不一致：保留文件并拒绝合并。
- count 不足：确认是否分块，不得直接补零。
- 分类过期：用当前 taxonomy/model 重跑，不得修改 classified_at 伪装未过期。
- BLOCKED：停止并取得书面授权，不得用 demo/缓存绕过。
