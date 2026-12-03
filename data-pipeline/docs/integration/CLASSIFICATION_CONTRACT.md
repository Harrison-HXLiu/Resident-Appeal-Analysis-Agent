# Phase-2 Task-8 分类结果回写契约

状态：canonical v2；分类结果是弱标签/候选标签，不是金标或生产模型效果证明。

## 1. 接口

```python
validate_classification_results(rows, current_index) -> dict
validate_classification_results(rows, current_index, *, reference_now=None,
    max_age_days=90, expected_taxonomy_version=None, expected_model_version=None) -> dict
load_classification_results(path) -> list[dict]
```

- `current_index` 支持 `dict[message_id]->row`、行列表、JSONL/Parquet 文件或 **Parquet dataset 目录**（如 `datasets/current_message_index`）。
- 主要按 `message_id` 索引；旧 `record_id` 仅作为向后兼容回退键。
- 返回 `accepted_rows/rejected_rows` 列表，同时提供 `accepted/rejected` 别名供现有 root 调用。
- `accepted_rows` 是 canonical 新字段，可直接写 Parquet；`rejected_rows` 仅含 canonical 字段与 `rejection_reasons` 错误码，不含原文或额外原始字段。
- 只做离线关联校验，不调用模型、不写库、不修改 current index。

## 2. Canonical 必需字段

`message_id,content_hash,topic_l1_id,topic_l2_id,classification_status,confidence,model_version,taxonomy_version,classified_at`。

- `topic_l1_id/topic_l2_id` 键必须存在；二级主题可为 null，`unclassified` 一级主题可为 null。
- `classification_status`：`classified/unclassified/needs_review/weak_labeled/approved_gold`。
- `confidence`：[0,1] 有限数。
- `classified_at`：带时区，默认超过 90 天过期。

JSON Schema：[schemas/classification_result.schema.json](<schemas/classification_result.schema.json>)。

## 3. 向后兼容

旧 `label_id→topic_l1_id`、`score→confidence`；旧 `record_id/threshold/version_no/review_status/backend/reason/classification_run_id` 可输入。
canonical 输出使用新字段，不输出 `label_id/score/threshold/version_no`。
同时提供新旧 topic/confidence 且值冲突时报 `ALIAS_CONFLICT`。旧 `version_no` 若提供则与 current index 比对；新 canonical 行以 `content_hash` 保证关联当前版本。

## 4. 校验

1. `message_id` 必须存在于 current index。
2. `content_hash` 必须与当前行一致，否则计 stale。
3. 旧 `version_no` 若提供必须等于当前版本。
4. 重复 `message_id` 计 duplicates，后行拒绝。
5. `classified_at` 不得来自未来，默认 90 天后过期。
6. 可选强制 taxonomy/model 版本匹配。
7. 分数/置信度越界、状态非法、unclassified 带 topic、弱标签标 gold 均拒绝。
8. 任一错误使 `valid=false,status=review_required`；错误证据不含原文。

## 5. Synthetic 样例

- [classification_valid.jsonl](<synthetic/classification_valid.jsonl>)：canonical 有效。
- [classification_legacy_alias.jsonl](<synthetic/classification_legacy_alias.jsonl>)：旧字段兼容有效。
- [classification_stale.jsonl](<synthetic/classification_stale.jsonl>)：hash 不匹配。
- [classification_duplicate.jsonl](<synthetic/classification_duplicate.jsonl>)：重复 message_id。
- [classification_expired.jsonl](<synthetic/classification_expired.jsonl>)：过期。
- [classification_unmatched.jsonl](<synthetic/classification_unmatched.jsonl>)：索引不存在。

固定 `reference_now=2026-02-02T00:00:00+00:00`；结果见 [validation_report.json](<validation_report.json>)。
