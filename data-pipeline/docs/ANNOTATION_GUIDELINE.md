# Phase 3 标注工程指南（候选版）

状态：`PENDING_MANUAL_ANNOTATION`。本指南、标签体系与标注集均为候选交付物，尚未获得客户或业务方人工批准。

## 1. 目标与边界

本阶段只做三件事：

1. 从 RC2 全国 Overlay 构建可追溯、可复核、无泄漏的标注数据基座。
2. 提供双人独立标注、分歧仲裁、一致性计算和黄金测试集冻结工具。
3. 复用历史 weak-label pilot 的样本 ID 与复核候选身份，但不复用其过期隐私文本、旧规则结果或旧缓存。

明确不做：

- 不伪造人工标注、人工批准或准确率。
- 不把平台原始分类、规则弱标签、AI 预标注当作 ground truth。
- 不把回复文本作为默认分类输入；只记录是否存在回复。
- 不把城市、时间、平台作为模型快捷特征；它们只用于分层抽样和泛化评估。
- 不向证据目录写入原始居民文本或完整 `message_id` 列表。
- 不复用任何旧隐私版本缓存或旧 `classification_input_hash` 结果。

## 2. 数据来源

- 输入：`_phase26_recovery_v2/overlay/rads_phase2_overlay_v2`。
- Overlay 状态：`BUILT_NOT_PUBLISHED`，隐私版本 `phase2-privacy-v0.2.2-candidate`。
- 标注集只读取 Overlay 的 15 个契约字段；不打开原始数据文件。
- 所有标题/正文均为已脱敏文本；回复字段只读取以判断 `has_reply`，不进入模型输入或导出任务正文。
- `classification_input_hash` 必须与 Overlay 中该行的值一致，构建阶段逐行重算并核对；不一致即中止。

### 2.1 `classification_input_hash` 口径

```python
payload = {
    "masked_text": {"title": title_masked, "content": content_masked, "reply": reply_masked},
    "city_code": row.get("city_code"),
    "post_date": row.get("post_date"),
    "ctype_raw": row.get("ctype_raw"),
    "schema_version": row.get("schema_version"),
    "cleaning_version": row.get("cleaning_version"),
    "privacy_version": row.get("privacy_version"),
}
sha256(json.dumps(payload, ensure_ascii=False, sort_keys=True, default=str))
```

该哈希是输入身份，不是标签，也不是质量分数。

### 2.2 模型输入哈希

标题与正文的主输入固定为：

```text
model_input_version = "title-content-v1"
model_input_hash = sha256({title_masked, content_masked, privacy_version, model_input_version})
```

只要标题/正文拼接方式或隐私版本变化，必须重新生成 `model_input_hash` 并重新做隐私检查；不得沿用旧缓存。

## 3. 数据集构成

| 分片 | 目标 | 用途 |
| --- | ---: | --- |
| `dev` | 3,000 | 弱标签开发、规则/模型拟合、错误分析 |
| `validation` | 750 | 模型选择与阈值调整 |
| `golden_candidate` | 1,600 | 人工裁决后的黄金测试候选；冻结点前不得用于调参 |
| `review_candidates` | 400 | 历史 pilot 人工复核候选；不等于人工批准 |
| `low_frequency_supplement` | 500 | 低频 L2 补充，按目标轮转抽样 |
| `ambiguity_or_rejection_candidate` | 200 | 模糊、拒识、多主题候选角色；按组规则并入 `dev`，不单独落盘 |
| `cross_city_generalization` | 400 | 留出城市候选角色，进入 `golden_candidate` |
| `cross_time_generalization` | 400 | 留出季度候选角色，进入 `golden_candidate` |

所有分片初始状态为 `pending`、`is_gold=False`、`manual_annotation_status=not_started`。

## 4. 历史 pilot 对账

历史 pilot 位于 `warehouse/releases/classification_pilot`，共 3,000 行，含 400 个复核候选。对账规则：

1. 复用 `message_id` 和 pilot split 身份；不假设旧文本仍有效。
2. 逐 ID 在当前 Overlay 中定位；缺失即终止构建。
3. 历史 pilot 没有 `classification_input_hash`，因此记录 `classification_input_hash_present_in_pilot=False`，并用当前 Overlay 重算。
4. 文本状态分为 `current_text_match`、`prefix_truncated_match`、`expired_text_rebuilt`。后两者均以当前 Overlay 文本为准。
5. 历史弱标签只作为 `legacy_*` 溯源字段保留；当前弱标签由当前规则模型重新生成。
6. 400 个历史复核候选保持 `review_candidates` 身份，全部为 `pending`，不构成人工批准。
7. 输出 `legacy_pilot_reconciliation.csv`（仅 ID、状态、弱标签 ID、最终 split，不含文本）。

### 4.1 历史 TF-IDF pilot 的处置

历史 pilot 目录同时存在两个 TF-IDF 工件：`tfidf-char13-logistic_regression-sklearn-48698dcb0143`（`weak_label_model.pkl`）和 `tfidf-char13-linear_svc-sklearn-906e00acf2bc`（`weak_label_linearsvc.pkl`）。两者均以 1,836 条旧 pilot 训练文本、17 个一级类、`phase1-candidate-0.1.0` 标签体系训练，`weak_label_only=true` 且 `accuracy_claimed=false`。

本次 Gate 3 不把这两个工件的预测写入标注集，原因如下：

1. 训练文本是旧隐私版本的 pilot 文本，未经过当前 `phase2-privacy-v0.2.2-candidate` 的输入哈希核对；按“过期输入无效”处理。
2. 旧模型只有 17 个一级类，缺少 `c18_other_comprehensive`，无法覆盖当前 18 类候选体系。
3. 旧工件没有 `classification_input_hash`，无法与当前 Overlay 逐行建立输入身份。

可复用的部分只包括模型版本、工件 SHA256 和标签映射：`c01`–`c17` 的 `label_id` 在新旧体系保持不变；`c18_other_comprehensive` 没有历史模型类别；旧 `__unclassified__` 不映射为 `c18`，避免把“未分类”伪装成“其他/综合”。旧 pilot 的规则弱标签仅以 `legacy_weak_label_id` 溯源字段保留，当前弱标签由 Phase 3 Rule B 在 Overlay 文本上重新生成。

## 5. 泄漏控制

构建时对候选行建立并查集分组，以下任一键相同即同组：

- `message_id`
- `content_hash`
- `classification_input_hash`
- 归一化文本 SHA256
- SimHash64 分带候选，且 Hamming 距离 ≤ 3、归一化 3-gram Jaccard ≥ 0.85

同一组只能进入一个 split。留出城市与留出季度的行只能进入 `golden_candidate`。`golden_candidate` 在人工裁决冻结前不得用于任何调参、规则修改或阈值选择。

## 6. 标注流程

### 6.1 角色

- 两名独立标注员：分别获得盲标任务，默认不显示 AI/规则预标注。
- 仲裁员：只处理分歧、低置信度和 `unknown`/`N/A` 边界案例。
- 数据管理员：维护版本、导出任务、校验导入文件、冻结黄金集。

### 6.2 字段

每条标注包含：

- `primary_l1_id`、`primary_l2_id`（可选）
- `secondary_l1_ids`、`secondary_l2_ids`（多主题）
- `ctype_gold`：投诉、咨询、建议、求助、表扬感谢、其他
- `multi_topic`、`unknown`、`not_applicable`、`ambiguous`
- `confidence`：0.0–1.0
- `notes`
- `needs_adjudication`
- `annotation_status`：`pending` / `in_progress` / `submitted` / `adjudicated` / `rejected`
- `annotation_version`、`annotation_round`
- `annotation_source`：`human` / `ai_preannotation`
- `is_gold`

### 6.3 规则

1. 先判断 `unknown`/`not_applicable`，再判断主标签。
2. 一条记录可以多主题，但必须指定一个主 L1；L2 必须属于主 L1。
3. 平台分类、规则弱标签、AI 预标注只作为参考，不得直接复制为人工标签。
4. `is_gold=True` 只能由仲裁员在 `annotation_status=adjudicated` 且 `annotation_source=human` 时设置。
5. 任何 AI 预标注必须记录来源，且永远不能成为 gold。
6. 冲突、歧义、无法判断时使用 `unknown` 或 `ambiguous`，不得强行编造标签。

### 6.4 一致性

- 观测一致率与 Cohen's kappa 基于两名标注员的 `primary_l1_id` 计算。
- 所有标注同属一个标签时 kappa 无定义，报告 `kappa_status=undefined_all_annotations_share_one_label`。
- 分歧清单进入仲裁，不自动取多数、不自动生成 gold。

## 7. 工具

所有命令必须使用指定解释器并保持用户级包隔离：

```powershell
$env:PYTHONNOUSERSITE = "1"
$PY = "<approved-python>"
& $PY -s -X utf8 scripts/annotation_cli.py --help
```

常用命令：

```powershell
# 从 RC2 Overlay 构建（默认输出到 _phase3_classification_statistics/annotation_release）
& $PY -s -X utf8 scripts/annotation_cli.py build

# 导出双人盲标任务
& $PY -s -X utf8 scripts/annotation_cli.py export-tasks

# 校验导入的标注 CSV
& $PY -s -X utf8 scripts/annotation_cli.py validate --annotations path\to\annotator_a.csv

# 计算一致性
& $PY -s -X utf8 scripts/annotation_cli.py agreement --annotations path\to\combined.csv

# 只有全部 golden 候选完成人工裁决后才可冻结
& $PY -s -X utf8 scripts/annotation_cli.py freeze-golden --adjudication path\to\adjudication.csv
```

## 8. 验收与状态

Gate 3 的最低证据：

- `annotation_dataset_manifest.json`：行数、分片、哈希核对、泄漏检查、历史 pilot 对账、限制说明。
- `annotation_table_template.csv`：标注表头。
- `annotator_a_tasks.csv`、`annotator_b_tasks.csv`：盲标任务。
- `legacy_pilot_reconciliation.csv`：历史样本 ID/状态对账。
- 单元测试覆盖：构建、哈希、历史文本过期重建、泄漏、导出、校验、一致性、冻结拒绝/成功、无伪造 gold。

状态词汇：

- `PENDING_MANUAL_ANNOTATION`：标注基座已构建，未有人工标签。
- `TECHNICAL_READY_PENDING_APPROVAL`：工程与证据通过，等待业务批准。
- `GOLD_FROZEN`：仅当全部 golden 候选完成双人标注与仲裁后使用。

本次 Gate 3 不得声称 `GOLD_FROZEN` 或任何准确率。
