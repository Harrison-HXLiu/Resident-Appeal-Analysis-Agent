# Phase 3 批量分类操作说明（试点）

状态：`TECHNICAL_READY_PENDING_APPROVAL`。本流水线只生成**弱标签试点结果**，不得作为正式全国分类发布。

## 1. 输入与边界

- 输入：RC2 masked overlay（`title_masked`、`content_masked`、`reply_masked`、`message_id`、`city_code`、`post_date`、`ctype_raw`、`privacy_version`、`classification_input_hash`、`content_hash`）。
- 模型输入只使用 `title_masked + content_masked`，最多 4000 字符；回复、城市、时间、平台不进入模型输入。
- 不读取原始居民文本，不调用外部 API，不下载模型权重。
- 未获批准前不生成正式全国分类结果；输出始终 `weak_label_only=true`、`is_gold=false`。

## 2. 缓存键与版本隔离

缓存键：

```text
sha256({
  model_input_hash,
  model_version,
  taxonomy_version,
  privacy_version,
  preprocessing_version,
  inference_config_version
})
```

其中 `model_input_hash = sha256(title_masked, content_masked, privacy_version, model_input_version)`，
`model_input_version = title-content-v1`。

任一项变化都会产生新键，因此：

- 隐私版本升级自动使旧缓存失效；
- 模型、标签体系、预处理或推理配置变化自动隔离；
- 旧结果不会被新版本错误复用；
- 增量分类只计算缓存缺失的输入。

缓存以 JSONL 形式逐批追加并 `fsync`；checkpoint 记录 `next_batch`、`processed_rows` 和输入摘要。
相同 `run_id` 重跑会跳过已完成批次；新的 `run_id` 会复用缓存但重新生成结果分片。

## 3. 断点续跑与幂等

- 每个批次输出 `shards/part-NNNNNN.parquet`，批次大小可配置。
- 崩溃后以相同 `--run-id` 重跑，从 `checkpoint.json` 的下一批次继续。
- 分片写入成功后才推进 checkpoint；重复执行不会重复累加已跳过批次。
- 单元测试覆盖：checkpoint 续跑、缓存幂等、隐私版本失效、OOM 降级。

## 4. OOM 与设备

- `device` 仅记录 `cpu/cuda/auto`；当前 A–C 实验均为 CPU 推理，未使用 GPU。
- 捕获 `MemoryError` / `RuntimeError: out of memory` 时，将当前批次对半拆分递归重试；记录 `degraded_batches`。
- 不静默丢行；无法继续时向上抛出并保留 checkpoint 与缓存。
- RTX 4060 8GB 仅在未来本地编码器权重获批且离线可用时考虑；本阶段未下载任何权重。

## 5. 结果 Schema

| 字段 | 说明 |
| --- | --- |
| `message_id` | 稳定留言 ID |
| `content_hash` | 源内容哈希 |
| `classification_input_hash` | overlay 分类输入哈希 |
| `model_input_hash` | 当前模型输入哈希 |
| `topic_l1_id` | 一级候选标签；未达阈值为 null |
| `topic_l2_id` | 二级标签（当前未启用） |
| `ctype_normalized` | 诉求类型标准化（当前未启用） |
| `auxiliary_topic_ids` | 辅助标签 ID |
| `confidence` | 0–1 置信度；SVM margin 经压缩仅用于存储，不代表概率 |
| `classification_status` | `weak_labeled` / `unclassified` |
| `taxonomy_version` / `model_version` / `privacy_version` | 版本追溯 |
| `classified_at` | UTC 时间 |
| `backend` | 规则或 TF-IDF 后端 |
| `classification_run_id` | 运行标识 |
| `weak_label_only` | 恒为 true |
| `is_gold` | 恒为 false |
| `cache_hit` | 是否命中缓存 |

## 6. 规模验证（真实 RC2 overlay 前 N 行）

| 规模 | 行数 | 分片 | 耗时 | 吞吐（行/秒） | 弱标签 | 未分类 | 缓存命中 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1k（首次） | 1,000 | 7 | 1.51 s | 662 | 677 | 323 | 0 |
| 1k（缓存重跑） | 1,000 | 7 | 0.66 s | 1,515 | 677 | 323 | 1,000 |
| 10k | 10,000 | 19 | 2.43 s | 4,123 | 7,581 | 2,419 | 2 |
| 100k | 100,000 | 66 | 15.28 s | 6,545 | 73,161 | 26,839 | 204 |

验证结果见 `_phase3_classification_statistics/batch_inference/GATE5_SCALE_VALIDATION.json`：
所有行 `weak_label_only=true`、`is_gold=false`，`formal_national_classification_authorized=false`，
taxonomy 版本 `phase3-candidate-1.0.0`，模型版本 `rules-b-0.1.0`。

## 7. CLI

```powershell
$env:PYTHONNOUSERSITE = "1"
$PY = "<approved-python>"
& $PY -s -X utf8 scripts/batch_classify.py `
  --output <output_dir> --limit 1000 --batch-size 500 --run-id pilot-1k-ruleb
```

TF-IDF 后端：

```powershell
& $PY -s -X utf8 scripts/batch_classify.py --backend tfidf `
  --model <experiment_dir>/tfidf_logreg.pkl --output <output_dir> --limit 1000
```

## 8. 禁止事项

- 不得把试点弱标签结果标记为正式分类、人工标注或准确率结论。
- 不得在未审批时发布全国分类结果或据此生成正式报告结论。
- 不得输出原始居民文本、绝对内部路径或凭证。
- 不得绕过隐私版本、模型版本或标签版本缓存键。
