# Phase-2 存储与后端交接契约

## 1. 边界

| 层 | 当前允许 | 当前不允许 |
|---|---|---|
| 批量文件 | UTF-8 JSONL / Parquet / 显式 Parquet dataset 目录，离线校验读取 | 联网补数、全国自动调度 |
| Phase-1 API | 保持原函数签名；`adapt_phase1_silver` 内存适配 | 修改 silver schema 或源文件 |
| Phase-2 接口 | `validate_batch/load_batch/validate_classification_results/load_classification_results` | 声称已实现生产 REST API |
| 生产 DB | 仅定义未来边界与审计要求 | 本任务建库、迁移、写生产记录 |

## 2. 分层与哈希

- bronze：原始文件引用与文件级 SHA256，不复制敏感原文。
- silver：Phase-1 schema；date32、content_hash、identity_key、version_no、is_current。
- enriched：分类结果追加；canonical Task-8 字段，不覆盖正文/回复。
- gold：经审核聚合；弱标签不得标 gold。
- releases：manifest、current_message_index、catalog、快照 ID。

文件级 `file_sha256` 仅由 `validate_batch` 返回；记录级 `sha256` 可选，二者用途不同。Parquet 目录使用 part 路径+文件哈希组合追溯。

## 3. 状态与恢复

- `BLOCKED`：授权缺失/撤销，立即停止，不写输出/checkpoint。
- `FAILED`：无有效记录失败，保留旧输出。
- `PARTIAL`：分页截断、窗口污染或刷新不完整；输出/checkpoint 必须标记不完整。
- `VALID/SUCCEEDED`：仅显式批次全部校验通过；不等于全国覆盖完整。

Parquet 使用同目录临时文件、flush/fsync、原子 replace；checkpoint 在输出持久化后更新。

## 4. 后端与 Schema

DeepSeek 仅 loopback + 显式 offline approval + 注入 transport；禁止远程付费 API。本地 embedding 必须已有权重，禁止下载。

- 采集 Schema：[schemas/ingest_batch.schema.json](<schemas/ingest_batch.schema.json>)
- 分类 Schema：[schemas/classification_result.schema.json](<schemas/classification_result.schema.json>)
- Phase-1 silver：`national-agent/src/national_agent/pipeline/schema.py`
- API Schema：`national-agent/src/national_agent/contracts/`

## 5. 审计与隐私

synthetic/demo 必须显式 `synthetic=true`。分类 rejected 输出只含 canonical 字段与原因码；错误证据不含正文、电话、身份证、地址或字段值。
