# Phase-2 Task-8 增量采集批次交接契约

状态：canonical v2；仅离线批量文件，不表示生产 API 或数据库已实现。
所有附带数据均为 **synthetic/demo**，URL 使用 `example.invalid`，不得进入统计或公开报告。

## 1. 边界与接口

- `validate_batch(path) -> dict`：只读校验 UTF-8 JSONL、Parquet 文件或 Parquet dataset 目录；不联网、不调度、不写库。
- `load_batch(path) -> list[dict]`：读取 canonical Task-8 记录；root 自行 normalize、identity、merge。
- `adapt_phase1_silver(row) -> dict`：Phase-1 内存适配，原 API/源文件不变。
- 返回必需键：`valid/errors/warnings/record_count/batch_id/file_sha256`；另有 `status/batches/missing_fields/duplicates/checks`。
- `file_sha256` 是**文件级**哈希；目录输入为排序后各 part 路径与文件哈希的组合哈希。记录级 `sha256` 可选，绝不能用文件级哈希替代。

## 2. Canonical 字段

| 字段 | 类型 | 语义 |
|---|---|---|
| source_id | string | 来源标识 |
| platform_id | string | 平台标识 |
| external_id | string | 平台稳定外部 ID |
| source_url | string | 绝对 HTTP(S) 原链 |
| province | string | 省份 |
| city | string | 城市 |
| city_code | string | 城市代码，未知可显式 `unknown` |
| post_date | ISO datetime/date | 来信时间；无时区按 Asia/Shanghai |
| title | string | 标题 |
| content | string | 正文 |
| reply_date | nullable ISO datetime/date | 回复时间 |
| reply | nullable string | 回复正文 |
| dept | nullable string | 回复部门 |
| ctype_raw | nullable string | 原始分类 |
| collected_at | ISO datetime | 采集时间，必须带时区 |
| batch_id | string | 批次 ID |
| coverage | enum | `complete/partial/unknown/blocked` |
| status | enum | `success/partial/failed/blocked` |
| count | integer≥1 | 批次声明记录数 |
| synthetic | boolean | 是否合成数据 |

可选：`district/topic_l1/topic_l2/sha256/record_id/message_id/content_hash/version_no/identity_key`。
银关联字段在原始批次中可选；root 在 merge 时生成。若携带 `sha256`，按 14 个内容/来源字段 canonical JSON 重算；若携带 `version_no`，必须为正整数。

JSON Schema：[schemas/ingest_batch.schema.json](<schemas/ingest_batch.schema.json>)。Parquet 同名字段；`count/version_no=int64`、`synthetic=bool`，其余 string。

## 3. 兼容别名

`source→source_id`、`platform→platform_id`、`url→source_url`、`message_time→post_date`、
`text→content`、`reply_text→reply`、`department→dept`、`category→ctype_raw`、`internal_city_id→city_code`。
别名只在内存映射，`load_batch` 输出移除旧别名。Phase-1 silver 自动映射 `body/content` 等字段；未知覆盖使用 `coverage=unknown,status=partial`，绝不冒充完整批次。

## 4. 校验规则

1. JSONL 严格 UTF-8，每行一个对象；坏行报告行号。Parquet 损坏返回 `READ_ERROR`。
2. canonical 字段缺失/空值报 `MISSING_REQUIRED`；nullable 字段键必须存在，值可 null。
3. URL 必须绝对 HTTP(S)；时间可解析；`collected_at` 必须带时区。
4. 回复早于来信或采集早于来信报时间异常。
5. 可选记录 `sha256` 格式/重算不一致报错；文件级哈希始终由 `file_sha256` 返回。
6. 同 `source_id+platform_id+external_id` 重复报错并保留首行/当前行指针。
7. 同 `batch_id` 的 count/coverage/status 必须一致；实际行数不得超过声明 count，少于声明 count 给分块警告。
8. `success` 必须配 `complete`；`failed/blocked` 无效；空批次无效；多批次文件 `batch_id=null`。
9. 错误证据只含 code、pointer、field，不含正文或字段值。

## 5. Synthetic 批次

- [valid.jsonl](<synthetic/valid.jsonl>) / [Parquet](<synthetic/valid.parquet>)：有效。
- [missing_fields.jsonl](<synthetic/missing_fields.jsonl>) / [Parquet](<synthetic/missing_fields.parquet>)：缺 source_id/source_url/content。
- [anomalous.jsonl](<synthetic/anomalous.jsonl>) / [Parquet](<synthetic/anomalous.parquet>)：重复外部 ID、回复早于来信。
- [failed.jsonl](<synthetic/failed.jsonl>) / [Parquet](<synthetic/failed.parquet>)：失败状态。

结果见 [validation_report.json](<validation_report.json>)。
