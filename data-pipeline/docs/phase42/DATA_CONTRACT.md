# 数据契约（DATA_CONTRACT）

版本：`phase42-data-contract-1.0.0`
适用：`rads-product-4.2.0-candidate` / `STATISTICS_POLICY_V3.0.0`

---

## 1. 版本绑定

所有数据产品与接口响应必须携带并一致绑定：

| 字段 | 值 |
|---|---|
| `release_id` | `rads-product-4.2.0-candidate` |
| `statistics_version` | `STATISTICS_POLICY_V3.0.0` |
| `taxonomy_version` | `phase41-taxonomy-1.1.0` |
| `template_version` | `city-brief-v3.0.0` |
| `topic_classification_version` | `phase42-national-classification-3.0.0-candidate` |
| `ctype_classification_version` | `phase42-national-ctype-2.0.0-tfidf-candidate` |
| `privacy_version` | `phase2-privacy-v0.2.2-candidate` |
| `date_cutoff` | `2026-12-01` |
| `approval_status` | `candidate_pending_approval` |
| `manual_validation` | `PENDING_MANUAL_VALIDATION` |

版本清单：`PRODUCT_RELEASE_BASELINE.json`。

## 2. 产品分层

| 层 | 内容 | 是否进入云端发布包 |
|---|---|---|
| L0 受控事实层 | `research_facts_v3.parquet`（4,582,548 行 × 73 列） | **否**（含居民派生数据） |
| L1 预聚合统计层 | `statistics/*.parquet`、`statistics/*.json` | 是 |
| L2 地图索引层 | `map/*.parquet`、`map/map_overview.json` | 是 |
| L3 报告事实层 | `reports/report_index.parquet` + 按需事实包 | 是 |
| L4 契约与证据层 | `contracts/*`、`evidence/*` | 是 |

**受控真实数据与公开源码交接材料分开。**

## 3. 键与关联

- 主键：`message_id`（`msg_` + 32 位十六进制）。
- 关联方法：定长 16 字节二进制键 + 排序二分查找。
- **禁止按分片行位置关联**：V3 主题与 ctype 分片行序不同（406/2850 个分片行序不一致），
  但键集合与 `content_hash` 逐条一致。
- 城市键：`reporting_city_id`（6 位行政码）或 `UNKNOWN`。
- 季度键：`quarter_effective`，格式 `YYYY-Q[1-4]`。

## 4. 分母契约

任何占比字段必须与分母同响应返回。分母定义见 `METRIC_DICTIONARY.json` 与 `STATISTICS_POLICY_V3.md`。
**禁止**统一使用 `status = ok` 作为所有研究指标的分母。

## 5. 空值与降级

- 真实缺失值保留 `null`，**不得**随意填补。
- 日期无效记录不进入时间切片，但**仍计入**总量。
- `flagged`（771）与 `empty_text`（14）记录**不得**从基础总量中静默删除。
- 无分类输入的 116 条身份**仍保留**在事实表中，`has_v3_topic = false`。

## 6. 隐私边界

- 发布包**不包含**：原始居民数据库、历史 SQLite 状态库、模型权重、全国训练样本、
  私有身份映射、未脱敏案例、旧实验目录。
- 真实诉求文本的 `privacy_status` 为 `deterministic_masked_pending_case_review`，
  **未经授权的真实案例不进入公开发布包**。
- 响应中不得出现原始居民文本、内部绝对路径、数据库凭证或 API Key。

## 7. 地图产品

| 文件 | 粒度 | 用途 |
|---|---|---|
| `map/map_overview.json` | 全国 | 总览与未知地域口径 |
| `map/map_city_index.parquet` | 城市 | 城市热点与覆盖 |
| `map/city_quarter_topic_l1.parquet` | 城市 × 季度 × 一级主题 | 地图主题筛选 |
| `map/city_quarter_topic_l2.parquet` | 城市 × 季度 × 二级议题 | 地图议题筛选 |
| `map/city_quarter_ctype.parquet` | 城市 × 季度 × 诉求性质 | 地图性质筛选 |

- 支持维度：全国与省份、城市、年份、季度、一级主题、二级议题、诉求性质、数据不可用状态。
- **全国统计不得把未知地域悄悄分配至已知城市。**
- **不得**把处理时间冒充采集更新时间。

## 8. 报告事实包

- 结构：`REPORT_FACT_PACK_SCHEMA.json`（由真实事实包导出）。
- 必含五部分：`part1_profile`、`part2_top_issues`、`part3_features`、`part4_cases`、`part5_changes`。
- `report_id` 绑定 `city_id`、`quarter`、`release_id` 与 `facts_hash` 前 12 位。
- **事实内容改变后不得复用旧报告缓存。**

## 9. 一致性对账要求

- 全国与各地域数量必须对账：4,340,288（可报告）+ 297（未确认）+ 241,963（未知）= 4,582,548。
- 主题与 ctype 输入量必须对账：4,582,432 = 4,581,647（ok）+ 771（flagged）+ 14（empty_text）。
- 城市季度合计必须 ≤ 可报告地域中日期有效的记录数。
