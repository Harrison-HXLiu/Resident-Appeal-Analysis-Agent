# Gate 7 完成报告：统计字段恢复与 research_message_facts_v2

## 1. 字段谱系调查结论

历史 `NOT_SUPPORTED` 的四个指标并非 RC2 缺失：

| 指标 | 恢复来源 | 结论 |
|---|---|---|
| 来源平台 | `current_message_index.platform_key` + `platform_registry.csv` | 4,582,548/4,582,548 有平台键，全部匹配注册表 |
| 部门 | `current_message_index.department` + `department_registry.csv` | 4,423,088 条非空，全部匹配 department_id/normalized_name；159,460 条原始缺失保留 Null |
| 回复日期 | `current_message_index.reply_date` | 4,371,163 条非空（95.4%） |
| 回复间隔 | `reply_date - message_date` | 4,349,191 条可计算（部分缺 post_date） |

同时恢复：来源观察 ID、来源文件 ID、城市、message_date、raw_category、identity_key、版本号、去重原因、quality_flags。

说明：`department` 是观察到的回复/承办部门字段；报告与城市简报中如实际只有回复部门，应称“主要回复部门”，不冒充实际承办部门。

## 2. 事实表

- 文件：`gate7/research_message_facts_v2.parquet`（约 760 MiB，4,582,548 行）
- 粒度：一条当前留言身份一行；`message_id` 唯一（4,582,548）
- 连接：`current_message_index` LEFT JOIN 全国 V1 分类（按唯一 `message_id`）LEFT JOIN 部门/平台/城市注册表
- 不保存居民全文；不猜测部门、平台、回复日期；缺失保留 Null
- 字段：platform_raw/id/name、department_raw/normalized/id、city_source/official/province、post_date/reply_date/reply_interval_days/reply_status、quarter/post_month/year、quality_flags/privacy_review_status、identity_key/version/dedupe、has_prediction/valid_text/classification_eligible、L1/L2/ctype/model_confidence/taxonomy/model/privacy 版本、classification_run_id、哈希、classified_at

## 3. 分母核验

| 口径 | 值 | 说明 |
|---|---|---|
| 观察 | 5,306,866 | `_phase25_overnight/BASELINE_RECORD.json` |
| 当前身份 | 4,582,548 | `current_message_index` 实测 |
| 分类输入 | 4,582,432 | 全国 V1 prediction 行数 |
| 有分类身份 | 4,582,432 | 事实表 `has_prediction` |
| 无分类身份 | 116 | 4,582,548 − 4,582,432 |
| 有效文本 | 4,582,418 | 分类输入 − 14 empty_text |
| 分类 ok | 4,581,647 | 与 V1 manifest 一致 |
| 空文本 | 14 | `empty_text` |
| 有回复日期 | 4,371,163 | 95.4% |
| 可算回复间隔 | 4,349,191 | 依赖 message_date |
| 部门匹配 | 4,423,088 | 原始非空全部匹配 |
| 平台匹配 | 4,582,548 | 100% |
| 城市匹配 | 4,582,548 | 100% |
| 有效发布日期 | 4,555,002 | 27,546 缺失 |

116 条与 14 条差异均已定位：116 条为无 V1 分类记录的当前身份，14 条为分类输入中的空文本；未用 4,582,432 冒充全部当前身份。

## 4. 限制

- `privacy_review_status` 基于 classification flagged 与 `pii_*` quality_flags，是复核标记，不等于删除或脱敏完成；
- 部门规范化仅使用注册表精确匹配，未做模糊猜测；
- 城市 `source_city_code` 为内部稳定键，`city_code_official` 来自 V1 分类记录；官方编码状态见 `city_registry.official_code_status`；
- 未启用未验证的 D2 候选归并，维持当前 RADS 去重口径。

证据：`gate7/GATE7_RECONCILIATION.json`、`gate7/research_message_facts_v2.parquet`。
