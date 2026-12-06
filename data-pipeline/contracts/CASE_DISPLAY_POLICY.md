# 案例展示政策（CASE_DISPLAY_POLICY）

版本：`case-display-policy-v1.0.0`
生成：2026-12-06（Asia/Shanghai）

## 一、四级展示与状态

| 层级 | 内容 | 前提 | 当前状态 |
|---|---|---|---|
| 1 真实脱敏摘录 | 逐条复核后的居民原声摘录 | 本地安全处理 + 人工/甲方展示授权 | **不可用**（0 条授权） |
| 2 匿名化诉求摘要 | 真实来源、充分泛化、无个人识别风险，明确非居民原话 | 逐条复核 | **待审**（30 条已生成，0 条批准） |
| 3 议题级聚合描述 | 依据真实统计归纳的议题摘要，明确非具体案例 | 无需个案审批（不含个人信息） | **可用**（已在报告中展示） |
| 4 CASE_UNAVAILABLE | 无法安全展示 | — | 备用 |

## 二、六类处理层级

`ORIGINAL_CONTROLLED`（受控原始）→ `REVIEW_PENDING`（待审）→ `REDACTED_EXCERPT`（脱敏摘录）
→ `ANONYMIZED_SUMMARY`（匿名摘要）→ `DISPLAY_APPROVED`（已授权展示）/ `CASE_UNAVAILABLE`

当前 30 条全部位于 `REVIEW_PENDING`。

## 三、硬性规则

1. **不得伪造居民引语。**
2. **不得把 AI 审查冒充人工或甲方审批。**
3. 未经授权的真实摘录留在受控目录，不进入发布包。
4. 匿名摘要必须明确标注「非居民原话」。
5. 聚合议题描述不得称为居民案例。
6. 上游文本 `privacy_status = deterministic_masked_pending_case_review`；抽样中已发现未脱敏姓名，
   自动二次脱敏**不能证明**排除全部个人标识。

## 四、发布字段契约

发布用案例只允许包含：

`opaque_case_id`、`city_id`、`quarter`、`topic_id`、`display_type`、`display_text`、
`display_status`、`review_status`、`source_description`、`limitations`

**禁止**包含：原始居民身份、私有 `message_id` 映射、原始链接、居民完整文本。

## 五、当前发布状态

| 项目 | 值 |
|---|---|
| 受控候选 | 30 |
| 事实核验通过（canonical、非重复、城市/季度/主题一致） | 30 |
| 本地 PII 扫描命中 | 11 |
| DISPLAY_APPROVED | **0** |
| 报告第四部分 | `AGGREGATE_ONLY`（议题级聚合描述） |
