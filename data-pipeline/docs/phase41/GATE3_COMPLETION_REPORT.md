# Gate 3 完成报告：Qoder 主模型标注工作台

- 完成时间：2026-12-05（UTC）
- 标签版本：`phase41-taxonomy-1.1.0`
- 提示词版本：`qoder-annotation-prompt-v2.0.0`
- 模型来源：`qoder-main-model (session-configured; task-book designation DeepSeek-V4.1-Flash-1017)`
- 标注来源：`qoder_main_model`

## 1. 完成量

| 指标 | 数值 |
|---|---|
| 可标注样本 | 6,249 |
| 隔离样本 | 1（`residual:address`） |
| 批次数 | 101（100×64 / 24 / 18 / 8 等分层，末批 47） |
| 已验证行数 | 6,249 |
| `completed` | 6,147 |
| `privacy_flagged` | 102 |
| 失败/缺失/重复 | 0 / 0 / 0 |

所有批次执行真实 `validate` 后落盘：`completed_batches/`、`validation/`、`teacher_predictions.jsonl`、`progress.json`。

## 2. 标签覆盖与质量

- 一级覆盖：18/18；
- 二级覆盖：133/133；
- `data_quality_status`：ok 6,050；insufficient_text 183；form_noise 16；
- c18 占 ok 的 1.67%（101/6,050）；
- 层级错误 0；主题缺失 0；辅助主题 >2 为 0；
- 歧义率 29.5%；平均自报置信 0.675（仅参考，非校准概率）；
- 重复 `short_reason` 15 个值 / 35 行（同批模板化表达，非标签复制）。

阶段质检：
- 100+ 试点：122 行，16/18 一级、48 二级、c18 4.2%；
- 500 阶段：570 行，18/18 一级、107 二级、c18 1.45%；
- 2,000 阶段：2,042 行，18/18 一级、127 二级、c18 1.26%；
- 全量：6,249 行，133/133 二级、c18 1.67%。

## 3. 隐私处理

- 本地二次脱敏后方可进入模型上下文：URL/邮箱/电话/证件（含空格与星号片段）/账号/车牌/地址/单位/疾病/姓名；
- 姓名规则：姓名前缀、亲属/职务、司法署名（含分字排版）、引号/星号姓名、姓名列表、单姓+双名、jieba `nr` + 27 万 IDF 常用词表 OOV 判定；
- 本地审计实体词表 132 条；
- `privacy_regression.py`：101 批 / 6,249 行，实体词与证件/电话/车牌/星号模式全部 0 命中，状态 PASS；
- 102 行由标注会话标记 `privacy_flagged`，作为风险隔离，不进入训练；不把零命中解释为完全匿名化。

## 4. 新旧标签对照（Gate 4 输入）

- 可对照 6,249 行；
- 旧教师 224 行二级为空，21 行为已退役主题候选（c17s09/c18s03）；
- 一级一致率 34.6%；二级一致率 19.0%；仅在 `new_dq=ok` 时一级 35.7%、二级 19.7%；
- 主要系统性差异：旧 c17 → 新 c09（298）、旧 c17 → 新 c06（117）、旧 c03 → 新 c10（105）、旧 c03 → 新 c02（100）、旧 c11 → 新 c10（90）、旧 c17 → 新 c05（89）；
- 与 Gate 1 根因一致：旧教师 c17/c18 兜底、跨领域误合并严重；旧标签不作为新训练真值。

证据：
- `gate4/OLD_VS_NEW_SUMMARY.json`
- `gate4/OLD_VS_NEW_ROWS.csv`
- `gate4/OLD_VS_NEW_CONFUSION.csv`
- `annotation_v2/validation/COHORT_AUDIT.json`
- `annotation_v2/validation/PRIVACY_REGRESSION.json`
- `annotation_v2/validation/WAVE_LOG_*.json`

## 5. 口径与限制

- 本阶段标签为 Qoder 教师标注，不是人工真值；未完成真实人工质量检验前保持 `PENDING_MANUAL_VALIDATION`；
- `privacy_flagged` 行不进入训练候选；
- 标注输入存在过度脱敏（部分专名被占位符替换），183 条 insufficient_text 为文本不足/过度遮蔽，未强行分类；
- 标注置信度为模型自报，不作为校准概率使用。
