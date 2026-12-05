# Gate 4 完成报告：重标 6,250 条并补充训练数据

- 完成时间：2026-12-05（UTC）
- 标签版本：`phase41-taxonomy-1.1.0`
- 标注来源：`qoder_main_model`

## 1. 原有 6,250 条重标

- 可标注 6,249，隔离 1（`residual:address`）；
- 6,147 `completed` + 102 `privacy_flagged`；0 失败、0 缺失、0 重复；
- 18/18 一级、133/133 二级；c18 占 ok 的 1.67%；
- 新旧对照：一级一致率 34.6%，二级 19.0%；旧教师 224 行二级为空、21 行为退役主题候选；
- 主要系统性差异：旧 c17→新 c09（298）、旧 c17→新 c06（117）、旧 c03→新 c10（105）、旧 c03→新 c02（100）、旧 c11→新 c10（90）、旧 c17→新 c05（89）。

## 2. 新增训练候选

- 候选池：`topic_research_sample.parquet` 77,801 条；排除 6,250 教师样本与重复文本后 72,974 条可用；
- 选择方法：本地 BGE 语义相似度（133 个 L2 定义）+ 配额 + 城市上限 25 + 文本去重；硬边界 2,000 条；
- 选中 13,070 条（11,070 配额 + 2,000 硬例），无 L2 配额缺口；
- 匿名化后 13,060 条可标注 + 10 条隔离（`residual:url`）；205 批；
- 标注结果：12,960 `completed` + 100 `privacy_flagged`；0 失败/缺失/重复；
- 一级 18/18、二级 133/133；c18 占 ok 的 0.92%；平均自报置信 0.70。

## 3. 合并支持

- 教师去隐私/非 ok 后 5,948 条 + 候选 12,671 条 = **18,619 条 ok 训练标签**；
- 133/133 二级均有支持：零支持 0、<5 支持 0、<20 支持 3 个（c18s01=7、c10s05=16、c07s02=19）；
- 达到任务书“每类获得支持”的目标方向，未编造样本凑数。

## 4. Gate 6 数据集

- 训练 16,703 条、验证 1,854 条（按 L2 分层 10%，seed=20261205）；
- 18/18 一级、133/133 二级；训练来源 teacher 4,085 + candidate 12,618；
- 文件：`gate6/dataset_train.parquet`、`gate6/dataset_val.parquet`、`gate6/DATASET_MANIFEST.json`。

## 5. 限制

- 所有标签为 Qoder 教师标注，不是人工真值；保持 `PENDING_MANUAL_VALIDATION`；
- `privacy_flagged` 行不进入训练；
- 候选选择的目标 L2 仅用于配额规划，未展示给标注模型；最终标签由 Qoder 独立判断；
- 过度脱敏导致部分 `insufficient_text`，未强行分类。

证据：
- `annotation_v2_candidates/validation/COHORT_AUDIT.json`
- `annotation_v2_candidates/validation/PRIVACY_REGRESSION.json`
- `gate4/CANDIDATE_QUOTA_PLAN.json`
- `gate4/CANDIDATE_SELECTION_SUMMARY.json`
- `gate4/candidates_selected.parquet`
- `gate6/DATASET_MANIFEST.json`
