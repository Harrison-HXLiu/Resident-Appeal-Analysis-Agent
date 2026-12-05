# Gate 8 完成报告：全国分类 V2 候选

## 1. 执行

- 模型：D MacBERT 分层（`phase41-macbert-hier-1.0.0`）
- 输入：RC2 Overlay V2 全量分类输入
- 配置：batch 64，max_len 320，fp16，RTX 4060 8GB
- 分片：2,850 parts，流式、断点续跑、版本隔离
- 发布：`national-classification-v2-candidate`，`candidate_pending_approval`

## 2. 基准与吞吐

| 阶段 | 行数 | 行/秒 |
|---|---|---|
| 63 parts | 94,210 | 260.9 |
| 全国实际 | 4,582,432 | 283.3（session） |

全国从 15:16 到 19:50（约 4h34m）完成；无 OOM；磁盘/内存满足 ResourceGuard。

## 3. 处理状态

| 状态 | 行数 |
|---|---|
| ok | 4,581,647 |
| flagged | 771 |
| empty_text | 14 |
| 合计 | 4,582,432 |
| 唯一 message_id | 4,582,432 |
| Key 缺失/重复/额外 | 0 / 0 / 0 |

- 对当前身份：缺 116 条（无分类记录），无额外记录；
- 有效文本覆盖 0.9998；
- 低置信度（L1<0.5）289,681 行，占 ok 6.32%；
- 最大一级集中度 13.21%（c05 交通），未出现 V1 式 c17+c03≈49% 坍缩。

## 4. 标签分布与四个历史缺失一级

- L1：18/18；
- L2：132/133；唯一未预测 **c18s01 跨领域综合事项**（训练支持仅 7 条，模型未产生预测；未用规则伪造）；
- V1 四个缺失一级恢复：
  - c07 医疗：124,332
  - c12 市场监管：241,448
  - c15 农业农村：139,116
  - c16 民政：26,379
- V1→V2 主要变化（百分点）：c17 −17.65、c03 −13.12、c05 +13.09、c12 +5.27、c06 +4.18、c04 −3.61；
- 变化方向与 Gate 1 根因（旧教师 c17/c18 兜底、跨领域误合并）一致。

## 5. 专项核验

- `GATE8_VERIFICATION.json`：Key 唯一、missing/extra、status、L1/L2 合法性、父级错误 0、城市/季度、低置信、覆盖、集中度、V1/V2 变化；
- `PART_SHA256.csv`：2,850 parts 输出 SHA256；
- `task_records.jsonl`：逐 part 输入 SHA256、行数、耗时；
- L1/L2 非法标签 0；父子错配 0。

## 6. 限制

- 候选状态，不自动批准；
- 132/133 二级预测覆盖；c18s01 为已知质量缺口；
- 标签为 Qoder 教师+模型预测，不是人工真值；`PENDING_MANUAL_VALIDATION`；
- 低置信度 6.32% 应进入复核/拒识，不制造 100% 覆盖。

证据：`gate8/national_classification_v2_candidate/`、`GATE8_BENCHMARK.json`、`GATE8_VERIFICATION.json`、`PART_SHA256.csv`。
