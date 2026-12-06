# Selected Model Card — D MacBERT Hierarchical

- 模型：`D_macbert_hier`
- 编码器：`hfl/chinese-macbert-base`（本地缓存）
- 任务：18 类一级 + 133 类二级；共享编码器双头，二级按预测一级掩码解码
- 训练数据：16,703 条（Qoder 教师 4,085 + 候选 12,618），133/133 二级
- 验证：1,854 条，按二级分层 10%
- 超参：2 epochs，max_len 320，batch 16，lr 2e-5；一级/二级类别权重（sqrt inverse，上限 10/20）
- Checkpoint：`gate6/best_checkpoint/model_D.pt`

## 验证集

| 指标 | L1 | L2 |
|---|---|---|
| Accuracy | 0.8101 | 0.6904 |
| Macro-F1 | 0.7718 | 0.6296 |
| Micro-F1 | 0.8101 | 0.6904 |

## Gate 5 独立测试集（187 条可评）

| 指标 | L1 | L2 |
|---|---|---|
| Accuracy | 0.8182 | 0.6845 |
| Macro-F1 | 0.7148 | 0.5623 |
| Micro-F1 | 0.8182 | 0.6845 |

分列：概率样本 143 条（L1 acc 0.832 / L2 acc 0.699）；难例 44 条（L1 acc 0.773 / L2 acc 0.636）。

## 校准

- 二级自报置信 ECE = 0.150（10 箱）；置信度偏高，不能当作校准概率。
- H 方案（D + BGE 融合）在验证集 0.55 置信阈值下覆盖 88.1%、二级 Macro-F1 0.6815；可作为拒识/人工复核策略。

## 限制

- 训练/测试标签均来自 Qoder 同源教师，非人工真值；保持 `PENDING_MANUAL_VALIDATION`。
- 320 token 截断；长文本策略未做完整消融。
- 低频二级支持仍偏少；测试集 Macro-F1 受小样本类别波动影响。
- 未达到任务书挑战目标 L1 Macro-F1 0.85；已如实报告，不通过删类/调分母制造达标。
