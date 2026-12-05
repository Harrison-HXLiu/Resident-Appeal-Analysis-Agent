# 质量与审批状态

- 分类发布：`national-classification-v2-candidate`，未自动批准。
- 标签来源：Qoder 教师标注 + 候选补充；Gate 5 为同源模型盲标，不是人工准确率。
- Gate 6 选定 D MacBERT 分层；Gate 5 测试 L1 Acc 0.818 / L2 Acc 0.685；挑战目标 L1 Macro-F1 0.85 未达到。
- 低置信度（L1<0.5）与 `privacy_flagged` 行应拒识/复核，不得制造虚假 100% 覆盖。
- 真实人工质量验证未完成，保持 `PENDING_MANUAL_VALIDATION`。
- 回归：653 项 / 632 通过 / 21 跳过 / 0 失败；跳过均为外部 Phase 0 清单不可用；`test_pipeline.py` 因缺 openpyxl 未运行，已披露。
