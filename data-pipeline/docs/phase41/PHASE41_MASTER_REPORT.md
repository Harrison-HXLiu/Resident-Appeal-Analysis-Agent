# PHASE41_MASTER_REPORT（RADS Phase 4.1）

- 生成时间：2026-12-05
- 总体裁决：**ACCEPTED_CANDIDATE_PENDING_MANUAL_VALIDATION**
- 诚实声明：全部标签为 Qoder 同源教师/模型预测，不是人工真值；Gate 5 为同源盲标；正式人工质量验证未完成。
- 主要证据目录：`02_ACTIVE/phase41_semantic_quality/`

## 一、Gate 结果

| Gate | 状态 | 核心证据 |
|---|---|---|
| 0 项目整理 | COMPLETED | `PROJECT_CONSOLIDATION_REPORT.md`、`ARCHIVE_MANIFEST.json`、12 项验收 PASS |
| 1 根因诊断 | COMPLETED | `SEMANTIC_ROOT_CAUSE_REPORT.md`、`gate1/CLASS_COLLAPSE_DIAGNOSIS.json`、`REVIEW200_ERROR_ANALYSIS.csv` |
| 2 taxonomy V1.1 | COMPLETED | `TAXONOMY_V1.1.md`、`LABELING_GUIDELINE_V2.md`、133 L2、41 边界、SHA256 freeze |
| 3 Qoder 重标 | COMPLETED | 6,249/6,249 VALID；6,147 completed + 102 privacy_flagged |
| 4 训练补充 | COMPLETED | 13,060 候选；12,960 completed + 100 flagged；合并 18,619 ok |
| 5 独立测试 | COMPLETED | 200 条冻结（150+50）；192+8 flagged；同源盲标 |
| 6 模型对比 | COMPLETED | A–H；D MacBERT 分层选中；`MODEL_RESEARCH_V2.md` |
| 7 字段恢复 | COMPLETED | 4,582,548 行事实表；116/14 对账；平台/部门/回复日期恢复 |
| 8 全国 V2 | COMPLETED | 2,850 parts；4,582,432 行；18/18 L1、132/133 L2；candidate |
| 9 统计/地图/简报 | COMPLETED | 297 城市；5 城简报；统一 V2 口径 |
| 10 接口交付 | COMPLETED | 15 项只读 API 全部 PASS；交付目录 |
| 11 回归/证据 | COMPLETED | 653/632/21/0；排除模块已披露；形式验收问题纠正 |
| 12 提交/总报告 | COMPLETED | 本报告、`FINAL_ACCEPTANCE.json`、Git 提交记录 |

## 二、关键数字

- 观察 5,306,866 → 当前身份 4,582,548 → 分类输入 4,582,432 → 有效文本 4,582,418；
- 教师重标：6,249 可标注，6,147 completed + 102 privacy_flagged，隔离 1；
- 候选补充：13,060 可标注，12,960 completed + 100 privacy_flagged，隔离 10；
- 合并 ok：18,619；零支持 0、<5 支持 0、<20 支持 3（c18s01=7、c10s05=16、c07s02=19）；
- 模型：D MacBERT 分层；验证 L1 Acc 0.810 / Macro 0.772；L2 Acc 0.690 / Macro 0.630；
- Gate 5 测试：L1 Acc 0.818 / Macro 0.715；L2 Acc 0.685 / Macro 0.562；
- 全国 V2：283.3 行/秒；4h34m；ok 4,581,647、flagged 771、empty 14；低置信 6.32%；
- 四个旧缺失一级：c07 124,332、c12 241,448、c15 139,116、c16 26,379；
- 事实字段：平台 100%；部门非空 4,423,088 全部匹配；回复日期 4,371,163；回复间隔 4,349,191；
- 地图：297 个可报告城市；未知地域 241,963 单列；城市×季度 7,040 行；
- 接口：15/15 PASS；异常参数 5/5 正确。

## 三、33 问逐条回答

1. **整理前后空间**：83.24 GiB / 56,841 文件 → 74.61 GiB / 56,819 文件。
2. **归档目录**：`90_ARCHIVE` 下的历史模型元数据、旧 overlay/实验、`__MACOSX` 等；详见 `ARCHIVE_MANIFEST.json`。
3. **删除的小模型**：Qwen2.5-1.5B-Instruct、Qwen2.5-3B-Instruct 及缓存，共 8.65 GiB；元数据归档。
4. **RC2 与关键资产**：RC2 overlay 未修改，bundle verify OK，关键历史资产保留。
5. **正式读取路径**：正常；`warehouse/releases/current_message_index.parquet` 4,582,548 行可读。
6. **200 条复核导入**：200×30 列已导入，仅用于开发诊断/边界改进，不用于最终验收。
7. **坍缩根因**：教师监督信号损坏（双通道完全一致 3.4%、L1 分歧 60.2%、executor 仅 351/5.6% 却全量标称、fallback 919）+ 极端类别失衡/无权重；排除标签顺序、tokenizer、L2 掩码解码、checkpoint 部署错误。
8. **四个缺失一级恢复**：c07 124,332；c12 241,448；c15 139,116；c16 26,379（V2）。
9. **18 个一级**：保持 18/18。
10. **二级数量**：133。
11. **相比 126 类**：124 保留 + 9 新增（c01s09、c01s10、c05s08、c06s09、c06s10、c07s07、c08s08、c08s09、c09s13）− 2 退役（c17s09→性质表扬、c18s03→form_noise）。
12. **6,250 条重标**：6,249 可标注；6,147 completed + 102 privacy_flagged；1 条地址残留隔离。
13. **小模型冒充**：没有；全部由 Qoder 主模型分批标注，未使用 Qwen 小模型。
14. **新增训练样本**：13,060 条候选（12,960 completed + 100 flagged）。
15. **每类支持**：133/133 有支持；零支持 0、<5 支持 0、<20 支持 3；合并 ok 18,619。
16. **失败/争议/拒识/隔离**：教师 0 失败、0 争议、102 flagged、1 隔离；候选 0 失败、100 flagged、10 隔离；测试 8 flagged。
17. **实际训练模型**：A TF-IDF+LinearSVC；B BGE+LogReg；C MacBERT L1；D MacBERT 分层；E RoBERTa 分层；F focal；D_no_w 消融；G 检索；H 融合/拒识。
18. **消融**：D 加权 L1 0.772/L2 0.630 vs 无权重 0.758/0.600；H@0.55 L2 0.682、覆盖 88.1%；平面 vs 分层因编码器不同不单独归因；旧规模/长文本策略未做独立训练，已披露。
19. **最终模型**：D MacBERT 分层。
20. **质量提升**：V1 复现 val L1 Macro 0.314/Acc 0.612、L2 Macro 0.096/Acc 0.415；V2 为 L1 0.772/0.810、L2 0.630/0.690（评估集不同，不作同集差值宣称）；Gate 5 独立测试 L1 Macro 0.715/Acc 0.818、L2 Macro 0.562/Acc 0.685。
21. **评价依据**：Qoder 同源教师 + 同源模型盲标；无独立 AI/人工真值；保持 PENDING_MANUAL_VALIDATION。
22. **全国速度/资源**：283.3 行/秒，4h34m，batch 64、max_len 320、RTX 4060 8GB、约 1.2GB 主存，无 OOM。
23. **V2 是否完成**：是，2,850/2,850 parts；4,582,432 行全部有真实状态；候选未批准。
24. **遗漏/重复**：Key 唯一 4,582,432；无重复/额外；相对当前身份缺 116 条（无分类输入），14 条空文本。
25. **字段恢复**：平台 100%；部门 4,423,088 非空全匹配；回复日期 4,371,163；回复间隔 4,349,191。
26. **统一 V2**：统计、地图、简报、API 均使用同一 facts/V2/taxonomy/统计版本。
27. **城市/季度**：297 个可报告城市；城市×季度 7,040 行、87 个季度；未知地域单列。
28. **试点简报**：5 城（苏州、青岛、襄阳、滁州、三亚）五部分齐全；未含未审核原文；候选状态。
29. **后端联调**：可以，15 项只读 API 本地 PASS；未公网部署。
30. **远程 HEAD**：见 `FINAL_ACCEPTANCE.json` 与本报告末尾提交记录（`feature/data-pipeline`）。
31. **回归**：653 项 / 632 通过 / 21 跳过 / 0 失败/错误；21 跳过均外部 Phase 0 清单不可用；`test_pipeline.py` 因缺 openpyxl 未运行，已披露。
32. **公开仓库误上传**：提交前扫描新增对象，禁止真实文本、原始库、标注样本、权重、全国 Parquet、API Key、隐私记录、内部绝对路径清单；结果见 `FINAL_ACCEPTANCE.json`。
33. **12-14 真实缺口**：c18s01 未预测（132/133）；L2 Macro 0.562 低于挑战目标；人工验证未完成；ctype 观察覆盖仅 37.7%；21 项跳过/1 模块未运行；116/14 条差异；4000 字全国报告未开始（验收后制作）。

## 四、提交记录

见 `GIT_COMMIT_RECORD.json` 与远程 `feature/data-pipeline` HEAD。真实数据/权重/预测 Parquet 不进入公开仓库。
