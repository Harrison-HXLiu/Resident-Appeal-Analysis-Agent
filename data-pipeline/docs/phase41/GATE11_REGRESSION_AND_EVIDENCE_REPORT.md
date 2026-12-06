# Gate 11 报告：回归测试与历史形式验收问题修复

## 11.1 回归测试实际结果

- 命令：`PYTEST_DISABLE_PLUGIN_AUTOLOAD=1 python -s -X utf8 -m pytest tests --ignore=tests/test_pipeline.py`
- JUnit：`gate11/regression_phase41.xml`
- 实际：**653 项 / 632 通过 / 21 跳过 / 0 失败 / 0 错误**，耗时 139.5 秒。
- 不再表述为“653 项全部通过”。

21 项跳过原因（全部为外部 Phase 0 清单不可用，非核心业务失败）：

- 20 项 `tests/test_collection.py`：`external Phase 0 inventories unavailable; set RADS_PHASE0_ROOT...`；
- 1 项 `tests/test_statistics.py`：Phase 0 aggregate inventories unavailable。

排除模块披露：

- `tests/test_pipeline.py` 未纳入上述 653 项；收集阶段报 `ModuleNotFoundError: openpyxl`。该依赖未安装且本期禁止安装依赖，因此如实记为“未运行/环境阻塞”，不伪装为通过。
- 数据清洗、分类、统计、地图、简报、接口核心测试均在 653 项内实际执行。

## 11.2 历史形式验收问题纠正

| 历史问题 | 本轮处理 |
|---|---|
| manifest=null 仍判哈希 PASS | Gate 8 重新计算全部 part SHA256 并与 task_records 输入哈希对账；空 manifest 不判 PASS |
| sampled=0 仍判 Part 抽检 PASS | Gate 8 核验全部 2,850 parts，不做 0 抽样通过 |
| 模型指标存在就判质量 PASS | Gate 5 独立 200 条冻结；Gate 6 报告真实测试指标，挑战目标未达到即记录 false |
| 低频类别无样本却视为支持充分 | Gate 4 合并后 133/133 二级支持；零支持 0、<5 支持 0；不再以“存在类别”代替支持 |
| 主报告绑定旧 HEAD | Gate 12 在最终提交后重新生成并绑定最终 HEAD |
| JUnit 与最终 SHA256 清单不一致 | Gate 12 将 JUnit、SHA256 清单、交付清单绑定同一提交 |
| 试点城市报告与实际文件不一致 | Gate 9 按实际生成文件建索引；Gate 12 校验 5 城报告存在 |
| 统计分母名称错误 | Gate 7/9 明确区分观察、当前身份、分类输入、有效文本、分类成功 |

## 11.3 限制

- 21 项跳过依赖外部 Phase 0 审计清单；本期爬虫暂缓，不阻断核心业务，但不能称为全部通过；
- `test_pipeline.py` 因缺少 openpyxl 未运行；环境约束禁止安装依赖，已单独披露；
- 真实人工质量验证仍未完成，保持 `PENDING_MANUAL_VALIDATION`。
