# 采集增量子项目 · Phase 8.0 历史交接

本页只保留原阶段运行语义和排障线索，旧授权、工件及任务状态未经重新确认。当前全国平台请读 [HANDOFF](../HANDOFF.md)。原文可用 `git show a5a3e31:docs/HANDOFF.md` 查阅。

完整检出后定位 `collection/`、`scripts/collection_cli.py` 和 `scripts/monthly_update.py`。运行目录及授权资料不随 Git 迁移。先核对 [采集框架](COLLECTION_FRAMEWORK.md) 和 [接入合同](INGEST_CONTRACT.md)。以下示例指历史目录，恢复或回滚会变更数据，不能作为平台启动步骤。

## 3. 运行时目录语义

| 路径 | 内容 |
|---|---|
| `runtime/real_import/candidate_warehouse` | 真实导入候选仓库（广州 5,149；bronze/silver/index/releases/journal） |
| `runtime/real_import/reports` | 候选报告（无原文，仅计数） |
| `runtime/demo*` | 合成闭环/回滚/中断演示 |
| `runtime/ref/historical_index_v2` | 4.58M identity/content/content_date 哈希索引（只读去重用途） |
| `runtime/legacy_audit` | 旧爬虫审计 |
| `runtime/source_registry` | 全国来源登记 |
| `runtime/scan_audit` | 扫描模型版本与工件缺陷 |
| `runtime/server_test` | GPU 兼容测试输入与结果 |
| `runtime/candidate_validation` | 十候选静态校验 + 授权证据扫描 |

## 4. 待办（按优先级）

1. **授权**：按 `09_PENDING_PERMISSIONS` 向甲方申请 E 类接口与 D 类增量/回复刷新权限；B 类逐数据集许可核验；C 类先人工下载。
2. **MacBERT 工件**：已建 `macbert_v4_r1_tokfix`（复制 tokenizer、软链权重、不重训）；复用须指向该目录，分类钩子仍默认关闭。
3. **修复版全国重扫**（需批准）：新目录 `national_scan_fixed` + 新 Manifest，禁止写入旧 20 分片。
4. **月度任务注册**：运维批准后执行 `scripts/register_windows_task.ps1`（每周一 03:30）。
5. 授权接入新来源时：先小样本 → 字段对账 → 日期/重复/稳定性 → 再扩量；保持 `authorization_basis` 非空。

## 5. 故障处理

- 中断：`collection_cli.py recover --runtime <env>` 清理 staged；已提交发布不受影响。
- 回滚：`collection_cli.py rollback --runtime <env> --txn <txn_id>`，恢复上一索引并删除该批分片。
- 质量拒绝：查看 `reports/UPDATE_REPORT_*.md` 与 `candidate_warehouse/quarantine/<run>.jsonl`（仅错误码，不含正文）。
- 来源熔断：`transport` 的 fuse 文件位于传输状态目录；401/403 阻断、429/5xx 熔断/有界重试，禁止改配置绕过。
