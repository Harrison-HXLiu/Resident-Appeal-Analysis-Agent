# Phase-8 采集框架说明（可运行、可扩展、可恢复）

代码位置：`02_ACTIVE/phase80_collection_incremental/repo/collection/`（分支 `research/phase8-collection-incremental`，基线 e4e7afc）。
入口：`scripts/collection_cli.py`、`scripts/monthly_update.py`。

## 1. 模块

| 模块 | 职责 |
|---|---|
| `models.py` | SourceSpec / ImportSourceSpec / AggregateSourceSpec / JobStatus / UpdateStats |
| `normalize.py` | Silver 契约、Task-8 canonical 字段、历史兼容 identity/content/content_date 哈希 |
| `importers.py` | CSV/XLSX/JSONL/Parquet 流式读取、批次校验、断点行偏移 |
| `privacy.py` | 手机/身份证/邮箱/座机/银行卡脱敏；禁止列最小化；仅文本特征 |
| `warehouse.py` | 独立候选仓库：bronze/silver/index/releases/journal、事务、回滚、历史索引 |
| `pipeline.py` | 月度闭环：检查→导入→脱敏→去重→质量门禁→入库→分类钩子→聚合→报告 |
| `aggregates.py` | 官方聚合统计独立表（不与留言计数混表） |
| `transport.py` | 唯一可联网传输层：TLS 强制、robots、401/403 阻断、429/5xx 熔断/有界重试 |
| `adapters.py` / `scheduler.py` | 沿用上游十候选适配器与串行调度（全部 BLOCKED） |
| `checkpoints.py` | 原子断点（按来源/文件 SHA） |
| `registry.py` | 候选适配器、导入源、聚合源、全国来源登记表、授权证据扫描 |
| `legacy_audit.py` / `scan_audit.py` | 旧爬虫静态审计；扫描分片模型版本审计 |

## 2. 关键保证

- **不碰正式数据**：仓库根默认 `runtime/candidate_warehouse`；正式 silver（`warehouse/silver`）仅被读取以构建去重索引，从未写入。
- **批次 Manifest 与哈希**：每个批次固定 `batch-<file_sha256[:16]>`；重复导入同一文件为 NOOP。
- **身份规则兼容**：采用 Phase-2 相同 basis/前缀（`platform_id|platform|city_scope|external_id`；回退 `source_raw|batch:{id}|raw_hash`），64 位 hex identity_key，`rec_`/`msg_` 派生；内容哈希采用历史同款 7 字段规则；另建 `content_date` 哈希（title+body+message_date）用于跨系统重复识别。
- **回复版本**：同身份回复变化时 `version_no+1`、`dedupe_reason=reply_refreshed`，旧版本写入 `history/versions.jsonl`。
- **事务与回滚**：staging→原子 rename→journal；`rollback --txn` 删除分片并恢复上一索引；`recover` 清理 staged 残留。
- **断点**：文件级 `rows_done`；中断不提交、不推进 checkpoint；恢复后从上次已提交点重放，幂等。
- **质量门禁**：异常率 > 配置阈值或有效记录不足 → QUALITY_REJECTED，不提交。
- **状态区分**：`last_collected_at`（运行时刻）/ `last_data_date`（最大留言日期）/ `last_stats_at`（统计生成时刻）。
- **发布保护**：`releases/<id>/manifest.json` 不可变；`state.last_good_release` 只在成功后更新。

## 3. 常用命令

```bash
PY="D:/Anaconda_envs/PulseWeave/python.exe"; export PYTHONPATH=.
$PY scripts/collection_cli.py validate-candidates --workspace E:/居民政治诉求分析AGENT \
  --evidence-dir E:/居民政治诉求分析AGENT/90_ARCHIVE/PHASE_00_Source_Audit/inventories \
  --out runtime/candidate_validation
$PY scripts/collection_cli.py build-source-registry --inventory .../platform_update_plan.csv --out runtime/source_registry
$PY scripts/collection_cli.py audit-legacy --workspace E:/居民政治诉求分析AGENT --out runtime/legacy_audit
$PY scripts/collection_cli.py build-historical-index --silver-glob "E:/.../warehouse/silver/messages/**/*.parquet" --out runtime/ref/historical_index_v2
$PY scripts/collection_cli.py run-monthly --runtime runtime/real_import --drop-root "E:/.../data/地方政府留言板块爬虫数据汇总" --source-id legacy-guangzhou-xlsx --historical-index runtime/ref/historical_index_v2
$PY scripts/collection_cli.py status --runtime runtime/real_import
$PY scripts/collection_cli.py rollback --runtime runtime/demo_rollback --txn <txn>
$PY scripts/collection_cli.py recover --runtime runtime/demo_abort
```

## 4. 自动/手动更新

- 手动：`scripts/monthly_update.py --runtime <runtime> [--drop-root ...]`，写 `logs/monthly_*.log` 与 `last_monthly_run.json`。
- 自动：`scripts/register_windows_task.ps1` 注册每月任务（需管理员与运维批准后执行；本工程未注册）。
- 分类钩子：`--classifier-cmd "python classify.py --input {input} --output {output}"`。当前默认不配置；MacBERT 工件缺陷未修复前禁止接入。

## 5. 扩展新来源

1. 在 `configs/import_sources.yaml` 增加条目（`authorization_basis` 必填、`enabled=false` 起始）。
2. 授权证据齐备后改为 `enabled=true`，先小样本 `run-monthly --source-id`，核对字段对账/日期/重复/稳定性。
3. 在线来源需新增 `TransportPolicy` 白名单与 robots 核验，不允许关闭 TLS、代理、验证码绕过。
