# RADS Phase 2 独立 CLI 运行手册

> 状态：candidate。程序可由 Windows 任务计划程序或后端调度器直接调用，不依赖 AI Agent、GPU、网络或大模型 API。

## 1. 环境

```powershell
$Python = '<approved-python>'   # 本实验环境为 PulseWeave 环境的 python.exe
$Root = '<data-pipeline-root>'
$Cli = Join-Path $Root 'scripts\data_cli.py'
$env:PYTHONNOUSERSITE = '1'
$env:PYTHONPATH = Join-Path $Root 'src'
$env:CUDA_VISIBLE_DEVICES = ''
```

所有命令输出 JSON；退出码 `0` 成功，`2` 输入校验失败，`3` 处理/发布失败。运行记录写入 `_phase2_data_evidence/runs/` 和 `state/last_run.json`。

## 2. 输入批次校验

```powershell
& $Python -X utf8 $Cli validate-batch --input '<DATA_ROOT>\batches\batch-001.jsonl'
```

仅 `valid=true` 的批次可进入增量处理。缺失、异常、失败、重复和 SHA256 不一致批次必须拒绝。

## 3. 历史数据处理

```powershell
# 有界真实数据 smoke
& $Python -X utf8 $Cli process-history --batch-id phase2-smoke --max-files 2 --workers 2

# 正式候选全量（只读Phase1 Silver，不修改Phase1）
& $Python -X utf8 $Cli process-history --batch-id phase2-history-v1 --workers 6
```

默认观察截止日期来自 `configs/rads_v1.json`，可用全局参数 `--audit-date YYYY-MM-DD` 显式覆盖。

## 4. 增量处理

```powershell
& $Python -X utf8 $Cli process-incremental `
  --input '<DATA_ROOT>\batches\batch-001.jsonl' `
  --batch-id 'batch-001' `
  --base-snapshot 'warehouse/phase2_candidate/snapshots/<base-snapshot-id>' `
  --publish
```

流程：校验 → 标准化 → 身份匹配 → 版本更新 → 质量检查 → 新快照 → 原子发布。D0 重复保留为非当前观察；无法确定最新版本的冲突不覆盖当前记录；失败保留上一有效快照。相同 `batch_id + file_sha256` 重放返回 skipped。

## 5. 质量检查

```powershell
& $Python -X utf8 $Cli quality --snapshot 'warehouse/phase2_candidate/snapshots/<snapshot-id>'
```

状态严格区分 PASS/FAIL/REVIEW_REQUIRED/NOT_RUN/BLOCKED；未执行项目不得标记 PASS。

## 6. 分类输入导出与结果回写

```powershell
& $Python -X utf8 $Cli export-classification-input `
  --snapshot 'warehouse/phase2_candidate/snapshots/<snapshot-id>' `
  --output '<OUTPUT_ROOT>\handoff\classification_input.parquet'

& $Python -X utf8 $Cli import-classification-results `
  --input '<OUTPUT_ROOT>\handoff\classification_result.jsonl' `
  --snapshot 'warehouse/phase2_candidate/snapshots/<snapshot-id>' `
  --output '<OUTPUT_ROOT>\handoff\classification_result_accepted.parquet'
```

分类输入只含脱敏字段；回写校验 `message_id/content_hash/version`、重复、过期、置信度和版本兼容。清洗程序不训练模型。

## 7. 快照构建、发布与回滚

```powershell
& $Python -X utf8 $Cli build-snapshot `
  --input-dir 'warehouse/phase2_candidate/staging/<batch-id>' `
  --snapshot-id 'rads-candidate-001'

& $Python -X utf8 $Cli publish --snapshot-id 'rads-candidate-001'
& $Python -X utf8 $Cli rollback --snapshot-id 'rads-candidate-000'
& $Python -X utf8 $Cli status
```

快照位于 `warehouse/phase2_candidate/snapshots/`，`CURRENT` 为原子指针；发布前校验文件集合、SHA256、字节数、行数和快照清单。CLI 发布/回滚会同步重建本地增量匹配状态；直接调用快照 API 的调用方须自行同步状态。

## 8. 基准测试

```powershell
& $Python -X utf8 $Cli benchmark `
  --snapshot 'warehouse/phase2_candidate/snapshots/<snapshot-id>' `
  --output-dir '_phase2_data_evidence/benchmarks'
```

基准覆盖 Parquet 读取、脱敏分类输入导出、吞吐、峰值内存和磁盘；与 Phase 1 基线对比，不以牺牲数据质量换吞吐。

## 9. 故障与恢复

- 输入失败：保留原文件与校验 JSON，不合并、不补零。
- 处理中断：使用新 staging 目录重跑；已完成快照不受影响。
- 发布失败：`CURRENT` 保持旧值，修复后重试或回滚。
- 状态损坏：停止增量，使用 `quality` 和快照校验定位；不得删除历史版本。
- 敏感信息异常：停止发布，保留无原文错误证据，按隐私规则复扫。
