# 新会话接手 · 全国居民政策诉求研究平台

保留原界面最小改动；不提交凭证、个人信息或未脱敏原文。

## Phase 9.5 收官快照（最新）
- 分支 `research/phase9.5-sustained-collection-final`（基线 `a334cbaa81`，收官提交见分支 HEAD），代码与测试见 `research/phase95/`。交付件在 `02_ACTIVE/phase95_work/deliverables/`：`PHASE9_FINAL_ACCEPTANCE.json`、`PHASE10_INPUT_MANIFEST.json`、`PHASE9_FINAL_REPORT_CN.md`。
- AutoDL 唯一采集：6 服务 RUNNING，单实例串行，wire 间隔 min `12.650357s`（>=12.65s），TLS/robots/WAF 边界未绕。独立 CLI `env -u PYTHONPATH` 跑 `p94_unified_dataset.py` 通过；跨设备备份 `/root/p95_cross_device_backup`（dev 2304→62）；写盘门禁 5–15 GiB，大 PDF 有限 256 MiB+EOF 门禁。
- 多源拓展：新接入 `VERIFIED_ENROLLED` **17** 源（15 城，`>=3` 清洁去重），覆盖 4 类格式；候选真实首探 HTTP **60** 个。
- 统一候选与三账：规范 `370601`（V2 `369,207` 零丢失+Pass3 `21`+在线闭合），较 P9.4 `369,878` 净增 `+723`。新增/详情补全/回复版本更新三账分开；12h/48h 冷却与时间戳未改（刷新状态 `PASS`）。未消费增量不删，`--mark-consumed` 确认消费。
- 不可变快照与 Phase 10（未启动）：`/root/autodl-tmp/p93_persistent/phase9_final_snapshot_20261223T181727Z`（只读，根哈希 `9f776aa18461`），含 58 列字典、18/158 标签、100 行批索引与回写校验器。唯一可写运行目录 `/root/autodl-tmp/p93_persistent/phase10_runtime/phase9_final_snapshot_20261223T181727Z`（`writeback/` 为空）。严禁提前调 DeepSeek 或训练，语料不进 GitHub。
- 生产与窗口：腾讯云保持 V8 `CITY-MASTER-V1-2f1ffdd041fe`（`4,582,548`），同事 Web `83c19549…` 与前端指纹未动（门禁 `PASS`）；V8 六维缺口 42/15/16/16/178，全齐 93。24h/72h `window_complete=false`，UTC `2026-12-24T09:06:50Z` / `2026-12-26T09:06:50Z` 成熟前如实标未成熟。回滚 `/root/autodl-tmp/p93_persistent/code_backups/pre_p95_20261223T151940Z/rollback.sh`。

## 原有交接要点（保留同事分支与环境说明）
仓库 `Harrison-HXLiu/Resident-Appeal-Analysis-Agent`。协作分支 `feature/platform-ui-v9` 与 `research/phase82-delivery-integration` 曾同在业务提交 `a5a3e31`（同事后续更新以远端为准，勿覆盖）。默认 main 是旧单城 Demo。协作前 `git fetch origin` 核对分叉，不强推。
新机恢复按 [运行手册](../backend/RUNBOOK.md)：数据服务 18320 → 业务后端 18321 → Vite 5173。代码外需授权的统计发布包、模型配置与索引缓存；不要为启动重跑分类或全国数据生成。根 `app/` 和根 requirements.txt 属旧版。
现有页面：城市简报 `/report/370200/2025-ALL` 与 `2025-Q1`（01–06 六段；03 季度用原参照、全年用全国合并留言，不擅自统一）；`/search` 为报告生成（空白默认全国报告，专题可能收费）。更多见 [进度和待办](PROJECT_STATUS.md)、[架构与路径](../ARCHITECTURE.md)、[统计决策](PLATFORM_REPORTS.md)。
