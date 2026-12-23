# 新会话接手 · 全国居民政策诉求研究平台

目标：让研究人员从居民留言判断城市诉求结构、地方特色与跨期变化。保留原界面，最小改动。数据处理、标签验证与批量分类由数据同事负责；数据库结构、核心架构或统计口径重大变化先提方案确认。代码合并、数据就绪和生产部署分开汇报，不提交凭证、个人信息或居民未脱敏原文。

## Phase 9.4 状态快照（最新）
- 分支：`research/phase9.4-sustained-collection-data-quality`（基线 `ddef4dd`），代码与单测见 `research/phase94/README.md`。
- AutoDL 唯一采集：supervisord 六服务持续 RUNNING，单实例限速实测 `>=12.650s`（锚点补丁已修 12.49963s 抖动）。Band 145 回复/补详情、144 前向链（边界停、≤8 页）、143 窗口锁存交替回填/统计。启动脚本可在 supervisord 运行时恢复异常子服务；备份含恢复演练与独立副本；60s 看门狗运行。实验室零采集/守护任务。
- 统一候选集：AutoDL `candidate_asset/current`（在 `/root/autodl-tmp/p93_persistent/` 下）每 10 分钟滚动，锚定 V2 `369,207`（丢失 0）+ Pass 3 净增 `21`（653,185/20,080 已桥接闭合）+ 在线去重增量（已超 `369,878` 且持续增长）。V2 原 58 列、全 `PENDING_ANNOTATION`、`statistics_eligible=False`，无回复日期不算效率天数，不进生产统计（`identity_rows` 仍 `4,582,548`）。
- 24h/72h 指标：AutoDL `online_crawl/METRICS_24H_72H.json` 每 120s 更新；未满窗 `window_complete=false`，成熟时刻 24h=`2026-12-24T09:06:50Z`、72h=`2026-12-26T09:06:50Z`。
- 生产 V8 已零重启纯数据热更（2026-12-23T14:11Z）：master `CITY-MASTER-V1-2f1ffdd041fe`（原 V7 `d8b0f1dc349e`）。人口结构 183→178、收入 18→16、人均 GDP 17→15、产业 17→16（规模 42 冻结），六维全齐 89→93；12 数值列零回归零变化。同事 Web `83c19549…`、静态指纹、`renderer.py`、compose、taxonomy 与容器前后不变。回滚：`/home/ubuntu/rads/backups/p94_before_v8_20261223T140919Z/rollback.sh`。
- 报告与运维：见 `phase94_work/deliverables/` 下 `PHASE94_FINAL_REPORT_CN.md`（在 `E:\居民政治诉求分析AGENT\02_ACTIVE\` 下）与 `PHASE94_OPS_GUIDE_CN.md`。DeepSeek 标注/训练未启动；受限源需官方授权。

## 原有交接要点（保留同事分支与环境说明）
仓库 `Harrison-HXLiu/Resident-Appeal-Analysis-Agent`。协作分支 `feature/platform-ui-v9` 与 `research/phase82-delivery-integration` 曾同在业务提交 `a5a3e31`（同事后续更新以远端为准，勿覆盖）。默认 main 是旧单城 Demo。协作前 `git fetch origin` 核对分叉，不强推。
新机恢复按 [运行手册](../backend/RUNBOOK.md)：数据服务 18320 → 业务后端 18321 → Vite 5173。代码外需授权的统计发布包、模型配置与索引缓存；不要为启动重跑分类或全国数据生成。根 `app/` 和根 requirements.txt 属旧版。
现有页面：城市简报 `/report/370200/2025-ALL` 与 `2025-Q1`（01–06 六段；03 季度用原参照、全年用全国合并留言，不擅自统一）；`/search` 为报告生成（空白默认全国报告，专题可能收费）。更多见 [进度和待办](PROJECT_STATUS.md)、[架构与路径](../ARCHITECTURE.md)、[统计决策](PLATFORM_REPORTS.md)。
