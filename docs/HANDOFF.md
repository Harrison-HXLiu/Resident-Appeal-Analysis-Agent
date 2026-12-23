# 新会话接手 · 全国居民政策诉求研究平台

目标：让研究人员从居民留言判断城市诉求结构、地方特色与跨期变化。保留原界面，最小改动。数据处理、标签验证与批量分类由数据同事负责；数据库结构、核心架构或统计口径重大变化先提方案确认。代码合并、数据就绪和生产部署分开汇报，不提交凭证、个人信息或居民未脱敏原文。

## Phase 9.2 状态快照（最新）
- 分支：`research/phase9.2-corpus-city-profile`（基线 `research/phase9.1-data-quality`，`bb43a72`），代码与复现说明见 `research/phase92/README.md`。
- 生产数据：已通过热更新机制上线 V6 底表与事实包（`CITY-MASTER-V1-45bc470ad958`，事实包 sha 前缀 `844af065c3`），零容器重启/重建，`renderer.py`、compose、taxonomy 未改。执行时同事已于 `04:49Z` 更新 Web 容器（ID `83c19549…`），本次以该最新 Web 快照为保护基准原样保留，79 个静态文件 SHA256 未变。早期 `FRONTEND_FREEZE_BASELINE.json` 的 Web ID `2b1f82b4…` 已属旧值。回滚脚本在服务器 `/home/ubuntu/rads/backups/p92_before_v6_20261223T074109Z/rollback.sh`。
- 六维覆盖：核心 11 指标净减缺失 185 格（三产绝对值 170→211 城，M 97→105 城，户籍 109→118 城）；`city_size_group_4` 完全不变。分位数规则未改，覆盖扩大使聊城/南充/珠海/甘孜 4 城分组标签微调。原 108 条零检索指标已补 55 条，其余 53 条及全表缺失项均附真实检索 URL 证据。
- 新增居民诉求：本地 807 个未入库官方 Excel 离线清洗净得 368,890 条，与线上单实例采集合并去重后统一规范候选 **369,220 条**（合并时刻口径；线上仍在持续新增）。全部 `PENDING_ANNOTATION`、`statistics_eligible=False`、残留 PII 为 0，绝不混入生产统计与线上报告（生产 `identity_rows` 仍为 `4,582,548`）。
- 本机交付物：`E:\居民政治诉求分析AGENT\02_ACTIVE\phase92_corpus_city_profile\deliverables\`（统一候选与各来源视图 Parquet、清单、108 对照表、规模替代表、生产证明 JSON）。实验室两个 systemd 服务（全局采集、快照导出）均 active/enabled。

## 原有交接要点（保留同事分支与环境说明）
仓库 `Harrison-HXLiu/Resident-Appeal-Analysis-Agent`。协作分支 `feature/platform-ui-v9` 与 `research/phase82-delivery-integration` 曾同在业务提交 `a5a3e31`（同事后续更新以远端为准，勿覆盖）。默认 main 是旧单城 Demo。协作前 `git fetch origin` 核对分叉，不强推。
新机恢复按 [运行手册](../backend/RUNBOOK.md)：数据服务 18320 → 业务后端 18321 → Vite 5173。代码外需授权的统计发布包、模型配置与索引缓存；不要为启动重跑分类或全国数据生成。根 `app/` 和根 requirements.txt 属旧版。
现有页面：城市简报 `/report/370200/2025-ALL` 与 `2025-Q1`（01–06 六段；03 季度用原参照、全年用全国合并留言，不擅自统一）；`/search` 为报告生成（空白默认全国报告，专题可能收费）。更多见 [进度和待办](PROJECT_STATUS.md)、[架构与路径](../ARCHITECTURE.md)、[统计决策](PLATFORM_REPORTS.md)。
