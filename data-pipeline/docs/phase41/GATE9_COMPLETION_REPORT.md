# Gate 9 完成报告：全国统计、地图与城市简报 V2

## 1. 统计

基于 `research_message_facts_v2`（4,582,548 行）+ V2 分类（ok 4,581,647）+ taxonomy V1.1。

- 全国一级：18 类；最高 c05 交通 13.21%，c01 住房 11.85%，c17 政务 9.99%；
- 全国二级：132/133；c18s01 未预测，已在 Gate 8 披露；
- 城市：297 个 6 位官方编码城市；`unknown/null` 241,963 行单列，不混入城市；
- 未知地域、低覆盖、无数据城市均显式保留；
- 诉求性质：V2 主题模型不输出 ctype；提供 `raw_category` 观察分布（投诉/咨询/建议/求助/表扬/其他/未知），未知占 62.3%，不冒充模型性质；
- 部门：35,150 个观察/回复部门；明确为“主要回复部门”，不冒充实际承办部门；
- 回复：4,371,163 条有回复日期（95.4%），4,349,191 条可算间隔；
- 时间：post_year/quarter/post_month 统计落盘。

产物：`gate9/statistics/`（national_l1/l2、national_topic_statistics、raw_category、ctype_statistics、province、city、period、department、reply_status、reply_interval、coverage）。

## 2. 地图

- `map_city_index.parquet`：297 城市，含当前身份量、有效分类量、分类覆盖、回复覆盖、可用季度、top 议题；
- `city_quarter_index.parquet`：城市×季度×L1/L2；
- `map_overview.json`：总身份 4,582,548、分类 4,581,647、覆盖 0.9998、297 城；
- `city_coverage.parquet`：全量城市分母；
- 内部城市键与可报告官方编码分离；未知地域单列。

## 3. 城市简报

- 5 个试点：苏州 320500、青岛 370200、襄阳 420600、滁州 341100、三亚 460200，2026-Q2；
- 每城 `.md` + `.html` + 事实包 JSON，严格五部分：城市画像、十大问题、本市特色、典型市民声音、本季变化；
- 事实包：`gate9/city_reports/fact_packs/`；索引：`city_report_index.parquet`；
- 典型声音：本批未纳入未经展示用途隐私审核的原文，明确写明待人工审核，不虚构原话；
- 城市特色用本市/全国同口径占比差，不混用五城均值或城市等权。

## 4. 统一口径

- 所有产品使用同一身份视图、taxonomy V1.1、V2 分类和 `STATISTICS_POLICY_V2.0.0`；
- 全国合并比例与城市等权均值分开；
- 地图与简报使用同一 city/quarter 统计；
- 观察截止时间与采集更新时间分开记录。

## 5. 限制

- 297 个可报告城市，不含 `unknown`；无数据城市不进入排名；
- 二级覆盖 132/133，c18s01 缺失；
- ctype 为观察类别，覆盖不足；
- 候选状态，`PENDING_MANUAL_VALIDATION`。

证据：`gate9/statistics/`、`gate9/map_data/`、`gate9/city_reports/`。
