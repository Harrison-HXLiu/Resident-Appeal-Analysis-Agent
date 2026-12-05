# Gate 10 完成报告：后端接口与本期交付准备

## 1. 接口

后端：`tools/gate10_backend_api.py`，`phase41-api-2.0.0`，只读监听 `127.0.0.1`。

15 项只读接口全部真实调用通过：

`data_versions`、`national_statistics`、`province_statistics`、`city_statistics`、`city_detail`、`city_quarters`、`city_topics`、`city_hotspots`、`map_overview`、`map_cities`、`reports_index`、`report_meta`、`report_fact_pack`、`classification_quality`、`coverage_quality`。

异常路径：

- 非法 level → `INVALID_ARGUMENT`；
- 不存在城市 → `NOT_FOUND`；
- 不存在季度 → `NOT_FOUND`；
- 非法 region → `INVALID_ARGUMENT`；
- 非法 limit → `INVALID_ARGUMENT`。

`gate10/API_TEST_RESULTS.json` verdict = **PASS**。

## 2. 资产一致性

- 所有接口读取同一 V2 统计/地图/简报资产；
- 地图 297 个可报告城市；`unknown/null` 不进入城市列表；
- 简报事实包与 `city_report_index.parquet` 绑定实际文件；
- 不混用 V1 与 V2；
- `report_generate` 为写流程，不属于 15 项只读接口。

## 3. 交付目录

`03_DELIVERY/RADS_PHASE41_CANDIDATE/`：

- `README.md`、`DATA_VERSIONS.json`；
- `API_CONTRACT.md`、`BACKEND_START.md`；
- `MAP_READING.md`、`STATISTICS_READING.md`、`CITY_REPORT_ENTRY.md`；
- `SYNTHETIC_EXAMPLES.json`、`LOCAL_DATA_PATHS.md`、`QUALITY_AND_APPROVAL.md`。

真实居民数据、原始数据库、模型权重、全国预测 Parquet 不进入公开 GitHub；团队内部通过授权渠道移交。

## 4. 质量与审批

- 分类发布 `national-classification-v2-candidate`，`candidate_pending_approval`；
- 低置信度与 `privacy_flagged` 不代表可用真值；
- 真实人工验证未完成，`PENDING_MANUAL_VALIDATION`。

证据：`gate10/API_TEST_RESULTS.json`、`03_DELIVERY/RADS_PHASE41_CANDIDATE/`。
