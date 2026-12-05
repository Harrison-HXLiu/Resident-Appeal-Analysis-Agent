# RADS Phase 4.1 API 契约（只读 15 项）

后端：`02_ACTIVE/phase41_semantic_quality/tools/gate10_backend_api.py`

统一信封：

```json
{"status":"OK|NOT_READY|NOT_FOUND|ERROR","error_code":"OK|INVALID_ARGUMENT|NOT_FOUND|NOT_READY|DATA_UNAVAILABLE|INTERNAL",
 "message":"","api_version":"phase41-api-2.0.0","data_version":{...},
 "classification_status":"CANDIDATE_PENDING_APPROVAL / PENDING_MANUAL_VALIDATION",
 "denominator":{"policy":"...","value":...},"pagination":null,"data_ref":null,"data":{}}
```

| # | capability | 参数 | 说明 |
|---|---|---|---|
| 1 | `data_versions` | — | 数据/标签/统计/隐私版本 |
| 2 | `national_statistics` | — | 全国总量与分类覆盖 |
| 3 | `province_statistics` | offset/limit/region | 省份汇总 |
| 4 | `city_statistics` | offset/limit | 城市汇总 |
| 5 | `city_detail` | city_id | 城市详情 |
| 6 | `city_quarters` | city_id | 城市季度序列 |
| 7 | `city_topics` | city_id/quarter/level/top_n | 城市主题 |
| 8 | `city_hotspots` | city_id/quarter/top_n | 地图热点 |
| 9 | `map_overview` | — | 地图总览 |
| 10 | `map_cities` | region/offset/limit | 地图城市列表 |
| 11 | `reports_index` | quarter/offset/limit | 城市简报索引 |
| 12 | `report_meta` | city_id/quarter | 简报元数据 |
| 13 | `report_fact_pack` | city_id/quarter | 报告事实包 |
| 14 | `classification_quality` | — | 分类质量与候选状态 |
| 15 | `coverage_quality` | — | 分母级联与字段覆盖 |

说明：
- 所有接口读取同一 V2 统计/地图/简报资产；不混用 V1。
- `report_generate` 为写流程，不属于 15 项只读接口。
- 低置信度与 `privacy_flagged` 不等于可用真值。
