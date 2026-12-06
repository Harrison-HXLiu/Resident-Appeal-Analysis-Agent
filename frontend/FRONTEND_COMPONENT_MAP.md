# 组件与接口映射（FRONTEND_COMPONENT_MAP）

| 视图 | 组件/区块 | 接口 |
|---|---|---|
| Home | 版本条 | `GET /api/v1/data/versions` |
| Home | 指标卡（身份量/统计可用量/重复排除/主题分类/城市数/未知地域） | `GET /api/v1/statistics/national` |
| Home | 一级主题柱图 | 同上 `data.l1` |
| Home | 诉求性质表 | 同上 `data.ctype` |
| Cities | 年份/季度字典 | `GET /api/v1/dictionaries/years|quarters` |
| Cities | 省份/区域字典 | `GET /api/v1/dictionaries/provinces|regions` |
| Cities | 主题/性质字典 | `GET /api/v1/dictionaries/topics|ctypes` |
| Cities | 组合筛选结果 | `GET /api/v1/map/aggregate` |
| CityReport | 五部分事实包 | `GET /api/v1/reports/city/{id}/{q}/fact-pack` |
| CityReport | 参考统计表与虚线 | 同上 `part3_features` |
| CityReport | 章节状态徽标 | 同上 `sections_status` |
| CityReport | 导出按钮 | `POST /api/v1/tasks/report-export` + `GET /api/v1/tasks/{id}?download=true` |
| Quality | 版本与覆盖 | `GET /api/v1/data/versions`、`GET /api/v1/statistics/national` |
| Quality | 能力清单 | `GET /api/v1/backend/capabilities` |

## 组件边界

- `api/client.ts`：唯一 HTTP 入口；错误统一转 `HttpError(status, detail)`。
- `views/*.vue`：页面级组合，不含业务计算。
- ECharts 实例在各视图内创建，`resize` 监听在页面生命周期内。

## 禁止

- 不得在组件内重算分母、排名、参考均值。
- 不得隐藏 `data_status`、`manual_validation`、章节降级状态。
- 不得把聚合议题描述展示为居民原话。
