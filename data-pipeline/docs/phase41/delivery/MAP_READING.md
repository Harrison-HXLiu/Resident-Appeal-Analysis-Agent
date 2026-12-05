# 地图读取说明

- `gate9/map_data/map_city_index.parquet`：城市级当前身份量、有效分类量、分类覆盖率、回复覆盖率、可用季度、top 议题 JSON。
- `gate9/map_data/city_quarter_index.parquet`：城市×季度×L1/L2 计数。
- `gate9/map_data/map_overview.json`：总身份、分类量、覆盖、城市数。
- `gate9/map_data/city_coverage.parquet`：全量城市分母与覆盖。
- `city_code` 为可报告 6 位官方编码；内部稳定键只作来源溯源，不用于地图。
- 无数据城市、低覆盖城市、未知地域不得并入全国合并比例。
