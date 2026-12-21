# RADS 全国平台前端

当前入口见 [架构与路由](../ARCHITECTURE.md) 和 [运行手册](../backend/RUNBOOK.md)。页面包括全国概览、城市分析、季度及年度简报、报告生成、数据说明。

## 技术栈

- Vue 3.5 + TypeScript 5.6 + Vite 5.4
- ECharts 5.5（按需注册：map/scatter/bar/line/custom）
- 无 UI 组件库；统一 Design Tokens 自研样式（`src/styles/tokens.css` / `base.css`）

## 运行与构建

```bash
npm ci                 # 使用锁文件
npm run dev            # http://127.0.0.1:5173（/api 代理 → 127.0.0.1:8082 隧道入口）
npm run build          # vue-tsc 类型检查 + 生产构建（dist/）
npm run preview        # http://127.0.0.1:4173（同源代理，验证生产产物）
```

本地在启动前将 `RADS_API_TARGET` 指向业务后端。未配置时代理到本机 8082。生产使用同源反向代理。

## 目录

```
src/
  api/http.ts       统一 fetch 封装（Abort、错误归一、release 一致性守卫）
  api/index.ts      冻结 API 的类型化端点
  state/meta.ts     版本/字典/城市/季度元数据与格式化
  charts/echarts.ts ECharts 按需注册与地图注册（省级/省内城市）
  components/       MapWorkbench / FeatureDiff / BarList / ChangeCards / KpiStrip / AsyncBlock
  views/            HomeMap / Cities / CityReport / SearchView / DataNotes / NotFound
public/
  map/              地图资产（china_provinces.json、china_cities.geojson、
                    city_centroids.json、MAP_ASSET_PROVENANCE.json）
  brand/logo.png    机构标识
tools/              Playwright（复用系统 Chrome）截图与 F8 E2E 套件
public/__viewport.html  多视口截图 harness（测试工具，保留）
```

## 设计要点

- 地图：省份分位数分级色 + 逐区域显式着色 + 自绘图例；城市气泡按 √量级；省下钻复用同一城市级 GeoJSON 子集；
  悬浮气泡按需拉取城市 TOP3 议题（带缓存）；未知地域不落到任何城市。
- 城市简报在同一页面切换季度和全年，06 直接展示模型正文及折叠证据。详见 [报告约定](../docs/PLATFORM_REPORTS.md)。
- `SearchView.vue` 保留历史文件名，当前为“报告生成”页面。旧脚本若依赖检索页面或旧标题，需先核对断言。

## 地图资产与授权

来源：Alibaba DataV GeoAtlas（`geo.datav.aliyun.com/areas_v3`），2026-12-06 抓取，
逐文件 sha256 见 `public/map/MAP_ASSET_PROVENANCE.json`。
289 个候选报告城市 100% 匹配 6 位行政区划编码（含 4 个直辖市）。
**边界数据仅用于研究可视化**；正式对外发布前需负责人确认授权，并按要求使用自然资源部
标准地图或标注审图号。替换 `public/map/` 同名文件即可迁移至其他合法来源，无需改代码。

## 质量与测试

- `tools/e2e_suite.mjs`：F8 场景 A–E + 44 项检查（含 ≥30 条与真实 API 的数据对账）。
- `tools/shots.mjs` / `tools/e2e_round1.mjs`：多视口与交互截图（1920/1440/1280/390）。
- 依赖：`playwright-core`（devDependency，复用系统 Chrome，不下载浏览器）。

## 历史候选包边界（切换版本后重验）

- 人工验证 PENDING_MANUAL_VALIDATION；审批状态 candidate_pending_approval。
- 衡水 / 吕梁 / 萍乡 / 锦州 4 城缺地图季度聚合表（城市统计存在）；全时段值由城市统计补全，季度视图灰标提示。
- 语义检索为 PILOT；未建设全国向量索引。
