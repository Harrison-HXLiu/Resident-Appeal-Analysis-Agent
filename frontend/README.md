# RADS 前端（Phase 5.3 产品化版本）

全国居民政策诉求研究平台前端：全国互动地图（首页）、城市季度简报、诉求检索、数据说明。
全部页面使用真实 API（冻结契约 v1.1，48 路径），无虚构业务数据；不接入 AI 聊天。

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

开发/预览代理目标为 **SSH 隧道**：`ssh -L 8082:127.0.0.1:8082 ubuntu@118.89.164.11 -N`。
生产部署由 nginx 容器同源反代业务后端（见 `../SERVER_DEPLOYMENT_GUIDE`）。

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
- 报告：五段式（画像卡 / 十大问题 / 本市特色 / 典型声音 / 本季变化），第七部分为研究限制。
  特色议题：绿柱 + 每议题自身参考均值的虚线竖标（custom series 绘制）；`PARTIAL_COHORT` 如实披露。
  案例恒为聚合摘要（无引号、明示非原话），真实脱敏原声待展示授权。
- 检索：POST `/api/v1/search/query`；hybrid=结构化+全文联合（非向量语义）；分页/取消/空态/超时/受限说明齐备。
- 打印：A4；隐藏导航与操作按钮；图表不跨页；页脚保留版本与研究限制。
- 版本一致性：所有响应 release_id 经统一守卫，切换时提示刷新；页脚持续展示版本与人工验证状态。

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

## 已知边界（前端已如实呈现）

- 人工验证 PENDING_MANUAL_VALIDATION；审批状态 candidate_pending_approval。
- 衡水 / 吕梁 / 萍乡 / 锦州 4 城缺地图季度聚合表（城市统计存在）；全时段值由城市统计补全，季度视图灰标提示。
- 语义检索为 PILOT；未建设全国向量索引。
