# RADS 前端（frontend）

目标：功能完整、真实数据、结构清晰、低开发成本。**不追求最终视觉设计**。

## 技术栈

Vue 3.5 + TypeScript 5.6 + Vite 5.4 + ECharts 5.5（版本锁定在 `package.json`），无组件库。

## 启动

```bash
npm install
npm run dev     # http://127.0.0.1:5173 ，/api 代理到后端 127.0.0.1:8081
npm run build   # 类型检查 + 生产构建
```

## 页面

| 路由 | 内容 |
|---|---|
| `/` | 全国累计统计、身份量与统计可用量、主题与诉求性质分布、数据版本 |
| `/cities` | 年份/季度/省份/区域/L1/L2/ctype 组合筛选，真实城市列表 |
| `/report/:cityId/:quarter` | 五部分城市简报、A/B/C 参考统计、章节状态、导出 |
| `/quality` | 数据版本、覆盖、能力清单、模型质量限制 |

## 数据来源

全部数字来自 `/api/v1/**`。**前端不计算业务分母、排名、五城均值或重复排除数量。**

## 地图状态

**BLOCKED**：项目内没有来源合法、行政边界适当且与 `reporting_city_id` 兼容的
行政区划 GeoJSON。按要求先提供真实城市列表与筛选，**不用静态截图冒充可运行地图**。

## 契约

`../contracts/` 为哈希绑定的只读副本（权威来源在 `data-pipeline`）。
`CONTRACT_SHA256.json` 与 `CONTRACT_VERSION.json` 必须与后端及数据端一致。

## 状态

- 构建：PASS
- 浏览器联调：PASS（首页 → 筛选 → 城市报告 → 导出下载 → 质量页）
- 视觉设计、动效、响应式、无障碍：留给前端负责人
