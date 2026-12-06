# API 契约（API_CONTRACT）

版本：`phase42-api-1.0.0` / 响应 schema `phase42-response-1.0.0`
机器可读契约：`contracts/openapi.yaml`（由运行中的 FastAPI 应用导出，**48 条路径**；v1.1.0 仅为增量修订，见第 2.1 节）
数据契约：`DATA_CONTRACT.md`　错误契约：`ERROR_CODE_CONTRACT.md`
前端 schema：`FRONTEND_DATA_SCHEMA.json`　事实包 schema：`REPORT_FACT_PACK_SCHEMA.json`

本 API 为**只读**。报告按需读取与确定性渲染使用 GET；只有生成持久化导出文件的任务使用 POST。

---

## 1. 版本与兼容

- 统一 API 版本前缀：`/api/v1`。
- **保留全部既有 Phase 4 只读路径**（`/data/versions`、`/statistics/*`、`/map/*`、`/reports/*`、`/quality/*`），
  `/api/v1` 为其别名。**不为统一名称而破坏已使用接口**。
- 既有 15 项只读能力中，`city_hotspots` 在 Phase 4 仓库副本中本就无 HTTP 路由；本轮**不新增**该路由，
  避免与团队既有约定冲突。城市热点请使用 `/statistics/city/{city_id}/topics`。

## 2. 端点一览

| 方法 | 路径（`/api/v1` 同名别名） | 说明 |
|---|---|---|
| GET | `/health` | 进程健康；不加载产品 |
| GET | `/ready` | 产品就绪；未就绪返回 503 |
| GET | `/data/versions` | 数据与模型版本、统计口径、标签体系、日期截止 |
| GET | `/map/overview` | 全国地图总览与未知地域口径 |
| GET | `/map/cities` | 城市地图索引；支持 `province`、`region`、`limit`、`offset` |
| GET | `/statistics/national` | 全国总览、一级/二级主题、诉求性质、回复间隔 |
| GET | `/statistics/provinces` | 省份统计；支持 `region` |
| GET | `/statistics/cities` | 城市统计；分页 |
| GET | `/statistics/city/{city_id}` | 单城市统计 |
| GET | `/statistics/city/{city_id}/quarters` | 城市季度列表与可报告级别 |
| GET | `/statistics/city/{city_id}/topics` | 城市议题；`quarter` 可选，`level=l1\|l2` |
| GET | `/reports/index` | 报告可生成索引；支持 `city_id`、`level`、分页 |
| GET | `/reports/city/{city_id}/{quarter}` | 城市季度简报；`format=json\|markdown\|html` |
| GET | `/reports/city/{city_id}/{quarter}/fact-pack` | 报告事实包（结构化事实依据） |
| GET | `/quality/coverage` | 主题覆盖、回复覆盖、地域覆盖、日期覆盖 |
| GET | `/quality/classification` | 数据质量与模型质量限制 |
| POST | `/api/v1/tasks/report-export` | 创建报告导出任务（写操作） |
| GET | `/api/v1/tasks/{task_id}` | 查询任务；`download=true` 返回文件内容 |

## 2.1 检索增量修订（contract 1.1.0）

v1.1.0 只新增 4 个逻辑检索端点（每端点含 `/*` 与 `/api/v1/*` 两个路径别名，共 8 条路径）：

| 方法 | 路径 | 说明 |
|---|---|---|
| GET | `/search/capabilities` | 检索能力与覆盖状态；仅真实可用能力为 true |
| GET | `/search/schema` | 可检索字段与过滤字典 |
| GET | `/search/coverage` | 索引覆盖：`search_documents`、`research_eligible_rows`(3,269,386)、`statistical_eligible_rows`(4,558,403)、`coverage_of_eligible`、`coverage_of_statistical` |
| GET | `/search/query` | `mode=structured|fulltext|hybrid`，参数化过滤，分页，片段≤160字 |

不删除、不改类型、不重定义任何 v1.0 字段。检索后端为 PostgreSQL 全文索引（jieba 预分词 + `to_tsvector('simple', tokens)` + GIN），语义检索保持 PILOT 状态。

## 3. 响应绑定

每个成功响应至少绑定：

```json
{
  "api_version": "phase42-api-1.0.0",
  "schema_version": "phase42-response-1.0.0",
  "release_id": "rads-product-5.0.0-candidate",
  "statistics_version": "STATISTICS_POLICY_V5.0.0",
  "taxonomy_version": "phase41-taxonomy-1.1.0",
  "data_status": "candidate_pending_approval",
  "manual_validation": "PENDING_MANUAL_VALIDATION",
  "generated_at": "2026-12-06T02:52:03Z",
  "data": { }
}
```

- 涉及占比的响应必须带 `denominators`。
- 涉及范围的响应必须带 `coverage`。
- 存在已知限制的响应必须带 `limitations`（字符串数组）。
- 分页响应带 `pagination = {total, limit, offset}`。

## 4. 报告响应

`GET /reports/city/{city_id}/{quarter}`：

- `format=json`（默认）：返回 `report_id`、`level`、`degradations`、`markdown`、`fact_pack_url` 与 `validation`。
- `format=markdown`：`text/markdown; charset=utf-8`。
- `format=html`：`text/html`。

已存在但样本不足的城市季度返回 **200** 并携带明确业务降级状态（`level` / `degradations`）。

`report_id` 绑定：`city_id`、`quarter`、`release_id` 与 `facts_hash` 前 12 位。
事实内容改变后 `facts_hash` 改变，**旧报告缓存不得复用**。

## 5. 报告级别与降级项

| 字段 | 取值 |
|---|---|
| `level` | `COMPLETE` / `DESCRIPTIVE_ONLY` / `INSUFFICIENT_SAMPLE` / `NO_DATA` / `GEOGRAPHY_UNVERIFIED` |
| `degradations` | `CASE_UNAVAILABLE` / `NO_COMPARABLE_QUARTER` / `FEATURE_UNAVAILABLE` / `DEPARTMENT_UNAVAILABLE` / `INSUFFICIENT_SAMPLE` / `DESCRIPTIVE_ONLY` / `NO_DATA` |

## 6. 安全与隐私边界

- 响应**不得**泄漏内部绝对路径、原始居民文本、数据库凭证或 API Key。
- 已通过真实 HTTP 检查：`leak_detected = false`。
- 典型市民声音在公开服务中**始终**为 `CASE_UNAVAILABLE` 并给出原因；真实候选仅存在于受控证据目录。
- 云端服务**不默认**将内部数据 API 暴露至公网。

## 7. 部署与资源

- 服务端不加载 PyTorch / CUDA / Transformers，不启动任何全国分类。
- 默认单 worker；查询线程与并发受限；报告渲染为纯 CPU 轻量操作。
- 启动命令：`python scripts/rads_serve_api.py --host 127.0.0.1 --port 8080 --workers 1`

## 8. 真实 HTTP 验证

证据：`gate_b10_e2e/API_HTTP_CHECK.json`

- 正常端点 **22/22** 通过（HTTP 200）
- 错误场景 **8/8** 通过（404 / 422 / 409 状态码正确）
- POST 导出任务与下载通过
- 绝对路径泄漏检测：未发现
