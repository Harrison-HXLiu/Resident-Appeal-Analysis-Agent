# 错误码契约（ERROR_CODE_CONTRACT）

版本：`phase42-error-contract-1.0.0`
适用：`phase42-api-1.0.0`

**不得**把所有错误统一返回 HTTP 200 并依赖客户端猜测。

---

## 1. 状态码语义

| 状态码 | 语义 | 触发条件 |
|---|---|---|
| 200 | 成功 | 请求成功；**包括**已存在但样本不足的城市季度（携带业务降级状态） |
| 400 | 参数错误 | 参数语义非法（保留给未来扩展） |
| 422 | 参数校验失败 | 查询参数类型或取值超出 schema（例如 `limit=0`、`limit=abc`、`format=pdf`） |
| 404 | 资源不存在 | 城市、季度、报告或任务不存在 |
| 409 | 版本冲突 | 请求的 `release_id` 与服务提供的版本不一致 |
| 503 | 数据尚未就绪 | 产品文件缺失或服务尚未加载完成 |
| 500 | 内部错误 | 未预期异常 |

## 2. 错误响应体

```json
{
  "api_version": "phase42-api-1.0.0",
  "schema_version": "phase42-response-1.0.0",
  "release_id": "rads-product-5.0.0-candidate",
  "generated_at": "2026-12-06T02:52:33Z",
  "error": {
    "status": 404,
    "detail": "unknown city_id 999999"
  }
}
```

- 错误体**不得**包含内部绝对路径、原始居民文本、数据库凭证或 API Key。
- `detail` 为面向调用方的可读说明，不包含堆栈。

## 3. 业务降级（HTTP 200）

已存在但样本不足的城市季度**返回 200**，并通过以下字段表达降级：

| 字段 | 说明 |
|---|---|
| `level` | `COMPLETE` / `DESCRIPTIVE_ONLY` / `INSUFFICIENT_SAMPLE` / `NO_DATA` / `GEOGRAPHY_UNVERIFIED` |
| `degradations` | 字符串数组，可包含 `CASE_UNAVAILABLE`、`NO_COMPARABLE_QUARTER`、`FEATURE_UNAVAILABLE`、`DEPARTMENT_UNAVAILABLE` |
| `part4_cases.status` | `CASE_UNAVAILABLE` 时必须给出 `reason` |
| `part5_changes.status` | `NO_COMPARABLE_QUARTER` 时必须给出 `reason` |

**客户端必须展示这些状态**，不得静默隐藏。

## 4. 已验证的错误场景

证据：`gate_b10_e2e/API_HTTP_CHECK.json`（真实 HTTP，8/8 通过）

| 请求 | 期望 | 实测 |
|---|---|---|
| `GET /statistics/city/999999` | 404 | 404 |
| `GET /statistics/city/330100/topics?quarter=1999-Q1` | 404 | 404 |
| `GET /reports/city/330100/1999-Q1` | 404 | 404 |
| `GET /reports/city/330100/2025-Q4?format=pdf` | 422 | 422 |
| `GET /map/cities?limit=0` | 422 | 422 |
| `GET /map/cities?limit=abc` | 422 | 422 |
| `GET /data/versions?release_id=wrong-release` | 409 | 409 |
| `GET /api/v1/tasks/does-not-exist` | 404 | 404 |

## 5. 就绪与健康

| 端点 | 未就绪行为 |
|---|---|
| `/health` | 始终 200（不加载产品），用于进程存活探测 |
| `/ready` | 产品文件缺失时返回 **503**，`detail` 列出缺失文件名 |

## 6. 前端处理要求

- 404：展示「该城市/季度暂无数据」，并提供返回地图的入口。
- 422：展示参数错误提示，不重试。
- 409：提示数据版本已变更，触发刷新。
- 503：展示「数据尚未就绪」，可重试 `/ready`。
- 200 + 降级状态：展示对应业务降级说明，**不得**当作完整报告展示。
