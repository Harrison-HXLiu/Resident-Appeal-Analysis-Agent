# RADS 业务后端（backend）

职责：对接固定版本的数据服务、对外业务路由、参数校验、版本检查、统一错误处理、请求 ID、
认证边界、限流、**持久化导出任务**、导出文件、缓存、日志与健康检查。

**不重新实现统计与报告算法**：所有数字来自冻结数据服务；后端不计算分母。

## 目录

```
backend/
  app/
    api/app.py            FastAPI 应用（业务路由 + 只读代理）
    config.py             环境变量配置（唯一来源）
    repositories/         TaskRepository / ReleaseRepository / ArtifactStore
                          sqlite_repo.py  postgres_repo.py
                          artifact_store.py（local / minio）
    services/             data_client.py  export_service.py
  migrations/sqlite/      001_init.sql
  migrations/postgres/    001_init.sql（语义等价）
  tests/
contracts/                哈希绑定的只读契约副本（权威来源在 data-pipeline）
run_backend.py            启动入口
requirements-backend.txt
```

## 本地启动（SQLite + 本地文件）

```bash
export RADS_DATA_SERVICE_URL=http://127.0.0.1:8080
export STATE_DB_DRIVER=sqlite
export RADS_STATE_DB=./state/rads.sqlite3
export ARTIFACT_STORE=local
export RADS_EXPORT_ROOT=./exports
python run_backend.py --port 8081
```

## 生产配置（PostgreSQL + MinIO）

```bash
export STATE_DB_DRIVER=postgresql
export DATABASE_URL=postgresql://ra_app:***@postgres:5432/resident_appeal
export ARTIFACT_STORE=minio
export MINIO_ENDPOINT=http://minio:9000
export MINIO_ACCESS_KEY=...
export MINIO_SECRET_KEY=...
```

- 生产驱动连接失败时**拒绝启动**，不静默回退 SQLite。
- 凭证只从运行环境注入，不进入 Git。

## 接口

| 方法 | 路径 | 说明 |
|---|---|---|
| GET | /health | 进程健康（含 driver 与 store） |
| GET | /ready | 数据服务就绪 + 当前 release |
| GET | /api/v1/backend/capabilities | 业务能力清单 |
| POST | /api/v1/tasks/report-export | 创建持久化导出任务（幂等键可选） |
| GET | /api/v1/tasks/{task_id} | 查询任务；`download=true` 下载 |
| GET | /api/v1/** | 只读代理到数据服务（统计/地图/报告/质量/字典/能力） |

## 测试

```bash
PYTHONPATH=. python -m pytest backend/tests -q
```

## 状态

- 本地 SQLite + 本地文件：**已真实运行并验证重启后任务仍可查询与下载**。
- PostgreSQL：`POSTGRES_INTEGRATION_NOT_RUN`
- MinIO：`MINIO_INTEGRATION_NOT_RUN`
- 认证：`LOCAL_DEMO_ONLY`，**不得直接公网部署**。
