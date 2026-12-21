# RADS 业务后端（backend）

职责：对接固定版本的数据服务、对外业务路由、参数校验、版本检查、统一错误处理、请求 ID、
认证边界、限流、**持久化导出任务**、导出文件、缓存、日志与健康检查。

基础统计来自数据服务。业务层补充小结选材、性质占比和证据校验，详见 [报告说明](../docs/PLATFORM_REPORTS.md)。新设备按 [运行手册](RUNBOOK.md) 配置，以下旧阶段说明以当前代码为准。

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

## 启动、测试与部署

从仓库根目录按 [RUNBOOK](RUNBOOK.md) 操作。生产状态数据库连接失败时不应回退到本地库。运行配置由环境注入。

## 接口

| 方法 | 路径 | 说明 |
|---|---|---|
| GET | /health | 进程健康（含 driver 与 store） |
| GET | /ready | 数据服务就绪 + 当前 release |
| GET | /api/v1/backend/capabilities | 业务能力清单 |
| POST | /api/v1/tasks/report-export | 创建持久化导出任务（幂等键可选） |
| GET | /api/v1/tasks/{task_id} | 查询任务；`download=true` 下载 |
| GET | /api/v1/** | 只读代理到数据服务（统计/地图/报告/质量/字典/能力） |
| GET | /api/v1/research/city/{code}/{period} | 全年或季度统计补充、预生成小结 |
| POST | /api/v1/research/report | 默认或专题研究报告 |

## 验证边界

上次本地联调使用 SQLite 和本地文件。PostgreSQL、MinIO、生产认证及运行版本须在目标环境重新确认。默认认证模式仅供本地使用。
