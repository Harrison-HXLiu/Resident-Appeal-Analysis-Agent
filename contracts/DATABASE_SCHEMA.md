# 业务数据库 Schema（DATABASE_SCHEMA）

权威定义：`backend/app/repositories/schema.sql` 与 `migrations/`。

## 表：export_task

| 列 | 类型 | 说明 |
|---|---|---|
| task_id | TEXT PK | 任务唯一 ID |
| release_id | TEXT NOT NULL | 数据发布版本 |
| report_id | TEXT NOT NULL | 报告 ID（含 facts_hash 前缀） |
| city_id | TEXT NOT NULL | 城市 ID |
| quarter | TEXT NOT NULL | `YYYY-Q[1-4]` |
| format | TEXT NOT NULL | `markdown` / `html` |
| status | TEXT NOT NULL | `COMPLETED` / `FAILED` |
| created_at | TEXT NOT NULL | UTC ISO-8601 |
| updated_at | TEXT NOT NULL | UTC ISO-8601 |
| expires_at | TEXT NOT NULL | UTC ISO-8601 |
| owner_scope | TEXT NOT NULL | 访问范围（本地为 `local`） |
| artifact_path | TEXT | 文件位置（本地路径或对象键） |
| artifact_bytes | INTEGER | 文件字节数 |
| artifact_sha256 | TEXT | 文件哈希 |
| error_code | TEXT | 失败码 |
| idempotency_key | TEXT UNIQUE | 幂等键 |

索引：`(owner_scope, created_at)`、`(city_id, quarter)`、`(expires_at)`。

## 表：release_registry

| 列 | 类型 | 说明 |
|---|---|---|
| release_id | TEXT PK | 发布版本 |
| statistics_version | TEXT | 统计口径 |
| taxonomy_version | TEXT | 标签体系 |
| template_version | TEXT | 模板 |
| manifest_sha256 | TEXT | 发布清单哈希 |
| installed_at | TEXT | 安装时间 |
| status | TEXT | `ACTIVE` / `ROLLBACK` |

## 迁移

- SQLite：`migrations/sqlite/001_init.sql`
- PostgreSQL：`migrations/postgres/001_init.sql`
- 两个迁移**语义等价**，由 `STATE_DB_DRIVER` 选择执行。
