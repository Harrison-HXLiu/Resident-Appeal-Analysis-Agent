# 数据库迁移指南（DATABASE_MIGRATION_GUIDE）

## SQLite（本地/演示）
```bash
sqlite3 state/rads.sqlite3 < backend/migrations/sqlite/001_init.sql
```
后端启动时也会自动执行同一 Schema（幂等 `CREATE TABLE IF NOT EXISTS`）。

## PostgreSQL（生产）
```bash
psql "$DATABASE_URL" -f backend/migrations/postgres/001_init.sql
```

## 从 SQLite 迁移到 PostgreSQL
1. 停止后端；
2. 在 PostgreSQL 执行迁移脚本；
3. 导出 SQLite 数据：`sqlite3 state/rads.sqlite3 .dump > state_dump.sql`（仅需 `export_task`、`release_registry` 两张表）；
4. 将 INSERT 语句中的引号与布尔值按 PostgreSQL 语法调整后导入；
5. 设置 `STATE_DB_DRIVER=postgresql` 与 `DATABASE_URL` 启动后端；
6. 校验：`GET /api/v1/tasks/{已知 task_id}` 应返回原记录。

## 版本演进
- 迁移文件按序号命名（`001_`、`002_`…），只增不改。
- 结构变更必须同时提供 SQLite 与 PostgreSQL 两个等价脚本。
- 迁移前必须备份状态库。
