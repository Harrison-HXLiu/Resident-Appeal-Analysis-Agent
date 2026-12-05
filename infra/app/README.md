# 应用服务编排模板 (`infra/app`)

本目录当前提供**最小可用模板**，用于在 `infra/base` 就绪后接入居民舆论分析应用容器。

## 当前包含内容

- `docker-compose.yml`：挂载外部共享网络 `resident_appeal_net`（由 `infra/base` 创建），预设 `DATABASE_URL`、`MINIO_*` 与 `${DATA_ROOT}/uploads`、`${DATA_ROOT}/exports` 挂载路径。
- `.env.example`：应用侧环境变量模板，需填入与 `infra/base/.env` 一致的 `POSTGRES_APP_PASSWORD` 与 `MINIO_APP_SECRET_KEY`。
- `.env.deploy.example` & `sync-server.sh`：与 `infra/base` 一致的远程 SSH 同步脚本。

## 后续正式容器化接入步骤

1. 在 `infra/app/Dockerfile`（或项目根目录）构建 FastAPI 应用镜像，或将 `docker-compose.yml` 中的 `image:` 替换为 `build:`。
2. 在应用代码（`app/`）中完成 PostgreSQL + pgvector 检索与 MinIO 对象存储客户端对接（当前 `app/` 仍默认使用 SQLite + 本地目录）。
3. 先确保 `infra/base` 已运行且网络 `resident_appeal_net` 存在，然后执行：
   ```bash
   cd infra/app
   cp .env.example .env
   docker compose --env-file .env -f docker-compose.yml up -d
   ```
