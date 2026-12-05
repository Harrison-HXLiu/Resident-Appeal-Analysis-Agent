# 基础中间件部署指南 (`infra/base`)

适用环境：**Ubuntu 24.04 LTS**，**Docker 29.10.1**，**Docker Compose v5.8.1**。

包含服务：
- `postgres` (`pgvector/pgvector:pg16`)：启用 `vector`、`pg_trgm`、`pgcrypto` 扩展，强制 `scram-sha-256` 认证，并自动初始化独立业务最小权限账号。
- `minio` (`pgsty/minio:latest`)：S3 兼容对象存储与 Web Console，默认私有桶访问控制。
- `minio-init` (`pgsty/mc:latest`)：一次性初始化容器，自动创建业务桶、生成桶级最小权限 IAM Policy、创建应用专属 `AccessKey/SecretKey` 并完成认证自检。

> **关于 MinIO 镜像源说明**：由于上游 `minio/minio` 与 `minio/mc` 官方镜像已从 Docker Hub 下线，默认配置采用 `pgsty/minio:latest` 与 `pgsty/mc:latest`。如需切换为 `coollabsio/minio:latest`、`cgr.dev/chainguard/minio:latest` 或内网私有镜像库，直接在 `.env` 修改 `MINIO_IMAGE` / `MINIO_MC_IMAGE` 即可。

---

## 1. 快速开始（Ubuntu 服务器本地一键启动）

```bash
cd infra/base
cp .env.example .env
chmod 600 .env
# 编辑 .env，务必替换所有 CHANGE_ME_* 占位密码
nano .env

# 一键启动并执行认证/健康检查
./start.sh --check
```

常用运维命令：

```bash
# 仅拉取最新镜像后启动
./start.sh --pull --check

# 单独执行健康检查与业务账号认证测试
./healthcheck.sh

# 停止容器（DATA_ROOT 下的持久化数据完全保留）
./stop.sh
```

---

## 2. 数据持久化与挂载说明

持久化根目录由 `.env` 中的 `DATA_ROOT` 控制：

- 默认值：`DATA_ROOT=./data`（相对 `infra/base` 目录），实际挂载：
  - `${DATA_ROOT}/postgres` -> 容器内 `/var/lib/postgresql/data`（且 `PGDATA=/var/lib/postgresql/data/pgdata`，避免宿主机目录非空导致 `initdb` 报错）
  - `${DATA_ROOT}/minio` -> 容器内 `/data`
- **生产环境建议**：在 `.env` 中将 `DATA_ROOT` 设为独立大容量数据盘路径（例如 `DATA_ROOT=/data/resident-appeal`）。

### 备份与恢复示例

```bash
# PostgreSQL 逻辑备份
docker compose --env-file .env exec -T postgres \
  pg_dump -U "$POSTGRES_USER" -d "$POSTGRES_DB" -Fc > "pg_backup_$(date +%F).dump"

# MinIO 目录冷备 / 增量同步（通过 mc 或 rsync 备份 ${DATA_ROOT}/minio）
```

---

## 3. 认证与安全模型

1. **PostgreSQL 认证 (`scram-sha-256`)**：
   - `POSTGRES_USER`（默认 `ra_admin`）为管理账号，仅用于初始化和运维。
   - `02-init-app-user.sh` 会在首次建库时创建独立业务账号 `POSTGRES_APP_USER`（默认 `ra_app`），回收 `PUBLIC` 在 `public` schema 的 `CREATE` 权限，仅授予目标库与 `public` schema 的读写及建表权限。
   - **注意**：`postgres/init/*` 仅在 `${DATA_ROOT}/postgres/pgdata` 为空（首次初始化）时执行。如后续修改应用密码，请在库内执行 `ALTER ROLE`。
2. **MinIO 认证（Root + 桶级最小权限 AccessKey）**：
   - `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD` 仅用于管理 Console 和初始化。
   - `minio-init` 会为 `MINIO_BUCKETS`（默认 `appeals-raw,appeals-processed,appeals-reports,appeals-exports`）关闭匿名访问，并动态生成仅限这些桶读写的 IAM 策略，绑定到 `MINIO_APP_ACCESS_KEY` / `MINIO_APP_SECRET_KEY`。
   - 应用端应只配置 `MINIO_APP_ACCESS_KEY` 与 `MINIO_APP_SECRET_KEY`，禁止在应用配置中写入 Root 凭据。
3. **端口与防火墙（UFW）**：
   - `.env.example` 默认 `BIND_HOST=127.0.0.1`，仅监听本机回环地址，防止数据库与对象存储直接暴露公网。
   - 若仅通过同机 Docker 容器（`infra/app`）访问，保持 `BIND_HOST=127.0.0.1` 即可，容器之间走共享网络 `resident_appeal_net`。
   - 若需从内网或跳板机访问，请将 `BIND_HOST` 设为内网 IP 或 `0.0.0.0`，并在 Ubuntu 配置 UFW 源 IP 白名单：
     ```bash
     sudo ufw allow from <可信内网IP或网段> to any port 5432 proto tcp
     sudo ufw allow from <可信内网IP或网段> to any port 9000 proto tcp
     sudo ufw allow from <可信内网IP或网段> to any port 9001 proto tcp
     ```

---

## 4. 从开发机一键同步到 Ubuntu 24.04 服务器 (`sync-server.sh`)

在本地配置 `.env.deploy`（已加入 `.gitignore`，不会提交到 Git）：

```bash
cd infra/base
cp .env.deploy.example .env.deploy
# 填写 REMOTE_HOST / REMOTE_USER / REMOTE_DIR / SSH_KEY
```

常用同步命令：

```bash
# 1. 先演练，检查将同步的文件（默认自动排除 .env、.env.deploy 和 data/）
./sync-server.sh --dry-run

# 2. 同步配置并一键远程启动 + 健康检查（首次需在服务器提前建好 .env 或附加 --sync-env）
./sync-server.sh --up --check

# 3. 如果本地已维护好服务端专用的 .env，可显式同步 .env 并启动
./sync-server.sh --sync-env --up --check

# 4. 查看远程容器运行状态
./sync-server.sh --status
```
