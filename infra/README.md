# 基础设施部署目录 (`infra/`)

本目录管理居民舆论分析系统在 Ubuntu 24.04（Docker 29.x / Docker Compose v5.x）上的容器化部署与服务端同步脚本。

## 目录结构

```text
infra/
├── README.md                  # 本文档
├── base/                      # 基础中间件栈（PostgreSQL + pgvector + MinIO）
│   ├── docker-compose.yml     # 基础服务编排与共享网络定义
│   ├── .env.example           # 环境变量与密钥模板
│   ├── .env.deploy.example    # 远程 SSH 同步配置模板
│   ├── start.sh               # 一键校验密钥、创建持久化目录并启动
│   ├── stop.sh                # 停止并清理容器（保留持久化数据）
│   ├── healthcheck.sh         # 数据库扩展、SCRAM 认证与 MinIO 就绪检查
│   ├── sync-server.sh         # rsync + SSH 同步到 Ubuntu 服务器并支持远程启停
│   ├── postgres/
│   │   ├── conf/custom.conf   # PostgreSQL 调优与 SCRAM-SHA-256 配置
│   │   └── init/              # 首次初始化脚本（config / pgvector / app 独立账号）
│   └── minio/
│       └── init-minio.sh      # 初始化私有桶、最小权限 IAM 策略与 App AccessKey
└── app/                       # 应用容器最小模板（挂载到同一共享网络）
    ├── docker-compose.yml     # 连接 base 网络的应用编排模板
    ├── .env.example           # 应用环境模板
    ├── .env.deploy.example    # 应用 SSH 同步模板
    ├── sync-server.sh         # 应用配置同步脚本
    └── README.md              # 应用容器化接入说明
```

## 部署顺序

1. **先部署 `infra/base`**：提供 `PostgreSQL + pgvector`、`MinIO` 以及共享 Docker 网络 `resident_appeal_net`。详见 [base/README.md](./base/README.md)。
2. **再部署 `infra/app`（模板）**：通过外部共享网络 `resident_appeal_net` 直接以容器名 `postgres:5432` 和 `minio:9000` 访问基础中间件。详见 [app/README.md](./app/README.md)。
