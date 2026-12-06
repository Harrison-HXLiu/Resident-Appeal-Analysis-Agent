# 数据库架构决定 V2（DATABASE_ARCHITECTURE_DECISION_V2）

版本：`db-arch-v2.0.0`
生成：2026-12-06（Asia/Shanghai）
依据：`STORAGE_BENCHMARK.json`（真实测量）

## 一、最终选型

| 用途 | 选型 | 理由 |
|---|---|---|
| 数据生产与分析 | Parquet + Polars + PyArrow（本地） | 既有能力，不迁移 |
| 业务统计在线查询 | 只读版本化 Parquet + Polars | 实测 P50 0.11–0.86ms，冷加载 0.015s |
| 本地开发/演示业务状态 | SQLite | 无 Docker 的 Windows 可运行，实测可用 |
| 生产业务状态 | 团队 PostgreSQL 16（`feature/docker-infra` 提供） | 复用团队基础设施，不重复建库 |
| 报告与导出对象存储 | 本地文件系统（本地）/ MinIO（生产） | 团队已提供私有 Bucket |
| 向量检索 | pgvector 预留，**本轮不建索引** | 未来语义检索 |

**不迁移 458 万条居民事实到云端 PostgreSQL。不重建 Embedding。不引入 Milvus。**

## 二、实测依据

| 指标 | Parquet/Polars | SQLite（含业务索引） |
|---|---|---|
| 数据体积 | 6.38 MiB（统计+地图产品） | 17.51 MiB |
| 冷加载 | 0.015 s | — |
| 最佳查询 P50 | 0.106 ms | 0.024 ms |
| 最差查询 P50 | 0.856 ms | 0.543 ms |
| 结果一致性 | 4,305,926 = 4,305,926 ✅ | |

结论：两者都远快于业务需求。**没有必要为了使用 PostgreSQL 而把统计文件重复导入数据库。**

DuckDB：当前环境未安装，按任务要求不做比较，**不为比较而安装**。

## 三、职责边界

1. **同一业务状态不得有两个权威来源。**
2. 统计与地图数据：Parquet 为唯一权威。
3. 任务与版本登记：由 `STATE_DB_DRIVER` 决定唯一权威（`sqlite` 或 `postgresql`）。
4. 报告文件：由 `ARTIFACT_STORE` 决定（`local` 或 `minio`）。
5. 生产数据库连接失败时**不得静默回退**到本地 SQLite。

## 四、环境变量

```
STATE_DB_DRIVER=sqlite|postgresql
DATABASE_URL=postgresql://ra_app:***@postgres:5432/...
RADS_STATE_ROOT=/opt/rads/state
RADS_STATE_DB=/opt/rads/state/rads.sqlite3
ARTIFACT_STORE=local|minio
MINIO_ENDPOINT=http://minio:9000
MINIO_ACCESS_KEY=...        # 运行环境注入，不进入 Git
MINIO_SECRET_KEY=...
MINIO_BUCKET_REPORTS=appeals-reports
MINIO_BUCKET_EXPORTS=appeals-exports
RADS_RELEASE_ROOT=/opt/rads/current
```

## 五、与团队基础设施的关系

- 团队 `feature/docker-infra`（HEAD `f178fcf`）提供 PostgreSQL16 + pgvector + MinIO + 共享网络 `resident_appeal_net`。
- 本轮**不修改**该分支，也不另起重复实例。
- 应用侧通过 `infra/app` 的共享网络以容器名 `postgres:5432` / `minio:9000` 访问。

## 六、资源约束

目标服务器 4 vCPU / 约 7.5 GiB：

- 数据库连接池 2–5 个常驻，最大 10；
- 导出并发 ≤ 2；
- 不做在线大表全量扫描；
- 不依赖 Swap 承担持续负载。

## 七、未验证项

| 项目 | 状态 |
|---|---|
| PostgreSQL 真实集成 | `POSTGRES_INTEGRATION_NOT_RUN` |
| MinIO 真实集成 | `MINIO_INTEGRATION_NOT_RUN` |
| Linux 运行 | `LINUX_NOT_RUN` |
