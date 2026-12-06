# 数据存储布局（DATA_STORAGE_LAYOUT）

## 一、应用侧推荐布局

```
/opt/rads/
  app/                 应用代码（data-pipeline / backend / frontend 构建产物）
  config/              配置（rads.yaml、环境变量模板）
  releases/
    rads-product-5.0.0-candidate/   版本化只读数据发布包
  current -> releases/rads-product-5.0.0-candidate
  state/               业务状态（SQLite 或 PostgreSQL 连接配置）
    rads.sqlite3
  exports/             持久化导出文件
  cache/               可重建缓存
  logs/                日志
  backups/             备份
```

基础设施权威路径由团队 `infra/base` 的 `DATA_ROOT` 决定：

- PostgreSQL：`${DATA_ROOT}/postgres`
- MinIO：`${DATA_ROOT}/minio`

上述 `/opt/rads/*` 为**推荐部署布局**，最终由服务器基础设施配置决定。

## 二、七类数据分离

| 类别 | 位置 | 可重建 |
|---|---|---|
| 数据生产资产（RC2、Overlay、V3 候选、事实表） | 本地 E 盘，**不上云** | 否 |
| 业务发布包 | `/opt/rads/releases/<version>`（只读） | 是（从受控来源重建） |
| 业务数据库 | `/opt/rads/state` 或 PostgreSQL 数据卷 | 否（需备份） |
| 对象存储 | MinIO `${DATA_ROOT}/minio` | 否（需备份） |
| 可重建缓存 | `/opt/rads/cache` | 是 |
| 持久化导出 | `/opt/rads/exports` | 否（需备份） |
| 日志与备份 | `/opt/rads/logs`、`/opt/rads/backups` | 否 |

## 三、访问规则

- 发布包**只读**，切换版本用原子软链。
- 报告文件与状态数据库**不能随代码更新被删除**。
- 数据库与内部 API 不暴露公网。
- 地图与统计请求逐次读取**本地 SSD**，不逐次远程读取 MinIO 小文件。
