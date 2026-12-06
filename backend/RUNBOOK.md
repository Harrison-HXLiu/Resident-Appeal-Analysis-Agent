# 后端运行手册（RUNBOOK）

## 启动顺序
1. 数据服务（8080）：`python scripts/rads_serve_api.py --host 127.0.0.1 --port 8080 --workers 1`
2. 业务后端（8081）：`python run_backend.py --port 8081`
3. 前端（5173 开发 / 静态构建生产）

## 健康检查
```bash
curl -s http://127.0.0.1:8081/health
curl -s http://127.0.0.1:8081/ready
```

## 导出验证
```bash
curl -s -X POST "http://127.0.0.1:8081/api/v1/tasks/report-export?city_id=330100&quarter=2025-Q4&format=markdown"
curl -s "http://127.0.0.1:8081/api/v1/tasks/<task_id>?download=true" -o report.md
```

## 重启恢复
任务存储于 SQLite/PostgreSQL，重启后 `GET /api/v1/tasks/{id}` 与下载均可用。
实测：重启前后下载内容字节一致。

## 过期清理
`ExportService.purge_expired()` 删除超过 `RADS_TASK_TTL_HOURS` 的任务记录；
建议以定时任务每日执行一次。

## 故障排查
| 现象 | 原因 | 处理 |
|---|---|---|
| `/ready` 503 | 数据服务未就绪 | 检查数据服务 `/ready` |
| 导出 409 | `release_id` 不匹配 | 使用当前 `/data/versions` 的 release_id |
| 导出 429 | 导出并发超限 | 等待后重试；并发由 `RADS_MAX_CONCURRENT_EXPORTS` 控制 |
| 启动失败 psycopg | 未安装驱动 | 生产镜像安装 `psycopg[binary]` |
| 启动失败 DATABASE_URL | 选择了 postgresql 但无连接串 | 补齐配置，不会回退 SQLite |
