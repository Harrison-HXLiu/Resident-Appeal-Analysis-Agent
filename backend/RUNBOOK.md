# 全国平台运行手册

以下命令从**仓库根目录**运行。端口沿用上次本地联调配置。操作系统示例为 Windows PowerShell，其他系统将虚拟环境解释器改为 `../rads-env/bin/python`，用 export 设置同名变量，npm 去掉 .cmd。不要在新机复制旧机虚拟环境。

## 1. 恢复工作区

- 先确认 [交接摘要](../docs/HANDOFF.md) 中的分支。Python 支持范围见 `data-pipeline/pyproject.toml`（≥3.11，建议 3.12），前端用 Node.js 与 npm，建议 Node 22。依赖按各层文件安装。
- 从获授权的交付位置取得相匹配的发布包，示例放在仓库同级 `local-data/`。直接根下应有 `RELEASE_MANIFEST.json`、`configs/rads_v3.yaml`、`dictionaries/`、`statistics/`、`reports/`、`map/`。核对 release、标签和统计版本；目录缺失时向数据同事确认，不要自行重建。仓库 `data-pipeline/configs/` 也须保留，参照策略等按代码相对路径读取。
- 运行时状态与导出目录须可写。旧机使用 `local-data/runtime/`；示例独立放在 `../rads-state/`，便于只读挂载发布包。如需复现旧报告，另行安全迁移已授权的同版本 `runtime/research/` 至新状态目录的 `research/`，不要提交 Git。旧缓存不一定匹配新提示词。检索索引和真实资料另行授权。
- 业务层的模型环境配置需重新从安全渠道注入。旧设备的本地加密配置不会自动迁移。不要把生产环境变量带入本地测试。

一次性安装

```powershell
py -3.12 -m venv ../rads-env
& ../rads-env/Scripts/python.exe -m pip install -r backend/requirements-backend.txt -e ./data-pipeline
npm.cmd --prefix frontend ci
```

## 2. 本地三进程

在两个 Python 终端分别执行公共设置，再各自执行下面一条启动命令。使用可编辑安装后不需要额外 PYTHONPATH。若不安装项目包，需在有等价依赖的环境设置 `PYTHONPATH=data-pipeline/src;backend`（Linux/macOS 用冒号）。

```powershell
$py = '../rads-env/Scripts/python.exe'
$env:PYTHONUTF8 = '1'
$env:RADS_RELEASE_ROOT = (Resolve-Path ../local-data).Path
$env:RADS_CONFIG_PATH = Join-Path $env:RADS_RELEASE_ROOT 'configs/rads_v3.yaml'
$env:RADS_STATE_ROOT = (New-Item -ItemType Directory -Force ../rads-state).FullName
$env:RADS_STATE_DB = Join-Path $env:RADS_STATE_ROOT 'state.db'
$env:RADS_EXPORT_ROOT = Join-Path $env:RADS_STATE_ROOT 'exports'
$env:STATE_DB_DRIVER = 'sqlite'
$env:ARTIFACT_STORE = 'local'
$env:RADS_DATA_SERVICE_URL = 'http://127.0.0.1:18320'
```

终端 A 先启动数据服务

```powershell
& $py -m uvicorn national_agent.phase42.api:get_app --factory --host 127.0.0.1 --port 18320
```

终端 B 再启动业务后端

```powershell
& $py -m uvicorn backend.app.api.app:get_app --factory --host 127.0.0.1 --port 18321
```

终端 C 启动前端

```powershell
$env:RADS_API_TARGET = 'http://127.0.0.1:18321'
npm.cmd --prefix frontend run dev
```

打开 [本地平台](http://127.0.0.1:5173/)。业务层默认访问 8080，`run_backend.py` 默认监听 8081，Vite 默认指向 8082。上面显式覆盖了三者。配置变更后重启对应服务。

## 3. 测试与验收

离线单元测试与前端构建不需要付费模型。

```powershell
& ../rads-env/Scripts/python.exe -m pytest backend/test_city_summary.py backend/test_research.py -q
npm.cmd --prefix frontend run build
```

联调环境只读检查

```powershell
Invoke-RestMethod http://127.0.0.1:18320/ready
Invoke-RestMethod http://127.0.0.1:18321/health
Invoke-RestMethod http://127.0.0.1:18321/ready
Invoke-RestMethod http://127.0.0.1:18321/api/v1/data/versions
```

核对清单与响应的 release_id。浏览地图和城市列表，切换青岛 `/report/370200/2025-ALL` 与 `/report/370200/2025-Q1`，核对 03 参照、04 来源、05 周期、06 正文及依据。检查 `/search` 的标题、导出及图表。点击生成可能收费，详见 [报告说明](../docs/PLATFORM_REPORTS.md)。前端旧自动化脚本可能仍依赖检索页，先核对用例。

## 4. 部署与回滚

仓库没有可直接复用的一键生产部署清单。以下是依据代码整理的操作顺序，尚未在新服务器执行。

1. 记录原提交、发布包版本、代理配置、状态库备份和缓存位置。先在隔离环境确认鉴权与网络边界。默认 `LOCAL_DEMO_ONLY` 不可直接对公网开放。
2. 按上面相同入口运行服务，端口按目标环境显式设置。部署数据服务和只读发布包，保留配置及画像文件，验证就绪和版本。再部署业务后端并持久化状态、导出与研究缓存。
3. 如使用 PostgreSQL 和 MinIO，安装后端依赖文件注释中的可选驱动，按 `backend/app/config.py` 设置 STATE_DB_DRIVER、ARTIFACT_STORE 及私密连接配置。先核对 [数据库迁移说明](DATABASE_MIGRATION_GUIDE.md) 和 `backend/migrations/`。后端启动会调用 init_schema，未经确认不能直接连生产库试启。
4. 发布 `frontend/dist/`，静态站点对前端路由回退到 index.html，将 /api、/health、/ready 同源代理到业务后端。检查长请求超时、版本与上述浏览路径。不要将浏览器直接接到数据服务。
5. 若联调失败，恢复匹配的代码、静态资源、发布包和配置，按原版本重新检查。数据库若已变更须按独立备份/迁移方案处理，代码回退不会撤销数据库写入。

以下为原季度导出任务接口的可选验证，会创建任务。使用本地测试环境，按发布包选择有效城市和季度。

## 导出验证
```bash
curl -s -X POST "http://127.0.0.1:18321/api/v1/tasks/report-export?city_id=330100&quarter=2025-Q4&format=markdown"
curl -s "http://127.0.0.1:18321/api/v1/tasks/<task_id>?download=true" -o report.md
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
| 导出 409 | `release_id` 不匹配 | 使用当前 `/api/v1/data/versions` 的 release_id |
| 导出 429 | 导出并发超限 | 等待后重试；并发由 `RADS_MAX_CONCURRENT_EXPORTS` 控制 |
| 启动失败 psycopg | 未安装驱动 | 生产镜像安装 `psycopg[binary]` |
| 启动失败 DATABASE_URL | 选择了 postgresql 但无连接串 | 补齐配置，不会回退 SQLite |
