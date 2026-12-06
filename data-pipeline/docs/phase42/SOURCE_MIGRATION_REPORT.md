# 源码迁移报告（SOURCE_MIGRATION_REPORT）

版本：`phase42b-source-migration-1.0.0`
生成时间：2026-12-06（Asia/Shanghai）
迁移映射：`SOURCE_MIGRATION_MAP.json`（含每个文件的源/目标 SHA256 与改动说明）

---

## 1. 迁移前事实

| 项目 | 迁移前 | 迁移后 |
|---|---|---|
| Phase 4.1 运行脚本 Git 跟踪数 | **0**（33 个脚本全部在 `02_ACTIVE` 工具目录） | 20 个迁入仓库 |
| Phase 4.2-A 运行脚本 Git 跟踪数 | **0**（25 个脚本） | 25 个全部迁入仓库 |
| E 盘硬编码 | 30 个文件存在 | **0 个残留盘符字面量** |
| 干净克隆可运行新版 API | 否 | 是（见 §5） |

## 2. 迁移范围与分类

### 2.1 新建产品包（本期交付功能）

`src/national_agent/phase42/`（13 个模块，466 KB）

| 模块 | 职责 |
|---|---|
| `config.py` | 环境变量 + YAML 驱动的路径解析 |
| `dates.py` | 日期与回复间隔政策（含零天间隔修复） |
| `geo.py` | 报告城市映射与 GB/T 2260 省份/区域派生 |
| `labels.py` | 全国候选分片合并与键排序索引 |
| `facts.py` | V3 统一研究事实表构建 |
| `departments.py` | 回复部门分类（职能部门优先） |
| `taxonomy.py` | 标签名称与甲方部门映射 |
| `statistics.py` | 预聚合统计与地图产品 |
| `factpack.py` | 城市季度事实包与可报告级别 |
| `cases.py` | 典型市民声音候选与二次脱敏 |
| `report.py` | 确定性 Markdown/HTML 渲染与事实校验 |
| `api.py` | 只读 FastAPI 接口 |

### 2.2 新建 CLI 入口（11 个）

`scripts/rads_build_facts_v3.py`、`rads_build_products_v3.py`、`rads_build_report_index.py`、
`rads_render_report.py`、`rads_build_case_candidates.py`、`rads_reconcile_geography.py`、
`rads_recompute_evaluation.py`、`rads_build_evidence.py`、`rads_serve_api.py`、
`rads_api_http_check.py`、`migrate_legacy_tools.py`

### 2.3 迁入的历史运行脚本（45 个）

| 分类 | 数量 | 目录 |
|---|---|---|
| 核心数据处理 | 6 | `tools/phase41/`、`tools/phase42a/` |
| 训练与评价 | 19 | 同上 |
| 全国推理 | 4 | 同上 |
| 统计 | 3 | 同上 |
| 地域 | 2 | `tools/phase42a/geo/` |
| API | 1 | `tools/phase41/` |
| 标注工具 | 1 | `tools/phase41/` |
| CLI | 1 | `tools/phase41/` |
| 验收工具 | 6 | 同上 |
| 统计/地域/报告 | 1 | `tools/phase41/` |

### 2.4 按理由跳过（13 个）

| 文件 | 理由 |
|---|---|
| `gate0_acceptance.py`、`gate0_archive.py`、`build_project_inventory.py` | 历史一次性验收/归档/盘点，结论已封版 |
| `gate1_teacher_stats.py`、`gate1_v1_audit.py`、`gate1_review200.py`、`gate1_collapse_diagnosis.py`、`gate2_topic_probe.py` | 历史一次性诊断与探针 |
| `gate6_baseline_ab.py`、`gate6_hybrid_H.py`、`gate6_retrieval_G.py` | 研究对照方案，未被选定 |
| `privacy_regression.py` | 历史一次性回归 |
| `xlsx_read.py` | 已被仓库内 polars/openpyxl 读取器替代 |

**不无区别复制所有实验脚本。**

## 3. 参数化

统一使用 `pathlib`、配置文件、CLI 与环境变量：

| 环境变量 | 用途 |
|---|---|
| `RADS_DATA_ROOT` | 冻结生产输入根目录 |
| `RADS_RELEASE_ROOT` | 发布产物根目录 |
| `RADS_CACHE_ROOT` | 中间缓存根目录 |
| `RADS_REPORT_ROOT` | 渲染报告根目录 |
| `RADS_CONFIG_PATH` | YAML 配置文件路径 |

- 产品包配置文件：`configs/rads_v3.yaml`，**全部为相对路径**，不含机器特定绝对路径。
- 迁移脚本通过 `tools/legacy_paths.py` 解析 `RADS_DATA_ROOT`；未配置时**以明确错误退出**，
  不会静默指向缺失目录。
- 运行代码**不依赖** E 盘绝对路径或历史证据目录结构。
- 保留 Windows 数据生产适配；Ubuntu 轻量服务配置见 `deploy/`。

## 4. 依赖分离

| 依赖组 | 内容 | 说明 |
|---|---|---|
| 数据生产 | polars、pyarrow、numpy、pyyaml | 构建事实表与统计 |
| 训练与评价 | torch、transformers、scikit-learn | **仅本地训练/评价使用** |
| 云端服务 | fastapi、uvicorn、polars、pyarrow、pyyaml | **不依赖 torch / CUDA / Transformers** |
| 测试 | pytest | 合成数据，隔离目录 |

- `pyproject.toml` 的核心依赖不含 torch/transformers；分类相关依赖位于 `optional-dependencies`。
- 云端服务**不默认加载** PyTorch、CUDA、Transformer 模型，**不启动**全国分类。

## 5. 独立验证

见 `PORTABILITY_ACCEPTANCE.json`。

| 检查 | 结果 |
|---|---|
| 全部迁移文件可编译 | 45/45 |
| 残留盘符字面量 | 0 |
| 未配置 `RADS_DATA_ROOT` 时迁移工具行为 | 明确错误退出 |
| 产品包导入（干净目录） | 通过 |
| 未配置发布目录时 `/ready` | 503 + 缺失文件列表 |
| 配置发布目录后 `/ready` | 200 |
| 干净目录渲染报告 | 通过 |
| 回归测试 | 685 项 / 0 失败 / 0 错误 / 21 跳过 |

## 6. 命令清单

```bash
# 安装（本地开发）
python -m pip install -e .

# 测试
PYTHONPATH=src python -m pytest tests -q

# 构建事实表
RADS_DATA_ROOT=<生产根> RADS_RELEASE_ROOT=<发布根> \
  python scripts/rads_build_facts_v3.py

# 构建统计与地图
python scripts/rads_build_products_v3.py

# 构建报告索引并按需渲染
python scripts/rads_build_report_index.py --index-out <release>/reports/report_index.parquet \
  --render 330100:2025-Q4

# 启动只读 API
python scripts/rads_serve_api.py --host 127.0.0.1 --port 8080 --workers 1

# 真实 HTTP 契约检查
python scripts/rads_api_http_check.py --base-url http://127.0.0.1:8080 --out <evidence>.json
```
