# National Resident Appeal Agent (data-pipeline)

全国居民政治诉求数据工厂与描述性分析服务（RADS）。本目录是独立迁移到团队仓库的数据管线工程基线，
覆盖数据清洗/存储、候选快照与 RC2 读取契约、采集调度骨架、分类试点模块与确定性统计引擎。

上游迁移来源：本地 `national-agent` 仓库 commit `456b251`（Phase 2.6 封版）；迁移文件哈希、
排除项与理由见 `SOURCE_PROVENANCE.json`。

## 边界与数据政策

- 原始 `data/`、`__MACOSX/`、`_phase0_audit/`、`_phase1_evidence/`、`warehouse/` 只读。
- 仓库内只允许合成/演示数据（`examples/synthetic/`）；真实 Excel、JSONL、Parquet、SQLite、
  RC2 快照、居民留言与人工标注不得进入 Git。
- 真实数据通过外部受控路径读取：`RADS_RC2_ROOT`、`RADS_DATA_ROOT`、`RADS_OUTPUT_ROOT`、
  `RADS_MODEL_ROOT`（以及本仓库已有的 `NATIONAL_*` 覆盖变量）。
- 不在线服务中扫描原始全国数据，不调用远程 LLM；语义分类仅运行本地、规模受控试点；
  全国正式分类需另行批准。
- 所有测试使用隔离目录与 SQLite/内存数据库，不复制真实居民数据。

## 结构

- `src/national_agent/pipeline/`：Excel/JSONL 流式标准化、去重、版本、异常隔离。
- `src/national_agent/registries/`：文件、平台、城市、部门、Schema 与来源城市映射。
- `src/national_agent/classification/`：18 类候选标签、规则/监督/Embedding/LLM 接口与基准。
- `src/national_agent/collection/`：平台注册、任务、checkpoint、限速、重试与适配器。
- `src/national_agent/statistics/`：城市季度确定性统计与报告门禁。
- `src/national_agent/api/`：只读 FastAPI 接口。
- `configs/`：版本化配置；`schemas/`：批处理与分类结果 JSON Schema。
- `docs/integration/`：增量采集、分类、存储后端的交接契约。
- `examples/synthetic/`：完全合成的契约夹具，禁止用于统计或报告。
- `tools/`：Phase 2.6 封版工具（回归、RC2 读取/校验、审计）。
- `tests/`：自动化测试（614 项）。

## 安装与测试

使用项目批准的 Python 3.11 解释器（禁止擅自新建环境或升级依赖）：

```bash
python -m pip install -e .
python -m pytest tests -q
```

如果不安装包，可设置 `PYTHONPATH=src` 后直接运行 pytest。

外部证据集成测试默认跳过；在本机接入 Phase 0 证据时显式设置：

```bash
RADS_PHASE0_ROOT=/path/to/_phase0_audit
RADS_LEGACY_PROJECT_ROOT=/path/to/project-with-legacy-crawlers
```

设置后 `tests/test_collection.py` 与 `test_statistics.py` 的真实数据集成用例会执行；
缺省时它们以明确原因跳过，不会用合成数据替代真实断言。

## 运行约束

指定实验环境为 Windows + 项目批准的 Python 3.11（PulseWeave 环境，路径见项目运行手册）。运行前设置
`PYTHONNOUSERSITE='1'` 并使用 `-s` 隔离用户级 `site-packages`，避免环境污染。
项目 `src` 内的 `sitecustomize.py` 仅对缺失包提供低优先级回退，不安装、不升级、不修改任何包。
