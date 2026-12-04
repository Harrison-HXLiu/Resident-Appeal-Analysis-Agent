# Phase 4 全国语义分析与城市简报工具链交接（Gate 13）

本文件说明 Phase 4 迁移进本仓库的 `tools/` 工具链：运行顺序、输入输出契约、
路径可移植性、数据与安全边界。所有工具与 Phase 4 交付目录
（本地 `_phase4_semantic_delivery/`）中的同名文件保持一致（`sync_repo_tools.py` 移植，
绝对路径已改为环境变量/相对解析）。

## 一、路径契约

工具通过两级根目录定位数据，不含任何本地绝对路径：

| 环境变量 | 含义 | 缺省解析 |
| --- | --- | --- |
| `RADS_PROJECT_ROOT` | 交付工作区根（含 `_phase3_classification_statistics/`、`_phase25_overnight/` 等） | `<repo>/../..`（`Path(__file__).resolve().parents[4]`） |
| `RADS_PIPELINE_ROOT` | 本仓库 `data-pipeline/` 根 | `Path(__file__).resolve().parents[1]` |
| `RADS_RC2_ROOT` / `RADS_DATA_ROOT` / `RADS_OUTPUT_ROOT` / `RADS_MODEL_ROOT` | 既有 Phase 2.6 数据根约定 | 见 `README.md` |

真实 RC2 快照、标注、预测、模型权重均在仓库外受控目录；仓库只允许合成夹具。

## 二、按 Gate 的运行顺序

0. `build_privacy_case_closure.py` → `privacy_case_scan.py` → `render_privacy_closure_report.py`
   （Gate 1，隐私个案收口；输出 SAFE_MODEL_INPUT 清单）
1. `topic_research_sample.py` → `topic_research_cluster.py` → `cluster_label_arbitrate.py` →
   `taxonomy_freeze.py` → `render_taxonomy_doc.py`（Gate 2，标签体系冻结 v1.0.0）
2. `scan_annotation_inputs.py` → `llm_annotate.py --pass all`（Gate 3，双模型标注 + 仲裁 + finalize）
   → `golden_review.py --export/--apply`（执行方 LLM 逐条审查，词汇
   `EXECUTOR_LLM_REVIEWED_NOT_HUMAN`，产出 `annotation_executor_reviewed.parquet`）
3. `build_manual_review.py` → `verify_manual_review.py`（Gate 4，200 条人工作业簿与校验）
4. `train_l1_classifier.py` → `train_multihead.py` → `evaluate_selected_model.py` →
   `truncation_experiment.py` → `build_model_reports.py`（Gate 5）
5. `benchmark_classification.py` → `batch_classify_national.py` → `verify_classification_release.py`
   （Gate 6，全国 4,582,432 行，断点续跑、版本锁定、SHA256）
6. `build_statistics_policy.py` → `aggregate_city_context.py` → `build_statistics_v2.py`（Gate 7）
7. `build_map_products.py`（Gate 8）
8. `city_report_engine.py --index/--pilot` → `build_national_fact_pack.py`（Gate 9/10）
9. `backend_api.py` + `api_benchmark.py`（Gate 11，只读接口）
10. `quality_review.py` → `build_master_report.py`（Gate 12，独立审查 + 37 问主报告）

## 三、关键版本与状态词汇

- 标签体系 `phase4-taxonomy-1.0.0`（18 L1 / 126 L2）；模型 `phase4-multihead-1.0.0`；
  隐私合同 `phase2-privacy-v0.2.2-candidate`；分类发布 `national-classification-v1-candidate`；
  统计口径 `STATISTICS_POLICY_V1.0.0`。
- 标注状态词汇：`TEACHER_LABEL_AGREEMENT_NOT_HUMAN_ACCURACY`（双模型一致率，非人工精度）；
  执行方审查 `EXECUTOR_LLM_REVIEWED_NOT_HUMAN`；人工验收前 `is_gold=false`、
  `manual_approval_claimed=false`、`approval_status=candidate_pending_approval`。
- `ctype`（内容类型）候选 `ctype-candidate-1.0.0` 未获批准，导出置空、`ctype_raw` 原样保留，
  `ctype` 指标记 `NOT_AVAILABLE`。

## 四、运行环境

- 唯一批准解释器：PulseWeave Python 3.11（`-s -X utf8`，`PYTHONNOUSERSITE=1`）。
- 依赖已固定在环境内（torch 2.5.1+cu121 / transformers 4.41.1 / polars 1.42.1）；
  禁止未经授权安装或升级。
- 大批量任务串行执行；GPU 任务前确认 `PYTORCH_CUDA_ALLOC_CONF=max_split_size_mb:128`。
- pytest：`PYTEST_DISABLE_PLUGIN_AUTOLOAD=1`，`pythonpath=src` 已写入 `pyproject.toml`；
  `tests/test_pipeline.py` 依赖未安装的 openpyxl，本地回归以排除该文件为准（见 Phase 4 回归报告）。

## 五、数据与安全检查清单（提交前）

1. `git status` 仅包含 `tools/`、`docs/`、测试与配置变更；不含真实数据、权重、日志、密钥。
2. `git grep -nE "msg_[0-9a-f]{16,}|1[3-9][0-9]{9}|[0-9]{17}[0-9Xx]"` 无命中。
3. 无 `E:\居民政治诉求分析AGENT` 绝对路径（`grep -r "居民政治诉求分析AGENT" tools/` 为空）。
4. 推送仅 `feature/data-pipeline`；不使用 force push；提交账号使用本地协作账号。
5. 权威产物（报告/清单/快照）只在受控目录生成，仓库仅存工具与合成夹具。
