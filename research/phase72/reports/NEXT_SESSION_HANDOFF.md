# Phase 7.2 交接说明（2026-12-10 21:00 +08:00）

## 当前状态

- **合规教师标注 8,597 条**（300 试标 + 2,157 T1 + 2,091 T2 + 2,677 T3 + 1,372 T4），全部由主会话 MiniMax-M4 逐条真实阅读标注。
- `OK` 8,197 / `UNKNOWN_TOPIC` 238 / `INVALID_TEXT` 76 / `REFUSED` 86；`needs_review` 516、`boundary_conflict` 697；次标签非空 3,192。
- 一级 18/18、二级 132/133（零支持 `c18s01`）、三级 109/110（零支持 `c01s03t02`）。
- **T1 44/44、T2 42/42、T3 54/54、T4 28/28 批全部通过 v2 严格校验，0 Schema 错误。**
- **8,300–11,300 条目标已达成。**
- 城市属性：V2 374 格 + V3 283 格已合并进 `CITY_PROFILE_289_WITH_METRICS_V3.csv`（289 行）；山东、广西、青海、宁夏、甘肃、新疆、云南、黑龙江仍缺，另有后台采集任务在跑。
- Git：研究分支 `research/phase7-taxonomy-modeling` 已提交并推送，远程 HEAD `4e3e351`（仅代码 + 分类体系 + 数字台账；**不含**标注记录、样本映射、语料与含留言引文的文档）。

## 产物位置（工作根 `02_ACTIVE/phase72_teacher_multilabel/`）

| 内容 | 路径 |
|---|---|
| 标注输出 | `03_teacher_annotation/output`（试标）/ `output_t1` / `output_t2` / `output_t3` / `output_t4` |
| 校验状态 | `03_teacher_annotation/BATCH_STATE*.json` |
| 抽样池 | `04_datasets/T2/T3/T4_SAMPLE_MAPPING.parquet` 及各自 `*_MANIFEST.json`；汇总 `ALL_TEACHER_MAPPING.parquet`（**已重建为 8,597 行，覆盖 S/T/U/V/W 全池**；此前只含 T1+试标 2,457 行，会静默截断训练集） |
| 质量报告 | `03_teacher_annotation/TEACHER_ANNOTATION_QUALITY_REPORT.md`（`scripts/l4_quality_report.py` 生成） |
| 台账 | `00_control/PHASE72_PROGRESS.json` |
| 城市指标 | `05_city_profiles/PROVINCIAL_CITY_METRICS_V2.csv` / `_V3.csv` / `CITY_PROFILE_289_WITH_METRICS_V3.csv` / `CITY_METRICS_COVERAGE_REPORT.md` |
| 标签体系审核包 | `08_deliverables/LABEL_SYSTEM_REVIEW_PACKAGE_v2.1.0-candidate.md` |
| 研究报告初稿 | `08_deliverables/NATIONAL_APPEAL_RESEARCH_REPORT_DRAFT.md` |
| 本地模型竞争 | `06_model_training/LOCAL_COMPETITION_REPORT.md` + `LOCAL_COMPETITION_RESULTS.json`（`scripts/l7_local_competition.py`） |
| 独立盲测集 | `07_model_evaluation/INDEPENDENT_TEST_MAPPING.parquet` + `test_batch_01..24.jsonl`（1,200 条，**未标注**） |
| 上传包 | `.tmp/l7_curve_8597.tar.gz`（全部标注 jsonl + 映射 + 曲线脚本） |

## 每轮标注流水线（已固化，T4 已跑完）

```bash
cd "E:/居民政治诉求分析AGENT/02_ACTIVE/phase72_teacher_multilabel"
export PYTHONNOUSERSITE=1 PYTHONIOENCODING=utf-8
PY=D:/Anaconda_envs/PulseWeave/python.exe
$PY -s .tmp/emit_t4_bNN_MM.py          # 主会话逐条阅读后写入该批 jsonl
$PY -s scripts/validate_t4_batches.py  # v2 严格校验（哈希绑定/层级/次标签/状态一致）
$PY -s scripts/t4_round_update.py      # 重算总量+台账+打包+dump 下一批语料
$PY -s scripts/l4_quality_report.py    # 刷新质量报告
```

`.tmp/emit_t4_bNN_MM.py` 是逐条阅读后手写的标注落盘脚本（每批 50 条，T4 末批 22 条），**不是**规则或模型生成。

## GPU 模型竞争（已完成，服务器 Pub-Compute）

- 接入方式：密码存本机 `~/.rads_ctl/.lab_pw`（600 权限，仓库外），命令里读入 `LAB_PW` 传给 `~/.rads_ctl/labssh.sh`；**不进脚本/配置/日志/git**。
- 服务器工作目录 `/ssd/cty/l7/`：标注包 `ann8597/`、脚本 `gpu_*.py`、结果 `GPU_*.json`、日志 `/ssd/cty/logs/`。
- 已完成并落盘：
  - `GPU_BGE_HEAD_MAIN.json` / `_VAL2.json`（BGE-M3 冻结 + 多头，3,000/5,000/全量 与 2% 验证集 8,000 曲线）
  - `GPU_FT_MACBERT.json`（MacBERT-large 微调，L1 0.771 / L2 0.679 / L3 0.767 / 性质 0.817 / 层级 0.879）
  - `GPU_SECONDARY_BLIND_STRESS.json`（次标签正样本加权与阈值方案）
  - `GPU_BLIND_AND_COST.json` + `BLIND_PREDICTIONS_BGE.jsonl` + `BLIND_GOLD_TEMPLATE.jsonl`（金标 PENDING_MANUAL_VALIDATION）
  - `GPU_HOLDOUT_GENERALIZATION.json`（城市/平台/时间留出）
  - `GPU_PER_CLASS_METRICS.json`（逐类指标；二级 132 类中 70 类为长尾）
- 报告：`07_model_evaluation/MODEL_COMPETITION_AND_SELECTION_REPORT.md`（`scripts/l7_competition_report.py` 生成）。
- 仍在跑：Qwen3-Embedding-0.6B（冻结+头）→ 10 万条编码压力测试（`GPU_STRESS_100K.json`）。
- 关键结论：语义向量是决定性因素（TF-IDF L1 0.22 → BGE-M3 0.72 → MacBERT 0.77）；主题分类对城市/平台/时间漂移稳健，但**性质 macro-F1 在时间留出下从 0.70 掉到 0.58**；次标签多标签仍是最弱环节（micro-F1 约 0.2）；70 个长尾二级 F1 接近 0，是下一步补样的直接依据。



```bash
$PY -s scripts/l7_local_competition.py
```

- 训练池 = 全部 OK 标注；验证集 = 固定随机 20%（seed 20261210），所有规模共用，曲线可比。
- 模型：TF-IDF + LR、TF-IDF + LinearSVC；头：L1 / L2 / L3 / 诉求性质 / 次标签多标签（L2 级）。
- 规模：3,000 / 5,000 / 8,000 / 全量。
- 独立盲测集与人工金标**未参与**任何训练与评估。

## 下一步（按优先级）

1. 标签体系审核包刷新到 8,597 快照（后台任务在跑）。
2. 城市指标补采结果回收后合并 V4，并重算覆盖率报告。
3. GPU 模型竞争：`~/.rads_ctl/labssh.sh` 需 `LAB_PW`（必须由负责人通过受控入口提供，不得写入脚本/环境/日志）；BGE-M3 分类头、MacBERT-large、Qwen3-Embedding、10 万条压力测试、独立 AI 盲测标注均未启动；人工金标保持 `PENDING_MANUAL_VALIDATION`。
4. Codebook 修订冻结、L0.4 Crosswalk 语义复核、L0.6 缺失城市逐项归因、needs_review / boundary_conflict 复核。
5. 研究报告初稿按最新快照刷新数字，并补齐报告图表与城市简报样例。

## 标注纪律（不可违反）

- 禁止用规则、小模型、历史 V3 预测、复制标签或随机脚本冒充教师标注。
- 遇到正文截断/空文本/仅有标点 → `UNKNOWN_TOPIC` 或 `INVALID_TEXT`，不得硬塞 c18。
- 主标签可停在 L1 或 L2，不为凑三级强加 L3。
- 次标签必须是独立议题，不得与主标签同路径或父子路径。
- 非 OK 状态 primary 全 null、appeal_type null。
- 已知陷阱：`c01s03t03` 不存在（`c01s03` 只有 t01/t02）；`c01s02t03` 才是业委会成立与换届；v2.1 已删除 `c08s08t01`/`c10s02t01`/`c12s03t01`/`c14s04t01`/`c15s03t01`/`c16s04t01`，对应样本必须停在 L2。
- 体系缺口（计划生育奖励扶助、基层选举与腐败举报、学生资助、渔业资源管理、广播电视服务、野生动物饲养、农业机械管理、气象抗旱、荒漠化治理、学校后勤、机关事业单位津补贴、节能减排）一律落 `c18s02` 并双标记，不得强塞二级。

## 已知未完成项（2026-12-10 收尾时确认）

- **青海 / 宁夏 / 甘肃 / 新疆 4 省城市指标未采集**：两轮后台代理均因轮次上限（150）中断。
  已留下的可复用产物只有公共提取层 `scripts/wb_gongbao.py`（360 行，含 RULES/SOURCES/`run`，
  硬规则：匹配不到就留空、绝不估算、间隔不跨数字不跨句、窗口内出现「市辖区/市区/市本级」即口径存疑不入库）
  与 `scripts/wb_common.py`；**四省各自的来源清单与适配器未产出**，`05_city_profiles/v4_shards/`
  中没有这 4 省分片，因此仍然零数据。
  下次接手建议：直接复用 `wb_gongbao.py`，按省逐个补来源清单与本省补充规则，
  每省单独跑、单独落盘，避免再触发单次任务超限。
- 独立 AI 盲测标注与人工金标：未执行，保持 `PENDING_MANUAL_VALIDATION`。
- Codebook 冻结、L0.4 Crosswalk 语义复核、L0.6 缺失城市逐项归因、516 条 needs_review 复核：未做。
- 报告图表与城市简报样例：未做。
