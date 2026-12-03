# 团队数据标准对接说明（RADS V1.0 candidate）

> 所有接口、Schema、规则和报告口径均为 **candidate**。最新 PRD 缺失，未完成最新PRD核对。不得把本文件当作批准生产规范。

## 1. 必读接口

```python
from national_agent.phase2.standard import (
    CORE_FIELDS, load_standard, map_phase1_row,
    build_public_projection, build_standard_table, validate_standard_record,
)
standard = load_standard(project_root)  # 或 load_standard(root, config_path=...)
record = map_phase1_row(phase1_row, standard)
public = build_public_projection(phase1_row, standard)
table = build_standard_table(records, standard)
errors = validate_standard_record(record, standard)
```

- `CORE_FIELDS`：PRD十六字段，顺序固定。
- `map_phase1_row`：输出十六核心 + 全部追溯/脱敏/质量扩展，不修改输入。
- `build_public_projection`：输出 masked 十六字段和元数据；分类、公开展示、外部模型只能使用此投影或等价 masked 字段。
- `build_standard_table`：稳定 `STANDARD_ARROW_SCHEMA`，可直接写 Parquet。
- 批量性能：processing 可调用 `map_phase1_row(row, standard, include_masked=False)`，跳过标准层脱敏，再由统一 `privacy.redact_record` 一次填充 masked 字段；默认 `True` 保持兼容。
- 标准状态：`status=candidate`；`classification_status=not_run`；`topic_l1/topic_l2/ctype=None`。
- 未知 `collected_at/ingested_at` 保留 null，不得用当前时间填充。

## 2. 十六核心字段

```text
source_id, external_id, source_url, province, city, city_code,
post_date, title, content, reply_date, reply, dept,
ctype_raw, topic_l1, topic_l2, collected_at
```

类型：除 `post_date/reply_date=date32`、`collected_at=timestamp(us, UTC)` 外均为 string；主题字段可空。

## 3. 四级数据与使用边界

| 层 | 表/字段 | 用法 |
|---|---|---|
| L1 原始 | 来源文件与原始行 | 只读、授权、可追溯 |
| L2 标准观察 | `standard_observations`，title/content/reply/dept为Phase1清洗后原文 | 内部受控，禁止公开 |
| L3 脱敏分析 | `*_masked` 与 `build_public_projection` | 分类、RAG、模型输入、案例展示 |
| L4 聚合发布 | 城市/季度汇总、主题占比、地图指数、报告 | 审批后发布，标注覆盖和样本限制 |

`ctype_raw` 只是原始分类参照，不等于统一 `ctype`。当前标准映射不运行分类，`topic_l1/l2` 必须保持 null。

## 4. 规则与版本

- 标准：`RADS-V1.0-candidate`；Schema：`rads-v1.0-candidate`；清洗：`rads-cleaning-1.0-candidate`。
- 规则族：`RADS-V1-R001..013`、`RADS-TXT-001..010`、`RADS-MISS-001..005`、`RADS-DATE-001..006`、`RADS-VALID-001`。
- 每条规则在 `configs/rads_v1.json` 具有编号、版本、对象、方法、异常、测试、状态。
- `audit_date=2026-12-01` 为显式审计日；processing/validity 必须显式传审计日，不依赖机器当前日期。
- `valid_for=[descriptive_statistics, classification_input, rag_input]`；不包含生产批准、因果、全国代表性或自动决策。

## 5. 字段对应速查

| PRD/业务 | Phase1来源 | Phase2输出 |
|---|---|---|
| post_date | message_date + status/precision/raw | post_date + 时间证据扩展 |
| title/content/reply/dept | title/body/reply_body/department | 同名字段L2原文 + `*_masked` L3 |
| city/province | source_city_name/source_province_name（统计来源地） | city/province；record_*另存诉求发生地 |
| city_code | official_admin_code | city_code；internal_city_id仅来自source_city_code |
| ctype_raw | raw_category | ctype_raw；ctype=null |
| topic_l1/l2 | 无已批准分类 | null；classification_status=not_run |
| collected_at | 显式采集时间 | 未知null |
| region | record/source province | region（候选省份映射） |
| embedding | 可选模型向量 | embedding；必须另绑定模型版本 |

## 6. 当前阻塞与禁止事项

- 不得声称已核对最新PRD；现有两份PDF只是辅助来源。
- 不得把L3 masked文本写回L2原文字段。
- 不得把规则分类或外部模型输出直接标为approved。
- 不得因缺失值静默删行或伪造日期、ID、回复、采集时间。
- 不得仅凭样本推断全国占比、因果关系或政策效果。
- 不得公开原始留言、精确住址、联系方式或可重识别组合。

## 7. 测试与验收

- 标准测试：`tests/test_phase2_standard.py`，22项通过。
- 运行须使用项目批准的 Python 3.11 解释器并设置 `PYTHONNOUSERSITE=1`；如pytest自动插件冲突，设置 `PYTEST_DISABLE_PLUGIN_AUTOLOAD=1`。
- 字段定义：`docs/data/data_dictionary.csv`；来源对应：`docs/data/prd_field_crosswalk.csv`；机器Schema：`schemas/`。
- 任何规则变更必须同步版本、测试和变更说明；candidate→approved需要独立人工审批证据。
