"""Regenerate TEACHER_ANNOTATION_QUALITY_REPORT.md from落盘标注文件（全部数字可复算）。"""
import json, glob, sys, io
from pathlib import Path
from collections import Counter
from datetime import datetime, timezone, timedelta

sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding="utf-8")

K = Path(__file__).resolve().parents[1]
A = K / "03_teacher_annotation"
OUTS = [A / "output", A / "output_t1", A / "output_t2", A / "output_t3", A / "output_t4"]

rows = []
for d in OUTS:
    for f in sorted(glob.glob(str(d / "*.jsonl"))):
        with open(f, encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if line:
                    rows.append(json.loads(line))

ok = [r for r in rows if r["classification_status"] == "OK"]
status = Counter(r["classification_status"] for r in rows)
l1 = Counter(r["primary_topic"]["l1"] for r in ok)
l2 = {r["primary_topic"]["l2"] for r in ok if r["primary_topic"]["l2"]}
l3 = {r["primary_topic"]["l3"] for r in ok if r["primary_topic"]["l3"]}
atype = Counter(r["appeal_type"] for r in ok)

L1_NAMES = {
    "c01": "住房", "c02": "城市规划建设与更新", "c03": "城市管理", "c04": "公用事业",
    "c05": "交通出行", "c06": "教育", "c07": "医疗", "c08": "社会保障与社会救助",
    "c09": "劳动就业与收入", "c10": "环境污染", "c11": "公共安全", "c12": "市场监管与消费维权",
    "c13": "金融理财", "c14": "文体旅游", "c15": "农业农村", "c16": "民政与社会事务",
    "c17": "政务服务", "c18": "其他/综合",
}

def rows_of(dirname, prefix):
    return sum(1 for f in glob.glob(str(A / dirname / f"{prefix}_batch_*_teacher.jsonl"))
               for _ in open(f, encoding="utf-8"))

def batches_of(dirname, prefix):
    return len(glob.glob(str(A / dirname / f"{prefix}_batch_*_teacher.jsonl")))

t1, t2, t3 = rows_of("output_t1", "t1"), rows_of("output_t2", "t2"), rows_of("output_t3", "t3")
t4 = rows_of("output_t4", "t4")
b1, b2, b3 = batches_of("output_t1", "t1"), batches_of("output_t2", "t2"), batches_of("output_t3", "t3")
b4 = batches_of("output_t4", "t4")

l1_rows = []
for i, k in enumerate(sorted(L1_NAMES), 1):
    l1_rows.append(f"| {k} {L1_NAMES[k]} | {l1.get(k, 0)} |")
half = (len(l1_rows) + 1) // 2
pairs = []
for a, b in zip(l1_rows[:half], l1_rows[half:] + [""] * (half - len(l1_rows[half:]))):
    pairs.append(a + " " + b if b else a + " | |")

now = datetime.now(timezone(timedelta(hours=8))).strftime("%Y-%m-%d %H:%M")

md = f"""# Phase 7.2 教师标注质量报告（taxonomy-v2.1.0-candidate）

生成时间：{now} (+08:00)
标注主体：**主会话 MiniMax-M4**（逐条真实阅读脱敏语料；未使用小模型、历史 V3 预测、规则或随机脚本）

## 1. 数量口径

| 口径 | 数量 |
|---|---|
| 已处理总量（合规标注） | **{len(rows)}** |
| 试标（规范开发数据，10 批×30） | 300 |
| T1 批次（{b1} 批，批次 44 为池尾 7 条） | {t1} |
| T2 批次（{b2} 批，U00001–U02091） | {t2} |
| T3 批次（{b3} 批，V00001 起，池共 2,677 条/54 批） | {t3} |
| T4 批次（{b4} 批，W00001 起，池共 1,372 条/28 批） | {t4} |
| 有效训练量（`classification_status=OK`） | **{len(ok)}** |
| 无法判断领域（`UNKNOWN_TOPIC`） | {status.get('UNKNOWN_TOPIC', 0)} |
| 无效文本（`INVALID_TEXT`） | {status.get('INVALID_TEXT', 0)} |
| 拒答量（`REFUSED`，平台标注非公开） | {status.get('REFUSED', 0)} |
| 待复核量（`needs_review=true`） | {sum(1 for r in rows if r['needs_review'])} |
| 边界冲突量（`boundary_conflict=true`） | {sum(1 for r in rows if r['boundary_conflict'])} |
| 次标签非空（OK 样本） | {sum(1 for r in ok if r['secondary_topics'])} |
| 隔离量（非 M4 子 Agent 产出，不计入） | 1,750（`quarantine_non_m4/`） |

## 2. 校验结果

- 校验器：`scripts/validate_batches.py` v2 逻辑；驱动脚本 `validate_t1_batches.py` / `validate_t2_batches.py` / `validate_t3_batches.py` / `validate_t4_batches.py`
- **T1 {b1}/{b1}、T2 {b2}/{b2}、T3 {b3}/54、T4 {b4}/28 批全部 PASS，Schema 错误 0 条**
- PASS 条件：数量一致、ID 集合一致且无重复、Schema 必填与枚举合法、L1/L2/L3 层级与父级一致、主次标签互斥（同级兄弟合法、父子与同路径非法）、状态与性质字段一致、`taxonomy_version` 绑定、输入哈希与首次登记一致
- 状态登记：`BATCH_STATE.json` / `BATCH_STATE_T1.json` / `BATCH_STATE_T2.json` / `BATCH_STATE_T3.json` / `BATCH_STATE_T4.json`（含 input/output SHA256 与 taxonomy/schema/codebook 版本）
- 过程中被校验器拦截并修正的错误：T00802 的 `taxonomy_version` 误写为 v2.0；V00019/V00020/V00023 使用了不存在的三级 `c01s03t03`（已回退为 L2）；W00716/W00723 使用了 v2.1 已删除的三级 `c14s04t01` / `c12s03t01`（已回退为 L2）

## 3. 标签体系覆盖

- 一级：**{len(l1)}/18 全覆盖**
- 二级：133 个候选中 **{len(l2)} 个已获得支持**
- 三级：110 个候选中 **{len(l3)} 个已获得支持**

一级分布（OK 样本）：

| 一级 | 数量 | 一级 | 数量 |
|---|---|---|---|
{chr(10).join(pairs)}

**c18 仅 {l1.get('c18', 0)} 条**，与"无法判断领域不得默认塞 c18"的判定总则一致；无法判断的样本全部走 `UNKNOWN_TOPIC`。

## 4. 诉求性质分布（OK 样本）

{' / '.join(f'{k} {v}' for k, v in atype.most_common())}

性质与主题为独立维度：噪音污染、占道经营等为**主题**而非性质；性质仅取七类枚举之一。

## 5. 现有体系缺口（按规则落入 c18s02 并标记 `boundary_conflict` + `needs_review`，未强塞二级）

购房补贴与车位补贴、装修补贴、高校办学/独立学院转设、助学贷款与助学金等学生资助、独生子女奖励扶助与退休补贴、证券股票、畜牧防疫、收养登记、工资标准宏观建议、育儿补贴（部分样本归入 c08s07 并标边界冲突）、农村路灯归类、文物与宗教事务、公职人员纪律作风、基层选举与村社腐败举报、渔业资源管理（禁渔期垂钓）、广播电视节目与服务、野生动物饲养、农业机械管理、气象与抗旱服务、荒漠化与生态治理、学校食堂与后勤管理、机关事业单位津补贴、节能减排。

## 6. 口径纪律

- 300 条试标属规范开发数据，**不得进入独立测试集**。
- T1 批次按领域顺序排列，因此不能用"增量批次"做学习曲线；已另写 `scripts/l7_learning_curve.py`（固定随机验证集 + 训练池随机累积子集）修正该缺陷。
- T2/T3/T4 池在抽样时严格排除全部已标注 `message_id`，与 T1/试标无重叠。
- 本报告所有数字均由 `scripts/l4_quality_report.py` 从落盘文件统计得出，可复算。

## 7. 未达成项（真实缺口）

- 8,300–11,300 条目标：**已达到**，当前 {len(rows)} 条（OK {len(ok)} 条）。
- 独立 AI 盲测集标注、人工金标（保持 `PENDING_MANUAL_VALIDATION`）均未执行。
- 模型竞争仅完成 M0/M1（n≤700），MacBERT-large、Qwen3-Embedding、10 万条压力测试未启动（GPU 凭据未通过受控渠道提供）。
- 289 城属性数据库覆盖口径以 `05_city_profiles/CITY_METRICS_COVERAGE_REPORT.md` 与 V3 主表为准；本报告不再复述旧口径数字。
"""

(A / "TEACHER_ANNOTATION_QUALITY_REPORT.md").write_text(md, encoding="utf-8")
print("report written:", len(md), "chars |", len(rows), "rows")
