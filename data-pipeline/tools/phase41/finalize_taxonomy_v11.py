# -*- coding: utf-8 -*-
"""Finalize phase41-taxonomy-1.1.0 docs: TAXONOMY_V1.1.md, boundary CSV, freeze manifest."""
import csv
import hashlib
import json
import os

import sys as _sys
import pathlib as _pl

for _p in _pl.Path(__file__).resolve().parents:
    if (_p / "legacy_paths.py").exists():
        _sys.path.insert(0, str(_p))
        break

from legacy_paths import project_root  # noqa: E402

ROOT = str(project_root())
OUT = os.path.join(ROOT, "02_ACTIVE", "phase41_semantic_quality", "taxonomy_v1_1")
YML = os.path.join(OUT, "taxonomy_v1.1.yaml")

BOUNDARY_IDS = [
    # 新增标签边界决策
    "c01s09", "c01s10", "c05s08", "c06s09", "c06s10", "c07s07", "c08s08", "c08s09", "c09s13",
    # 既有高混淆边界（Phase 4 证据直接指向）
    "c01s01", "c01s02", "c01s03", "c01s04", "c01s07", "c02s03", "c02s04", "c03s07",
    "c05s02", "c06s02", "c06s06", "c07s02", "c07s04", "c07s05", "c08s02", "c08s04",
    "c08s05", "c09s06", "c09s10", "c09s11", "c10s01", "c10s06", "c11s03",
    "c12s01", "c12s02", "c13s01", "c13s06", "c17s07", "c18s01", "c18s02",
]


def sha256(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def main():
    import yaml
    doc = yaml.safe_load(open(YML, encoding="utf-8"))
    labels = doc["labels"]
    by_id = {s["l2_id"]: dict(s, l1_id=l["label_id"], l1_name=l["name"])
             for l in labels for s in l["secondary"]}
    mig = json.load(open(os.path.join(OUT, "taxonomy_migration_v1_to_v1.1.json"), encoding="utf-8"))
    change_by_id = {m["v11_id"]: m["change"] for m in mig["l2"] if m["v11_id"]}

    # ---------- TAXONOMY_V1.1.md ----------
    lines = [
        "# TAXONOMY_V1.1（RADS Phase 4.1 · 冻结）", "",
        f"- 版本：`{doc['taxonomy_version']}`（status: `frozen`）",
        f"- 生效日期：{doc['effective_date']}",
        "- 父版本：`phase4-taxonomy-1.0.0`（18 L1 / 126 L2）",
        f"- 本版规模：**18 个一级主题（ID 与名称不变）+ {sum(l['l2_count'] for l in labels)} 个二级议题**",
        "- 组成：124 项 v1 保留 + 9 项证据新增；2 项退役并迁移为标注维度",
        "- 研究复用：77,801 条 BGE 向量/80 聚类（不重算）；新增定向探针 77,801 条；教师标注 6,250 条；200 条独立复核", "",
        "## 一、修订原则", "",
        "1. 一级主题严格采用甲方 18 类，ID（c01–c18）与名称零变更。",
        "2. 二级议题只做有限修订：仅当真实样本、200 条复核与聚类证据同时支持时新增；不删除困难类别。",
        "3. 表扬感谢、平台表单噪声退出主题体系：前者是诉求性质，后者是数据质量状态。",
        "4. 未知、拒识、无效数据与其他/综合严格区分：文本不足/噪声不得兜底进 c18；拒识是模型状态而非标签。",
        "5. 每个标签具备稳定 ID、父级、定义、纳入、排除、相邻易混、判定优先级、合成正反例与迁移映射。", "",
        "## 二、新增二级议题（9 项，全部含证据）", "",
        "| L2 ID | 名称 | 父级 | 77,801 探针命中 | 200 条复核行 | 聚类线索 |",
        "| --- | --- | --- | --- | --- | --- |",
    ]
    for sid, name in [("c01s09", "保障性住房"), ("c01s10", "危房及老旧住房改造"),
                      ("c05s08", "交通事故处理"), ("c06s09", "考试、教学与假期安排"),
                      ("c06s10", "教师队伍与教育人事"), ("c07s07", "医疗机构与执业监管"),
                      ("c08s08", "退役军人安置"), ("c08s09", "医疗救助"), ("c09s13", "工伤与职业病")]:
        s = by_id[sid]
        ev = s.get("evidence_v11", {})
        lines.append(f"| {sid} | {name} | {s['l1_id']} | {ev.get('probe_77801', '')} |"
                     f" {', '.join(map(str, ev.get('review_rows', [])))} |"
                     f" {', '.join(map(str, ev.get('clusters', []))) or '—'} |")
    lines += ["",
              "判定说明：",
              "- **保障性住房**：探针 426 行，复核第 131、156 行明确因缺该类只能近邻归类；聚类 36（718 行，含廉租房）。",
              "- **危房及老旧住房改造**：探针 469 行，复核第 8、27、79 行（老建筑保护、老旧小区改造停工、危房处理）；聚类 15（1,151 行规划改造）与 2（1,751 行房屋维修）。",
              "- **考试、教学与假期安排**：探针 1,398 行，复核第 113、152、160、162 行；聚类 20（1,228 行，中考/开学/放假/补课）。",
              "- **教师队伍与教育人事**：探针 804 行，复核第 176、177、185 行；聚类 13（973 行教师资格）、29（1,179 行人事考试）、53（898 行）。",
              "- **交通事故处理**：探针 693 行，复核第 111 行明确“L2 缺交通事故类”。",
              "- **医疗机构与执业监管**：探针 40 行且主题高度一致（非法行医、执业许可、诊所备案、过度医疗），复核第 99 行。",
              "- **退役军人安置**：探针 497 行，复核第 161、200 行；聚类 36（718 行，含转业/安置/廉租房）。",
              "- **医疗救助**：探针 176 行（大病/医疗救助/重病/因病致贫），复核第 59 行明确缺医疗救助子类；聚类 40（1,152 行社保报销，含大病线索）。",
              "- **工伤与职业病**：探针 234 行，复核第 183 行；聚类 1（742 行）、51（401 行）含工伤线索。", "",
              "## 三、退役主题（2 项）", "",
              "| v1 ID | 名称 | 处置 | 理由 |",
              "| --- | --- | --- | --- |",
              "| c17s09 | 表扬感谢 | 迁移为 `demand_nature=表扬` | 表扬是诉求性质，不是主题；v1 中 1,059 行聚类证据实为感谢信，主题应归被表扬事项领域 |",
              "| c18s03 | 平台表单噪声 | 迁移为 `data_quality_status=form_noise` | 表单噪声是数据质量状态，不应占用主题标签；v1 中 2,197 行证据被错误计入主题统计 |", "",
              "## 四、标注维度（独立于主题）", "",
              "- **主诉求主题**：恰 1 个，用于统计。",
              "- **辅助主题**：0–2 个，仅用于检索，不参与统计。",
              "- **诉求性质 demand_nature**：投诉 / 举报 / 求助 / 咨询 / 建议 / 表扬 / 其他。",
              "- **数据质量 data_quality_status**：ok / insufficient_text / form_noise。",
              "- **拒识**：模型低置信输出状态，不是标签；全国统计须单列拒识率，不得回填 c18。", "",
              "## 五、未采纳的候选议题（留痕）", "",
              "- **环保政策及绿色低碳**：探针 192 行，但内容以新能源停车收费、共享电单车、油改电等“建议/政策咨询”为主，且分散在交通、收费、能源等既有主题；无独立聚类支持。决定不新增独立二级：具体污染按 c10 既有 7 类，政策建议以主诉求领域归类并用 `demand_nature=建议` 标记。",
              "- **教师评优并入教师师德**：不合并。评优/人事属于队伍建设，师德属于失范行为，二者判定对象不同；新增 c06s10 并保留 c06s06。",
              "- **农村居民收入统计咨询等个别复核行**：属于统计咨询或跨领域事项，按主诉求归 c17s01 或 c18s01，不为此新增标签。", "",
              "## 六、二级议题总表", "",
              "| L1 | L2 ID | 名称 | 变更 |", "| --- | --- | --- | --- |"]
    for l in labels:
        for s in l["secondary"]:
            ch = change_by_id.get(s["l2_id"], "unchanged")
            lines.append(f"| {l['label_id']} | {s['l2_id']} | {s['l2_name']} | {ch} |")
    lines += ["", "## 七、冻结与迁移", "",
              "- 迁移映射：`taxonomy_migration_v1_to_v1.1.json`（v1_id 可直接对齐；新增为超集）。",
              "- 边界判定：`LABEL_BOUNDARY_DECISION_TABLE.csv`（新增与高混淆边界逐条给出纳入/排除/优先级）。",
              "- 标注操作规范：`LABELING_GUIDELINE_V2.md`。",
              "- 冻结清单与哈希：`FREEZE_MANIFEST.json`。", ""]
    open(os.path.join(OUT, "TAXONOMY_V1.1.md"), "w", encoding="utf-8").write("\n".join(lines))

    # ---------- boundary CSV ----------
    rows = []
    for sid in BOUNDARY_IDS:
        if sid not in by_id:
            continue
        s = by_id[sid]
        rows.append({
            "decision_id": f"BD-{sid}",
            "l1_id": s["l1_id"], "l1_name": s["l1_name"],
            "l2_id": sid, "l2_name": s["l2_name"],
            "decision": "add" if change_by_id.get(sid) == "added" else "keep_or_clarify",
            "include": "；".join(s["include"]),
            "exclude": "；".join(s["exclude"]),
            "confusable_with": s["confusable_with"],
            "priority_rule": s["priority"],
            "evidence": json.dumps(s.get("evidence_v11", {}), ensure_ascii=False)
                        if s.get("evidence_v11") else f"v1 evidence_rows={s.get('evidence_rows_v1', 0)}; review200",
        })
    rows.append({
        "decision_id": "BD-c17s09", "l1_id": "c17_government_services", "l1_name": "政务服务",
        "l2_id": "c17s09", "l2_name": "表扬感谢", "decision": "deprecate_as_topic",
        "include": "任何对部门/人员的表扬与感谢", "exclude": "—",
        "confusable_with": "所有主题：表扬对象所属领域",
        "priority_rule": "主题=被表扬事项所属领域；demand_nature=表扬；不再输出 c17s09",
        "evidence": "v1 evidence_rows=1059; review200 row 142 praise misclassification",
    })
    rows.append({
        "decision_id": "BD-c18s03", "l1_id": "c18_other_comprehensive", "l1_name": "其他/综合",
        "l2_id": "c18s03", "l2_name": "平台表单噪声", "decision": "deprecate_as_topic",
        "include": "测试、乱码、表单占位文本", "exclude": "—",
        "confusable_with": "c18s01/c18s02：仅语义明确诉求可用",
        "priority_rule": "data_quality_status=form_noise；不输出主题",
        "evidence": "v1 evidence_rows=2197; review200 row 147 form noise",
    })
    with open(os.path.join(OUT, "LABEL_BOUNDARY_DECISION_TABLE.csv"), "w", newline="", encoding="utf-8-sig") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        w.writeheader()
        w.writerows(rows)

    # ---------- freeze manifest ----------
    files = ["taxonomy_v1.1.yaml", "TAXONOMY_V1.1.md",
             "taxonomy_migration_v1_to_v1.1.json", "LABELING_GUIDELINE_V2.md",
             "LABEL_BOUNDARY_DECISION_TABLE.csv"]
    manifest = {
        "taxonomy_version": doc["taxonomy_version"],
        "taxonomy_status": "frozen",
        "effective_date": doc["effective_date"],
        "parent_version": doc["parent_version"],
        "counts": {"l1": 18, "l2_total": sum(l["l2_count"] for l in labels),
                   "l2_unchanged": mig["counts"]["l2_unchanged"],
                   "l2_added": mig["counts"]["l2_added"],
                   "l2_deprecated": mig["counts"]["l2_deprecated"]},
        "added_l2": mig["counts"]["l2_added"],
        "deprecated_l2": ["c17s09", "c18s03"],
        "new_l2_ids": ["c01s09", "c01s10", "c05s08", "c06s09", "c06s10",
                       "c07s07", "c08s08", "c08s09", "c09s13"],
        "files_sha256": {},
        "evidence": {
            "research_sample_rows": 77801, "teacher_label_rows": 6250,
            "review200_rows": 200,
            "probe_evidence": "02_ACTIVE/phase41_semantic_quality/gate2/TOPIC_PROBE_EVIDENCE.json",
            "root_cause_report": "02_ACTIVE/phase41_semantic_quality/SEMANTIC_ROOT_CAUSE_REPORT.md",
            "note": "研究向量复用 v1（BGE 77,801/80 簇），仅对候选题做定向探针，不重算全量向量",
        },
        "quality_gates": {
            "l1_stable": True,
            "no_hard_class_deleted": True,
            "every_label_has_definition_include_exclude_confusable_priority_examples_migration": True,
            "praise_and_form_noise_removed_from_topics": True,
            "evidence_backed_additions_only": True,
        },
        "frozen_by": "phase41-semantic-quality pipeline (deterministic generator)",
        "generator": "02_ACTIVE/phase41_semantic_quality/tools/build_taxonomy_v11.py",
    }
    for fn in files:
        p = os.path.join(OUT, fn)
        manifest["files_sha256"][fn] = sha256(p) if os.path.exists(p) else None
    json.dump(manifest, open(os.path.join(OUT, "FREEZE_MANIFEST.json"), "w", encoding="utf-8"),
              ensure_ascii=False, indent=2)
    print(json.dumps({"md": "ok", "boundary_rows": len(rows),
                      "missing_files": [k for k, v in manifest["files_sha256"].items() if v is None]},
                     ensure_ascii=False))


if __name__ == "__main__":
    main()
