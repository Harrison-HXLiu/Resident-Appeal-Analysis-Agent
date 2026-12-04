"""Render TAXONOMY_V1.0.md from the freeze artifacts (deterministic)."""

from __future__ import annotations

import os

import json
from datetime import datetime, timezone
from pathlib import Path

import yaml

ROOT = Path(os.environ.get("RADS_PROJECT_ROOT",
                    str(Path(__file__).resolve().parents[4])))
OUT_DIR = ROOT / "_phase4_semantic_delivery" / "taxonomy"


def main() -> int:
    manifest = json.loads((OUT_DIR / "taxonomy_v1_freeze_manifest.json").read_text(encoding="utf-8"))
    weights = json.loads((OUT_DIR / "cluster_l1_weights.json").read_text(encoding="utf-8"))
    frozen = yaml.safe_load((OUT_DIR / "taxonomy_v1_frozen.yaml").read_text(encoding="utf-8"))
    sample = json.loads((OUT_DIR / "topic_research_sample_manifest.json").read_text(encoding="utf-8"))
    sweep = json.loads((OUT_DIR / "k_sweep.json").read_text(encoding="utf-8"))

    lines: list[str] = []
    add = lines.append
    add("# TAXONOMY_V1.0（RADS Phase 4 · Gate 2 冻结）")
    add("")
    add(f"- 生成时间（UTC）：{datetime.now(timezone.utc).isoformat()}")
    add(f"- 版本：`{frozen['taxonomy_version']}`（status: `frozen`）")
    add(f"- 研究样本：{sample['rows_final']:,} 条真实文本 / {sample['cities_sampled']} 个城市（全国 CRC32 分层抽样 + 隐私安全门）")
    add(f"- 结论：**18 个一级主题冻结；二级议题冻结为 {manifest['l2_total']} 项 = 甲方候选 {manifest['client_l2_retained']} 项 + 数据研究新增 {manifest['new_l2_added']} 项**")
    add("")
    add("## 一、冻结依据与方法")
    add("")
    add("1. 一级主题：采用甲方清单 18 类（15 vs 18 差异按 Gate 0 决策取 18，不删不并）。")
    add("2. 证据样本：overlay v2 全国 4,582,432 行中按 `crc32(message_id)` 分层抽样 100 万量级候选，逐城市截断（cap 500），最终 "
        f"{sample['rows_final']:,} 行（含 {sample['rows_flagged_or_quarantined']} 行被隐私安全门 fail-closed 剔除）。")
    add(f"3. 向量聚类：BGE-base-zh-v1.5（CLS、归一化、fp16 GPU）；k 扫描 {[s['k'] for s in sweep['sweep']]}，"
        f"Calinski-Harabasz 单调下降（{sweep['sweep'][0]['calinski_harabasz']} → {sweep['sweep'][-1]['calinski_harabasz']}），"
        f"取最小可信粒度 k={sweep['chosen_k']}；簇规模 {min(json.loads(open(OUT_DIR/'cluster_profile.json',encoding='utf-8').read())['cluster_sizes'].values())}"
        f"–{max(json.loads(open(OUT_DIR/'cluster_profile.json',encoding='utf-8').read())['cluster_sizes'].values())} 行，无空簇。")
    add("4. HDBSCAN 探针（20k 子样本）：噪声率 1.0、0 簇——高维归一化向量下欧氏 HDBSCAN 不适配，仅作探针记录，最终聚类采用 MiniBatchKMeans。")
    add("5. 簇命名：本地 Qwen2.5-3B-Instruct 逐簇输出（L1 归属 + L2 提案）；随后以**确定性关键词先验**仲裁（34 簇纠偏，全部留痕于 "
        "`cluster_labeling_final.jsonl` 的 `arbitrated/prior_hits` 字段），最后 80 簇逐一对照 TF-IDF 术语人工审定"
        "（`tools/taxonomy_freeze.py: DECISIONS` 显式表，可复核、可重放）。")
    add("6. 二级冻结节律：115 项甲方候选全部保留；聚类证据 ≥300 行且甲方清单缺失的议题，冻结为 data_research 新增项（共 "
        f"{manifest['new_l2_added']} 项）。")
    add("")
    add("## 二、一级主题证据分布（规模加权，研究样本内占比）")
    add("")
    add("| L1 | 名称 | 样本权重 | 占比 | L2 数 |")
    add("| --- | --- | --- | --- | --- |")
    l1_names = {lab["label_id"]: lab["name"] for lab in frozen["labels"]}
    for l1_id, share in manifest["frozen_l1_share"].items():
        count = manifest["l1_counts"][l1_id]
        add(f"| {l1_id.split('_')[0]} | {l1_names[l1_id]} | {int(manifest['frozen_l1_weights'][l1_id]):,} | {share:.2%} | {count} |")
    add("")
    add("## 三、数据研究新增二级议题（11 项）")
    add("")
    add("| L1 | 新增 L2 | 证据行数 |")
    add("| --- | --- | --- |")
    for lab in frozen["labels"]:
        for entry in lab["secondary"]:
            if entry["source"] == "data_research":
                add(f"| {lab['label_id'].split('_')[0]} | {entry['l2_name']} | {entry['evidence_rows']:,} |")
    add("")
    add("## 四、冻结口径与限制")
    add("")
    add("1. 冻结含义：自本文件起，Gate 3–6 的标注、训练、全国分类一律使用 `phase4-taxonomy-1.0.0` 的 18 个 L1 与 "
        f"{manifest['l2_total']} 个 L2；如需变更须走版本升级评审（影响面：标注样本、模型权重、统计口径、报告模板）。")
    add(f"2. {manifest['client_l2_without_cluster_evidence']} 项甲方候选 L2 在 7.8 万样本中无 ≥300 行聚类证据（多为低频事项），"
        "按“保留不删”原则仍入冻结清单，标注阶段允许其低频出现。")
    add("3. 新增项来源仅为本次 7.8 万样本的证据；全国 458 万行分类后可在 v1.1 增补，但 v1.0 内不得临时加类。")
    add("4. 甲方对 18 类口径的书面确认仍在 Gate 0 遗留清单中；工程侧冻结不替代业务批准。")
    add("")
    add("## 五、产物清单")
    add("")
    add("- `taxonomy/taxonomy_v1_frozen.yaml`（冻结标签体系，下游唯一权威）")
    add("- `taxonomy/taxonomy_v1_freeze_manifest.json`（计数、证据权重、方法元数据）")
    add("- `taxonomy/topic_research_sample.parquet` + manifest（研究样本，含 input_hash）")
    add("- `taxonomy/sample_embeddings.npy` / `cluster_assignments.parquet` / `cluster_terms.jsonl`")
    add("- `taxonomy/k_sweep.json` / `cluster_profile.json` / `cluster_labeling*.jsonl` / `cluster_l1_weights.json`")
    add("- 工具：`tools/topic_research_sample.py`、`topic_research_cluster.py`、`topic_cluster_label.py`、"
        "`cluster_label_arbitrate.py`、`taxonomy_freeze.py`、`render_taxonomy_doc.py`")
    add("")

    text = "\n".join(lines) + "\n"
    for target in (OUT_DIR / "TAXONOMY_V1.0.md",
                   ROOT / "_phase4_semantic_delivery" / "TAXONOMY_V1.0.md"):
        target.write_text(text, encoding="utf-8")
    print(json.dumps({"report": str(OUT_DIR / "TAXONOMY_V1.0.md"), "bytes": len(text.encode("utf-8"))}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
