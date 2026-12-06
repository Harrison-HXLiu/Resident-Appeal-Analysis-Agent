"""Gate 2: freeze Taxonomy v1.0.

Base: the client's 115 candidate L2 issues (phase3-candidate-1.0.0) are all
retained.  On top, evidence-driven additions are frozen where BGE clusters
with >= 300 sample rows map to an issue absent from the client list.  Every
cluster->L2 decision below was reviewed against its TF-IDF term list; the
table is the auditable source of the freeze (deterministic, no model call).

Outputs (taxonomy/):
  taxonomy_v1_frozen.yaml        frozen machine-readable taxonomy
  taxonomy_v1_freeze_manifest.json  counts, evidence weights, method
"""

from __future__ import annotations

import os

import json
from datetime import datetime, timezone
from pathlib import Path

import yaml

ROOT = Path(os.environ.get("RADS_PROJECT_ROOT",
                    str(Path(__file__).resolve().parents[4])))
REPO = Path(os.environ.get("RADS_PIPELINE_ROOT",
                    str(Path(__file__).resolve().parents[1])))
OUT_DIR = ROOT / "_phase4_semantic_delivery" / "taxonomy"
CANDIDATE_YAML = REPO / "configs" / "taxonomy_v1_candidate.yaml"
SAMPLE_MANIFEST = OUT_DIR / "topic_research_sample_manifest.json"

# cluster -> (final_l1, canonical_l2)
DECISIONS: dict[int, tuple[str, str]] = {
    0: ("c05_transport", "驾照车辆管理"),
    1: ("c09_labor_employment_income", "劳动争议"),
    2: ("c01_housing", "房屋质量"),
    3: ("c08_social_security_assistance", "低保/特困救助"),
    4: ("c05_transport", "停车难"),
    5: ("c03_urban_management", "垃圾清运与分类"),
    6: ("c17_government_services", "户籍户政"),
    7: ("c18_other_comprehensive", "平台表单噪声"),
    8: ("c05_transport", "公交地铁"),
    9: ("c18_other_comprehensive", "平台表单噪声"),
    10: ("c10_environmental_pollution", "废气/大气污染"),
    11: ("c17_government_services", "政府信息公开"),
    12: ("c01_housing", "公积金"),
    13: ("c09_labor_employment_income", "职业资格"),
    14: ("c02_urban_planning_construction_renewal", "征收拆迁安置"),
    15: ("c02_urban_planning_construction_renewal", "城市规划"),
    16: ("c14_culture_sports_tourism", "文体设施"),
    17: ("c01_housing", "公积金"),
    18: ("c03_urban_management", "占道经营"),
    19: ("c02_urban_planning_construction_renewal", "城市规划"),
    20: ("c06_education", "校外培训"),
    21: ("c17_government_services", "证照办理"),
    22: ("c10_environmental_pollution", "噪音扰民"),
    23: ("c18_other_comprehensive", "其他明确事项"),
    24: ("c08_social_security_assistance", "养老保险"),
    25: ("c11_public_safety", "应急防疫"),
    26: ("c05_transport", "交通信号"),
    27: ("c08_social_security_assistance", "养老保险"),
    28: ("c17_government_services", "税务(契税/各类规费，不含个税)"),
    29: ("c09_labor_employment_income", "招聘考试"),
    30: ("c03_urban_management", "市政设施维护（路灯/井盖）"),
    31: ("c09_labor_employment_income", "欠薪/讨薪"),
    32: ("c04_public_utilities", "供暖"),
    33: ("c04_public_utilities", "燃气"),
    34: ("c15_agriculture_rural", "惠农补贴"),
    35: ("c01_housing", "产权办理"),
    36: ("c17_government_services", "户籍户政"),
    37: ("c09_labor_employment_income", "就业创业扶持"),
    38: ("c02_urban_planning_construction_renewal", "道路桥梁修建"),
    39: ("c05_transport", "驾照车辆管理"),
    40: ("c07_healthcare", "医疗费用"),
    41: ("c12_market_regulation_consumer", "价格与收费监管"),
    42: ("c05_transport", "道路通行/拥堵"),
    43: ("c15_agriculture_rural", "农村基础设施(村路/饮水)"),
    44: ("c17_government_services", "表扬感谢"),
    45: ("c07_healthcare", "就医/挂号"),
    46: ("c08_social_security_assistance", "生育保险待遇"),
    47: ("c08_social_security_assistance", "医疗保险(参保缴费)"),
    48: ("c12_market_regulation_consumer", "营业执照"),
    49: ("c05_transport", "道路通行/拥堵"),
    50: ("c02_urban_planning_construction_renewal", "道路桥梁修建"),
    51: ("c09_labor_employment_income", "劳动争议"),
    52: ("c17_government_services", "政策咨询"),
    53: ("c09_labor_employment_income", "招聘考试"),
    54: ("c04_public_utilities", "供水/停水"),
    55: ("c12_market_regulation_consumer", "消费投诉"),
    56: ("c06_education", "毕业生档案"),
    57: ("c09_labor_employment_income", "职称评审"),
    58: ("c03_urban_management", "市政设施维护（路灯/井盖）"),
    59: ("c04_public_utilities", "充电设施安装"),
    60: ("c06_education", "学区入学/招生"),
    61: ("c14_culture_sports_tourism", "景区/旅游服务"),
    62: ("c01_housing", "物业服务"),
    63: ("c17_government_services", "证照办理"),
    64: ("c03_urban_management", "不文明行为(养犬/广场舞)"),
    65: ("c11_public_safety", "安全生产"),
    66: ("c17_government_services", "政务网站服务"),
    67: ("c09_labor_employment_income", "职业资格"),
    68: ("c17_government_services", "政府信息公开"),
    69: ("c08_social_security_assistance", "社保缴纳/补缴/转移"),
    70: ("c05_transport", "公交地铁"),
    71: ("c11_public_safety", "社会治安"),
    72: ("c09_labor_employment_income", "职业技能培训"),
    73: ("c17_government_services", "办事流程"),
    74: ("c09_labor_employment_income", "人才引进"),
    75: ("c17_government_services", "政府信息公开"),
    76: ("c12_market_regulation_consumer", "消费补贴(以旧换新)"),
    77: ("c12_market_regulation_consumer", "消费投诉"),
    78: ("c01_housing", "公积金"),
    79: ("c01_housing", "商品房买卖与交付"),
}


def main() -> int:
    candidate = yaml.safe_load(CANDIDATE_YAML.read_text(encoding="utf-8"))
    clusters = {json.loads(l)["cluster"]: json.loads(l) for l in
                (OUT_DIR / "cluster_terms.jsonl").read_text(encoding="utf-8").splitlines() if l.strip()}
    sample_manifest = json.loads(SAMPLE_MANIFEST.read_text(encoding="utf-8"))
    missing = sorted(set(clusters) - set(DECISIONS))
    if missing:
        raise SystemExit(f"clusters without decision: {missing}")

    evidence: dict[str, int] = {}
    evidence_clusters: dict[str, list[int]] = {}
    l2_l1: dict[str, str] = {}
    for cluster, (l1, l2) in DECISIONS.items():
        evidence[l2] = evidence.get(l2, 0) + int(clusters[cluster]["size"])
        evidence_clusters.setdefault(l2, []).append(cluster)
        l2_l1[l2] = l1

    frozen: list[dict] = []
    for label in candidate["labels"]:
        l1_id = label["label_id"]
        client_l2 = [s["name"] for s in label.get("candidate_secondary", [])]
        entries = []
        for name in client_l2:
            entries.append({
                "l2_name": name,
                "source": "client",
                "evidence_rows": evidence.get(name, 0),
                "evidence_clusters": evidence_clusters.get(name, []),
            })
        for name, rows in evidence.items():
            if name in client_l2 or l2_l1.get(name) != l1_id:
                continue
            entries.append({
                "l2_name": name,
                "source": "data_research",
                "evidence_rows": rows,
                "evidence_clusters": evidence_clusters.get(name, []),
            })
        for idx, entry in enumerate(entries, start=1):
            entry["l2_id"] = f"{l1_id.split('_')[0]}s{idx:02d}"
        frozen.append({
            "label_id": l1_id,
            "name": label["name"],
            "level": 1,
            "l2_count": len(entries),
            "secondary": entries,
        })

    total_l2 = sum(item["l2_count"] for item in frozen)
    new_l2 = [e["l2_name"] for item in frozen for e in item["secondary"] if e["source"] == "data_research"]
    zero_evidence = [e["l2_name"] for item in frozen for e in item["secondary"]
                     if e["source"] == "client" and e["evidence_rows"] == 0]

    doc = {
        "schema_version": "2.0",
        "taxonomy_version": "phase4-taxonomy-1.0.0",
        "taxonomy_status": "frozen",
        "effective_date": "2026-12-04",
        "owner": "phase4-semantic-intelligence",
        "language": "zh-CN",
        "research_sample": {
            "rows": sample_manifest["rows_final"],
            "cities": sample_manifest["cities_sampled"],
            "embedding_model": "BAAI/bge-base-zh-v1.5",
            "clusters": 80,
            "selection": "crc32 stratified national sample, privacy-gated",
        },
        "freeze_policy": {
            "client_candidates_retained": 115,
            "data_research_additions": len(new_l2),
            "l2_total": total_l2,
            "rules": [
                "全部 115 项甲方候选二级议题保留，不删除",
                "BGE 聚类证据 >= 300 样本且甲方清单缺失的议题，冻结为 data_research 新增项",
                "新增项名称与归属见 DECISIONS 表（tools/taxonomy_freeze.py）",
            ],
        },
        "labels": frozen,
    }
    out_yaml = OUT_DIR / "taxonomy_v1_frozen.yaml"
    out_yaml.write_text(yaml.safe_dump(doc, allow_unicode=True, sort_keys=False), encoding="utf-8")

    total = sum(evidence.values()) or 1
    l1_weights: dict[str, int] = {}
    for cluster, (l1, _l2) in DECISIONS.items():
        l1_weights[l1] = l1_weights.get(l1, 0) + int(clusters[cluster]["size"])

    manifest = {
        "freeze_version": "taxonomy-freeze-1.0.0",
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "taxonomy_version": doc["taxonomy_version"],
        "research_sample_rows": sample_manifest["rows_final"],
        "research_cities": sample_manifest["cities_sampled"],
        "clusters": len(DECISIONS),
        "client_l2_retained": 115,
        "new_l2_added": len(new_l2),
        "new_l2_names": new_l2,
        "l2_total": total_l2,
        "l1_counts": {item["label_id"]: item["l2_count"] for item in frozen},
        "frozen_l1_weights": {k: v for k, v in sorted(l1_weights.items(), key=lambda kv: -kv[1])},
        "frozen_l1_share": {k: round(v / total, 4) for k, v in sorted(l1_weights.items(), key=lambda kv: -kv[1])},
        "client_l2_without_cluster_evidence": len(zero_evidence),
        "evidence_by_l2": {k: v for k, v in sorted(evidence.items(), key=lambda kv: -kv[1])},
        "decision_table": "tools/taxonomy_freeze.py: DECISIONS",
    }
    (OUT_DIR / "taxonomy_v1_freeze_manifest.json").write_text(
        json.dumps(manifest, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps({"l2_total": total_l2, "new_l2": len(new_l2),
                      "zero_evidence_client": len(zero_evidence)}, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
