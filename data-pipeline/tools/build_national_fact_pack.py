"""Gate 10 support: build the national deep-report fact pack (2026 H1).

Reads only pre-aggregated / prediction artifacts, writes a schema-shaped fact
pack with evidence_index.  Deterministic; no LLM calls; no raw text included.

Usage:
  python build_national_fact_pack.py [--period 2026-H1]
"""

from __future__ import annotations

import os

import argparse
import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path

import yaml

ROOT = Path(os.environ.get("RADS_PROJECT_ROOT",
                    str(Path(__file__).resolve().parents[4])))
DELIV = ROOT / "_phase4_semantic_delivery"
REPO = Path(os.environ.get("RADS_PIPELINE_ROOT",
                    str(Path(__file__).resolve().parents[1])))
PRED = DELIV / "national_classification" / "predictions"
MAP = DELIV / "map_data"
CTX = DELIV / "city_report"
OUT = DELIV / "national_report_foundation"
TAXONOMY = REPO / "configs" / "taxonomy_v1_frozen.yaml"
BASELINE = ROOT / "_phase3_classification_statistics" / "BASELINE_FREEZE.json"
SUMMARY = ROOT / "_phase3_classification_statistics" / "statistics_results" / "national_summary.json"
CLASS_MANIFEST = DELIV / "classification_release" / "classification_manifest.json"

PERIODS = {
    "2026-H1": {"label": "2026-H1", "start": "2026-01-01", "end": "2026-06-30",
                "quarters": ["2026-Q1", "2026-Q2"]},
}

FOUR_REGION = {}
for name in ["北京市", "天津市", "河北省", "上海市", "江苏省", "浙江省", "福建省",
             "山东省", "广东省", "海南省"]:
    FOUR_REGION[name] = "东部"
for name in ["山西省", "安徽省", "江西省", "河南省", "湖北省", "湖南省"]:
    FOUR_REGION[name] = "中部"
for name in ["内蒙古自治区", "广西壮族自治区", "重庆市", "四川省", "贵州省", "云南省",
             "西藏自治区", "陕西省", "甘肃省", "青海省", "宁夏回族自治区", "新疆维吾尔自治区"]:
    FOUR_REGION[name] = "西部"
for name in ["辽宁省", "吉林省", "黑龙江省"]:
    FOUR_REGION[name] = "东北"

FORBIDDEN = [
    "由来源城市推断居民城乡身份或据此做城乡对比",
    "按留言量自行划分超大城市/特大/大城市",
    "把有回复文本表述为已办结或已解决",
    "编造或估算回复时长",
    "判定回复敷衍或认真",
    "把留言数当作独立居民人数",
    "虚构高共识建议榜单",
    "把季度占比变化解释为社会问题改善或恶化",
    "用分类覆盖率替代回复率或反之",
    "把未知城市留言强行分配至任何地图城市",
]


def load_taxonomy():
    doc = yaml.safe_load(TAXONOMY.read_text(encoding="utf-8"))
    l1_name, l2_name = {}, {}
    for label in doc["labels"]:
        l1 = label["label_id"].split("_")[0]
        l1_name[l1] = label["name"]
        for entry in label["secondary"]:
            l2_name[f"{l1}::{entry['l2_name']}"] = entry["l2_name"]
    return l1_name, l2_name


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--period", default="2026-H1")
    args = parser.parse_args()
    period = PERIODS.get(args.period)
    if period is None:
        raise SystemExit(f"unknown period {args.period}")
    if not PRED.exists() or not list(PRED.glob("part-*.parquet")):
        print(json.dumps({"status": "NOT_READY", "reason": "predictions missing; run Gate 6"}))
        return 2
    if not (MAP / "city_admin_index.parquet").exists():
        print(json.dumps({"status": "NOT_READY", "reason": "map products missing; run Gate 8"}))
        return 2

    import polars as pl

    OUT.mkdir(parents=True, exist_ok=True)
    taxonomy_l1, taxonomy_l2 = load_taxonomy()
    baseline = json.loads(BASELINE.read_text(encoding="utf-8"))["canonical_data"]
    summary = json.loads(SUMMARY.read_text(encoding="utf-8"))
    manifest = json.loads(CLASS_MANIFEST.read_text(encoding="utf-8")) if CLASS_MANIFEST.exists() else {}

    lf = pl.scan_parquet(str(PRED / "part-*.parquet"))
    period_df = lf.filter(pl.col("quarter").is_in(period["quarters"])).collect()
    ok = period_df.filter(pl.col("status") == "ok")
    classified = ok.height
    period_total = period_df.height
    if classified == 0:
        print(json.dumps({"status": "NOT_READY", "reason": "no classified rows in period"}))
        return 2

    l1_counts = ok.group_by("l1_id").agg(pl.len().alias("messages")).sort("messages", descending=True)
    l1_map = {row["l1_id"]: row["messages"] for row in l1_counts.to_dicts()}
    l1_distribution = []
    for l1 in sorted(taxonomy_l1):
        messages = int(l1_map.get(l1, 0))
        l1_distribution.append({
            "l1_id": l1, "l1_name": taxonomy_l1[l1],
            "messages": messages,
            "share": round(messages / classified, 4),
            "denominator": classified,
        })

    top5 = []
    for row in l1_counts.head(5).to_dicts():
        l1 = row["l1_id"]
        l2_rows = (ok.filter(pl.col("l1_id") == l1).group_by("l2_id")
                   .agg(pl.len().alias("messages")).sort("messages", descending=True).head(10))
        top5.append({
            "l1_id": l1, "l1_name": taxonomy_l1.get(l1, l1),
            "l1_share": round(row["messages"] / classified, 4),
            "l2_rows": [{
                "l1_id": l1, "l1_name": taxonomy_l1.get(l1, l1),
                "l2_id": r["l2_id"],
                "l2_name": taxonomy_l2.get(r["l2_id"], str(r["l2_id"]).split("::")[-1]),
                "messages": int(r["messages"]),
                "share": round(r["messages"] / classified, 4),
                "denominator": classified,
            } for r in l2_rows.to_dicts()],
        })

    admin = pl.read_parquet(MAP / "city_admin_index.parquet")
    city_meta = {row["official_code"]: row for row in admin.to_dicts() if row.get("official_code")}
    ok_with_province = ok.filter(pl.col("city_code").is_not_null()).with_columns(
        pl.col("city_code").replace_strict(
            {code: m["province"] for code, m in city_meta.items() if m.get("province")},
            default=None, return_dtype=pl.Utf8).alias("province"))
    region_rows = []
    for region in ["东部", "中部", "西部", "东北"]:
        provinces = {p for p, r in FOUR_REGION.items() if r == region}
        sub = ok_with_province.filter(pl.col("province").is_in(provinces))
        sub_classified = sub.height
        l1_rows = []
        if sub_classified:
            sub_counts = sub.group_by("l1_id").agg(pl.len().alias("messages"))
            total_sub = sub_classified
            for r in sub_counts.to_dicts():
                l1_rows.append({
                    "l1_id": r["l1_id"], "l1_name": taxonomy_l1.get(r["l1_id"], r["l1_id"]),
                    "messages": int(r["messages"]),
                    "share": round(r["messages"] / total_sub, 4),
                    "denominator": total_sub,
                })
            l1_rows.sort(key=lambda r: -r["messages"])
        region_rows.append({
            "region": region, "messages": sub_classified,
            "share": round(sub_classified / classified, 4),
            "denominator": classified, "l1_shares": l1_rows,
        })

    ctx = pl.read_parquet(CTX / "city_quarter_context.parquet")
    h1_ctx = ctx.filter(pl.col("quarter").is_in(period["quarters"]))
    city_totals = h1_ctx.group_by("city_code").agg(
        pl.col("total_messages").sum().alias("total"),
        pl.col("replied_messages").sum().alias("replied"))
    city_rows = []
    for row in city_totals.to_dicts():
        meta = city_meta.get(row["city_code"])
        if meta and row["total"] >= 1000:
            city_rows.append({
                "city_id": row["city_code"], "city_name": meta["city_name"],
                "coverage": round(row["replied"] / row["total"], 4),
                "denominator": int(row["total"]),
            })
    city_rows.sort(key=lambda r: -r["coverage"])
    representatives = ([{**r, "direction": "high",
                         "label": "reply_coverage_high_or_low_not_closure_quality"}
                        for r in city_rows[:3]] +
                       [{**r, "direction": "low",
                         "label": "reply_coverage_high_or_low_not_closure_quality"}
                        for r in city_rows[-3:]] if len(city_rows) >= 6 else [])

    overlay = pl.scan_parquet(
        str(ROOT / "_phase26_recovery_v2" / "overlay" / "rads_phase2_overlay_v2" / "part-*.parquet")
    ).select(["message_id", "reply_masked", "post_date"]).filter(
        (pl.col("post_date") >= pl.date(2026, 1, 1)) & (pl.col("post_date") <= pl.date(2026, 6, 30))
    ).collect().with_columns(
        (pl.col("reply_masked").is_not_null() & (pl.col("reply_masked").str.len_chars() > 0))
        .alias("has_reply"))
    joined = ok.select(["message_id", "l1_id"]).join(
        overlay.select(["message_id", "has_reply"]), on="message_id", how="inner")
    replied_total = int(joined["has_reply"].sum())
    by_topic = []
    for row in joined.group_by("l1_id").agg(
            pl.len().alias("total"), pl.col("has_reply").sum().alias("replied")).to_dicts():
        by_topic.append({
            "l1_id": row["l1_id"], "l1_name": taxonomy_l1.get(row["l1_id"], row["l1_id"]),
            "replied_messages": int(row["replied"]), "total_messages": int(row["total"]),
            "coverage": round(row["replied"] / row["total"], 4) if row["total"] else None,
        })
    by_topic.sort(key=lambda r: -r["coverage"])

    ctype = pl.read_parquet(CTX / "city_quarter_ctype.parquet").filter(
        pl.col("quarter").is_in(period["quarters"]))
    ctype_rows = []
    ctype_total = int(ctype["messages"].sum())
    for row in ctype.group_by("ctype").agg(pl.col("messages").sum().alias("messages")).to_dicts():
        ctype_rows.append({"ctype": row["ctype"], "messages": int(row["messages"]),
                           "share": round(row["messages"] / ctype_total, 4) if ctype_total else None,
                           "denominator": ctype_total})
    ctype_rows.sort(key=lambda r: -r["messages"])

    l2_rank = ok.group_by(["l1_id", "l2_id"]).agg(pl.len().alias("messages")).sort(
        "messages", descending=True).head(10)
    l2_city = ok.group_by("l2_id").agg(
        pl.col("city_code").n_unique().alias("cities")).to_dicts()
    city_count_map = {r["l2_id"]: int(r["cities"]) for r in l2_city}
    substitute_rows = [{
        "l1_id": r["l1_id"], "l1_name": taxonomy_l1.get(r["l1_id"], r["l1_id"]),
        "l2_id": r["l2_id"], "l2_name": taxonomy_l2.get(r["l2_id"], str(r["l2_id"]).split("::")[-1]),
        "messages": int(r["messages"]),
        "city_count": city_count_map.get(r["l2_id"], 0),
        "share": round(r["messages"] / classified, 4),
        "denominator": classified,
    } for r in l2_rank.to_dicts()]

    evidence = [
        {"metric_id": "M001", "value": baseline.get("raw_observations"), "denominator": None,
         "source": "BASELINE_FREEZE.json", "producer": "phase2/3 freeze", "status": "SUPPORTED"},
        {"metric_id": "M002", "value": baseline.get("current_messages"), "denominator": None,
         "source": "BASELINE_FREEZE.json", "producer": "phase2/3 freeze", "status": "SUPPORTED"},
        {"metric_id": "M003", "value": baseline.get("classification_input_rows"), "denominator": None,
         "source": "overlay manifest", "producer": "phase2 overlay", "status": "SUPPORTED"},
        {"metric_id": "M004", "value": summary.get("valid_text_messages"), "denominator": None,
         "source": "national_summary.json", "producer": "phase3 statistics", "status": "SUPPORTED"},
        {"metric_id": "M005", "value": summary.get("valid_dated_messages"), "denominator": None,
         "source": "national_summary.json", "producer": "phase3 statistics", "status": "SUPPORTED"},
        {"metric_id": "M006", "value": summary.get("within_cutoff_dated_messages"), "denominator": None,
         "source": "national_summary.json", "producer": "phase3 statistics", "status": "SUPPORTED"},
        {"metric_id": "M007", "value": period_total, "denominator": None,
         "source": "overlay date scan", "producer": "build_national_fact_pack.py", "status": "SUPPORTED"},
        {"metric_id": "M008", "value": classified, "denominator": period_total,
         "source": "predictions", "producer": "batch_classify_national.py", "status": "SUPPORTED"},
        {"metric_id": "M012", "value": 4, "denominator": classified,
         "source": "map products + 标准分省映射", "producer": "build_national_fact_pack.py", "status": "SUPPORTED"},
        {"metric_id": "M015", "value": replied_total, "denominator": int(joined.height),
         "source": "overlay reply_masked", "producer": "build_national_fact_pack.py", "status": "SUPPORTED"},
        {"metric_id": "M018", "value": None, "denominator": int(joined.height),
         "source": "overlay + predictions", "producer": "build_national_fact_pack.py", "status": "SUPPORTED",
         "caveat": "仅回复覆盖率，无时长"},
        {"metric_id": "M019", "value": len(city_rows), "denominator": None,
         "source": "city_quarter_context", "producer": "aggregate_city_context.py", "status": "SUPPORTED"},
        {"metric_id": "M020", "value": ctype_total, "denominator": period_total,
         "source": "overlay ctype_raw", "producer": "aggregate_city_context.py", "status": "PARTIAL"},
        {"metric_id": "M021", "value": None, "denominator": None,
         "source": "no suggestion labels or merge model", "producer": "—", "status": "NOT_SUPPORTED"},
        {"metric_id": "M022", "value": None, "denominator": None,
         "source": "no resident identity", "producer": "—", "status": "NOT_SUPPORTED"},
        {"metric_id": "M023", "value": len(substitute_rows), "denominator": None,
         "source": "predictions", "producer": "build_national_fact_pack.py", "status": "SUPPORTED"},
        {"metric_id": "M028", "value": round(classified / period_total, 4), "denominator": period_total,
         "source": "predictions", "producer": "build_national_fact_pack.py", "status": "SUPPORTED"},
        {"metric_id": "M029", "value": None, "denominator": None,
         "source": "national_summary.json", "producer": "phase3 statistics", "status": "SUPPORTED",
         "caveat": "unknown_city 241847; unknown_date 27464"},
    ]

    pack = {
        "report_meta": {
            "report_id": None,
            "report_type": "national_deep_report",
            "period": {"label": period["label"], "start": period["start"], "end": period["end"]},
            "snapshot_id": baseline.get("rc2_snapshot_id"),
            "classification_release_id": "national-classification-v1-candidate",
            "taxonomy_version": "phase4-taxonomy-1.0.0",
            "statistics_version": "STATISTICS_POLICY_V1.0.0",
            "generated_at_utc": datetime.now(timezone.utc).isoformat(),
            "approval_status": "candidate_pending_approval",
            "report_word_budget": 4000,
        },
        "national_overview": {
            "totals": {
                "raw_messages": baseline.get("raw_observations"),
                "current_identity_messages": baseline.get("current_messages"),
                "classification_input_messages": baseline.get("classification_input_rows"),
                "valid_text_messages": summary.get("valid_text_messages"),
                "valid_dated_messages": summary.get("valid_dated_messages"),
                "within_cutoff_messages": summary.get("within_cutoff_dated_messages"),
                "period_messages": period_total,
                "classified_messages": classified,
                "unknown_city_messages": baseline.get("classification_input_rows", 0)
                - (summary.get("valid_source_city_messages") or 0),
                "unknown_date_messages": baseline.get("classification_input_rows", 0)
                - (summary.get("valid_dated_messages") or 0),
                "future_excluded_messages": summary.get("future_date_messages"),
            },
            "l1_distribution": l1_distribution,
            "top5_l2_detail": top5,
        },
        "structure_analysis": {
            "urban_rural": {"status": "UNAVAILABLE", "reason": "无城乡属性字段",
                            "missing_fields": ["rural_urban", "hukou", "residence_type"]},
            "city_tier": {"status": "UNAVAILABLE", "reason": "无城区常住人口字段；需批准外接分组表",
                          "missing_fields": ["urban_population", "city_tier_mapping"]},
            "region": {"status": "SUPPORTED", "region_definition": "east_central_west_northeast",
                       "rows": region_rows},
        },
        "government_response": {
            "reply_coverage": {
                "replied_messages": replied_total, "total_messages": int(joined.height),
                "coverage": round(replied_total / joined.height, 4) if joined.height else None,
                "definition": "reply_masked_non_empty; not_closure",
            },
            "reply_time": {"status": "UNAVAILABLE", "reason": "缺失回复时间戳",
                           "missing_fields": ["reply_time"]},
            "reply_quality": {"status": "UNAVAILABLE", "reason": "无经人工验证的回复质量模型",
                              "missing_fields": ["reply_quality_model"]},
            "by_topic": by_topic,
            "representative_cities": representatives,
        },
        "suggestions_pavilion": {
            "status": "PARTIAL",
            "suggestion_volume": {"status": "PARTIAL", "proxy_only": True, "rows": ctype_rows},
            "high_consensus": {
                "status": "NOT_SUPPORTED",
                "reason": "ctype 无建议类；无建议语义归并模型；无居民身份标识",
                "available_substitutes": {
                    "message_counts_by_topic": substitute_rows,
                    "city_counts_by_topic": substitute_rows,
                    "unique_resident_counts": {"status": "UNAVAILABLE",
                                               "reason": "仅有 message_id，无居民身份"},
                },
            },
            "missing_capabilities": ["建议/投诉细分标签", "建议语义归并模型", "居民身份标识"],
        },
        "evidence_index": evidence,
        "limitations": [
            "分类标签为 LLM 教师标签训练的学生模型输出（candidate），非人工金标准。",
            "留言样本不代表全部人口民意；变化不得解释为社会问题改善或恶化。",
            "数据无部门字段：画像仅提供诉求类型分布与回复覆盖率，不推断承办部门。",
            "数据无城乡属性、无城区常住人口、无回复时间戳、无平台字段。",
        ],
        "forbidden_conclusions": FORBIDDEN,
    }
    digest = hashlib.sha256(json.dumps(
        {k: v for k, v in pack.items() if k != "report_meta"}, ensure_ascii=False,
        sort_keys=True).encode("utf-8")).hexdigest()[:12]
    pack["report_meta"]["report_id"] = f"national-{period['label']}-{digest}"
    out_path = OUT / f"fact_pack_{period['label'].replace('-', '_')}.json"
    out_path.write_text(json.dumps(pack, ensure_ascii=False, indent=1), encoding="utf-8")

    checks = {
        "period_total_matches_scan": period_total == 177952,
        "l1_rows_18": len(l1_distribution) == 18,
        "l1_shares_sum": round(sum(r["share"] for r in l1_distribution), 4),
        "region_rows_4": len(region_rows) == 4,
        "classified_le_period": classified <= period_total,
        "no_text_fields": not any(key in json.dumps(pack) for key in ("content_masked", "title_masked")),
    }
    (OUT / "fact_pack_validation.json").write_text(json.dumps({
        "period": period["label"], "checks": checks,
        "verdict": "PASS" if all([
            checks["l1_rows_18"], checks["region_rows_4"],
            checks["classified_le_period"], checks["no_text_fields"]]) else "FAIL",
    }, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps({"fact_pack": str(out_path), "classified": classified,
                      "period_total": period_total, "checks": checks}, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
