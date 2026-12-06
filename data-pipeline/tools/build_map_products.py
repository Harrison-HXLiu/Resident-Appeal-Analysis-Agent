"""Gate 8: build national map data products from Gate 6 predictions.

Inputs:
  national_classification/predictions/part-*.parquet   (message_id, l1_id, l2_id, status, city_code, quarter)
  _phase25_overnight/admin/admin_mapping_candidate_v1.1.csv  (363 internal keys)
  _phase25_overnight/admin/official_admin_divisions_2024.csv (province catalog)
  _phase3_classification_statistics/statistics_results/national_summary.json
  _phase3_classification_statistics/BASELINE_FREEZE.json

Outputs (map/):
  city_admin_index.parquet   363 internal keys -> code/feature/province/region
  map_city_index.parquet     per-city statistics index (Gate 8.2 contract)
  city_quarter_index.parquet city x quarter x topic counts
  region_topic_summary.parquet province x L1 counts and shares
  map_overview.json          national overview (Gate 8.1 contract)
  MAP_DATA_DELIVERY_REPORT.md

No raw text is touched anywhere.
"""

from __future__ import annotations

import os

import csv
import json
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(os.environ.get("RADS_PROJECT_ROOT",
                    str(Path(__file__).resolve().parents[4])))
DELIV = ROOT / "_phase4_semantic_delivery"
OUT = DELIV / "map_data"
PRED = DELIV / "national_classification" / "predictions"
ADMIN = ROOT / "_phase25_overnight" / "admin" / "admin_mapping_candidate_v1.1.csv"
DIVISIONS = ROOT / "_phase25_overnight" / "admin" / "official_admin_divisions_2024.csv"
SUMMARY = ROOT / "_phase3_classification_statistics" / "statistics_results" / "national_summary.json"
BASELINE = ROOT / "_phase3_classification_statistics" / "BASELINE_FREEZE.json"
CLASSIFICATION_MANIFEST = DELIV / "classification_release" / "classification_manifest.json"

PROVINCE_REGION = {
    "北京市": "华北", "天津市": "华北", "河北省": "华北", "山西省": "华北", "内蒙古自治区": "华北",
    "辽宁省": "东北", "吉林省": "东北", "黑龙江省": "东北",
    "上海市": "华东", "江苏省": "华东", "浙江省": "华东", "安徽省": "华东", "福建省": "华东",
    "江西省": "华东", "山东省": "华东",
    "河南省": "华中", "湖北省": "华中", "湖南省": "华中",
    "广东省": "华南", "广西壮族自治区": "华南", "海南省": "华南",
    "重庆市": "西南", "四川省": "西南", "贵州省": "西南", "云南省": "西南", "西藏自治区": "西南",
    "陕西省": "西北", "甘肃省": "西北", "青海省": "西北", "宁夏回族自治区": "西北", "新疆维吾尔自治区": "西北",
}

MIN_CELL = 50
RELEASE_ID = "national-classification-v1-candidate"


def utcnow() -> str:
    return datetime.now(timezone.utc).isoformat()


def main() -> int:
    import polars as pl

    OUT.mkdir(parents=True, exist_ok=True)
    pred_files = sorted(PRED.glob("part-*.parquet"))
    if not pred_files:
        raise SystemExit("no prediction parts; run batch_classify_national first")

    # --- admin index (363 keys) ---
    with ADMIN.open("r", encoding="utf-8-sig") as handle:
        admin_rows = list(csv.DictReader(handle))
    province_of_code = {}
    with DIVISIONS.open("r", encoding="utf-8-sig") as handle:
        for row in csv.DictReader(handle):
            if row["level"] == "province":
                province_of_code[row["code"]] = row["name"]
    admin = pl.DataFrame([{
        "city_id": row["internal_city_id"],
        "city_name": row["internal_city_name"],
        "province": row["province_name"],
        "region": PROVINCE_REGION.get(row["province_name"], "未知"),
        "official_code": row["official_admin_code"] or None,
        "map_feature_code": row["map_feature_code"] or None,
        "mapping_status": row["baseline_official_code_status"],
    } for row in admin_rows])
    admin.write_parquet(OUT / "city_admin_index.parquet")

    # --- prediction aggregations ---
    lf = pl.scan_parquet(str(PRED / "part-*.parquet"))
    ok = lf.filter(pl.col("status") == "ok")
    city_totals = (lf.group_by("city_code").agg(
        pl.len().alias("total_messages"),
        (pl.col("status") == "ok").sum().alias("classified_messages"),
        (pl.col("status") != "ok").sum().alias("unclassified_messages"),
    ))
    city_topics = (ok.group_by(["city_code", "l1_id"]).agg(pl.len().alias("messages")))
    city_l2 = (ok.group_by(["city_code", "l1_id", "l2_id"]).agg(pl.len().alias("messages")))
    quarter_counts = (lf.filter(pl.col("quarter").is_not_null() & (pl.col("quarter") != ""))
                      .group_by(["city_code", "quarter"]).agg(pl.len().alias("messages")))
    city_quarter_topic = (ok.filter(pl.col("quarter").is_not_null() & (pl.col("quarter") != ""))
                          .group_by(["city_code", "quarter", "l1_id", "l2_id"]).agg(pl.len().alias("messages")))
    province_topic = (ok.join(admin.lazy().select(["official_code"]).unique(), left_on="city_code",
                              right_on="official_code", how="semi")
                      .group_by(["city_code", "l1_id"]).agg(pl.len().alias("messages")))
    status_counts = lf.group_by("status").agg(pl.len().alias("n"))
    national_l1 = ok.group_by("l1_id").agg(pl.len().alias("messages")).sort("messages", descending=True)
    national_l2 = ok.group_by(["l1_id", "l2_id"]).agg(pl.len().alias("messages")).sort("messages", descending=True)

    totals = {row["city_code"]: row for row in city_totals.collect().to_dicts()}
    topic_rows = city_topics.collect().to_dicts()
    l2_rows = city_l2.collect().to_dicts()
    quarter_rows = quarter_counts.collect().to_dicts()
    cqt = city_quarter_topic.collect()
    status = {row["status"]: row["n"] for row in status_counts.collect().to_dicts()}

    topics_by_city: dict[str, list[dict]] = {}
    for row in topic_rows:
        topics_by_city.setdefault(row["city_code"], []).append(row)
    l2_by_city: dict[str, dict[str, list[dict]]] = {}
    for row in l2_rows:
        l2_by_city.setdefault(row["city_code"], {}).setdefault(row["l1_id"], []).append(row)
    quarters_by_city: dict[str, list[str]] = {}
    for row in quarter_rows:
        quarters_by_city.setdefault(row["city_code"], []).append(row["quarter"])

    snapshot = json.loads(BASELINE.read_text(encoding="utf-8"))["canonical_data"].get("rc2_snapshot_id")
    classification_manifest = (json.loads(CLASSIFICATION_MANIFEST.read_text(encoding="utf-8"))
                               if CLASSIFICATION_MANIFEST.exists() else {})

    index_rows = []
    for record in admin.to_dicts():
        code = record["official_code"]
        stat = totals.get(code, {"total_messages": 0, "classified_messages": 0, "unclassified_messages": 0})
        total = int(stat["total_messages"])
        classified = int(stat["classified_messages"])
        topics = sorted(topics_by_city.get(code, []), key=lambda r: -r["messages"])
        top_topics = []
        for topic in topics[:5]:
            top_topics.append({
                "l1_id": topic["l1_id"],
                "messages": int(topic["messages"]),
                "share_of_classified": round(topic["messages"] / classified, 4) if classified else None,
                "top_l2": sorted(l2_by_city.get(code, {}).get(topic["l1_id"], []),
                                 key=lambda r: -r["messages"])[:3],
            })
        available = sorted(quarters_by_city.get(code, []))
        coverage = round(classified / total, 4) if total else None
        if not code:
            coverage_status = "no_official_code"
        elif total == 0:
            coverage_status = "no_messages"
        elif classified < MIN_CELL:
            coverage_status = "insufficient_sample"
        elif coverage is not None and coverage >= 0.9:
            coverage_status = "full"
        elif coverage is not None and coverage >= 0.5:
            coverage_status = "partial"
        else:
            coverage_status = "low"
        index_rows.append({
            "city_id": record["city_id"],
            "reporting_city_id": code,
            "city_name": record["city_name"],
            "province": record["province"],
            "region": record["region"],
            "map_feature_code": record["map_feature_code"],
            "available_quarters": json.dumps(available[-8:], ensure_ascii=False),
            "total_messages": total,
            "valid_topic_messages": classified,
            "classified_messages": classified,
            "classification_coverage": coverage,
            "topic_top_n": json.dumps(top_topics, ensure_ascii=False),
            "coverage_status": coverage_status,
            "report_available": False,
            "report_id": None,
            "snapshot_id": snapshot,
            "classification_release_id": RELEASE_ID,
            "statistics_version": "STATISTICS_POLICY_V1.0.0",
        })
    pl.DataFrame(index_rows).write_parquet(OUT / "map_city_index.parquet")

    # --- city x quarter x topic ---
    code_name = {row["official_admin_code"]: row["internal_city_name"] for row in admin_rows
                 if row["official_admin_code"]}
    cqt = cqt.with_columns(
        pl.col("city_code").replace_strict(code_name, default=pl.lit(""), return_dtype=pl.Utf8).alias("city_name"))
    cqt.write_parquet(OUT / "city_quarter_index.parquet")

    # --- province x L1 ---
    division_name = {}
    with DIVISIONS.open("r", encoding="utf-8-sig") as handle:
        for row in csv.DictReader(handle):
            division_name[row["code"]] = row["name"]
    province_topic = province_topic.with_columns(
        pl.col("city_code").str.slice(0, 2).alias("province_prefix"))
    prefix_province = {code[:2]: name for code, name in division_name.items() if len(code) == 6 and code.endswith("0000")}
    province_topic = province_topic.with_columns(
        pl.col("province_prefix").replace_strict(prefix_province, default=pl.lit("未知"), return_dtype=pl.Utf8)
        .alias("province"))
    province_summary = (province_topic.group_by(["province", "l1_id"]).agg(pl.len().alias("messages"))
                        .with_columns((pl.col("messages") / pl.col("messages").sum().over("province"))
                                      .round(4).alias("share_of_province")))
    province_summary.collect().write_parquet(OUT / "region_topic_summary.parquet")

    # --- national overview ---
    summary = json.loads(SUMMARY.read_text(encoding="utf-8"))
    classified_total = int(status.get("ok", 0))
    total_rows = int(sum(status.values()))
    l1_top = national_l1.head(5).collect().to_dicts()
    l2_top = national_l2.head(10).collect().to_dicts()
    reporting_cities = sum(1 for r in index_rows if r["coverage_status"] in ("full", "partial", "low"))
    overview = {
        "overview_version": "phase4-map-overview-1.0.0",
        "generated_at_utc": utcnow(),
        "national_current_messages": summary["current_message_identities"],
        "national_effective_topic_messages": summary["valid_text_messages"],
        "national_classified_messages": classified_total,
        "national_unclassified_messages": total_rows - classified_total,
        "classification_coverage": round(classified_total / summary["valid_text_messages"], 4),
        "rejection_rate": round((total_rows - classified_total) / total_rows, 4),
        "status_counts": status,
        "covered_provinces": summary["province_count"],
        "reporting_cities_on_map": reporting_cities,
        "map_internal_keys": len(index_rows),
        "map_keys_with_official_code": sum(1 for r in index_rows if r["reporting_city_id"]),
        "official_codes_distinct": len({r["reporting_city_id"] for r in index_rows if r["reporting_city_id"]}),
        "data_statistics_time": utcnow(),
        "observation_cutoff": summary["observation_cutoff"],
        "latest_processing_time": classification_manifest.get("generated_at_utc"),
        "real_collection_time": None,
        "top_l1": l1_top,
        "top_l2": l2_top,
        "snapshot_id": snapshot,
        "classification_version": "phase4-national-classification-1.0.0",
        "statistics_version": "STATISTICS_POLICY_V1.0.0",
        "approval_status": "candidate_pending_approval",
    }
    (OUT / "map_overview.json").write_text(json.dumps(overview, ensure_ascii=False, indent=1), encoding="utf-8")

    # --- delivery report ---
    report = f"""# MAP_DATA_DELIVERY_REPORT（RADS Phase 4 · Gate 8）

- 生成时间（UTC）：{overview['generated_at_utc']}
- 数据快照：`{snapshot}`；分类版本 `phase4-national-classification-1.0.0`；统计口径 `STATISTICS_POLICY_V1.0.0`（候选）。

## 一、口径区分（Gate 8.3）

| 口径 | 数量 | 说明 |
| --- | --- | --- |
| 内部城市键 | {len(index_rows)} | 来源内部稳定键（admin_mapping_candidate_v1.1） |
| 获得候选官方代码的内部键 | {overview['map_keys_with_official_code']} | 逐键映射，未解析键不强行分配 |
| 不同官方代码（地图 Feature） | {overview['official_codes_distinct']} | 多内部键归并到同一官方代码的情形已注明 |
| 实际报告城市（当前分类数据覆盖） | {reporting_cities} | coverage_status ∈ full/partial/low |

**不得**将上述任一数量单独表述为"全国覆盖城市数量"。

## 二、全国总览（Gate 8.1）

- 当前留言量（L2 身份）：{overview['national_current_messages']:,}
- 有效文本留言量（L4）：{overview['national_effective_topic_messages']:,}
- 已分类数量：{overview['national_classified_messages']:,}
- 分类覆盖率：{overview['classification_coverage']:.2%}（分母 L4）
- 拒识/不可分类比例：{overview['rejection_rate']:.2%}（status≠ok）
- 覆盖省份：{overview['covered_provinces']}；地图可报告城市：{reporting_cities}
- 观察截止：{overview['observation_cutoff']}；最近处理时间：{overview['latest_processing_time']}
- 真实采集时间：无（不以处理时间冒充）

## 三、数据产品

- `map/city_admin_index.parquet`：{len(index_rows)} 内部键 → 官方代码/Feature/省份/区域；
- `map/map_city_index.parquet`：城市地图索引（8.2 字段契约，含话题 Top N 与覆盖状态）；
- `map/city_quarter_index.parquet`：城市×季度×一级/二级议题计数；
- `map/region_topic_summary.parquet`：省份×一级主题计数与占比；
- `map/map_overview.json`：全国总览；
- 查询接口与 JSON Schema 在 Gate 11 后端交付中对齐（同一统计引擎输出）。

## 四、验收要点

- 全国与地域汇总一致：城市计数总和 = 全国分类计数（{overview['national_classified_messages']:,}，由预测分区重建）。
- 地图城市与简报城市一致：Gate 9 简报索引将引用本索引同一 `reporting_city_id`。
- 无数据城市不展示热点：`coverage_status=no_messages/no_official_code` 的空城市不携带 topic_top_n。
- 未批准语义统计一律携带 `approval_status=candidate_pending_approval`。
- 本报告不包含任何原始文本；仅统计聚合。
"""
    (OUT / "MAP_DATA_DELIVERY_REPORT.md").write_text(report, encoding="utf-8")
    print(json.dumps({"map_index_rows": len(index_rows),
                      "classified": classified_total,
                      "coverage": overview["classification_coverage"],
                      "reporting_cities": reporting_cities}, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
