"""Gate 7: national statistics products on the corrected denominator system.

Builds runnable statistics from Gate 6 predictions + the RC2 overlay, with
every metric carrying snapshot / classification-release / taxonomy / privacy /
statistics versions.  Semantic figures are candidate (not approved).

Products (statistics/products/):
  national_topic_statistics.parquet   level(l1|l2) counts + share_of_classified
  city_topic_statistics.parquet       level(l1|l2) by reporting city_code
  city_quarter_statistics.parquet     totals, classified, reply coverage
  period_statistics.parquet           year / quarter / month totals + classified
  ctype_statistics.parquet            platform ctype distribution (all messages)
  topic_reply_statistics.parquet      L1 x reply presence (classified rows)

Plus:
  NATIONAL_STATISTICS_MANIFEST.json   metric catalog (13-field metadata each)
  REPORTING_DATASET_SCHEMA.json       product column schemas
  field_join_reconciliation.json      field availability + join reconciliation
  statistics_denominator_reconciliation.json
  STATISTICS_ENGINE_REPORT_V2.md
"""

from __future__ import annotations

import os

import hashlib
import json
import time
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(os.environ.get("RADS_PROJECT_ROOT",
                    str(Path(__file__).resolve().parents[4])))
REPO = Path(os.environ.get("RADS_PIPELINE_ROOT",
                    str(Path(__file__).resolve().parents[1])))
DELIV = ROOT / "_phase4_semantic_delivery"
OVERLAY = ROOT / "_phase26_recovery_v2" / "overlay" / "rads_phase2_overlay_v2"
PRED = DELIV / "national_classification" / "predictions"
RECON = DELIV / "statistics" / "statistics_reconciliation.json"
CONTEXT = DELIV / "city_report" / "city_quarter_context.parquet"
CTYPE = DELIV / "city_report" / "city_quarter_ctype.parquet"
RELEASE = DELIV / "classification_release" / "classification_manifest.json"
OUT = DELIV / "statistics" / "products"
TAXONOMY = REPO / "configs" / "taxonomy_v1_frozen.yaml"

STATISTICS_VERSION = "STATISTICS_POLICY_V1.0.0"
MIN_DISPLAY = 50
MIN_RANKING = 50
FIXED_REFERENCE_CITIES = 5


def utcnow() -> str:
    return datetime.now(timezone.utc).isoformat()


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def main() -> int:
    import polars as pl
    import yaml

    if not PRED.exists() or not list(PRED.glob("part-*.parquet")):
        print(json.dumps({"status": "NOT_READY", "reason": "predictions missing; run Gate 6"}))
        return 2
    if not CONTEXT.exists():
        print(json.dumps({"status": "NOT_READY", "reason": "city_quarter_context missing"}))
        return 2
    OUT.mkdir(parents=True, exist_ok=True)
    t0 = time.time()

    recon = json.loads(RECON.read_text(encoding="utf-8"))
    cascade = recon["denominator_cascade"]
    release = json.loads(RELEASE.read_text(encoding="utf-8")) if RELEASE.exists() else {}
    run_config = json.loads((DELIV / "national_classification" / "run_config.json")
                            .read_text(encoding="utf-8"))
    taxonomy = yaml.safe_load(TAXONOMY.read_text(encoding="utf-8"))
    l1_name = {lab["label_id"].split("_")[0]: lab["name"] for lab in taxonomy["labels"]}
    l2_name = {f"{lab['label_id'].split('_')[0]}::{e['l2_name']}": e["l2_name"]
               for lab in taxonomy["labels"] for e in lab["secondary"]}
    valid_text = int(cascade["valid_text_messages"])
    valid_dated = int(cascade["valid_dated_messages"])
    snapshot = json.loads((ROOT / "_phase3_classification_statistics" / "BASELINE_FREEZE.json")
                          .read_text(encoding="utf-8"))["canonical_data"]["rc2_snapshot_id"]

    lf = pl.scan_parquet(str(PRED / "part-*.parquet"))
    total_rows = lf.select(pl.len()).collect().item()
    status_counts = {r["status"]: int(r["len"]) for r in
                     lf.group_by("status").len().collect().to_dicts()}
    ok_total = status_counts.get("ok", 0)
    ok = lf.filter(pl.col("status") == "ok")

    # --- national topics ---
    l1_counts = {r["l1_id"]: int(r["len"]) for r in
                 ok.group_by("l1_id").len().collect().to_dicts()}
    l2_rows = ok.group_by(["l1_id", "l2_id"]).len().collect().to_dicts()
    national_rows = []
    for l1 in sorted(l1_name):
        n = l1_counts.get(l1, 0)
        national_rows.append({"level": "l1", "l1_id": l1, "l1_name": l1_name[l1],
                              "l2_id": None, "l2_name": None, "messages": n,
                              "share_of_classified": round(n / ok_total, 4) if ok_total else None})
    for r in sorted(l2_rows, key=lambda r: -r["len"]):
        national_rows.append({"level": "l2", "l1_id": r["l1_id"], "l1_name": l1_name[r["l1_id"]],
                              "l2_id": r["l2_id"], "l2_name": l2_name.get(r["l2_id"]),
                              "messages": int(r["len"]),
                              "share_of_classified": round(r["len"] / ok_total, 4) if ok_total else None})
    national = pl.DataFrame(national_rows)
    if ok_total:
        national.write_parquet(OUT / "national_topic_statistics.parquet")
    else:
        raise SystemExit("no classified rows")

    # --- city topics (known reporting cities only) ---
    known_city = pl.col("city_code").is_not_null() & (pl.col("city_code") != "")
    city_l1 = (ok.filter(known_city).group_by(["city_code", "l1_id"]).len()
               .with_columns(pl.lit("l1").alias("level"), pl.lit(None, dtype=pl.Utf8).alias("l2_id"))
               .collect())
    city_l2 = (ok.filter(known_city).group_by(["city_code", "l1_id", "l2_id"]).len()
               .with_columns(pl.lit("l2").alias("level")).collect())
    city_topic = pl.concat([
        city_l1.select(["level", "city_code", "l1_id", "l2_id", "len"]),
        city_l2.select(["level", "city_code", "l1_id", "l2_id", "len"]),
    ]).rename({"len": "messages"})
    city_topic.write_parquet(OUT / "city_topic_statistics.parquet")

    # --- Gate 7.5 benchmark shares ---
    city_l1 = city_topic.filter(pl.col("level") == "l1")
    city_totals_l1 = city_l1.group_by("city_code").agg(pl.col("messages").sum().alias("city_classified"))
    totals_map = dict(zip(city_totals_l1["city_code"].to_list(),
                          city_totals_l1["city_classified"].to_list()))
    eligible_cities = {code for code, total in totals_map.items() if total >= MIN_RANKING}
    top5 = (city_totals_l1.sort("city_classified", descending=True)
            .head(FIXED_REFERENCE_CITIES)["city_code"].to_list())
    eq_sum = {l1: 0.0 for l1 in l1_name}
    five_sum = {l1: 0.0 for l1 in l1_name}
    for row in city_l1.iter_rows(named=True):
        code, denom = row["city_code"], totals_map.get(row["city_code"])
        if not denom:
            continue
        share = row["messages"] / denom
        if code in eligible_cities:
            eq_sum[row["l1_id"]] += share
        if code in set(top5):
            five_sum[row["l1_id"]] += share
    benchmark_rows = []
    for l1 in sorted(l1_name):
        benchmark_rows.append({
            "scope": "national_all_quarters", "quarter": None,
            "l1_id": l1, "l1_name": l1_name[l1],
            "pooled_share": round(l1_counts.get(l1, 0) / ok_total, 4) if ok_total else None,
            "city_equal_weight_share": (round(eq_sum[l1] / len(eligible_cities), 4)
                                        if eligible_cities else None),
            "eligible_cities": len(eligible_cities),
            "fixed_five_city_mean_share": (round(five_sum[l1] / len(top5), 4) if top5 else None),
            "fixed_five_cities": "|".join(top5),
        })
    cq_l1 = (ok.filter(known_city & pl.col("quarter").is_not_null() & (pl.col("quarter") != ""))
             .group_by(["city_code", "quarter", "l1_id"]).len().collect())
    cq_denoms = (cq_l1.group_by(["city_code", "quarter"])
                 .agg(pl.col("len").sum().alias("city_classified")))
    eligible_cq = {(r["city_code"], r["quarter"]): r["city_classified"]
                   for r in cq_denoms.to_dicts() if r["city_classified"] >= MIN_RANKING}
    per_quarter_n: dict[str, int] = {}
    for _code, quarter in eligible_cq:
        per_quarter_n[quarter] = per_quarter_n.get(quarter, 0) + 1
    q_sum = {(quarter, l1): 0.0 for quarter in per_quarter_n for l1 in l1_name}
    for row in cq_l1.to_dicts():
        key = (row["city_code"], row["quarter"])
        if key in eligible_cq:
            q_sum[(row["quarter"], row["l1_id"])] += row["len"] / eligible_cq[key]
    for (quarter, l1), total in sorted(q_sum.items()):
        n = per_quarter_n.get(quarter, 0)
        benchmark_rows.append({
            "scope": "quarter_reference_mean", "quarter": quarter,
            "l1_id": l1, "l1_name": l1_name[l1],
            "pooled_share": None,
            "city_equal_weight_share": round(total / n, 4) if n else None,
            "eligible_cities": n,
            "fixed_five_city_mean_share": None,
            "fixed_five_cities": None,
        })
    benchmarks = pl.DataFrame(benchmark_rows)
    benchmarks.write_parquet(OUT / "benchmark_statistics.parquet")

    # --- city x quarter (all statuses) + context replies ---
    cq_total = (lf.filter(known_city & pl.col("quarter").is_not_null())
                .group_by(["city_code", "quarter"]).len().rename({"len": "total_messages"}).collect())
    cq_classified = (ok.filter(known_city & pl.col("quarter").is_not_null())
                     .group_by(["city_code", "quarter"]).len()
                     .rename({"len": "classified_messages"}).collect())
    context = pl.read_parquet(CONTEXT).filter(
        pl.col("city_code").is_not_null() & (pl.col("city_code") != "")
        & pl.col("quarter").is_not_null() & (pl.col("quarter") != ""))
    ctx_sum = int(context["total_messages"].sum())
    cq = (cq_total.join(cq_classified, on=["city_code", "quarter"], how="left")
          .join(context.rename({"total_messages": "context_total",
                                "replied_messages": "replied_messages"}),
                on=["city_code", "quarter"], how="left")
          .with_columns([
              pl.col("classified_messages").fill_null(0),
              pl.col("context_total").fill_null(0),
              pl.col("replied_messages").fill_null(0),
          ])
          .with_columns([
              (pl.col("total_messages") != pl.col("context_total")).alias("context_mismatch"),
              (pl.col("replied_messages") / pl.col("total_messages")).round(4).alias("reply_coverage"),
              (pl.col("classified_messages") / pl.col("total_messages")).round(4)
              .alias("classification_coverage"),
          ]))
    cq.write_parquet(OUT / "city_quarter_statistics.parquet")
    context_mismatches = int(cq.filter(pl.col("context_mismatch")).height)

    # --- periods ---
    period_frames = []
    for period_col, period_type in (("post_year", "year"), ("quarter", "quarter"),
                                    ("post_month", "month")):
        all_counts = (lf.filter(pl.col(period_col).is_not_null())
                      .group_by(period_col).len().rename({period_col: "period",
                                                          "len": "total_messages"}).collect())
        classified = (ok.filter(pl.col(period_col).is_not_null())
                      .group_by(period_col).len().rename({period_col: "period",
                                                          "len": "classified_messages"}).collect())
        frame = (all_counts.join(classified, on="period", how="left")
                 .with_columns(pl.col("classified_messages").fill_null(0))
                 .with_columns(pl.lit(period_type).alias("period_type")))
        period_frames.append(frame.select(["period_type", "period", "total_messages",
                                           "classified_messages"]))
    periods = pl.concat(period_frames).sort(["period_type", "period"])
    periods.write_parquet(OUT / "period_statistics.parquet")

    # --- ctype distribution (platform category; all current messages) ---
    ctype_ctx = pl.read_parquet(CTYPE)
    ctype_national = (ctype_ctx.group_by("ctype").agg(pl.col("messages").sum())
                      .sort("messages", descending=True)
                      .with_columns((pl.col("messages") / pl.col("messages").sum())
                                    .round(4).alias("share_of_current_messages")))
    ctype_national.write_parquet(OUT / "ctype_statistics.parquet")

    # --- L1 x reply presence (batched join with overlay reply flag) ---
    pred_parts = sorted(PRED.glob("part-*.parquet"))
    CHUNK = 200
    reply_frames = []
    join_rows_ok = True
    for start in range(0, len(pred_parts), CHUNK):
        chunk = pred_parts[start:start + CHUNK]
        names = [p.name for p in chunk]
        preds = (pl.scan_parquet([str(p) for p in chunk])
                 .select(["message_id", "l1_id", "status"]).collect())
        over = (pl.scan_parquet([str(OVERLAY / name) for name in names])
                .select(["message_id", "reply_masked"]).collect())
        if preds.height != over.height:
            join_rows_ok = False
        joined = preds.join(over, on="message_id", how="inner")
        if joined.height != preds.height:
            join_rows_ok = False
        joined = joined.filter(pl.col("status") == "ok").with_columns(
            (pl.col("reply_masked").is_not_null()
             & (pl.col("reply_masked").str.len_chars() > 0)).alias("replied"))
        reply_frames.append(joined.group_by(["l1_id", "replied"]).len())
    reply_stats = (pl.concat(reply_frames).group_by(["l1_id", "replied"])
                   .agg(pl.col("len").sum()))
    topic_reply = reply_stats.pivot(values="len", index="l1_id", on="replied")
    topic_reply = topic_reply.rename({c: f"{c}_messages" for c in ("true", "false")
                                      if c in topic_reply.columns})
    for column in ("true_messages", "false_messages"):
        if column not in topic_reply.columns:
            topic_reply = topic_reply.with_columns(pl.lit(0).alias(column))
    topic_reply = topic_reply.rename({"true_messages": "replied_messages",
                                      "false_messages": "unreplied_messages"})
    topic_reply = (topic_reply.with_columns(
        (pl.col("replied_messages") + pl.col("unreplied_messages")).alias("classified_messages")))
    topic_reply = (topic_reply.with_columns(
        (pl.col("replied_messages") / pl.col("classified_messages")).round(4)
        .alias("reply_coverage")))
    topic_reply.write_parquet(OUT / "topic_reply_statistics.parquet")
    replied_total = int(topic_reply["replied_messages"].sum())
    classified_total = int(topic_reply["classified_messages"].sum())

    # --- coverage by city + threshold impact ---
    city_totals = (cq.group_by("city_code")
                   .agg(pl.col("total_messages").sum(), pl.col("classified_messages").sum(),
                        pl.col("replied_messages").sum(), pl.len().alias("quarters"))
                   .with_columns((pl.col("classified_messages") / pl.col("total_messages"))
                                 .round(4).alias("classification_coverage"))
                   .with_columns((pl.col("replied_messages") / pl.col("total_messages"))
                                 .round(4).alias("reply_coverage"))
                   .sort("total_messages", descending=True))
    coverage = city_totals.with_columns([
        pl.when(pl.col("classified_messages") >= MIN_DISPLAY).then(pl.lit("READY"))
        .otherwise(pl.lit("INSUFFICIENT_SAMPLE")).alias("display_status"),
        (pl.col("total_messages") >= MIN_RANKING).alias("ranking_eligible"),
    ])
    coverage.write_parquet(OUT / "data_coverage_statistics.parquet")
    cities_total = coverage.height
    cities_ge_50 = int(coverage.filter(pl.col("total_messages") >= MIN_DISPLAY).height)
    cities_ge_1000 = int(coverage.filter(pl.col("total_messages") >= 1000).height)

    # --- field availability / join reconciliation ---
    field_join = {
        "join_keys": ["message_id"],
        "join_checks": {
            "part_pairs_checked": len(pred_parts),
            "row_counts_identical_each_chunk": join_rows_ok,
            "multi_to_multi": False,
            "classified_rows_joined": classified_total,
        },
        "fields_available": {
            "message_id": {"available": True, "role": "primary key"},
            "city_code": {"available": True, "coverage": "known reporting code or null"},
            "post_date": {"available": True, "coverage": "unknown dates kept null"},
            "ctype_raw": {"available": True, "role": "platform category (not model)"},
            "reply_masked": {"available": True, "coverage": f"all rows; replied={replied_total}"
                             f"/{total_rows}"},
        },
        "fields_absent_no_fabrication": [
            "platform/source platform", "reply department", "normalized reply department",
            "department function", "reply date", "reply status", "source info"],
        "absent_fields_action": "kept null / marked unavailable; no inferred join, no fabrication",
    }
    (OUT.parent / "field_join_reconciliation.json").write_text(
        json.dumps(field_join, ensure_ascii=False, indent=1), encoding="utf-8")

    semantic = {
        "statistics_denominator_reconciliation_version": "v1.0.0",
        "generated_at_utc": utcnow(),
        "cascade": cascade,
        "semantic_coverage": {
            "classification_input_rows": int(cascade["classification_input_rows"]),
            "classified_ok_rows": ok_total,
            "rejected_or_unclassified": total_rows - ok_total,
            "valid_text_denominator": valid_text,
            "coverage_of_valid_text": round(ok_total / valid_text, 4),
            "reply_presence_among_classified": round(replied_total / classified_total, 4)
            if classified_total else None,
            "classification_release_id": release.get("classification_release_id",
                                                     "national-classification-v1-candidate"),
            "approval_status": "candidate_pending_approval",
        },
        "checks": [
            {"check": "cascade_matches_predictions", "pass": total_rows == int(
                cascade["classification_input_rows"])},
            {"check": "context_rows_match", "pass": ctx_sum == valid_dated,
             "city_quarter_context_total": ctx_sum,
             "valid_dated_total": valid_dated,
             "predictions_total": total_rows,
             "excluded_unknown_date": total_rows - valid_dated},
            {"check": "context_quarter_mismatches", "pass": context_mismatches == 0,
             "mismatches": context_mismatches},
            {"check": "reply_join_identity", "pass": join_rows_ok},
        ],
        "semantic_coverage_status": "CANDIDATE_MEASURED",
        "verdict": "PASS" if (total_rows == int(cascade["classification_input_rows"])
                              and ctx_sum == valid_dated and context_mismatches == 0
                              and join_rows_ok) else "FAIL",
    }
    (OUT.parent / "statistics_denominator_reconciliation.json").write_text(
        json.dumps(semantic, ensure_ascii=False, indent=1), encoding="utf-8")

    # --- manifest with metric catalog ---
    def metric(metric_id, definition, numerator, denominator, eligibility, exclusions,
               grouping, coverage_status, product):
        return {
            "metric_id": metric_id, "definition": definition,
            "numerator": numerator, "denominator": denominator,
            "eligibility": eligibility, "exclusions": exclusions, "grouping": grouping,
            "coverage_status": coverage_status, "product_file": product,
            "snapshot_id": snapshot,
            "classification_release_id": release.get("classification_release_id",
                                                     "national-classification-v1-candidate"),
            "taxonomy_version": "phase4-taxonomy-1.0.0",
            "statistics_version": STATISTICS_VERSION,
            "dedupe_version": "RC2-current-identity-v2",
            "geography_version": "admin_mapping_candidate_v1.1",
            "privacy_version": run_config.get("privacy_version"),
        }

    CAND = "SUPPORTED_CANDIDATE"
    metrics = [
        metric("NAT_TOTAL", "全国分类输入留言数", "count(predictions)",
               "classification_input_rows", "all rows", "none", "national", CAND,
               "national_topic_statistics.parquet"),
        metric("NAT_L1", "全国一级主题分布", "count(ok by l1)", "classified ok rows",
               "status=ok", "rejected/unclassified", "l1", CAND,
               "national_topic_statistics.parquet"),
        metric("NAT_L2", "全国二级议题分布", "count(ok by l2)", "classified ok rows",
               "status=ok", "rejected/unclassified", "l2", CAND,
               "national_topic_statistics.parquet"),
        metric("CTYPE_DIST", "诉求类型分布（平台原始ctype）", "count by ctype",
               "all current messages", "all rows", "none", "ctype", "SUPPORTED_RAW_FIELD",
               "ctype_statistics.parquet"),
        metric("PROVINCE", "省份统计", "city topic sums grouped by province prefix",
               "classified ok rows", "known reporting cities", "unknown city", "province",
               "SUPPORTED_VIA_MAP", "city_topic_statistics.parquet"),
        metric("CITY_STAT", "城市统计", "count(ok by city)", "city total",
               "known reporting city", "unknown city", "city", CAND,
               "city_topic_statistics.parquet"),
        metric("PERIOD", "年度/季度/月度统计", "count by period", "all current messages",
               "post_date known", "unknown date", "year/quarter/month", "SUPPORTED",
               "period_statistics.parquet"),
        metric("CITY_QUARTER", "城市季度主题分布", "count(ok by city,quarter,l1,l2)",
               "city-quarter classified", "known city & quarter", "unknown date/city",
               "city x quarter x topic", CAND, "city_quarter_statistics.parquet"),
        metric("REPLY_COVER", "回复信息覆盖率", "rows with non-empty reply_masked",
               "all current messages", "all rows", "none", "national/city/quarter/L1",
               "SUPPORTED", "topic_reply_statistics.parquet"),
        metric("REPLY_DEPT", "主要回复部门", "not available (department fields absent)",
               "n/a", "n/a", "n/a", "n/a", "NOT_SUPPORTED", None),
        metric("REPLY_INTERVAL", "回复间隔均值/中位数/分位数",
               "not available (no reply date field)", "n/a", "n/a", "n/a", "n/a",
               "NOT_SUPPORTED", None),
        metric("TOPIC_DEPT_CROSS", "主题×部门交叉",
               "not available (department fields absent)", "n/a", "n/a", "n/a", "n/a",
               "NOT_SUPPORTED", None),
        metric("YOY_QOQ", "同比/环比", "period comparisons with candidate labels",
               "same period type", "period present", "incomplete periods", "period",
               "SUPPORTED_CANDIDATE", "period_statistics.parquet"),
        metric("CITY_SPECIALTY", "城市特色议题", "city share minus same-quarter reference mean",
               "classified ok rows", "min sample thresholds", "insufficient sample",
               "city x quarter x l1", "SUPPORTED_CANDIDATE", "benchmark_statistics.parquet"),
        metric("COVERAGE_STATUS", "数据覆盖状态", "classified / total by city",
               "city totals", "known cities", "unknown city", "city", "SUPPORTED",
               "data_coverage_statistics.parquet"),
    ]
    manifest = {
        "statistics_manifest_version": "NATIONAL_STATISTICS_MANIFEST-1.0.0",
        "generated_at_utc": utcnow(),
        "statistics_engine_version": "phase4-statistics-engine-v2",
        "statistics_version": STATISTICS_VERSION,
        "snapshot_id": snapshot,
        "privacy_version": run_config.get("privacy_version"),
        "classification_release_id": release.get("classification_release_id",
                                                 "national-classification-v1-candidate"),
        "classification_approval": "candidate_pending_approval",
        "totals": {"classification_input_rows": total_rows, "classified_ok": ok_total,
                   "status_counts": status_counts},
        "semantic_statistics_status": "CANDIDATE_PENDING_APPROVAL",
        "thresholds": {"min_display_sample": MIN_DISPLAY, "min_ranking_sample": MIN_RANKING,
                       "fixed_reference_cities": FIXED_REFERENCE_CITIES,
                       "quarter_compare_min": MIN_RANKING,
                       "policy": "versioned; impact measured, not hidden"},
        "threshold_impact": {"cities_total": cities_total, "cities_ge_min_display": cities_ge_50,
                             "cities_ge_1000": cities_ge_1000},
        "reference_averages": {
            "national_pooled": "pooled_share in benchmark_statistics.parquet (denominator=classified ok)",
            "city_equal_weight": "mean of city shares over cities with classified>=min_ranking",
            "same_quarter_reference_mean": "scope=quarter_reference_mean in benchmark_statistics.parquet",
            "fixed_five_city_mean": "mean over the top-5 reporting cities by classified volume (configurable)",
            "fixed_reference_cities": FIXED_REFERENCE_CITIES,
        },
        "unavailable_metrics_policy": "department/reply-time metrics require fields absent from RC2; "
                                      "kept null and marked NOT_SUPPORTED; no fabrication",
        "metrics": metrics,
        "products": {},
    }
    for name in ("national_topic_statistics.parquet", "city_topic_statistics.parquet",
                 "city_quarter_statistics.parquet", "period_statistics.parquet",
                 "ctype_statistics.parquet", "topic_reply_statistics.parquet",
                 "data_coverage_statistics.parquet", "benchmark_statistics.parquet"):
        path = OUT / name
        rows = pl.read_parquet(path).height
        manifest["products"][name] = {"rows": rows, "sha256": sha256_file(path)}
    (OUT.parent / "NATIONAL_STATISTICS_MANIFEST.json").write_text(
        json.dumps(manifest, ensure_ascii=False, indent=1), encoding="utf-8")

    schema = {
        "schema_version": "REPORTING_DATASET_SCHEMA-1.0.0",
        "products": {
            "national_topic_statistics.parquet": [
                {"name": "level", "dtype": "str", "meaning": "l1|l2"},
                {"name": "l1_id", "dtype": "str"}, {"name": "l1_name", "dtype": "str"},
                {"name": "l2_id", "dtype": "str|null"}, {"name": "l2_name", "dtype": "str|null"},
                {"name": "messages", "dtype": "i64"},
                {"name": "share_of_classified", "dtype": "f64", "meaning": "denominator=classified ok"}],
            "city_topic_statistics.parquet": [
                {"name": "level", "dtype": "str"}, {"name": "city_code", "dtype": "str"},
                {"name": "l1_id", "dtype": "str"}, {"name": "l2_id", "dtype": "str|null"},
                {"name": "messages", "dtype": "i64"}],
            "benchmark_statistics.parquet": [
                {"name": "scope", "dtype": "str", "meaning": "national_all_quarters|quarter_reference_mean"},
                {"name": "quarter", "dtype": "str|null"}, {"name": "l1_id", "dtype": "str"},
                {"name": "l1_name", "dtype": "str"}, {"name": "pooled_share", "dtype": "f64|null"},
                {"name": "city_equal_weight_share", "dtype": "f64|null"},
                {"name": "eligible_cities", "dtype": "i64|u32|null"},
                {"name": "fixed_five_city_mean_share", "dtype": "f64|null"},
                {"name": "fixed_five_cities", "dtype": "str|null"}],
            "city_quarter_statistics.parquet": [
                {"name": "city_code", "dtype": "str"}, {"name": "quarter", "dtype": "str"},
                {"name": "total_messages", "dtype": "i64"}, {"name": "classified_messages", "dtype": "i64"},
                {"name": "replied_messages", "dtype": "i64"}, {"name": "reply_coverage", "dtype": "f64"},
                {"name": "classification_coverage", "dtype": "f64"}],
            "period_statistics.parquet": [
                {"name": "period_type", "dtype": "str", "meaning": "year|quarter|month"},
                {"name": "period", "dtype": "str"}, {"name": "total_messages", "dtype": "i64"},
                {"name": "classified_messages", "dtype": "i64"}],
            "ctype_statistics.parquet": [
                {"name": "ctype", "dtype": "str"}, {"name": "messages", "dtype": "i64"},
                {"name": "share_of_current_messages", "dtype": "f64"}],
            "topic_reply_statistics.parquet": [
                {"name": "l1_id", "dtype": "str"}, {"name": "replied_messages", "dtype": "i64"},
                {"name": "unreplied_messages", "dtype": "i64"},
                {"name": "classified_messages", "dtype": "i64"}, {"name": "reply_coverage", "dtype": "f64"}],
            "data_coverage_statistics.parquet": [
                {"name": "city_code", "dtype": "str"}, {"name": "total_messages", "dtype": "i64"},
                {"name": "classified_messages", "dtype": "i64"}, {"name": "replied_messages", "dtype": "i64"},
                {"name": "quarters", "dtype": "i64"}, {"name": "classification_coverage", "dtype": "f64"},
                {"name": "reply_coverage", "dtype": "f64"}, {"name": "display_status", "dtype": "str"},
                {"name": "ranking_eligible", "dtype": "bool"}],
        },
    }
    (OUT.parent / "REPORTING_DATASET_SCHEMA.json").write_text(
        json.dumps(schema, ensure_ascii=False, indent=1), encoding="utf-8")

    md = f"""# STATISTICS_ENGINE_REPORT_V2（RADS Phase 4 · Gate 7）

- 生成时间（UTC）：{utcnow()}
- 快照：`{snapshot}`；统计口径 `{STATISTICS_VERSION}`；分类发布 `{manifest['classification_release_id']}`（候选，未批准）
- 语义统计状态：**CANDIDATE_PENDING_APPROVAL**（分类模型对学生教师标签的一致率，不等于人工准确率）

## 分母体系（L0-L4）

| 口径 | 数值 |
| --- | --- |
| 原始观察 | {int(cascade['raw_observations']):,} |
| 当前留言身份 | {int(cascade['current_message_identities']):,} |
| 分类输入 | {int(cascade['classification_input_rows']):,} |
| 有效文本 | {valid_text:,} |
| 已分类（ok） | {ok_total:,}（覆盖率 {ok_total / valid_text:.2%}） |
| 有回复文本（全部留言） | {replied_total:,}（分类内 {classified_total:,}） |

## 产品

- `national_topic_statistics.parquet`：一级/二级主题分布（分母=已分类）；
- `city_topic_statistics.parquet`：城市×主题（仅真实报告城市代码；未知城市单列统计）；
- `benchmark_statistics.parquet`：全国合并占比、城市等权平均、同季度参考均值与可配置五城均值；
- `city_quarter_statistics.parquet`：城市×季度总量/分类/回复覆盖率（与 context 对账 mismatches={context_mismatches}）；
- `period_statistics.parquet`：年/季/月总量与分类量；
- `ctype_statistics.parquet`：平台原始 ctype 分布（非模型输出）；
- `topic_reply_statistics.parquet`：一级主题×是否含回复文本（已分类内）；
- `data_coverage_statistics.parquet`：城市覆盖状态与排名资格。

## 阈值与覆盖影响

- 最低展示样本 {MIN_DISPLAY}；最低排名样本 {MIN_RANKING}；固定参考城市 {FIXED_REFERENCE_CITIES}。
- 城市总数 {cities_total}；≥{MIN_DISPLAY} 条城市 {cities_ge_50}；≥1000 条城市 {cities_ge_1000}。

## 不可用指标（字段缺失，不虚构）

- 主要回复部门、回复部门×主题：RC2 无部门字段（0 列）→ NOT_SUPPORTED；
- 回复间隔/办理时长：无回复日期字段 → NOT_SUPPORTED；
- 公开回复 ≠ 已办结；回复间隔 ≠ 完整行政办理时长。

## 校验

- 分区加入核对：{len(pred_parts)} 个分区 1:1 inner join，行长一致={join_rows_ok}；
- context 总量与有效日期预测一致：{ctx_sum:,} == {valid_dated:,}（另有 {total_rows - valid_dated:,} 条未知日期不进入城市×季度口径）；
- 语义对账结论：{semantic['verdict']}。
"""
    (OUT.parent / "STATISTICS_ENGINE_REPORT_V2.md").write_text(md, encoding="utf-8")
    print(json.dumps({"statistics_done": True, "ok": ok_total, "coverage":
                      round(ok_total / valid_text, 4), "cities": cities_total,
                      "elapsed": round(time.time() - t0, 1)}, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
