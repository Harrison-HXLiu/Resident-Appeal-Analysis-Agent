"""Build the unified V3 research fact table.

One row per current identity (``message_id``), never more. V2 label columns are
retained under a ``v2_`` prefix for rollback and comparison; V3 labels are added
under a ``v3_`` prefix. Raw date columns are never overwritten: status codes and
effective columns are derived alongside them.

Geography policy
----------------
``reporting_city_id`` comes only from the verified source-code map. A source code
whose recorded province contradicts the GB/T 2260 prefix of the code itself is
treated as *unverified attribution* and isolated, never guessed from a name.
"""
from __future__ import annotations

import json
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

from . import dates as dt
from .config import Phase42Config
from .geo import (
    UNKNOWN_CITY,
    UNKNOWN_REGION,
    ReportingCityIndex,
    macro_region_from_region,
    province_from_code,
    region_from_province,
)
from .labels import (
    CTYPE_COLUMNS,
    TOPIC_COLUMNS,
    build_label_index,
    consolidate_parts,
    message_id_to_key,
)

FACTS_SOURCE_COLUMNS = [
    "record_id",
    "message_id",
    "source_observation_id",
    "source_file_id",
    "platform_raw",
    "platform_id",
    "platform_name",
    "department_raw",
    "department_normalized",
    "department_id",
    "city_code_source",
    "source_city_name",
    "city_code_official",
    "province_name",
    "official_code_status",
    "identity_key",
    "identity_key_type",
    "version_no",
    "dedupe_reason",
    "post_date",
    "reply_date",
    "reply_interval_days",
    "quarter",
    "post_month",
    "post_year",
    "raw_category",
    "ctype_normalized",
    "quality_flags",
    "privacy_review_status",
    "privacy_version",
    "valid_text",
    "classification_eligible",
    "classification_status",
    "data_quality_status",
    "has_prediction",
    "topic_l1_id",
    "topic_l2_id",
    "model_confidence",
    "model_version",
    "taxonomy_version",
    "classification_run_id",
    "has_v2_prediction",
]

TOPIC_STRING_COLUMNS = ["content_hash", "topic_l1_id", "topic_l2_id", "status", "city_code", "ctype_raw"]
TOPIC_FLOAT_COLUMNS = ["l1_confidence", "l2_confidence", "model_confidence"]

CTYPE_STRING_COLUMNS = ["content_hash", "observed_type", "predicted_type", "status", "city_code", "post_date"]
CTYPE_FLOAT_COLUMNS = ["ctype_confidence"]

UNKNOWN_PROVINCE_TOKENS = {"unknown", "未知", "", "none", "null"}


def _days_to_date32(days: np.ndarray, valid: np.ndarray) -> pa.Array:
    vals = np.nan_to_num(days, nan=0.0).astype(np.int32)
    mask = ~valid
    vals[mask] = 0
    return pa.array(vals, type=pa.date32(), mask=mask)


def _quarter_from_days(days: np.ndarray, valid: np.ndarray) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    safe = np.nan_to_num(days, nan=0.0).astype("int64")
    d = safe.astype("datetime64[D]")
    year = d.astype("datetime64[Y]").astype("int64") + 1970
    month = (d.astype("datetime64[M]").astype("int64") % 12) + 1
    quarter = (month - 1) // 3 + 1
    return year, month, quarter


@dataclass
class BuildCounters:
    rows: int = 0
    rows_with_v3_topic: int = 0
    rows_without_v3_topic: int = 0
    rows_with_v3_ctype: int = 0
    v3_topic_status: dict[str, int] = field(default_factory=dict)
    v3_ctype_status: dict[str, int] = field(default_factory=dict)
    geo_status: dict[str, int] = field(default_factory=dict)
    geo_reporting_city: dict[str, int] = field(default_factory=dict)
    post_status: dict[int, int] = field(default_factory=dict)
    reply_status: dict[int, int] = field(default_factory=dict)
    interval_status: dict[int, int] = field(default_factory=dict)
    interval_valid_v3: int = 0
    interval_positive_only: int = 0
    interval_inconsistent: int = 0
    overlay_city_mismatch: int = 0
    overlay_city_mismatch_examples: list[dict] = field(default_factory=list)
    unknown_geo_rows: int = 0
    unverified_geo_rows: int = 0
    v2_has_prediction: int = 0
    interval_values: list[np.ndarray] = field(default_factory=list)
    interval_positive_values: list[np.ndarray] = field(default_factory=list)

    def bump(self, bucket: dict, key: Any, n: int = 1) -> None:
        bucket[key] = bucket.get(key, 0) + n


def detect_unverified_source_codes(facts_path: Path) -> dict[str, dict]:
    """Find source codes whose recorded province contradicts the code prefix."""
    pf = pq.ParquetFile(facts_path)
    pairs: dict[tuple[str, str], int] = {}
    for batch in pf.iter_batches(batch_size=500_000, columns=["city_code_official", "province_name"]):
        codes = batch.column("city_code_official").to_pylist()
        provinces = batch.column("province_name").to_pylist()
        for code, province in zip(codes, provinces):
            if code is None or str(code) in ("unknown", "UNKNOWN"):
                continue
            pairs[(str(code), str(province) if province is not None else "")] = (
                pairs.get((str(code), str(province) if province is not None else ""), 0) + 1
            )

    conflicts: dict[str, dict] = {}
    for (code, province), n in pairs.items():
        derived = province_from_code(code)
        if derived is None:
            continue
        if province.strip().lower() in UNKNOWN_PROVINCE_TOKENS:
            continue
        if province != derived:
            entry = conflicts.setdefault(
                code, {"code": code, "recorded_province": province, "derived_province": derived, "rows": 0}
            )
            entry["rows"] += n
    return conflicts


def build_facts_v3(cfg: Phase42Config, log=print) -> dict:
    started = time.time()
    policy = cfg.section("policy")
    date_policy = dt.DatePolicy.from_config(policy)

    topic_dir = cfg.input_path("topic_v3_dir")
    ctype_dir = cfg.input_path("ctype_dir")
    facts_v2 = cfg.input_path("facts_v2")

    cache = cfg.paths.cache_root
    topic_cache = cache / "v3_topic_labels.parquet"
    ctype_cache = cache / "v3_ctype_labels.parquet"

    log("[facts] consolidating topic parts ...")
    topic_cons = consolidate_parts(topic_dir / "predictions", TOPIC_COLUMNS, topic_cache)
    log("[facts] consolidating ctype parts ...")
    ctype_cons = consolidate_parts(ctype_dir / "predictions", CTYPE_COLUMNS, ctype_cache)

    log("[facts] building key-sorted label indices ...")
    topic_index = build_label_index(topic_cache, TOPIC_STRING_COLUMNS, TOPIC_FLOAT_COLUMNS)
    ctype_index = build_label_index(ctype_cache, CTYPE_STRING_COLUMNS, CTYPE_FLOAT_COLUMNS)

    if not np.array_equal(topic_index.keys, ctype_index.keys):
        raise RuntimeError("topic and ctype key sets differ; refusing to build facts")

    log("[facts] loading geography ...")
    geo = ReportingCityIndex(cfg.input_path("source_city_map"), cfg.input_path("reporting_city_index"))
    unverified = detect_unverified_source_codes(facts_v2)
    log(f"[facts] unverified source codes: {sorted(unverified)}")

    source_to_reporting = {code: geo.map_source_code(code) for code in geo.source_codes}

    out_path = cfg.output_path("facts_v3")
    out_path.parent.mkdir(parents=True, exist_ok=True)

    pf = pq.ParquetFile(facts_v2)
    counters = BuildCounters()

    writer = None
    schema = None
    try:
        for rg in range(pf.metadata.num_row_groups):
            table = pf.read_row_group(rg, columns=FACTS_SOURCE_COLUMNS)
            n = table.num_rows
            counters.rows += n

            keys = message_id_to_key(table.column("message_id").to_pylist())
            pos = topic_index.lookup(keys)
            has_topic = pos >= 0
            counters.rows_with_v3_topic += int(has_topic.sum())
            counters.rows_without_v3_topic += int((~has_topic).sum())

            codes = table.column("city_code_official").to_pylist()
            provinces = table.column("province_name").to_pylist()
            overlay_codes = topic_index.decode("city_code", topic_index.gather_codes("city_code", pos)).to_pylist()

            reporting_ids: list[str] = []
            geo_status: list[str] = []
            geo_mapping: list[str] = []
            for mid, code, ov_code in zip(table.column("message_id").to_pylist(), codes, overlay_codes):
                code_s = None if code is None else str(code)
                if code_s in (None, "unknown", "UNKNOWN"):
                    rid = UNKNOWN_CITY
                    status = "unknown"
                    mapping = "unknown"
                elif code_s in unverified:
                    rid = UNKNOWN_CITY
                    status = "unverified_attribution"
                    mapping = "unverified_province_code_conflict"
                else:
                    rid = source_to_reporting.get(code_s, UNKNOWN_CITY)
                    status = "reportable" if rid != UNKNOWN_CITY else "unmapped_source_code"
                    mapping = geo.source_status(code_s)
                reporting_ids.append(rid)
                geo_status.append(status)
                geo_mapping.append(mapping)
                counters.bump(counters.geo_status, status)
                if rid != UNKNOWN_CITY:
                    counters.bump(counters.geo_reporting_city, rid)
                facts_code_norm = "unknown" if code_s in (None, "unknown", "UNKNOWN") else code_s
                overlay_code_norm = (
                    "unknown" if ov_code in (None, "unknown", "UNKNOWN") else str(ov_code)
                )
                if facts_code_norm != overlay_code_norm:
                    counters.overlay_city_mismatch += 1
                    if len(counters.overlay_city_mismatch_examples) < 20:
                        counters.overlay_city_mismatch_examples.append(
                            {
                                "message_id": mid,
                                "facts_city_code": code_s,
                                "overlay_city_code": None if ov_code is None else str(ov_code),
                            }
                        )

            city_names: list[str] = []
            city_provinces: list[str] = []
            city_regions: list[str] = []
            city_macros: list[str] = []
            for rid in reporting_ids:
                rec = geo.record(rid) if rid != UNKNOWN_CITY else None
                if rec is None:
                    city_names.append("")
                    city_provinces.append("")
                    city_regions.append(UNKNOWN_REGION)
                    city_macros.append(UNKNOWN_REGION)
                else:
                    city_names.append(rec.city_name)
                    city_provinces.append(rec.province)
                    city_regions.append(rec.region)
                    city_macros.append(rec.macro_region)

            st = dt.compute_statuses(
                table.column("post_date"),
                table.column("reply_date"),
                table.column("reply_interval_days"),
                date_policy,
            )
            for name, bucket in (
                ("post_status", counters.post_status),
                ("reply_status", counters.reply_status),
                ("interval_status", counters.interval_status),
            ):
                vals, counts = np.unique(st[name], return_counts=True)
                for v, c in zip(vals, counts):
                    counters.bump(bucket, int(v), int(c))

            valid_v3 = dt.interval_valid_v2(
                st["post_status"], st["reply_status"], st["interval_status"], date_policy
            )
            positive_only = dt.interval_positive_only(st["interval_status"]) & (
                (st["post_status"] == dt.POST_VALID) & (st["reply_status"] == dt.REPLY_VALID)
            )
            counters.interval_valid_v3 += int(valid_v3.sum())
            counters.interval_positive_only += int(positive_only.sum())
            consistency = dt.interval_consistency_mask(st["post_days"], st["reply_days"], st["interval_days"])
            all_present = (
                ~np.isnan(st["post_days"]) & ~np.isnan(st["reply_days"]) & ~np.isnan(st["interval_days"])
            )
            counters.interval_inconsistent += int((all_present & ~consistency).sum())

            iv = st["interval_days"]
            counters.interval_values.append(iv[valid_v3].astype("float64"))
            counters.interval_positive_values.append(iv[positive_only].astype("float64"))

            post_valid = st["post_status"] == dt.POST_VALID
            reply_valid = st["reply_status"] == dt.REPLY_VALID
            year, month, quarter = _quarter_from_days(st["post_days"], post_valid)

            topic_status_codes = topic_index.gather_codes("status", pos)
            topic_status = topic_index.decode("status", topic_status_codes).to_pylist()
            for v in topic_status:
                counters.bump(counters.v3_topic_status, v)

            ctype_status_codes = ctype_index.gather_codes("status", pos)
            ctype_status = ctype_index.decode("status", ctype_status_codes).to_pylist()
            for v in ctype_status:
                counters.bump(counters.v3_ctype_status, v)

            v2_pred = table.column("has_v2_prediction").to_pylist()
            counters.v2_has_prediction += sum(1 for v in v2_pred if v)

            out = pa.table(
                {
                    "record_id": table.column("record_id"),
                    "message_id": table.column("message_id"),
                    "source_observation_id": table.column("source_observation_id"),
                    "source_file_id": table.column("source_file_id"),
                    "platform_raw": table.column("platform_raw"),
                    "platform_id": table.column("platform_id"),
                    "platform_name": table.column("platform_name"),
                    "department_raw": table.column("department_raw"),
                    "department_normalized": table.column("department_normalized"),
                    "department_id": table.column("department_id"),
                    "city_code_source": table.column("city_code_source"),
                    "source_city_name": table.column("source_city_name"),
                    "city_code_official": table.column("city_code_official"),
                    "province_name": table.column("province_name"),
                    "official_code_status": table.column("official_code_status"),
                    "overlay_city_code": pa.array(overlay_codes, type=pa.string()),
                    "identity_key": table.column("identity_key"),
                    "identity_key_type": table.column("identity_key_type"),
                    "version_no": table.column("version_no"),
                    "dedupe_reason": table.column("dedupe_reason"),
                    "post_date": table.column("post_date"),
                    "reply_date": table.column("reply_date"),
                    "reply_interval_days": table.column("reply_interval_days"),
                    "quarter": table.column("quarter"),
                    "post_month": table.column("post_month"),
                    "post_year": table.column("post_year"),
                    "post_status": pa.array(st["post_status"], type=pa.int8()),
                    "reply_status": pa.array(st["reply_status"], type=pa.int8()),
                    "interval_status": pa.array(st["interval_status"], type=pa.int8()),
                    "post_date_effective": _days_to_date32(st["post_days"], post_valid),
                    "reply_date_effective": _days_to_date32(st["reply_days"], reply_valid),
                    "reply_interval_days_effective": pa.array(
                        np.where(st["interval_status"] == dt.INTERVAL_VALID, iv, 0).astype("int64"),
                        type=pa.int64(),
                        mask=st["interval_status"] != dt.INTERVAL_VALID,
                    ),
                    "interval_valid_v3": pa.array(valid_v3, type=pa.bool_()),
                    "reply_interval_days_v3": pa.array(
                        np.where(valid_v3, iv, 0).astype("int64"),
                        type=pa.int64(),
                        mask=~valid_v3,
                    ),
                    "interval_positive_only": pa.array(positive_only, type=pa.bool_()),
                    "post_year_effective": pa.array(
                        np.where(post_valid, year, 0).astype("int32"),
                        type=pa.int32(),
                        mask=~post_valid,
                    ),
                    "post_month_effective": pa.array(
                        np.where(post_valid, month, 0).astype("int32"),
                        type=pa.int32(),
                        mask=~post_valid,
                    ),
                    "quarter_effective": pa.array(
                        [
                            f"{int(y)}-Q{int(q)}" if ok else None
                            for y, q, ok in zip(year, quarter, post_valid)
                        ],
                        type=pa.string(),
                    ),
                    "reporting_city_id": pa.array(reporting_ids, type=pa.string()),
                    "reporting_city_name": pa.array(city_names, type=pa.string()),
                    "reporting_province": pa.array(city_provinces, type=pa.string()),
                    "reporting_region": pa.array(city_regions, type=pa.string()),
                    "reporting_macro_region": pa.array(city_macros, type=pa.string()),
                    "geo_status": pa.array(geo_status, type=pa.string()),
                    "geo_mapping_status": pa.array(geo_mapping, type=pa.string()),
                    "raw_category": table.column("raw_category"),
                    "ctype_normalized": table.column("ctype_normalized"),
                    "quality_flags": table.column("quality_flags"),
                    "privacy_review_status": table.column("privacy_review_status"),
                    "privacy_version": table.column("privacy_version"),
                    "valid_text": table.column("valid_text"),
                    "classification_eligible": table.column("classification_eligible"),
                    "classification_status": table.column("classification_status"),
                    "data_quality_status": table.column("data_quality_status"),
                    "has_prediction": table.column("has_prediction"),
                    "v2_topic_l1_id": table.column("topic_l1_id"),
                    "v2_topic_l2_id": table.column("topic_l2_id"),
                    "v2_model_confidence": table.column("model_confidence"),
                    "v2_model_version": table.column("model_version"),
                    "v2_taxonomy_version": table.column("taxonomy_version"),
                    "v2_classification_run_id": table.column("classification_run_id"),
                    "has_v2_prediction": table.column("has_v2_prediction"),
                    "has_v3_topic": pa.array(has_topic, type=pa.bool_()),
                    "v3_topic_l1_id": topic_index.decode(
                        "topic_l1_id", topic_index.gather_codes("topic_l1_id", pos)
                    ),
                    "v3_topic_l2_id": topic_index.decode(
                        "topic_l2_id", topic_index.gather_codes("topic_l2_id", pos)
                    ),
                    "v3_l1_confidence": pa.array(
                        topic_index.gather_floats("l1_confidence", pos), type=pa.float64()
                    ),
                    "v3_l2_confidence": pa.array(
                        topic_index.gather_floats("l2_confidence", pos), type=pa.float64()
                    ),
                    "v3_model_confidence": pa.array(
                        topic_index.gather_floats("model_confidence", pos), type=pa.float64()
                    ),
                    "v3_status": pa.array(topic_status, type=pa.string()),
                    "v3_content_hash": topic_index.decode(
                        "content_hash", topic_index.gather_codes("content_hash", pos)
                    ),
                    "v3_ctype_raw": topic_index.decode(
                        "ctype_raw", topic_index.gather_codes("ctype_raw", pos)
                    ),
                    "v3_observed_type": ctype_index.decode(
                        "observed_type", ctype_index.gather_codes("observed_type", pos)
                    ),
                    "v3_predicted_type": ctype_index.decode(
                        "predicted_type", ctype_index.gather_codes("predicted_type", pos)
                    ),
                    "v3_ctype_confidence": pa.array(
                        ctype_index.gather_floats("ctype_confidence", pos), type=pa.float64()
                    ),
                    "v3_ctype_status": pa.array(ctype_status, type=pa.string()),
                }
            )

            if writer is None:
                schema = out.schema
                writer = pq.ParquetWriter(out_path, schema, compression="zstd")
            writer.write_table(out)
            if rg % 5 == 0:
                log(f"[facts] row group {rg + 1}/{pf.metadata.num_row_groups} rows={counters.rows}")
    finally:
        if writer is not None:
            writer.close()

    iv_all = np.concatenate(counters.interval_values) if counters.interval_values else np.array([])
    iv_pos = np.concatenate(counters.interval_positive_values) if counters.interval_positive_values else np.array([])

    overrides_path = cfg.package_config("geography_overrides_v1.yaml")
    override_result = None
    if overrides_path.exists():
        from .overrides import apply_overrides

        log("[facts] applying geography overrides and duplicate marking ...")
        override_result = apply_overrides(cfg, out_path, overrides_path)
        log(f"[facts] overrides applied: {json.dumps(override_result, ensure_ascii=False)}")
    else:
        log(f"[facts] no geography override file at {overrides_path}; skipping")

    def _stats(values: np.ndarray) -> dict:
        if values.size == 0:
            return {"n": 0}
        return {
            "n": int(values.size),
            "mean": round(float(values.mean()), 4),
            "median": float(np.median(values)),
            "p25": float(np.percentile(values, 25)),
            "p75": float(np.percentile(values, 75)),
            "p90": float(np.percentile(values, 90)),
            "p99": float(np.percentile(values, 99)),
            "min": float(values.min()),
            "max": float(values.max()),
            "zero_days": int((values == 0).sum()),
        }

    manifest = {
        "gate": "B2",
        "generated_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "elapsed_seconds": round(time.time() - started, 1),
        "output": str(out_path),
        "release_id": cfg.release_id,
        "statistics_version": cfg.statistics_version,
        "taxonomy_version": cfg.taxonomy_version,
        "rows": counters.rows,
        "topic_label_cache": topic_cons,
        "ctype_label_cache": ctype_cons,
        "v3_topic_rows_matched": counters.rows_with_v3_topic,
        "v3_topic_rows_missing": counters.rows_without_v3_topic,
        "v3_ctype_rows_matched": counters.rows_with_v3_topic,
        "v3_topic_status_counts": counters.v3_topic_status,
        "v3_ctype_status_counts": counters.v3_ctype_status,
        "v2_has_prediction_rows": counters.v2_has_prediction,
        "geo_status_counts": counters.geo_status,
        "reporting_city_count": len(counters.geo_reporting_city),
        "reporting_city_rows": sum(counters.geo_reporting_city.values()),
        "unverified_source_codes": unverified,
        "geo_summary": geo.summary(),
        "date_policy": {
            "cutoff": date_policy.cutoff,
            "min_date": date_policy.min_date,
            "placeholder": date_policy.placeholder,
            "max_interval_days": date_policy.max_interval_days,
            "zero_interval_is_valid": date_policy.zero_interval_is_valid,
        },
        "post_status_counts": {dt.POST_STATUS_LABELS[k]: v for k, v in sorted(counters.post_status.items())},
        "reply_status_counts": {dt.REPLY_STATUS_LABELS[k]: v for k, v in sorted(counters.reply_status.items())},
        "interval_status_counts": {
            dt.INTERVAL_STATUS_LABELS[k]: v for k, v in sorted(counters.interval_status.items())
        },
        "interval_valid_v3_rows": counters.interval_valid_v3,
        "interval_positive_only_rows": counters.interval_positive_only,
        "interval_stored_vs_date_mismatch_rows": counters.interval_inconsistent,
        "reply_interval_days_v3_stats": _stats(iv_all),
        "reply_interval_days_positive_only_stats": _stats(iv_pos),
        "overlay_vs_facts_city_code_mismatch_rows": counters.overlay_city_mismatch,
        "overlay_vs_facts_city_code_mismatch_examples": counters.overlay_city_mismatch_examples,
        "geography_overrides": override_result,
    }

    manifest_path = cfg.output_path("facts_manifest")
    manifest_path.parent.mkdir(parents=True, exist_ok=True)
    manifest_path.write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")
    return manifest
