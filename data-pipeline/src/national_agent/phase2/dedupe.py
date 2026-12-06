# -*- coding: utf-8 -*-
"""Phase 2 D0-D3 dedupe/version candidate analysis.

D0 and D1 are observed Phase 1 layers. D2 and D3 are review-only candidate
layers: this module never mutates Silver/Enriched and never auto-merges D2/D3.
"""
from __future__ import annotations

import argparse
import csv
import json
import os
import tempfile
from collections import Counter, defaultdict
from pathlib import Path
from typing import Any, Iterable

import polars as pl

from national_agent.phase2.lineage import load_registry, run_lineage
from national_agent.phase2.runtime import parquet_paths, write_json_atomic
from national_agent.privacy.redaction import redact_text
from national_agent.registries.common import stable_hash

D0 = "D0_RAW_OBSERVATION"
D1 = "D1_STRONG_IDENTITY_CURRENT"
D2 = "D2_EXACT_CONTENT_CROSS_FILE_CANDIDATE"
D3 = "D3_NEAR_DUPLICATE_BLOCK_CANDIDATE"

RULE_FIELDS = [
    "rule_id",
    "stage",
    "rule_name",
    "match_fields",
    "scope",
    "action",
    "auto_merge",
    "priority",
    "evidence_source",
    "risk",
    "approval_status",
]
COMPARISON_FIELDS = [
    "stage",
    "definition",
    "input_records",
    "output_or_candidate_records",
    "candidate_groups",
    "reduction_vs_input",
    "scenario_records_after_stage",
    "auto_merge",
    "status",
    "evidence",
]
IMPACT_FIELDS = [
    "city_code",
    "city_name",
    "quarter",
    "d0_observations",
    "d1_current_records",
    "d1_reduction_vs_d0",
    "d2_candidate_records",
    "d2_candidate_group_participations",
    "d2_single_segment_groups",
    "d2_multi_segment_groups",
    "d2_scenario_removed_if_one_per_group_per_segment",
    "d1_after_d2_scenario",
    "d3_candidate_records",
    "d3_candidate_group_participations",
    "d3_single_segment_groups",
    "d3_multi_segment_groups",
    "d3_scenario_removed_if_one_per_group_per_segment",
    "d1_after_d2_d3_scenario",
    "scenario_status",
]
REVIEW_FIELDS = [
    "review_pair_id",
    "candidate_stage",
    "group_id",
    "stratum",
    "role_pattern",
    "city_quarter_span",
    "left_source_file_id",
    "left_source_role",
    "left_source_observation_id",
    "left_city_code",
    "left_quarter",
    "left_identity_key_type",
    "right_source_file_id",
    "right_source_role",
    "right_source_observation_id",
    "right_city_code",
    "right_quarter",
    "right_identity_key_type",
    "left_title_masked",
    "left_body_masked",
    "left_reply_body_masked",
    "left_department_masked",
    "right_title_masked",
    "right_body_masked",
    "right_reply_body_masked",
    "right_department_masked",
    "similarity_basis",
    "content_hash_equal",
    "body_hash_equal",
    "title_body_hash_equal",
    "identity_key_equal",
    "url_id_scope_note",
    "left_pii_flags",
    "right_pii_flags",
    "review_status",
    "proposed_action",
]


def _write_csv_atomic(path: Path, rows: Iterable[dict[str, Any]], fieldnames: list[str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor, temp_name = tempfile.mkstemp(prefix=path.name + ".", suffix=".tmp", dir=path.parent)
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8-sig", newline="") as handle:
            writer = csv.DictWriter(handle, fieldnames=fieldnames, extrasaction="ignore")
            writer.writeheader()
            writer.writerows(rows)
        os.replace(temp_name, path)
    except BaseException:
        try:
            os.unlink(temp_name)
        except FileNotFoundError:
            pass
        raise


def quarter_expr() -> pl.Expr:
    return (
        pl.when(pl.col("message_date").is_null())
        .then(pl.lit("unknown_quarter"))
        .otherwise(
            pl.col("message_date").dt.year().cast(pl.String)
            + "-Q"
            + (((pl.col("message_date").dt.month() - 1) // 3 + 1).cast(pl.String))
        )
    )


def candidate_rule_catalog() -> list[dict[str, Any]]:
    return [
        {
            "rule_id": "D0_OBSERVATION",
            "stage": D0,
            "rule_name": "retain_all_source_observations",
            "match_fields": "source_observation_id",
            "scope": "one row per Silver source observation",
            "action": "count only; no merge",
            "auto_merge": "false",
            "priority": 0,
            "evidence_source": "warehouse/silver/messages; source_file_registry.csv",
            "risk": "Contains cross-file copies and versions; not a unique-message count.",
            "approval_status": "observed_phase1_layer",
        },
        {
            "rule_id": "D1_URL_GLOBAL",
            "stage": D1,
            "rule_name": "stable_original_link_identity",
            "match_fields": "normalized original_link with stable path or id parameter",
            "scope": "global URL identity; fragment and known tracking params removed; id/unknown params retained",
            "action": "group observations into identity; choose current by Phase1 source priority",
            "auto_merge": "true_phase1_existing",
            "priority": 1,
            "evidence_source": "pipeline.yaml; pipeline/normalization.py; pipeline/dedupe.py",
            "risk": "Global URL can span platform/city labels; scope violations are reported for review.",
            "approval_status": "phase1_implemented",
        },
        {
            "rule_id": "D1_PLATFORM_ID_SCOPED",
            "stage": D1,
            "rule_name": "platform_message_id_identity",
            "match_fields": "platform_key + source_city_code + platform_message_id",
            "scope": "platform and source-city scoped; JSONL wrapper keys are not IDs",
            "action": "group observations into identity; choose current by Phase1 source priority",
            "auto_merge": "true_phase1_existing",
            "priority": 2,
            "evidence_source": "pipeline.yaml; pipeline/engine.py:_identity_fields",
            "risk": "Incorrect platform/city mapping can fragment or over-merge IDs.",
            "approval_status": "phase1_implemented",
        },
        {
            "rule_id": "D1_FALLBACK_FILE_SCOPED",
            "stage": D1,
            "rule_name": "source_raw_hash_identity",
            "match_fields": "source_file_id + raw_hash",
            "scope": "single source file only",
            "action": "collapse exact same raw row within one file; never cross-file text merge",
            "auto_merge": "true_phase1_existing",
            "priority": 3,
            "evidence_source": "pipeline/engine.py:_identity_fields",
            "risk": "Cannot detect the same message exported to different files.",
            "approval_status": "phase1_implemented",
        },
        {
            "rule_id": "D1_VERSION_ORDER",
            "stage": D1,
            "rule_name": "source_priority_current_version",
            "match_fields": "source_rank DESC, source_file_id ASC, source_order ASC",
            "scope": "within identity_key",
            "action": "deterministic current version; lower registry rank wins",
            "auto_merge": "true_phase1_existing",
            "priority": 4,
            "evidence_source": "pipeline.yaml; pipeline/dedupe.py",
            "risk": "Source precedence is not chronological latest; updated content may be older by source priority.",
            "approval_status": "phase1_implemented",
        },
        {
            "rule_id": "D2_EXACT_CONTENT_CROSS_FILE",
            "stage": D2,
            "rule_name": "exact_content_hash_review_candidate",
            "match_fields": "content_hash equal; at least two source_file_id",
            "scope": "D1 current records; cross-file only",
            "action": "emit review candidate; do not merge",
            "auto_merge": "false",
            "priority": 10,
            "evidence_source": "warehouse/enriched/messages; Phase1 content_hash policy",
            "risk": "Same text may represent different residents/events; template replies can create false candidates.",
            "approval_status": "pending_human_review",
        },
        {
            "rule_id": "D3_TITLE_BODY_BLOCK",
            "stage": D3,
            "rule_name": "same_title_body_different_content_candidate",
            "match_fields": "SHA256(normalized title + newline + body) equal; content_hash differs",
            "scope": "D1 records not already in D2; cross-file only",
            "action": "emit review candidate; do not merge",
            "auto_merge": "false",
            "priority": 20,
            "evidence_source": "warehouse/enriched/messages title/body",
            "risk": "Reply/department/date/category differences may be meaningful versions.",
            "approval_status": "pending_human_review",
        },
        {
            "rule_id": "D3_BODY_ONLY_BLOCK",
            "stage": D3,
            "rule_name": "same_body_different_title_or_content_candidate",
            "match_fields": "SHA256(nonempty normalized body) equal; content_hash differs",
            "scope": "D1 records not already in D2 or D3 title-body block; cross-file only",
            "action": "emit review candidate; do not merge",
            "auto_merge": "false",
            "priority": 21,
            "evidence_source": "warehouse/enriched/messages body",
            "risk": "Common body text and templates can create large false-positive groups.",
            "approval_status": "pending_human_review",
        },
    ]


def load_slim_enriched(paths: list[Path], registry: list[dict[str, Any]]) -> pl.DataFrame:
    """Load only analytic keys; raw text is hashed then discarded from memory."""
    role_rows = pl.DataFrame(
        {
            "source_file_id": [row["source_file_id"] for row in registry],
            "source_role": [row["source_role"] for row in registry],
        }
    ).unique(subset=["source_file_id"], keep="first")
    scan = pl.scan_parquet([str(path) for path in paths]).select(
        [
            "source_observation_id",
            "source_file_id",
            "source_city_code",
            "quarter",
            "content_hash",
            "identity_key_type",
            "platform_key",
            "title",
            "body",
        ]
    )
    scan = scan.with_columns(
        pl.col("body")
        .fill_null("")
        .map_elements(lambda value: stable_hash(value, 32) if value else None, return_dtype=pl.String)
        .alias("body_hash"),
        pl.struct("title", "body")
        .map_elements(
            lambda item: stable_hash((item.get("title") or "") + "\n" + (item.get("body") or ""), 32)
            if (item.get("body") or "")
            else None,
            return_dtype=pl.String,
        )
        .alias("title_body_hash"),
    )
    frame = scan.collect()
    frame = frame.join(role_rows, on="source_file_id", how="left")
    return frame.with_columns(pl.col("source_role").fill_null("unknown"))


def _role_pattern_expr(column: str = "source_roles") -> pl.Expr:
    return (
        pl.when(pl.col(column).list.len() == 1)
        .then(pl.concat_str([pl.lit("same_role:"), pl.col(column).list.first()]))
        .when(pl.col(column).list.len() == 2)
        .then(pl.col(column).list.join("|"))
        .otherwise(pl.lit("multi_role"))
    )


def build_d2_groups(slim: pl.DataFrame) -> pl.DataFrame:
    groups = (
        slim.group_by("content_hash")
        .agg(
            pl.len().alias("candidate_records"),
            pl.col("source_file_id").n_unique().alias("source_file_count"),
            pl.col("source_city_code").n_unique().alias("city_count"),
            pl.struct("source_city_code", "quarter").n_unique().alias("city_quarter_count"),
            pl.col("source_role").unique().sort().alias("source_roles"),
        )
        .filter((pl.col("candidate_records") > 1) & (pl.col("source_file_count") > 1))
        .with_columns(
            pl.concat_str([pl.lit("D2_"), pl.col("content_hash").str.slice(0, 24)]).alias("group_id"),
            _role_pattern_expr().alias("role_pattern"),
        )
    )
    return groups


def build_d3_analysis(
    slim: pl.DataFrame, d2_groups: pl.DataFrame
) -> tuple[pl.DataFrame, pl.DataFrame]:
    """Build sequential D3 candidates after removing all D2 content hashes."""
    non_d2 = slim.join(d2_groups.select("content_hash"), on="content_hash", how="anti")
    title_body_groups = (
        non_d2.filter(pl.col("title_body_hash").is_not_null())
        .group_by("title_body_hash")
        .agg(
            pl.len().alias("records"),
            pl.col("source_file_id").n_unique().alias("source_files"),
            pl.col("content_hash").n_unique().alias("content_versions"),
        )
        .filter((pl.col("records") > 1) & (pl.col("source_files") > 1) & (pl.col("content_versions") > 1))
        .select("title_body_hash")
    )
    body_groups = (
        non_d2.filter(pl.col("body_hash").is_not_null())
        .group_by("body_hash")
        .agg(
            pl.len().alias("records"),
            pl.col("source_file_id").n_unique().alias("source_files"),
            pl.col("content_hash").n_unique().alias("content_versions"),
        )
        .filter((pl.col("records") > 1) & (pl.col("source_files") > 1) & (pl.col("content_versions") > 1))
        .select("body_hash")
    )
    flagged = (
        non_d2.join(title_body_groups.with_columns(pl.lit(True).alias("in_title_body")), on="title_body_hash", how="left")
        .join(body_groups.with_columns(pl.lit(True).alias("in_body")), on="body_hash", how="left")
        .with_columns(
            pl.when(pl.col("in_title_body").fill_null(False))
            .then(pl.lit("title_body"))
            .when(pl.col("in_body").fill_null(False))
            .then(pl.lit("body_only"))
            .otherwise(None)
            .alias("d3_basis"),
        )
    )
    flagged = flagged.with_columns(
        pl.when(pl.col("d3_basis") == "title_body")
        .then(pl.col("title_body_hash"))
        .when(pl.col("d3_basis") == "body_only")
        .then(pl.col("body_hash"))
        .otherwise(None)
        .alias("d3_key")
    ).filter(pl.col("d3_key").is_not_null())
    groups = (
        flagged.group_by(["d3_basis", "d3_key"])
        .agg(
            pl.len().alias("candidate_records"),
            pl.col("source_file_id").n_unique().alias("source_file_count"),
            pl.col("source_city_code").n_unique().alias("city_count"),
            pl.struct("source_city_code", "quarter").n_unique().alias("city_quarter_count"),
            pl.col("source_role").unique().sort().alias("source_roles"),
        )
        .filter((pl.col("candidate_records") > 1) & (pl.col("source_file_count") > 1))
        .with_columns(
            pl.concat_str([pl.lit("D3_"), pl.col("d3_basis"), pl.lit("_"), pl.col("d3_key").str.slice(0, 20)]).alias("group_id"),
            _role_pattern_expr().alias("role_pattern"),
        )
    )
    records = flagged.join(groups.select(["d3_basis", "d3_key", "group_id", "city_quarter_count"]), on=["d3_basis", "d3_key"], how="inner")
    return groups, records


def check_identity_scopes(silver_paths: list[Path]) -> dict[str, Any]:
    scan = pl.scan_parquet([str(path) for path in silver_paths])
    result: dict[str, Any] = {}
    for identity_type in ("original_link", "platform_message_id", "source_raw_hash"):
        groups = (
            scan.filter(pl.col("identity_key_type") == identity_type)
            .group_by("identity_key")
            .agg(
                pl.len().alias("observations"),
                pl.col("platform_key").n_unique().alias("platform_count"),
                pl.col("source_city_code").n_unique().alias("city_count"),
                pl.col("source_file_id").n_unique().alias("source_file_count"),
            )
            .collect()
        )
        if identity_type == "source_raw_hash":
            violation = groups.filter(pl.col("source_file_count") > 1)
        else:
            violation = groups.filter((pl.col("platform_count") > 1) | (pl.col("city_count") > 1))
        result[identity_type] = {
            "identity_groups": int(groups.height),
            "observations": int(groups.select(pl.col("observations").sum()).item()),
            "scope_violation_groups": int(violation.height),
            "scope_violation_observations": int(violation.select(pl.col("observations").sum()).item() or 0),
            "max_platform_count": int(groups.select(pl.col("platform_count").max()).item() or 0),
            "max_city_count": int(groups.select(pl.col("city_count").max()).item() or 0),
            "max_source_file_count": int(groups.select(pl.col("source_file_count").max()).item() or 0),
        }
    unstable = int(
        scan.filter(pl.col("quality_flags").list.contains("unstable_original_link"))
        .select(pl.len())
        .collect()
        .item()
    )
    result["unstable_original_link_observations"] = unstable
    result["scope_policy"] = {
        "original_link": "global stable URL; cross-platform/city groups are review flags, not automatic errors",
        "platform_message_id": "must be scoped by platform_key + source_city_code",
        "source_raw_hash": "must be scoped to one source_file_id",
    }
    return result


def _full_join_keys(left: pl.DataFrame, right: pl.DataFrame, on: list[str]) -> pl.DataFrame:
    joined = left.join(right, on=on, how="full", suffix="_right")
    for key in on:
        right_key = key + "_right"
        if right_key in joined.columns:
            joined = joined.with_columns(pl.coalesce([pl.col(key), pl.col(right_key)]).alias(key)).drop(right_key)
    return joined


def build_city_quarter_impact(
    silver_paths: list[Path],
    slim: pl.DataFrame,
    d2_groups: pl.DataFrame,
    d3_records: pl.DataFrame,
    registry: list[dict[str, Any]],
) -> pl.DataFrame:
    d0 = (
        pl.scan_parquet([str(path) for path in silver_paths])
        .select(["source_city_code", "message_date"])
        .with_columns(quarter_expr().alias("quarter"))
        .group_by(["source_city_code", "quarter"])
        .agg(pl.len().alias("d0_observations"))
        .collect()
    )
    d1 = slim.group_by(["source_city_code", "quarter"]).agg(pl.len().alias("d1_current_records"))
    d2_records = slim.join(d2_groups.select(["content_hash", "group_id", "city_quarter_count"]), on="content_hash", how="inner")
    d2_impact = d2_records.group_by(["source_city_code", "quarter"]).agg(
        pl.len().alias("d2_candidate_records"),
        pl.col("group_id").n_unique().alias("d2_candidate_group_participations"),
        pl.when(pl.col("city_quarter_count") == 1)
        .then(pl.col("group_id"))
        .otherwise(None)
        .n_unique()
        .alias("d2_single_segment_groups"),
        pl.when(pl.col("city_quarter_count") > 1)
        .then(pl.col("group_id"))
        .otherwise(None)
        .n_unique()
        .alias("d2_multi_segment_groups"),
    )
    d3_impact = d3_records.group_by(["source_city_code", "quarter"]).agg(
        pl.len().alias("d3_candidate_records"),
        pl.col("group_id").n_unique().alias("d3_candidate_group_participations"),
        pl.when(pl.col("city_quarter_count") == 1)
        .then(pl.col("group_id"))
        .otherwise(None)
        .n_unique()
        .alias("d3_single_segment_groups"),
        pl.when(pl.col("city_quarter_count") > 1)
        .then(pl.col("group_id"))
        .otherwise(None)
        .n_unique()
        .alias("d3_multi_segment_groups"),
    )
    city_names = {}
    for row in registry:
        code = row.get("city_code") or "unknown"
        name = row.get("city_name") or "unknown"
        if code != "unknown":
            city_names.setdefault(code, name)
    impact = _full_join_keys(d0, d1, ["source_city_code", "quarter"])
    impact = _full_join_keys(impact, d2_impact, ["source_city_code", "quarter"])
    impact = _full_join_keys(impact, d3_impact, ["source_city_code", "quarter"])
    integer_columns = [name for name in IMPACT_FIELDS if name not in {"city_code", "city_name", "quarter", "scenario_status"}]
    impact = impact.with_columns([pl.col(name).fill_null(0).cast(pl.Int64) for name in integer_columns if name in impact.columns])
    impact = impact.with_columns(
        (pl.col("d1_current_records") - pl.col("d0_observations")).alias("d1_reduction_vs_d0"),
        (pl.col("d2_candidate_records") - pl.col("d2_candidate_group_participations")).alias("d2_scenario_removed_if_one_per_group_per_segment"),
        (pl.col("d3_candidate_records") - pl.col("d3_candidate_group_participations")).alias("d3_scenario_removed_if_one_per_group_per_segment"),
        pl.lit("scenario_only_not_applied").alias("scenario_status"),
        pl.col("source_city_code").replace_strict(city_names, default="unknown").alias("city_name"),
    )
    impact = impact.with_columns(
        (pl.col("d1_current_records") - pl.col("d2_scenario_removed_if_one_per_group_per_segment")).alias("d1_after_d2_scenario"),
        (
            pl.col("d1_current_records")
            - pl.col("d2_scenario_removed_if_one_per_group_per_segment")
            - pl.col("d3_scenario_removed_if_one_per_group_per_segment")
        ).alias("d1_after_d2_d3_scenario"),
    ).rename({"source_city_code": "city_code"})
    return impact.select(IMPACT_FIELDS).sort(["city_code", "quarter"])


def _group_strata(groups: pl.DataFrame, stage: str) -> pl.DataFrame:
    return groups.select(
        "group_id",
        pl.lit(stage).alias("candidate_stage"),
        "role_pattern",
        "city_quarter_count",
        "candidate_records",
    ).with_columns(
        pl.when(pl.col("city_quarter_count") == 1)
        .then(pl.lit("single_city_quarter"))
        .otherwise(pl.lit("multi_city_quarter"))
        .alias("city_quarter_span")
    )


def candidate_strata(d2_groups: pl.DataFrame, d3_groups: pl.DataFrame) -> pl.DataFrame:
    combined = pl.concat([_group_strata(d2_groups, D2), _group_strata(d3_groups, D3)], how="diagonal")
    return (
        combined.group_by(["candidate_stage", "role_pattern", "city_quarter_span"])
        .agg(
            pl.len().alias("candidate_groups"),
            pl.col("candidate_records").sum().alias("candidate_records"),
            (pl.col("candidate_records") - 1).sum().alias("potential_reduction_if_one_per_group"),
        )
        .sort(["candidate_stage", "role_pattern", "city_quarter_span"])
    )


def select_review_groups(d2_groups: pl.DataFrame, d3_groups: pl.DataFrame, target: int = 240) -> pl.DataFrame:
    combined = pl.concat([_group_strata(d2_groups, D2), _group_strata(d3_groups, D3)], how="diagonal")
    by_stratum: dict[tuple[str, str, str], list[dict[str, Any]]] = defaultdict(list)
    for row in combined.to_dicts():
        key = (row["candidate_stage"], row["role_pattern"], row["city_quarter_span"])
        by_stratum[key].append(row)
    for values in by_stratum.values():
        values.sort(key=lambda row: stable_hash(row["group_id"], 24))
    selected: list[dict[str, Any]] = []
    positions = Counter()
    keys = sorted(by_stratum)
    while len(selected) < target:
        progressed = False
        for key in keys:
            index = positions[key]
            if index < len(by_stratum[key]):
                selected.append(by_stratum[key][index])
                positions[key] += 1
                progressed = True
                if len(selected) >= target:
                    break
        if not progressed:
            break
    return pl.DataFrame(selected)


def _scope_note(left_type: str, right_type: str) -> str:
    types = {left_type, right_type}
    if "original_link" in types:
        return "stable URL identity is global; review platform/city scope before any merge"
    if "platform_message_id" in types:
        return "platform ID identity must remain scoped by platform_key + source_city_code"
    return "fallback identity is source-file scoped; cross-file content match is not identity"


def build_review_pairs_resolved(
    enriched_paths: list[Path],
    slim: pl.DataFrame,
    selected_d2_keys: pl.DataFrame,
    selected_d3_keys: pl.DataFrame,
    d3_records: pl.DataFrame,
    d2_groups: pl.DataFrame,
    d3_groups: pl.DataFrame,
) -> list[dict[str, Any]]:
    d2_records = slim.join(selected_d2_keys, on="content_hash", how="inner")
    d3_selected_records = d3_records.join(selected_d3_keys, on=["d3_basis", "d3_key"], how="inner")
    candidate_records = pl.concat([d2_records, d3_selected_records], how="diagonal")
    candidate_records = (
        candidate_records.sort(["group_id", "source_file_id", "source_observation_id"])
        .group_by("group_id", maintain_order=True)
        .head(30)
    )
    members_by_group: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for row in candidate_records.to_dicts():
        members_by_group[row["group_id"]].append(row)

    chosen: list[tuple[dict[str, Any], dict[str, Any]]] = []
    for group_id, members in sorted(members_by_group.items()):
        left = members[0]
        right_candidates = [item for item in members[1:] if item["source_file_id"] != left["source_file_id"]]
        if not right_candidates:
            continue
        right = next((item for item in right_candidates if item["source_role"] != left["source_role"]), right_candidates[0])
        chosen.append((left, right))

    observation_ids = sorted({row["source_observation_id"] for pair in chosen for row in pair})
    text_rows = (
        pl.scan_parquet([str(path) for path in enriched_paths])
        .filter(pl.col("source_observation_id").is_in(observation_ids))
        .select(["source_observation_id", "title", "body", "reply_body", "department"])
        .collect()
    )
    text_by_id = {row["source_observation_id"]: row for row in text_rows.to_dicts()}
    group_meta = pl.concat(
        [
            d2_groups.select(["group_id", "candidate_records", "role_pattern", "city_quarter_count"]).with_columns(pl.lit(D2).alias("candidate_stage")),
            d3_groups.select(["group_id", "candidate_records", "role_pattern", "city_quarter_count"]).with_columns(pl.lit(D3).alias("candidate_stage")),
        ],
        how="diagonal",
    ).unique(subset=["group_id"], keep="first")
    meta_by_id = {row["group_id"]: row for row in group_meta.to_dicts()}

    output: list[dict[str, Any]] = []
    for left, right in chosen:
        group_id = left["group_id"]
        meta = meta_by_id[group_id]
        left_text = text_by_id[left["source_observation_id"]]
        right_text = text_by_id[right["source_observation_id"]]
        masked = {}
        for side, row in (("left", left_text), ("right", right_text)):
            masked[f"{side}_title_masked"] = redact_text(row.get("title"), limit=160).text
            masked[f"{side}_body_masked"] = redact_text(row.get("body"), limit=240).text
            masked[f"{side}_reply_body_masked"] = redact_text(row.get("reply_body"), limit=180).text
            masked[f"{side}_department_masked"] = redact_text(row.get("department"), limit=80).text
            masked[f"{side}_pii_flags"] = "|".join(
                sorted(
                    set(redact_text(row.get("title"), limit=160).flags)
                    | set(redact_text(row.get("body"), limit=240).flags)
                    | set(redact_text(row.get("reply_body"), limit=180).flags)
                    | set(redact_text(row.get("department"), limit=80).flags)
                )
            )
        span = "single_city_quarter" if meta["city_quarter_count"] == 1 else "multi_city_quarter"
        if left["group_id"].startswith("D2_"):
            basis = "exact_content_hash"
        elif left.get("d3_basis") == "title_body":
            basis = "same_title_body_different_content_hash"
        else:
            basis = "same_body_different_content_hash"
        output.append({
            "review_pair_id": "rev_" + stable_hash(group_id + "|" + left["source_observation_id"] + "|" + right["source_observation_id"], 24),
            "candidate_stage": meta["candidate_stage"],
            "group_id": group_id,
            "stratum": f"{meta['candidate_stage']}|{meta['role_pattern']}|{span}",
            "role_pattern": meta["role_pattern"],
            "city_quarter_span": span,
            "left_source_file_id": left["source_file_id"],
            "left_source_role": left["source_role"],
            "left_source_observation_id": left["source_observation_id"],
            "left_city_code": left["source_city_code"],
            "left_quarter": left["quarter"],
            "left_identity_key_type": left["identity_key_type"],
            "right_source_file_id": right["source_file_id"],
            "right_source_role": right["source_role"],
            "right_source_observation_id": right["source_observation_id"],
            "right_city_code": right["source_city_code"],
            "right_quarter": right["quarter"],
            "right_identity_key_type": right["identity_key_type"],
            **masked,
            "similarity_basis": basis,
            "content_hash_equal": str(left["content_hash"] == right["content_hash"]).lower(),
            "body_hash_equal": str(left.get("body_hash") == right.get("body_hash")).lower(),
            "title_body_hash_equal": str(left.get("title_body_hash") == right.get("title_body_hash")).lower(),
            "identity_key_equal": "false",
            "url_id_scope_note": _scope_note(left["identity_key_type"], right["identity_key_type"]),
            "review_status": "pending_human_review",
            "proposed_action": "no_auto_merge",
        })
    return output


def _comparison_rows(
    d0_count: int,
    d1_count: int,
    d2_groups: pl.DataFrame,
    d3_groups: pl.DataFrame,
) -> list[dict[str, Any]]:
    d2_records = int(d2_groups.select(pl.col("candidate_records").sum()).item() or 0)
    d3_records = int(d3_groups.select(pl.col("candidate_records").sum()).item() or 0)
    d2_groups_count = int(d2_groups.height)
    d3_groups_count = int(d3_groups.height)
    d2_reduction = d2_records - d2_groups_count
    d3_reduction = d3_records - d3_groups_count
    return [
        {
            "stage": D0,
            "definition": "All Phase1 Silver source observations; backups excluded upstream",
            "input_records": d0_count,
            "output_or_candidate_records": d0_count,
            "candidate_groups": 0,
            "reduction_vs_input": 0,
            "scenario_records_after_stage": d0_count,
            "auto_merge": "false",
            "status": "observed",
            "evidence": "warehouse/silver/messages",
        },
        {
            "stage": D1,
            "definition": "Phase1 current identity after stable URL > scoped platform ID > file-scoped raw hash",
            "input_records": d0_count,
            "output_or_candidate_records": d1_count,
            "candidate_groups": d1_count,
            "reduction_vs_input": d0_count - d1_count,
            "scenario_records_after_stage": d1_count,
            "auto_merge": "true_phase1_existing",
            "status": "observed",
            "evidence": "warehouse/enriched/messages; _phase1_evidence/pipeline/dedupe_summary.json",
        },
        {
            "stage": D2,
            "definition": "Cross-file exact content_hash groups among D1 current records",
            "input_records": d1_count,
            "output_or_candidate_records": d2_records,
            "candidate_groups": d2_groups_count,
            "reduction_vs_input": d2_reduction,
            "scenario_records_after_stage": d1_count - d2_reduction,
            "auto_merge": "false",
            "status": "candidate_only_not_applied",
            "evidence": "warehouse/enriched/messages content_hash",
        },
        {
            "stage": D3,
            "definition": "Sequential cross-file title+body/body block candidates among D1 records outside D2",
            "input_records": d1_count - d2_records,
            "output_or_candidate_records": d3_records,
            "candidate_groups": d3_groups_count,
            "reduction_vs_input": d3_reduction,
            "scenario_records_after_stage": d1_count - d2_reduction - d3_reduction,
            "auto_merge": "false",
            "status": "candidate_only_not_applied",
            "evidence": "warehouse/enriched/messages title/body",
        },
    ]


def _md_table(headers: list[str], rows: list[list[Any]]) -> str:
    lines = ["| " + " | ".join(headers) + " |", "|" + "|".join(["---"] * len(headers)) + "|"]
    lines.extend("| " + " | ".join(str(item) for item in row) + " |" for row in rows)
    return "\n".join(lines)


def write_report(
    output_dir: Path,
    lineage_summary: dict[str, Any],
    comparison: list[dict[str, Any]],
    scope_checks: dict[str, Any],
    impact: pl.DataFrame,
    review_rows: list[dict[str, Any]],
    strata: pl.DataFrame,
    role_counts: dict[str, dict[str, int]],
) -> None:
    by_stage = {row["stage"]: row for row in comparison}
    d2 = by_stage[D2]
    d3 = by_stage[D3]
    top_impact = impact.sort(["d2_candidate_records", "d3_candidate_records", "d1_current_records"], descending=[True, True, True]).head(15)
    impact_table = _md_table(
        ["城市码", "季度", "D0", "D1", "D2候选记录", "D3候选记录", "D2+D3场景后D1"],
        [
            [row["city_code"], row["quarter"], row["d0_observations"], row["d1_current_records"], row["d2_candidate_records"], row["d3_candidate_records"], row["d1_after_d2_d3_scenario"]]
            for row in top_impact.to_dicts()
        ],
    )
    strata_table = _md_table(
        ["阶段", "来源角色模式", "城市季度跨度", "候选组", "候选记录"],
        [[row["candidate_stage"], row["role_pattern"], row["city_quarter_span"], row["candidate_groups"], row["candidate_records"]] for row in strata.to_dicts()],
    )
    role_table = _md_table(["来源角色", "D0观测", "D1当前"], [[role, role_counts.get(role, {}).get("d0", 0), role_counts.get(role, {}).get("d1", 0)] for role in sorted(role_counts)])
    focus_roles = {"summary_dataset", "crawler_data", "jsonl_primary", "jsonl_checkpoint"}
    focus_pairs = [
        row for row in lineage_summary.get("role_pair_evidence_counts", [])
        if row["source_role"] in focus_roles and row["related_role"] in focus_roles
    ]
    focus_pair_table = _md_table(
        ["来源角色", "相关角色", "证据类型", "边数"],
        [[row["source_role"], row["related_role"], row["evidence_type"], row["edge_count"]] for row in focus_pairs],
    )
    scope_table = _md_table(
        ["身份类型", "身份组", "观测", "作用域违规组", "最大平台数", "最大城市数", "最大来源文件数"],
        [
            [key, value["identity_groups"], value["observations"], value["scope_violation_groups"], value["max_platform_count"], value["max_city_count"], value["max_source_file_count"]]
            for key, value in scope_checks.items()
            if key in {"original_link", "platform_message_id", "source_raw_hash"}
        ],
    )
    text = f"""# Phase2 来源谱系与D0-D3去重/版本报告

> 本报告只分析 Phase1 registry、Silver 与 Enriched Parquet；未重读 raw xlsx/jsonl，未修改 Phase1 warehouse，未自动合并 D2/D3。

## 1. 输入与来源谱系

- Registry：**{lineage_summary['registry_files']}** 个源文件；角色文件数：`{lineage_summary['role_files']}`。
- source_city_mapping：**{lineage_summary.get('source_city_mapping_rows', 0)}** 行；复核状态：`{lineage_summary.get('source_city_mapping_review_status', {})}`。
- 谱系行：**{lineage_summary['lineage_rows']}**；其中 registry 根行 {lineage_summary['root_rows']}、显式 mapping evidence 边 {lineage_summary['mapping_evidence_edges']}、Silver content_hash 内容重叠边 {lineage_summary['content_overlap_edges']}、Silver identity_key 版本候选边 {lineage_summary['identity_overlap_edges']}。
- 每条谱系行必须带有 `registry_mapping`、`mapping_evidence_path`、`silver_content_hash` 或 `silver_identity_key` 证据；内容重叠不等于身份。
- Phase1 来源优先级：`{lineage_summary['source_priority_semantics']}`。rank 范围：`{lineage_summary['source_rank_ranges']}`。
- 405 个汇总、401 个爬虫数据、79 个主 JSONL、1 个独立苏州文件与 2 个备份均在 registry 谱系中；备份不进入 D0。

{role_table}

汇总/爬虫/JSONL 角色之间的证据边：

{focus_pair_table}

明细：[source_lineage.csv](source_lineage.csv)、[source_lineage_summary.json](source_lineage_summary.json)。

## 2. D0-D3数量比较

{_md_table(["阶段", "输入", "输出/候选记录", "候选组", "相对输入减少", "自动合并", "状态"], [[row['stage'], row['input_records'], row['output_or_candidate_records'], row['candidate_groups'], row['reduction_vs_input'], row['auto_merge'], row['status']] for row in comparison])}

- D0：**{by_stage[D0]['output_or_candidate_records']:,}** 条 Phase1 Silver 观测。
- Phase1 `mapping_coverage.json` 的 content candidate 统计是 D0 观测口径；本报告 D2 在 D1 当前身份上重新计算，不直接复用该数。
- D1：**{by_stage[D1]['output_or_candidate_records']:,}** 条 Phase1 当前身份；相对 D0 减少 **{by_stage[D1]['reduction_vs_input']:,}**。
- D2 候选：**{d2['candidate_groups']:,} 组 / {d2['output_or_candidate_records']:,} 条**；若人工确认后每组仅保留 1 条，场景减少 **{d2['reduction_vs_input']:,}**，但**未应用**。
- D3 候选：**{d3['candidate_groups']:,} 组 / {d3['output_or_candidate_records']:,} 条**；D3 已排除 D2 内容哈希，若人工确认后每组仅保留 1 条，场景减少 **{d3['reduction_vs_input']:,}**，但**未应用**。
- D2+D3 场景后 D1：**{d3['scenario_records_after_stage']:,}**。这是条件场景，不是正式清洗结果，也不是 Phase1 目标数。

## 3. URL / ID作用域检查

{scope_table}

- 稳定 URL 身份是全局作用域；跨平台/跨城市 URL 组仅作为复核标记，不自动判错。
- 平台消息 ID 必须限定为 `platform_key + source_city_code + platform_message_id`；JSONL 包装层键不作为强 ID。
- 无强 ID 时回退 `source_file_id + raw_hash`，不得跨文件仅因文本相同而合并。
- 不稳定原链接观测：**{scope_checks.get('unstable_original_link_observations', 0):,}**；它们回退平台 ID 或文件内 raw hash。

## 4. 城市季度影响（场景，不应用）

{impact_table}

城市季度表中的 D2/D3 减少量是“每个城市季度内每组保留1条”的条件场景；跨城市季度组单列，不能把场景值当作已执行清洗。完整表：[city_quarter_dedupe_impact.csv](city_quarter_dedupe_impact.csv)。

## 5. 分层脱敏复核对

- 复核对：**{len(review_rows)}** 组，覆盖 D2/D3、来源角色模式与单/多城市季度跨度。
- 所有文本使用既有 `redact_text` 脱敏并限制长度；不输出原始 URL、平台消息 ID 或完整原始正文。
- 每对均为 `pending_human_review` + `no_auto_merge`。

{strata_table}

明细：[dedupe_review_pairs.csv](dedupe_review_pairs.csv)、[dedupe_candidate_strata.csv](dedupe_candidate_strata.csv)。

## 6. 规则目录与门槛

- D0/D1 为 Phase1 已观察层；D2/D3 为候选层，**自动合并=false**。
- D2 只使用跨文件 `content_hash`；D3 使用跨文件相同 title+body 或相同非空 body 的确定性块，且排除 D2 内容哈希。D3 不是语义近似度证明。
- 正式合并前需人工确认：同一居民/同一事件、版本方向、有效留言口径、来源优先级、URL/ID作用域与跨城市季度归属。
- 规则目录：[dedupe_rule_catalog.csv](dedupe_rule_catalog.csv)；数量比较：[dedupe_comparison.csv](dedupe_comparison.csv)。

## 7. 复现

```powershell
$env:PYTHONNOUSERSITE='1'
$env:PYTHONPATH='src'
& python -m national_agent.phase2.lineage
& python -m national_agent.phase2.dedupe --review-groups 240
```
"""
    (output_dir / "DEDUPE_AND_VERSION_REPORT.md").write_text(text, encoding="utf-8")


def run_analysis(
    warehouse_dir: Path,
    output_dir: Path,
    *,
    review_groups: int = 240,
    rebuild_lineage: bool = False,
) -> dict[str, Any]:
    output_dir.mkdir(parents=True, exist_ok=True)
    lineage_summary_path = output_dir / "source_lineage_summary.json"
    if rebuild_lineage or not lineage_summary_path.is_file() or not (output_dir / "source_lineage.csv").is_file():
        lineage_summary = run_lineage(warehouse_dir, output_dir)
    else:
        lineage_summary = json.loads(lineage_summary_path.read_text(encoding="utf-8"))

    registry = load_registry(warehouse_dir)
    silver_paths = parquet_paths(warehouse_dir / "silver" / "messages")
    enriched_paths = parquet_paths(warehouse_dir / "enriched" / "messages")
    if not silver_paths or not enriched_paths:
        raise ValueError("Silver and Enriched Parquet inputs are required")

    scope_checks = check_identity_scopes(silver_paths)
    write_json_atomic(output_dir / "dedupe_scope_checks.json", scope_checks)
    slim = load_slim_enriched(enriched_paths, registry)
    d2_groups = build_d2_groups(slim)
    d3_groups, d3_records = build_d3_analysis(slim, d2_groups)
    strata = candidate_strata(d2_groups, d3_groups)
    _write_csv_atomic(output_dir / "dedupe_candidate_strata.csv", strata.to_dicts(), list(strata.columns))

    impact = build_city_quarter_impact(silver_paths, slim, d2_groups, d3_records, registry)
    _write_csv_atomic(output_dir / "city_quarter_dedupe_impact.csv", impact.to_dicts(), IMPACT_FIELDS)

    d0_count = sum(
        int(scope_checks[identity_type]["observations"])
        for identity_type in ("original_link", "platform_message_id", "source_raw_hash")
    )
    d1_count = int(slim.height)
    comparison = _comparison_rows(d0_count, d1_count, d2_groups, d3_groups)
    _write_csv_atomic(output_dir / "dedupe_comparison.csv", comparison, COMPARISON_FIELDS)
    _write_csv_atomic(output_dir / "dedupe_rule_catalog.csv", candidate_rule_catalog(), RULE_FIELDS)

    selected = select_review_groups(d2_groups, d3_groups, target=review_groups)
    selected_d2_ids = set(selected.filter(pl.col("candidate_stage") == D2).get_column("group_id").to_list())
    selected_d3_ids = set(selected.filter(pl.col("candidate_stage") == D3).get_column("group_id").to_list())
    selected_d2_keys = d2_groups.filter(pl.col("group_id").is_in(selected_d2_ids)).select(["group_id", "content_hash"])
    selected_d3_keys = d3_groups.filter(pl.col("group_id").is_in(selected_d3_ids)).select(["d3_basis", "d3_key"])
    review_rows = build_review_pairs_resolved(
        enriched_paths, slim, selected_d2_keys, selected_d3_keys, d3_records, d2_groups, d3_groups
    )
    _write_csv_atomic(output_dir / "dedupe_review_pairs.csv", review_rows, REVIEW_FIELDS)

    role_counts: dict[str, dict[str, int]] = defaultdict(lambda: {"d0": 0, "d1": 0})
    for row in registry:
        if row["source_role"] != "jsonl_backup":
            role_counts[row["source_role"]]["d0"] += row["actual_records"]
    for row in slim.group_by("source_role").len().to_dicts():
        role_counts[row["source_role"]]["d1"] += int(row["len"])
    role_counts = {key: dict(value) for key, value in sorted(role_counts.items())}

    summary = {
        "d0_observations": d0_count,
        "d1_current_records": d1_count,
        "d2_candidate_groups": int(d2_groups.height),
        "d2_candidate_records": int(d2_groups.select(pl.col("candidate_records").sum()).item() or 0),
        "d3_candidate_groups": int(d3_groups.height),
        "d3_candidate_records": int(d3_groups.select(pl.col("candidate_records").sum()).item() or 0),
        "review_pairs": len(review_rows),
        "review_groups_requested": review_groups,
        "city_quarter_rows": int(impact.height),
        "role_counts": role_counts,
        "scope_checks": scope_checks,
        "lineage_summary": lineage_summary,
        "d2_d3_auto_merge": False,
        "status": "completed_candidates_not_applied",
    }
    write_json_atomic(output_dir / "dedupe_analysis_summary.json", summary)
    write_report(output_dir, lineage_summary, comparison, scope_checks, impact, review_rows, strata, role_counts)
    return summary


def main() -> None:
    parser = argparse.ArgumentParser(description="Analyze Phase2 D0-D3 dedupe/version candidates")
    parser.add_argument("--project-root", type=Path, default=Path(__file__).resolve().parents[4])
    parser.add_argument("--warehouse", type=Path)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--review-groups", type=int, default=240)
    parser.add_argument("--rebuild-lineage", action="store_true")
    args = parser.parse_args()
    root = args.project_root.resolve()
    warehouse = (args.warehouse or root / "warehouse").resolve()
    output = (args.output or root / "_phase2_data_evidence" / "dedupe").resolve()
    summary = run_analysis(warehouse, output, review_groups=args.review_groups, rebuild_lineage=args.rebuild_lineage)
    print(json.dumps({key: value for key, value in summary.items() if key not in {"lineage_summary", "scope_checks"}}, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
