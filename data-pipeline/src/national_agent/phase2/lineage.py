# -*- coding: utf-8 -*-
"""Evidence-backed source-file lineage for Phase 2 dedupe/version analysis.

The module reads Phase 1 registry and Silver Parquet only. It never opens raw
xlsx/jsonl files and never mutates Phase 1 warehouse artifacts.
"""
from __future__ import annotations

import argparse
import csv
import json
import os
import re
import tempfile
from collections import Counter
from itertools import combinations
from pathlib import Path
from typing import Any, Iterable

import polars as pl

from national_agent.phase2.runtime import parquet_paths, write_json_atomic
from national_agent.registries.common import read_csv, stable_hash

ROLE_ORDER = [
    "jsonl_primary",
    "jsonl_checkpoint",
    "crawler_data",
    "summary_dataset",
    "standalone",
    "jsonl_backup",
]
LINEAGE_FIELDS = [
    "lineage_id",
    "source_file_id",
    "source_relative_path",
    "source_role",
    "related_file_id",
    "related_relative_path",
    "related_role",
    "relationship_type",
    "evidence_type",
    "evidence_detail",
    "shared_group_count",
    "confidence",
    "review_status",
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


def load_registry(warehouse_dir: Path) -> list[dict[str, Any]]:
    rows = read_csv(warehouse_dir / "manifests" / "source_file_registry.csv")
    mapping_path = warehouse_dir / "manifests" / "source_city_mapping.csv"
    mapping_rows = read_csv(mapping_path) if mapping_path.is_file() else []
    mapping_by_id = {row["source_file_id"]: row for row in mapping_rows}
    for row in rows:
        row["source_rank"] = int(row.get("source_rank") or 0)
        row["actual_records"] = int(row.get("actual_records") or 0)
        row["size_bytes"] = int(row.get("size_bytes") or 0)
        mapping = mapping_by_id.get(row["source_file_id"], {})
        row["source_city_mapping_id"] = mapping.get("mapping_id", "")
        row["source_city_mapping_method"] = mapping.get("mapping_method", "")
        row["source_city_mapping_review_status"] = mapping.get("review_status", "")
        evidence_parts = [row.get("mapping_evidence") or "", mapping.get("mapping_evidence") or ""]
        row["lineage_evidence"] = "; ".join(dict.fromkeys(part for part in evidence_parts if part))
    return rows


def referenced_source_ids(evidence: str, path_to_id: dict[str, str]) -> list[str]:
    """Return registry IDs whose exact relative path occurs in mapping evidence."""
    if not evidence:
        return []
    matches = []
    for path, file_id in path_to_id.items():
        if not path:
            continue
        pattern = re.escape(path) + r"(?=$|[:;；(\s（])"
        if re.search(pattern, evidence):
            matches.append(file_id)
    return sorted(set(matches))


def _overlap_pair_counts(
    paths: list[Path], key_column: str, *, max_group_size: int = 8
) -> tuple[Counter[tuple[str, str]], int, int]:
    """Count cross-file key overlaps without materializing raw text.

    Groups larger than ``max_group_size`` use a deterministic star to the first
    file to avoid quadratic explosion; the summary records how often this was
    necessary. The pair counts are therefore exact for groups up to the cap and
    conservative for larger groups.
    """
    if not paths:
        return Counter(), 0, 0
    scan = pl.scan_parquet([str(path) for path in paths]).select([key_column, "source_file_id"]).drop_nulls()
    groups = (
        scan.group_by(key_column)
        .agg(pl.col("source_file_id").unique().sort().alias("files"))
        .filter(pl.col("files").list.len() > 1)
        .collect()
    )
    counts: Counter[tuple[str, str]] = Counter()
    large_groups = 0
    for files in groups.get_column("files").to_list():
        file_ids = sorted(str(item) for item in files)
        if len(file_ids) <= max_group_size:
            for left, right in combinations(file_ids, 2):
                counts[(left, right)] += 1
        else:
            large_groups += 1
            anchor = file_ids[0]
            for other in file_ids[1:]:
                counts[(anchor, other)] += 1
    return counts, groups.height, large_groups


def build_lineage(
    warehouse_dir: Path,
    *,
    max_group_size: int = 8,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    registry = load_registry(warehouse_dir)
    by_id = {row["source_file_id"]: row for row in registry}
    path_to_id = {row["relative_path"]: row["source_file_id"] for row in registry}
    silver_paths = parquet_paths(warehouse_dir / "silver" / "messages")

    rows: list[dict[str, Any]] = []
    evidence_pair_counts: Counter[tuple[str, str, str]] = Counter()

    # Every source gets a root row carrying its registry evidence, including
    # backups and zero-record files.
    for source in registry:
        source_id = source["source_file_id"]
        evidence = source.get("lineage_evidence") or source.get("mapping_evidence") or source["relative_path"]
        rows.append({
            "lineage_id": "lin_root_" + stable_hash(source_id, 20),
            "source_file_id": source_id,
            "source_relative_path": source["relative_path"],
            "source_role": source["source_role"],
            "related_file_id": "",
            "related_relative_path": "",
            "related_role": "",
            "relationship_type": "source_root",
            "evidence_type": "registry_mapping",
            "evidence_detail": evidence,
            "shared_group_count": 0,
            "confidence": "registry_asserted",
            "review_status": source.get("source_city_mapping_review_status") or source.get("mapping_status") or "unknown",
        })
        for related_id in referenced_source_ids(evidence, path_to_id):
            if related_id == source_id:
                continue
            related = by_id[related_id]
            rows.append({
                "lineage_id": "lin_ev_" + stable_hash(source_id + "|" + related_id, 20),
                "source_file_id": source_id,
                "source_relative_path": source["relative_path"],
                "source_role": source["source_role"],
                "related_file_id": related_id,
                "related_relative_path": related["relative_path"],
                "related_role": related["source_role"],
                "relationship_type": "mapping_evidence_reference",
                "evidence_type": "mapping_evidence_path",
                "evidence_detail": related["relative_path"],
                "shared_group_count": 0,
                "confidence": "explicit_evidence_reference",
                "review_status": "documented",
            })
            evidence_pair_counts[(source["source_role"], related["source_role"], "mapping_evidence_path")] += 1

    content_pairs, content_groups, content_large = _overlap_pair_counts(
        silver_paths, "content_hash", max_group_size=max_group_size
    )
    for (left_id, right_id), count in sorted(content_pairs.items()):
        left, right = by_id[left_id], by_id[right_id]
        rows.append({
            "lineage_id": "lin_content_" + stable_hash(left_id + "|" + right_id, 20),
            "source_file_id": left_id,
            "source_relative_path": left["relative_path"],
            "source_role": left["source_role"],
            "related_file_id": right_id,
            "related_relative_path": right["relative_path"],
            "related_role": right["source_role"],
            "relationship_type": "content_overlap_candidate",
            "evidence_type": "silver_content_hash",
            "evidence_detail": f"{count} shared content_hash groups",
            "shared_group_count": count,
            "confidence": "candidate_copy_not_identity",
            "review_status": "pending_review",
        })
        evidence_pair_counts[(left["source_role"], right["source_role"], "silver_content_hash")] += 1

    identity_pairs, identity_groups, identity_large = _overlap_pair_counts(
        silver_paths, "identity_key", max_group_size=max_group_size
    )
    for (left_id, right_id), count in sorted(identity_pairs.items()):
        left, right = by_id[left_id], by_id[right_id]
        rows.append({
            "lineage_id": "lin_identity_" + stable_hash(left_id + "|" + right_id, 20),
            "source_file_id": left_id,
            "source_relative_path": left["relative_path"],
            "source_role": left["source_role"],
            "related_file_id": right_id,
            "related_relative_path": right["relative_path"],
            "related_role": right["source_role"],
            "relationship_type": "identity_overlap_version_candidate",
            "evidence_type": "silver_identity_key",
            "evidence_detail": f"{count} shared identity_key groups",
            "shared_group_count": count,
            "confidence": "same_identity_candidate",
            "review_status": "pending_version_review",
        })
        evidence_pair_counts[(left["source_role"], right["source_role"], "silver_identity_key")] += 1

    role_files = Counter(row["source_role"] for row in registry)
    role_records = Counter()
    for row in registry:
        role_records[row["source_role"]] += row["actual_records"]
    rank_ranges: dict[str, list[int]] = {}
    for role in ROLE_ORDER:
        ranks = [row["source_rank"] for row in registry if row["source_role"] == role]
        if ranks:
            rank_ranges[role] = [min(ranks), max(ranks)]

    top_content = [
        {
            "source_file_id": left,
            "source_role": by_id[left]["source_role"],
            "related_file_id": right,
            "related_role": by_id[right]["source_role"],
            "shared_content_hash_groups": count,
        }
        for (left, right), count in content_pairs.most_common(25)
    ]
    role_pair_rows = [
        {
            "source_role": key[0],
            "related_role": key[1],
            "evidence_type": key[2],
            "edge_count": count,
        }
        for key, count in sorted(evidence_pair_counts.items())
    ]
    summary = {
        "registry_files": len(registry),
        "source_city_mapping_rows": sum(1 for row in registry if row.get("source_city_mapping_id")),
        "source_city_mapping_review_status": dict(sorted(Counter(
            row.get("source_city_mapping_review_status") or "missing"
            for row in registry
        ).items())),
        "role_files": dict(sorted(role_files.items())),
        "role_records": dict(sorted(role_records.items())),
        "source_rank_ranges": rank_ranges,
        "source_priority_semantics": "lower source_rank is higher priority; Phase1 current-version order is source_rank DESC, source_file_id ASC, source_order ASC",
        "lineage_rows": len(rows),
        "root_rows": len(registry),
        "mapping_evidence_edges": sum(1 for row in rows if row["evidence_type"] == "mapping_evidence_path"),
        "content_overlap_edges": len(content_pairs),
        "content_overlap_groups": content_groups,
        "content_overlap_large_groups_starred": content_large,
        "identity_overlap_edges": len(identity_pairs),
        "identity_overlap_groups": identity_groups,
        "identity_overlap_large_groups_starred": identity_large,
        "max_group_size": max_group_size,
        "large_group_pair_policy": "star to first sorted source_file_id; conservative, not all pairs",
        "role_pair_evidence_counts": role_pair_rows,
        "top_content_overlap_edges": top_content,
        "evidence_policy": "Every lineage row is rooted in registry mapping evidence, an exact referenced registry path, a shared Silver content_hash, or a shared Silver identity_key. Content overlap is not identity.",
    }
    return rows, summary


def run_lineage(warehouse_dir: Path, output_dir: Path, *, max_group_size: int = 8) -> dict[str, Any]:
    rows, summary = build_lineage(warehouse_dir, max_group_size=max_group_size)
    output_dir.mkdir(parents=True, exist_ok=True)
    _write_csv_atomic(output_dir / "source_lineage.csv", rows, LINEAGE_FIELDS)
    write_json_atomic(output_dir / "source_lineage_summary.json", summary)
    summary["source_lineage_csv"] = str(output_dir / "source_lineage.csv")
    return summary


def main() -> None:
    parser = argparse.ArgumentParser(description="Build evidence-backed Phase1 source lineage")
    parser.add_argument("--project-root", type=Path, default=Path(__file__).resolve().parents[4])
    parser.add_argument("--warehouse", type=Path)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--max-group-size", type=int, default=8)
    args = parser.parse_args()
    root = args.project_root.resolve()
    warehouse = (args.warehouse or root / "warehouse").resolve()
    output = (args.output or root / "_phase2_data_evidence" / "dedupe").resolve()
    summary = run_lineage(warehouse, output, max_group_size=args.max_group_size)
    print(json.dumps(summary, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
