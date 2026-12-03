from __future__ import annotations

import json
import re
from collections import Counter, defaultdict
from pathlib import Path
from typing import Any

from .common import (
    CRAWLER_DIR,
    PROVINCE_GROUP_LABELS,
    SUMMARY_DIR,
    adapter_confirmation_rank,
    adapter_evidence_paths,
    build_city_canonicals,
    build_city_provinces,
    city_code_for,
    city_level_for,
    clean_scalar,
    infer_path_claims,
    infer_platform_from_filename,
    load_alias_map,
    load_schema_field_maps,
    normalize_city,
    normalize_province,
    normalize_source_role,
    platform_key_for_name,
    province_key,
    read_csv,
    stable_hash,
    write_csv_atomic,
    write_json_atomic,
)

SOURCE_FIELDS = [
    "source_file_id",
    "relative_path",
    "absolute_path",
    "file_format",
    "size_bytes",
    "modified_time",
    "source_role",
    "filename_hint",
    "source_rank",
    "schema_id",
    "province_name",
    "province_claim",
    "province_confidence",
    "province_group_label",
    "filename_leakage",
    "admin_confidence",
    "city_code",
    "city_name",
    "platform_key",
    "platform_name",
    "city_confidence",
    "platform_confidence",
    "mapping_evidence",
    "mapping_status",
    "expected_records",
    "actual_records",
    "raw_file_sha256",
    "read_status",
    "exclusion_reason",
    "error_message",
    "elapsed_sec",
    "silver_path",
    "bronze_path",
    "pipeline_version",
    "mapping_version",
]
PLATFORM_FIELDS = [
    "platform_key",
    "platform_name",
    "basis",
    "confirmation_status",
    "candidate_records",
    "city_claim_count",
    "source_file_count",
    "adapter_city_count",
    "domains",
    "first_message_date",
    "last_message_date",
    "unknown_message_date_records",
    "notes",
]
CITY_FIELDS = [
    "city_code",
    "city_name",
    "normalized_city",
    "province_name",
    "city_level",
    "code_scheme",
    "official_code_status",
    "confirmation",
    "source_file_count",
    "platform_count",
    "adapter_city_match",
    "mapping_status",
    "notes",
]
DEPARTMENT_FIELDS = [
    "department_id",
    "department_name",
    "normalized_name",
    "record_count",
    "city_count",
    "platform_count",
    "source_file_count",
    "first_message_date",
    "last_message_date",
    "mapping_version",
]
SOURCE_CITY_FIELDS = [
    "mapping_id",
    "source_file_id",
    "relative_path",
    "source_role",
    "province_name",
    "province_claim",
    "province_confidence",
    "province_group_label",
    "filename_leakage",
    "admin_confidence",
    "city_code",
    "city_name",
    "platform_key",
    "platform_name",
    "city_confidence",
    "platform_confidence",
    "mapping_method",
    "mapping_evidence",
    "review_status",
    "mapping_version",
]
CONFLICT_FIELDS = [
    "conflict_id",
    "conflict_type",
    "source_file_id",
    "relative_path",
    "source_schema",
    "field_name",
    "path_value",
    "record_value",
    "record_count",
    "severity",
    "resolution",
    "status",
    "mapping_version",
]
REVIEW_FIELDS = [
    "review_id",
    "issue_type",
    "priority",
    "source_file_id",
    "relative_path",
    "source_schema",
    "field_name",
    "current_value",
    "proposed_value",
    "evidence",
    "status",
    "mapping_version",
]


def _primary_rows(project_root: Path, phase0_dir: Path) -> list[dict[str, str]]:
    inventory = read_csv(phase0_dir / "inventories" / "file_inventory.csv")
    rows = []
    for row in inventory:
        status = row.get("parse_status", "")
        rel = row.get("relative_path", "").replace("\\", "/")
        if status not in {"scanned_success", "scanned_backup"}:
            continue
        if not rel.startswith("data/"):
            continue
        if row.get("file_format") not in {"xlsx", "jsonl", "backup", "bak"}:
            continue
        if not (project_root / rel).is_file():
            continue
        rows.append(row)
    return rows


def _scan_rows(phase0_dir: Path) -> dict[str, dict[str, str]]:
    result: dict[str, dict[str, str]] = {}
    for name in ("xlsx_scan_files.csv", "jsonl_scan_files.csv"):
        path = phase0_dir / "inventories" / name
        if not path.is_file():
            continue
        for row in read_csv(path):
            result[row["path"].replace("\\", "/")] = row
    return result


def _adapter_indexes(adapter_rows: list[dict[str, str]]) -> tuple[dict[str, list[dict[str, str]]], dict[str, list[dict[str, str]]]]:
    exact: dict[str, list[dict[str, str]]] = defaultdict(list)
    by_parent: dict[str, list[dict[str, str]]] = defaultdict(list)
    for row in adapter_rows:
        evidence = row.get("数据覆盖证据", "")
        for evidence_path in adapter_evidence_paths(evidence):
            exact[evidence_path].append(row)
        code_path = row.get("代码路径", "").split(":L", 1)[0].replace("\\", "/")
        if code_path.startswith("data/"):
            by_parent[str(Path(code_path).parent).replace("\\", "/")].append(row)
    return exact, by_parent


def _best_adapter(candidates: list[dict[str, str]]) -> dict[str, str] | None:
    if not candidates:
        return None
    return sorted(
        candidates,
        key=lambda row: (
            adapter_confirmation_rank(row.get("平台确认状态", "")),
            0 if row.get("角色") == "采集/更新" else 1,
            row.get("平台键", ""),
            row.get("代码路径", ""),
        ),
    )[0]


def _stem(value: str) -> str:
    stem = Path(value).stem
    for suffix in ("_改表头", ".checkpoint", ".progress", "_data", "_failed"):
        stem = stem.replace(suffix, "")
    return stem


def _match_adapter(
    rel: str,
    city: str,
    exact: dict[str, list[dict[str, str]]],
    by_parent: dict[str, list[dict[str, str]]],
) -> tuple[dict[str, str] | None, str, int]:
    candidates = exact.get(rel, [])
    if candidates:
        best = _best_adapter(candidates)
        domains = sorted({row.get("平台键", "") for row in candidates if row.get("平台键")})
        return best, "adapter_data_evidence_exact_path", len(domains)
    parent = str(Path(rel).parent).replace("\\", "/")
    source_stem = _stem(rel)
    local = []
    for row in by_parent.get(parent, []):
        if normalize_city(row.get("城市")) != normalize_city(city):
            continue
        code_stem = _stem(row.get("代码路径", "").split(":L", 1)[0])
        if code_stem and (code_stem in source_stem or source_stem in code_stem):
            local.append(row)
    if local:
        best = _best_adapter(local)
        domains = sorted({row.get("平台键", "") for row in local if row.get("平台键")})
        return best, "adapter_code_module_match", len(domains)
    return None, "", 0


def _department_rows(phase0_dir: Path, mapping_version: str) -> list[dict[str, Any]]:
    facts = [
        phase0_dir / "tmp" / "xlsx_record_facts.parquet",
        phase0_dir / "tmp" / "jsonl_record_facts.parquet",
    ]
    facts = [path for path in facts if path.is_file()]
    if not facts:
        return []
    import polars as pl

    frame = (
        pl.scan_parquet([str(path) for path in facts])
        .filter(pl.col("department_norm").is_not_null() & (pl.col("department_norm") != ""))
        .group_by("department_norm")
        .agg(
            pl.len().alias("record_count"),
            pl.col("city_claim").filter(pl.col("city_claim") != "").n_unique().alias("city_count"),
            pl.col("platform_claim").filter(pl.col("platform_claim") != "").n_unique().alias("platform_count"),
            pl.col("file_id").n_unique().alias("source_file_count"),
            pl.col("message_date").filter(pl.col("message_date") != "").min().alias("first_message_date"),
            pl.col("message_date").filter(pl.col("message_date") != "").max().alias("last_message_date"),
        )
        .sort("department_norm")
        .collect(engine="streaming")
    )
    rows = []
    for item in frame.to_dicts():
        name = item["department_norm"]
        rows.append(
            {
                "department_id": "dept_" + stable_hash(name, 12),
                "department_name": name,
                "normalized_name": re.sub(r"\s+", "", name),
                "record_count": int(item["record_count"] or 0),
                "city_count": int(item["city_count"] or 0),
                "platform_count": int(item["platform_count"] or 0),
                "source_file_count": int(item["source_file_count"] or 0),
                "first_message_date": item.get("first_message_date") or "",
                "last_message_date": item.get("last_message_date") or "",
                "mapping_version": mapping_version,
            }
        )
    return rows


def build_registries(
    project_root: Path,
    phase0_dir: Path,
    warehouse_dir: Path,
    evidence_dir: Path,
    mapping_version: str,
    pipeline_version: str,
    source_priority: dict[str, int],
) -> dict[str, Any]:
    inventory = read_csv(phase0_dir / "inventories" / "file_inventory.csv")
    primary = _primary_rows(project_root, phase0_dir)
    scans = _scan_rows(phase0_dir)
    baseline_hashes: dict[str, str] = {}
    baseline_roles: dict[str, str] = {}
    baseline_hash_path = warehouse_dir / "manifests" / "raw_file_sha256.csv"
    if baseline_hash_path.is_file():
        for hash_row in read_csv(baseline_hash_path):
            relative = hash_row.get("relative_path") or hash_row.get("path") or ""
            digest = hash_row.get("raw_file_sha256") or hash_row.get("sha256") or ""
            if relative and digest:
                normalized_relative = relative.replace("\\", "/")
                baseline_hashes[normalized_relative] = digest
                baseline_roles[normalized_relative] = hash_row.get("file_role", "")
    schema_mapping = read_csv(phase0_dir / "inventories" / "schema_mapping.csv")
    alias_map = load_alias_map(schema_mapping)
    schema_field_maps = load_schema_field_maps(schema_mapping)
    adapters = read_csv(phase0_dir / "inventories" / "platform_city_adapter.csv")
    exact_adapters, adapters_by_parent = _adapter_indexes(adapters)
    canonicals = build_city_canonicals(inventory)
    city_provinces = build_city_provinces(inventory)
    adapter_cities = {normalize_city(row.get("城市")) for row in adapters if row.get("城市")}
    baseline_group_pairs: set[tuple[str, str]] = set()
    baseline_filename_pairs: set[tuple[str, str]] = set()
    path_claim_audit_path = project_root / "_phase1_evidence" / "baseline" / "path_claim_audit.csv"
    if path_claim_audit_path.is_file():
        for audit_row in read_csv(path_claim_audit_path):
            pair = (audit_row.get("province_claim", ""), audit_row.get("city_claim", ""))
            if audit_row.get("province_is_group_label", "").lower() == "true":
                baseline_group_pairs.add(pair)
            if audit_row.get("filename_like_city", "").lower() == "true":
                baseline_filename_pairs.add(pair)

    source_rows: list[dict[str, Any]] = []
    mapping_rows: list[dict[str, Any]] = []
    for item in primary:
        rel = item["relative_path"].replace("\\", "/")
        scan = scans.get(rel, {})
        province, city = infer_path_claims(rel, item.get("estimated_city", ""), canonicals, city_provinces)
        city = city or "unknown"
        province = province or "unknown"
        scan_province = clean_scalar(scan.get("province_claim"))
        scan_city = clean_scalar(scan.get("city_claim"))
        province_group_label = (
            province in PROVINCE_GROUP_LABELS
            or scan_province in PROVINCE_GROUP_LABELS
            or (scan_province, scan_city) in baseline_group_pairs
            or any(f"/{label}/" in rel for label in PROVINCE_GROUP_LABELS)
        )
        filename_leakage = bool(
            (scan_province, scan_city) in baseline_filename_pairs
            or re.search(r"\.(?:jsonl|xlsx|xls)(?:$|\.)", scan_city, re.IGNORECASE)
            or "checkpoint" in scan_city.lower()
            or "progress" in scan_city.lower()
            or re.search(r"\.(?:jsonl|xlsx|xls)$", city, re.IGNORECASE)
        )
        if province in PROVINCE_GROUP_LABELS:
            province = "unknown"
        if province_group_label and province != "unknown":
            province_confidence = "inferred_group_label_alias"
        elif province != "unknown":
            province_confidence = "path_claim"
        else:
            province_confidence = "unknown"
        path_platform = clean_scalar(scan.get("platform_claim")) or infer_platform_from_filename(rel)
        adapter, method, adapter_domain_count = _match_adapter(rel, city, exact_adapters, adapters_by_parent)
        if adapter:
            platform_name = clean_scalar(adapter.get("平台名称")) or path_platform
            platform_key = platform_key_for_name(adapter.get("平台键"))
            platform_confidence = "confirmed" if method == "adapter_data_evidence_exact_path" else "inferred"
            if "数据工作表/字段" in adapter.get("城市确认等级", ""):
                city_confidence = "record_field"
            else:
                city_confidence = "confirmed" if adapter.get("城市确认等级", "").startswith("确认") else "path_claim"
            evidence = f"{method}; {adapter.get('代码路径', '')}; {adapter.get('数据覆盖证据', '')[:500]}"
        else:
            platform_name = path_platform
            platform_key = platform_key_for_name(path_platform)
            platform_confidence = "inferred" if platform_key != "unknown" else "unknown"
            city_confidence = "path_claim" if normalize_city(city) != "unknown" else "unknown"
            evidence = "phase0_path_claim; " + rel
        if province_group_label or filename_leakage:
            city_confidence = "path_claim"
        admin_confidence = city_confidence
        role = normalize_source_role(scan.get("source_role", ""), rel)
        baseline_role = baseline_roles.get(rel, "")
        if rel.lower().endswith(".jsonl") and baseline_role:
            role = "jsonl_backup" if "backup" in baseline_role.lower() else "jsonl_primary"
        if rel == "data/苏州.xlsx":
            role = "standalone"
        filename_hint = "checkpoint" if "checkpoint" in rel.lower() else ("progress" if "progress" in rel.lower() else "")
        source_file_id = "sf_" + stable_hash(rel, 20)
        schema_id = scan.get("schema_id", "") or scan.get("top_schema_ids", "")
        expected = scan.get("nonempty_records", "") or scan.get("message_records", "")
        mapping_status = "mapped" if normalize_city(city) != "unknown" and platform_key != "unknown" and not province_group_label and not filename_leakage else "review_required"
        source_rows.append(
            {
                "source_file_id": source_file_id,
                "relative_path": rel,
                "absolute_path": str(project_root / rel),
                "file_format": item.get("file_format", ""),
                "size_bytes": int(item.get("size_bytes") or 0),
                "modified_time": item.get("modified_time", ""),
                "source_role": role,
                "filename_hint": filename_hint,
                "source_rank": 0,
                "schema_id": schema_id,
                "province_name": province,
                "province_claim": scan_province,
                "province_confidence": province_confidence,
                "province_group_label": province_group_label,
                "filename_leakage": filename_leakage,
                "admin_confidence": admin_confidence,
                "city_code": city_code_for(province, city),
                "city_name": city,
                "platform_key": platform_key,
                "platform_name": platform_name,
                "city_confidence": city_confidence,
                "platform_confidence": platform_confidence,
                "mapping_evidence": evidence,
                "mapping_status": mapping_status,
                "expected_records": int(expected or 0),
                "actual_records": 0,
                "raw_file_sha256": baseline_hashes.get(rel, ""),
                "read_status": "excluded_backup" if role == "jsonl_backup" else "pending",
                "exclusion_reason": "Backup hashed for provenance only; excluded from formal processing." if role == "jsonl_backup" else "",
                "error_message": "",
                "elapsed_sec": 0.0,
                "silver_path": "",
                "bronze_path": "",
                "pipeline_version": pipeline_version,
                "mapping_version": mapping_version,
            }
        )
        mapping_rows.append(
            {
                "mapping_id": "map_" + stable_hash(rel, 20),
                "source_file_id": source_file_id,
                "relative_path": rel,
                "source_role": role,
                "province_name": province,
                "province_claim": scan_province,
                "province_confidence": province_confidence,
                "province_group_label": province_group_label,
                "filename_leakage": filename_leakage,
                "admin_confidence": admin_confidence,
                "city_code": city_code_for(province, city),
                "city_name": city,
                "platform_key": platform_key,
                "platform_name": platform_name,
                "city_confidence": city_confidence,
                "platform_confidence": platform_confidence,
                "mapping_method": method or "phase0_path_claim",
                "mapping_evidence": evidence,
                "review_status": "accepted" if mapping_status == "mapped" else "pending",
                "mapping_version": mapping_version,
            }
        )

    province_display: dict[str, str] = {}
    for inventory_row in inventory:
        parts = inventory_row.get("relative_path", "").replace("\\", "/").split("/")
        if SUMMARY_DIR not in parts:
            continue
        index = parts.index(SUMMARY_DIR)
        if len(parts) > index + 1:
            display = normalize_province(parts[index + 1])
            if display not in PROVINCE_GROUP_LABELS:
                province_display.setdefault(province_key(display), display)
    preferred_city: dict[tuple[str, str], tuple[str, str]] = {}
    known_provinces_by_city: dict[str, set[str]] = defaultdict(set)
    for row in source_rows:
        normalized = normalize_city(row["city_name"])
        if row["province_name"] in {"", "unknown"}:
            continue
        key = province_key(row["province_name"])
        known_provinces_by_city[normalized].add(key)
        display = province_display.get(key, row["province_name"])
        code = city_code_for(display, row["city_name"])
        preferred_city.setdefault((normalized, key), (display, code))
    mapping_by_file = {row["source_file_id"]: row for row in mapping_rows}
    for row in source_rows:
        normalized = normalize_city(row["city_name"])
        key = province_key(row["province_name"]) if row["province_name"] not in {"", "unknown"} else ""
        chosen = preferred_city.get((normalized, key))
        if chosen is None and not key and len(known_provinces_by_city.get(normalized, set())) == 1:
            only_key = next(iter(known_provinces_by_city[normalized]))
            chosen = preferred_city.get((normalized, only_key))
        if chosen is not None:
            row["province_name"], row["city_code"] = chosen
            if row["province_confidence"] == "unknown":
                row["province_confidence"] = "inferred_from_city_registry"
            mapping = mapping_by_file[row["source_file_id"]]
            mapping["province_name"] = row["province_name"]
            mapping["province_confidence"] = row["province_confidence"]
            mapping["city_code"] = row["city_code"]

    source_rows.sort(key=lambda row: (source_priority.get(row["source_role"], 99), row["relative_path"]))
    for rank, row in enumerate(source_rows, 1):
        row["source_rank"] = rank

    platform_inventory = read_csv(phase0_dir / "inventories" / "platform_inventory.csv")
    platform_aggregates: dict[str, dict[str, Any]] = {}
    for row in platform_inventory:
        key = platform_key_for_name(row.get("platform"))
        aggregate = platform_aggregates.setdefault(
            key,
            {
                "platform_key": key,
                "platform_name": row.get("platform") or key,
                "basis": row.get("basis", ""),
                "confirmation_status": row.get("confirmation_status", ""),
                "candidate_records": int(row.get("candidate_records") or 0),
                "city_claim_count": int(row.get("city_claim_count") or 0),
                "source_file_count": 0,
                "adapter_city_count": 0,
                "domains": "",
                "first_message_date": row.get("first_message_date", ""),
                "last_message_date": row.get("last_message_date", ""),
                "unknown_message_date_records": int(row.get("unknown_message_date_records") or 0),
                "notes": row.get("notes", ""),
            },
        )
        aggregate["candidate_records"] += int(row.get("candidate_records") or 0)
    for row in adapters:
        key = platform_key_for_name(row.get("平台键"))
        aggregate = platform_aggregates.setdefault(
            key,
            {
                "platform_key": key,
                "platform_name": row.get("平台名称") or key,
                "basis": "adapter",
                "confirmation_status": row.get("平台确认状态", ""),
                "candidate_records": 0,
                "city_claim_count": 0,
                "source_file_count": 0,
                "adapter_city_count": 0,
                "domains": row.get("平台键", ""),
                "first_message_date": "",
                "last_message_date": "",
                "unknown_message_date_records": 0,
                "notes": row.get("风险", ""),
            },
        )
        aggregate["adapter_city_count"] += 1
        domains = {item.strip() for item in aggregate["domains"].split(";") if item.strip()}
        domains.add(row.get("平台键", ""))
        aggregate["domains"] = ";".join(sorted(domains))
    source_file_counts = Counter(row["platform_key"] for row in source_rows)
    for key, aggregate in platform_aggregates.items():
        aggregate["source_file_count"] = source_file_counts.get(key, 0)
    platform_rows = sorted(platform_aggregates.values(), key=lambda row: row["platform_key"])

    city_aggregates: dict[str, dict[str, Any]] = {}
    for row in source_rows:
        code = row["city_code"]
        aggregate = city_aggregates.setdefault(
            code,
            {
                "city_code": code,
                "city_name": row["city_name"],
                "normalized_city": normalize_city(row["city_name"]),
                "province_name": row["province_name"],
                "city_level": city_level_for(row["city_name"]),
                "code_scheme": "internal_stable_v1",
                "official_code_status": "pending_official_code",
                "confirmation": row["city_confidence"],
                "source_file_count": 0,
                "platform_count": 0,
                "adapter_city_match": normalize_city(row["city_name"]) in adapter_cities,
                "mapping_status": row["mapping_status"],
                "notes": "Internal stable key; not an official administrative code. city_level is an internal name-based inference.",
            },
        )
        aggregate["source_file_count"] += 1
    for row in source_rows:
        city_aggregates[row["city_code"]]["platform_count"] = len(
            {item["platform_key"] for item in source_rows if item["city_code"] == row["city_code"]}
        )
    cities_by_normalized = {row["normalized_city"]: row for row in city_aggregates.values()}
    for normalized in adapter_cities:
        if not normalized:
            continue
        existing = cities_by_normalized.get(normalized)
        if existing is not None:
            existing["adapter_city_match"] = True
            continue
        province = city_provinces.get(normalized, "unknown")
        code = city_code_for(province, normalized)
        city_aggregates[code] = {
            "city_code": code,
            "city_name": normalized,
            "normalized_city": normalized,
            "province_name": province,
            "city_level": city_level_for(normalized),
            "code_scheme": "internal_stable_v1",
            "official_code_status": "pending_official_code",
            "confirmation": "adapter_only",
            "source_file_count": 0,
            "platform_count": 0,
            "adapter_city_match": True,
            "mapping_status": "adapter_only",
            "notes": "Adapter-only city; no primary source file mapped.",
        }
        cities_by_normalized[normalized] = city_aggregates[code]
    if "unknown" not in city_aggregates:
        city_aggregates["unknown"] = {
            "city_code": "unknown",
            "city_name": "unknown",
            "normalized_city": "unknown",
            "province_name": "unknown",
            "city_level": "unknown",
            "code_scheme": "literal_unknown",
            "official_code_status": "not_applicable",
            "confirmation": "unknown",
            "source_file_count": 0,
            "platform_count": 0,
            "adapter_city_match": False,
            "mapping_status": "unknown",
            "notes": "Unknown city is preserved explicitly.",
        }
    city_rows = sorted(city_aggregates.values(), key=lambda row: (row["province_name"], row["city_name"]))

    department_rows = _department_rows(phase0_dir, mapping_version)

    conflicts: list[dict[str, Any]] = []
    schema_issue_counts: Counter[tuple[str, str, str, str, str]] = Counter()
    for row in schema_mapping:
        if row.get("ambiguity") == "yes" or row.get("mapping_method") == "unmapped":
            key = (
                row.get("source_schema", ""),
                row.get("raw_field_name", ""),
                row.get("standard_field_name", ""),
                row.get("mapping_method", ""),
                row.get("ambiguity", ""),
            )
            schema_issue_counts[key] += 1
    for (schema, raw, standard, method, ambiguity), count in sorted(schema_issue_counts.items()):
        conflicts.append(
            {
                "conflict_id": "conf_" + stable_hash(f"{schema}|{raw}|{standard}|{method}", 20),
                "conflict_type": "schema_mapping_ambiguity" if ambiguity == "yes" else "unmapped_source_field",
                "source_file_id": "",
                "relative_path": "",
                "source_schema": schema,
                "field_name": raw,
                "path_value": standard,
                "record_value": "",
                "record_count": count,
                "severity": "medium" if standard != "other" else "low",
                "resolution": "first_nonempty_for_duplicate_alias; unmapped_retained_in_raw_extension",
                "status": "documented",
                "mapping_version": mapping_version,
            }
        )

    for source in source_rows:
        for flag, field_name, severity in (
            ("province_group_label", "province_name", "high"),
            ("filename_leakage", "city_name", "high"),
        ):
            if not source.get(flag):
                continue
            conflicts.append(
                {
                    "conflict_id": "conf_" + stable_hash(f"{flag}|{source['source_file_id']}", 20),
                    "conflict_type": flag,
                    "source_file_id": source["source_file_id"],
                    "relative_path": source["relative_path"],
                    "source_schema": source.get("schema_id", ""),
                    "field_name": field_name,
                    "path_value": source.get("province_name", "") if field_name == "province_name" else source.get("city_name", ""),
                    "record_value": "",
                    "record_count": int(source.get("expected_records") or 0),
                    "severity": severity,
                    "resolution": "admin_confidence_downgraded_to_path_claim; province_group_label_not_used_as_province; filename_not_used_as_city",
                    "status": "pending",
                    "mapping_version": mapping_version,
                }
            )

    reviews: list[dict[str, Any]] = []
    schemas_with_issues: dict[str, list[tuple[str, str, str]]] = defaultdict(list)
    for (schema, raw, standard, method, ambiguity), _count in schema_issue_counts.items():
        schemas_with_issues[schema].append((raw, standard, method))
    for row in source_rows:
        if row.get("province_group_label"):
            reviews.append(_review_row(row, "province_group_label", "high", "province_name", "group_label", row.get("province_name", ""), "Path province component is a grouping label, not a province; admin confidence downgraded.", mapping_version))
        if row.get("filename_leakage"):
            reviews.append(_review_row(row, "filename_leakage", "high", "city_name", "filename", row.get("city_name", ""), "Phase0 city claim leaked a filename; filename is not used as city evidence.", mapping_version))
        if row["city_code"] == "unknown":
            reviews.append(_review_row(row, "unknown_city", "high", "city_name", row["city_name"], "", "No reliable path or record city.", mapping_version))
        if row["platform_key"] == "unknown":
            reviews.append(_review_row(row, "unknown_platform", "medium", "platform_key", "unknown", "", "No filename or adapter evidence.", mapping_version))
        for schema in [item for item in row["schema_id"].split("|") if item]:
            issues = schemas_with_issues.get(schema, [])
            critical = [item for item in issues if item[1] in {"message_time", "title", "body", "reply_body", "reply_department", "message_id"}]
            if critical:
                raw, standard, method = critical[0]
                reviews.append(_review_row(row, "ambiguous_core_schema", "medium", raw, standard, "", f"schema={schema}; method={method}; ambiguous_alias", mapping_version))

    manifests = warehouse_dir / "manifests"
    write_csv_atomic(manifests / "source_file_registry.csv", source_rows, SOURCE_FIELDS)
    write_csv_atomic(manifests / "platform_registry.csv", platform_rows, PLATFORM_FIELDS)
    write_csv_atomic(manifests / "city_registry.csv", city_rows, CITY_FIELDS)
    write_csv_atomic(manifests / "department_registry.csv", department_rows, DEPARTMENT_FIELDS)
    write_csv_atomic(manifests / "source_city_mapping.csv", mapping_rows, SOURCE_CITY_FIELDS)
    write_csv_atomic(manifests / "mapping_conflicts.csv", conflicts, CONFLICT_FIELDS)
    write_csv_atomic(manifests / "mapping_review_queue.csv", reviews, REVIEW_FIELDS)

    summary = {
        "source_files": len(source_rows),
        "source_roles": dict(Counter(row["source_role"] for row in source_rows)),
        "formal_source_files": sum(1 for row in source_rows if row["source_role"] != "jsonl_backup"),
        "excluded_backup_files": sum(1 for row in source_rows if row["source_role"] == "jsonl_backup"),
        "excluded_backup_records": sum(int(row["expected_records"]) for row in source_rows if row["source_role"] == "jsonl_backup"),
        "formal_expected_records": sum(int(row["expected_records"]) for row in source_rows if row["source_role"] != "jsonl_backup"),
        "platforms": len(platform_rows),
        "cities": len(city_rows),
        "departments": len(department_rows),
        "schema_mapping_rows": len(schema_mapping),
        "alias_fields": len(alias_map),
        "schema_field_maps": len(schema_field_maps),
        "schema_conflicts": len(conflicts),
        "review_queue_rows": len(reviews),
        "adapter_rows": len(adapters),
        "adapter_exact_path_files": sum(1 for row in source_rows if row["platform_confidence"] == "confirmed"),
        "baseline_sha256_available": len(baseline_hashes),
        "known_city_files": sum(1 for row in source_rows if row["city_code"] != "unknown"),
        "known_platform_files": sum(1 for row in source_rows if row["platform_key"] != "unknown"),
        "province_group_label_files": sum(1 for row in source_rows if row.get("province_group_label")),
        "filename_leakage_files": sum(1 for row in source_rows if row.get("filename_leakage")),
        "manifests": [str(manifests / name) for name in (
            "source_file_registry.csv",
            "platform_registry.csv",
            "city_registry.csv",
            "department_registry.csv",
            "source_city_mapping.csv",
            "mapping_conflicts.csv",
            "mapping_review_queue.csv",
        )],
        "mapping_version": mapping_version,
        "pipeline_version": pipeline_version,
        "phase0_read_only": True,
    }
    write_json_atomic(evidence_dir / "registry_build_summary.json", summary)
    return summary


def _review_row(
    source: dict[str, Any],
    issue_type: str,
    priority: str,
    field_name: str,
    current_value: str,
    proposed_value: str,
    evidence: str,
    mapping_version: str,
) -> dict[str, Any]:
    return {
        "review_id": "review_" + stable_hash(f"{source['source_file_id']}|{issue_type}|{field_name}|{current_value}", 20),
        "issue_type": issue_type,
        "priority": priority,
        "source_file_id": source["source_file_id"],
        "relative_path": source["relative_path"],
        "source_schema": source.get("schema_id", ""),
        "field_name": field_name,
        "current_value": current_value,
        "proposed_value": proposed_value,
        "evidence": evidence,
        "status": "pending",
        "mapping_version": mapping_version,
    }
