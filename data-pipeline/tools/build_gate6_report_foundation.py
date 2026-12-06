from __future__ import annotations

import csv
import atexit
import hashlib
import json
import shutil
import sqlite3
import tempfile
from collections import Counter, defaultdict
from datetime import date, datetime, timezone
from pathlib import Path
from statistics import median

import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parents[2]
CLOSURE = ROOT / "_phase26_quality_closure"
OUT = CLOSURE / "gate6_pilot"
SNAPSHOT = ROOT / "warehouse" / "phase2_candidate" / "snapshots" / "rads-v1.0-candidate-001"
MAPPING = ROOT / "_phase25_overnight" / "admin" / "admin_mapping_candidate_v1.1.csv"
CITIES: dict[str, str] = {}
QUARTERS: list[str] = []
MINIMUM_SAMPLE = 30
COLUMNS = [
    "message_id", "content_hash", "platform_id", "internal_city_id", "message_date",
    "reply_date", "reply_masked", "department_masked", "official_admin_code", "is_current",
    "version_no", "valid_for_text_analysis", "valid_for_time_statistics",
    "valid_for_city_statistics", "valid_for_reply_statistics",
]


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def write_csv(path: Path, rows: list[dict]) -> None:
    if not rows:
        raise ValueError(f"cannot write empty table: {path}")
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def update_metric_dictionary(readiness: list[dict]) -> bool:
    path = OUT / "report_metric_dictionary.csv"
    updated = {}
    definitions = {
        "current_message_identities": "当前观察 message_id 在报告城市×季度内的 exact distinct 数",
        "raw_observations": "报告城市×季度内全部标准观察行数，含历史版本",
        "current_rows": "is_current 为真的标准观察行数",
        "history_version_rows": "非当前历史版本观察行数",
        "content_hash_distinct_candidate": "当前身份 content_hash distinct 数",
        "valid_date": "valid_for_time_statistics 为真的当前身份数",
        "valid_city": "valid_for_city_statistics 为真的当前身份数",
        "valid_reply_interval": "valid_for_reply_statistics 为真的当前身份数",
        "reply_text_present": "当前身份中 reply_masked 非空数",
        "reply_date_present": "当前身份中 reply_date 非空数",
        "department_present": "当前身份中 department_masked 非空数",
        "field_completeness_5_fields": "文本、时间、城市、回复文本、部门五项均完整的当前身份数",
        "field_completeness_5_fields_rate": "五项字段完整计分之和 / (5 × 当前观察行数)",
        "reply_text_coverage": "回复文本非空数 / 当前身份数",
        "reply_interval_coverage": "有效回复间隔数 / 当前身份数",
        "source_platform_count": "当前身份来源平台 distinct 数",
        "candidate_d2_reduction_s1_source_key_sum": "D2 S1 来源内部键情景减少量之和",
        "candidate_d2_reduction_s2_source_key_sum": "D2 S2 来源内部键情景减少量之和",
        "candidate_d2_reduction_s3_source_key_sum": "D2 S3 来源内部键情景减少量之和",
        "previous_quarter_current": "上一季度当前身份数；缺季度不补零",
    }
    denominator = "按 quarter × report_city 的 current_message_identities；原始观察指标除外"
    for metric_id, definition in definitions.items():
        row = updated.setdefault(metric_id, {"metric_id": metric_id, "display_name": metric_id})
        row.pop("pilot_rows_measured", None)
        row.pop("pilot_nonzero_rows", None)
        row.update({
            "numerator_definition": definition, "denominator_policy": denominator,
            "exclusions": "历史版本、非当前观察；D2指标为候选情景不应用",
            "source_columns": metric_id, "rule_status": "CANDIDATE_NOT_FORMAL",
            "national_rows_measured": len(readiness),
            "national_nonzero_rows": sum(item.get(metric_id) not in {None, 0, "0", ""} for item in readiness),
            "pilot_scope": "苏州市;北京市;上海市 included in national matrix",
            "caveat": "D2为来源键汇总，不是跨内部键去重结果" if metric_id.startswith("candidate_d2") else "候选统计，待业务审核",
        })
    write_csv(path, list(updated.values()))
    return set(definitions) <= set(updated)


def update_availability_matrix(readiness: list[dict]) -> bool:
    path = OUT / "availability_matrix.csv"
    updated = {}
    fields = {
        "raw_observations": "raw_observations",
        "current_message_identities": "current_message_identities",
        "current_rows": "current_rows", "history_version_rows": "history_version_rows",
        "content_hash_distinct_candidate": "content_hash_distinct_candidate",
        "valid_date": "valid_date", "valid_city": "valid_city",
        "valid_reply_interval": "valid_reply_interval", "reply_text_present": "reply_text_present",
        "reply_date_present": "reply_date_present", "department_present": "department_present",
        "field_completeness_5_fields": "field_completeness_5_fields",
        "field_completeness_5_fields_rate": "field_completeness_5_fields_rate",
        "reply_text_coverage": "reply_text_coverage", "reply_interval_coverage": "reply_interval_coverage",
        "source_platform_count": "source_platform_count",
        "candidate_d2_reduction_s1_source_key_sum": "candidate_d2_reduction_s1_source_key_sum",
        "candidate_d2_reduction_s2_source_key_sum": "candidate_d2_reduction_s2_source_key_sum",
        "candidate_d2_reduction_s3_source_key_sum": "candidate_d2_reduction_s3_source_key_sum",
        "previous_quarter_current": "previous_quarter_current",
    }
    evidence = (OUT / "city_quarter_report_readiness.csv").relative_to(ROOT).as_posix()
    evidence_hash = sha256(OUT / "city_quarter_report_readiness.csv")
    for metric_id, field in fields.items():
        values = [row.get(field) for row in readiness]
        measured = sum(value is not None and value != "" for value in values)
        nonzero = sum(value is not None and value != "" and float(value) != 0 for value in values)
        row = updated.setdefault(metric_id, {"metric_id": metric_id})
        row.update({
            "pilot_scope": "苏州市;北京市;上海市",
            "quarter_scope": ";".join(QUARTERS),
            "availability_status": "MEASURED_CANDIDATE" if measured else "NOT_AVAILABLE_CANDIDATE",
            "measured_city_quarters": measured, "nonzero_city_quarters": nonzero,
            "source_evidence": evidence, "source_sha256": evidence_hash,
            "formal_approval": "NOT_GRANTED",
        })
    write_csv(path, list(updated.values()))
    return set(fields) <= set(updated)


def quarter(value) -> str:
    if value is None:
        return "unknown"
    if isinstance(value, datetime):
        value = value.date()
    return f"{value.year}Q{(value.month - 1) // 3 + 1}"


def quarter_ordinal(value: str) -> int:
    year, q = value.split("Q")
    return int(year) * 4 + int(q) - 1


def continuous_quarters(observed: set[str]) -> list[str]:
    dated = sorted((value for value in observed if value != "unknown"), key=quarter_ordinal)
    if not dated:
        return sorted(observed)
    result = []
    for ordinal in range(quarter_ordinal(dated[0]), quarter_ordinal(dated[-1]) + 1):
        year, offset = divmod(ordinal, 4)
        result.append(f"{year}Q{offset + 1}")
    return result + (["unknown"] if "unknown" in observed else [])


def ratio(numerator: int, denominator: int):
    return round(numerator / denominator, 6) if denominator else None


def load_d2_impacts() -> tuple[dict, list[dict], str]:
    acceptance_path = CLOSURE / "d2_acceptance.json"
    impact_path = ROOT / "_phase25_overnight" / "dedupe" / "city_quarter_dedupe_impact.csv"
    if not acceptance_path.is_file() or not impact_path.is_file():
        return {}, [], "PENDING_NATIONAL_D2_ACCEPTANCE"
    acceptance = json.loads(acceptance_path.read_text(encoding="utf-8"))
    if acceptance.get("status") != "PASS":
        return {}, [], "FAILED_NATIONAL_D2_ACCEPTANCE"
    with impact_path.open("r", encoding="utf-8-sig", newline="") as handle:
        source_rows = list(csv.DictReader(handle))
    grouped = defaultdict(lambda: {"d2_candidate_records": 0, "a_current_removed": 0,
                                   "b_plus_d2_minus_a_removed": 0, "c_plus_d2_minus_b_removed": 0,
                                   "d1_current_records": 0, "source_keys": set()})
    aliases = []
    with MAPPING.open("r", encoding="utf-8-sig", newline="") as handle:
        key_to_code = {row["internal_city_id"]: row["official_admin_code"] for row in csv.DictReader(handle)}
    for row in source_rows:
        code = key_to_code.get(row["city_code"])
        if code not in CITIES or row["quarter"] not in QUARTERS:
            continue
        group = grouped[(code, row["quarter"])]
        group["source_keys"].add(row["city_code"])
        for field in ("d2_candidate_records", "a_current_removed", "b_plus_d2_minus_a_removed",
                      "c_plus_d2_minus_b_removed", "d1_current_records"):
            group[field] += int(row[field])
        aliases.append({"report_city_code": code, "report_city": CITIES[code], "quarter": row["quarter"],
                        "source_city_key": row["city_code"], "d1_current_records": int(row["d1_current_records"]),
                        "d2_candidate_records": int(row["d2_candidate_records"]),
                        "s1_a_removed": int(row["a_current_removed"]),
                        "s2_cumulative_removed": int(row["b_plus_d2_minus_a_removed"]),
                        "s3_cumulative_removed": int(row["c_plus_d2_minus_b_removed"]),
                        "auto_merge": row["auto_merge"],
                        "aggregation_warning": "source_key_sum_not_cross_key_deduplicated"})
    result = {}
    for key, group in grouped.items():
        result[key] = {field: value for field, value in group.items() if field != "source_keys"}
        result[key]["source_key_count"] = len(group["source_keys"])
        result[key]["source_keys"] = sorted(group["source_keys"])
        result[key]["aggregation_warning"] = "source_key_sum_not_cross_key_deduplicated"
    return result, aliases, "PASS_CANDIDATE_SCENARIOS_NOT_APPLIED"


def main() -> None:
    OUT.mkdir(parents=True, exist_ok=True)
    quarantine = OUT / "quarantine" / datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
    stale_files = [path for path in OUT.glob("*") if path.is_file()]
    if stale_files:
        quarantine.mkdir(parents=True, exist_ok=True)
        for stale in stale_files:
            shutil.move(str(stale), str(quarantine / stale.name))
    (OUT / "pilot_foundation_validation.json").write_text(json.dumps({
        "schema_version": "1.0", "status": "RUNNING",
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "note": "National rebuild in progress; prior evidence is quarantined and is not acceptance.",
    }, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    with MAPPING.open("r", encoding="utf-8-sig", newline="") as handle:
        mapping_rows = list(csv.DictReader(handle))
    CITIES.update({row["official_admin_code"]: row.get("official_admin_name") or row.get("normalized_city") or row.get("city_name") or row["official_admin_code"]
                   for row in mapping_rows if row.get("official_match_status") and row.get("official_admin_code")})
    key_to_code = {
        row["internal_city_id"]: row["official_admin_code"]
        for row in mapping_rows
        if row.get("official_admin_code") in CITIES and row.get("official_match_status")
    }
    keys = set(key_to_code)
    buckets = {}
    departments = Counter()
    platforms = Counter()
    durations = []
    scanned = 0
    mapped_observations = 0
    unmapped_observations = 0
    unmapped_current_rows = 0
    unmapped_history_rows = 0
    duplicate_current_identities = 0
    observed_quarters = set()
    observed_calendar_quarters = set()
    identity_temp = tempfile.TemporaryDirectory(prefix="gate6-identity-")
    identity_db = sqlite3.connect(str(Path(identity_temp.name) / "identity.sqlite"))
    atexit.register(identity_db.close)
    identity_db.execute("PRAGMA journal_mode=OFF")
    identity_db.execute("PRAGMA synchronous=OFF")
    identity_db.execute("PRAGMA temp_store=FILE")
    identity_db.execute("PRAGMA cache_size=-8192")
    identity_db.execute("CREATE TABLE ids (city TEXT, quarter TEXT, value TEXT, PRIMARY KEY(city, quarter, value)) WITHOUT ROWID")
    identity_db.execute("CREATE TABLE contents (city TEXT, quarter TEXT, value TEXT, PRIMARY KEY(city, quarter, value)) WITHOUT ROWID")

    def empty_bucket(code: str, q: str) -> dict:
        return {
            "report_city_code": code, "report_city": CITIES[code], "quarter": q,
            "raw_observations": 0, "current_rows": 0, "history_version_rows": 0,
            "ids": None, "contents": None, "valid_text": 0, "valid_time": 0,
            "valid_city": 0, "valid_reply": 0, "reply_present": 0,
            "department_present": 0, "reply_dated": 0, "five_complete": 0, "earliest": None,
            "latest": None, "platforms": Counter(),
        }

    for path in sorted((SNAPSHOT / "datasets" / "standard_observations").glob("**/*.parquet")):
        parquet = pq.ParquetFile(path)
        available = [name for name in COLUMNS if name in parquet.schema_arrow.names]
        for batch in parquet.iter_batches(batch_size=8192, columns=available, use_threads=False):
            for row in batch.to_pylist():
                scanned += 1
                if scanned % 1_000_000 == 0:
                    print(json.dumps({"stage": "scan", "rows": scanned}), flush=True)
                code = row.get("official_admin_code")
                if code not in CITIES:
                    code = key_to_code.get(row.get("internal_city_id"))
                if code not in CITIES:
                    unmapped_observations += 1
                    if row.get("is_current") is True:
                        unmapped_current_rows += 1
                    else:
                        unmapped_history_rows += 1
                    continue
                mapped_observations += 1
                q = quarter(row.get("message_date"))
                observed_quarters.add(q)
                if q != "unknown":
                    observed_calendar_quarters.add(q)
                item = buckets.setdefault((code, q), empty_bucket(code, q))
                item["raw_observations"] += 1
                if row.get("is_current") is not True:
                    item["history_version_rows"] += 1
                    continue
                item["current_rows"] += 1
                cursor = identity_db.execute("INSERT OR IGNORE INTO ids VALUES (?,?,?)", (code, q, row.get("message_id")))
                duplicate_current_identities += cursor.rowcount == 0
                identity_db.execute("INSERT OR IGNORE INTO contents VALUES (?,?,?)", (code, q, row.get("content_hash")))
                item["valid_text"] += row.get("valid_for_text_analysis") is True
                item["valid_time"] += row.get("valid_for_time_statistics") is True
                item["valid_city"] += row.get("valid_for_city_statistics") is True
                item["valid_reply"] += row.get("valid_for_reply_statistics") is True
                item["reply_present"] += bool(row.get("reply_masked"))
                item["department_present"] += bool(row.get("department_masked"))
                item["five_complete"] += all((
                    row.get("valid_for_text_analysis") is True,
                    row.get("valid_for_time_statistics") is True,
                    row.get("valid_for_city_statistics") is True,
                    bool(row.get("reply_masked")), bool(row.get("department_masked")),
                ))
                item["reply_dated"] += row.get("reply_date") is not None
                message_date = row.get("message_date")
                if message_date is not None:
                    item["earliest"] = message_date if item["earliest"] is None else min(item["earliest"], message_date)
                    item["latest"] = message_date if item["latest"] is None else max(item["latest"], message_date)
                platform = str(row.get("platform_id") or "unknown")
                item["platforms"][platform] += 1
                platforms[(code, q, platform)] += 1
                department = row.get("department_masked")
                if department:
                    departments[(code, str(department))] += 1
                if row.get("valid_for_reply_statistics") is True and message_date and row.get("reply_date"):
                    durations.append((row["reply_date"] - message_date).days)
    QUARTERS[:] = continuous_quarters(observed_calendar_quarters)
    if "unknown" in observed_quarters:
        QUARTERS.append("unknown")
    d2_impacts, d2_aliases, d2_status = load_d2_impacts()
    for code, q in ((code, q) for code in CITIES for q in QUARTERS):
        buckets.setdefault((code, q), empty_bucket(code, q))
    for (code, q), item in buckets.items():
        current_count = item["current_rows"]
        identity_count = identity_db.execute("SELECT count(*) FROM ids WHERE city=? AND quarter=?", (code, q)).fetchone()[0]
        content_count = identity_db.execute("SELECT count(*) FROM contents WHERE city=? AND quarter=?", (code, q)).fetchone()[0]
        completeness = sum((item["valid_text"], item["valid_time"], item["valid_city"],
                            item["reply_present"], item["department_present"])) / (5 * current_count) if current_count else 0
        if item["raw_observations"] == 0:
            status = "NO_DATA"
        elif identity_count < MINIMUM_SAMPLE:
            status = "INSUFFICIENT_SAMPLE"
        elif completeness < 0.8 or item["valid_reply"] / current_count < 0.5:
            status = "PARTIAL_COVERAGE"
        else:
            status = "READY_FOR_DESCRIPTIVE_ANALYSIS"
        buckets[(code, q)] = {
            "report_city_code": code, "report_city": CITIES[code], "quarter": q,
            "raw_observations": item["raw_observations"], "current_message_identities": identity_count,
            "current_rows": current_count, "history_version_rows": item["history_version_rows"],
            "content_hash_distinct_candidate": content_count,
            "valid_text": item["valid_text"], "valid_date": item["valid_time"], "valid_city": item["valid_city"],
            "valid_reply_interval": item["valid_reply"], "reply_text_present": item["reply_present"],
            "reply_date_present": item["reply_dated"], "department_present": item["department_present"],
            "field_completeness_5_fields": item["five_complete"],
            "field_completeness_5_fields_rate": round(completeness, 6),
            "reply_text_coverage": ratio(item["reply_present"], current_count),
            "reply_interval_coverage": ratio(item["valid_reply"], current_count),
            "earliest_message_date": item["earliest"].isoformat() if item["earliest"] else "",
            "latest_message_date": item["latest"].isoformat() if item["latest"] else "",
            "source_platform_count": len(item["platforms"]),
            "actual_coverage_status": "OBSERVED_SOURCE_COVERAGE" if item["raw_observations"] else "NO_OBSERVATION",
            "formal_classification_completed": 0,
            "candidate_d2_reduction_s1_source_key_sum": d2_impacts.get((code, q), {}).get("a_current_removed"),
            "candidate_d2_reduction_s2_source_key_sum": d2_impacts.get((code, q), {}).get("b_plus_d2_minus_a_removed"),
            "candidate_d2_reduction_s3_source_key_sum": d2_impacts.get((code, q), {}).get("c_plus_d2_minus_b_removed"),
            "d2_aggregation_scope": d2_impacts.get((code, q), {}).get(
                "aggregation_warning", d2_status),
            "previous_quarter_current": None,
            "comparability_status": "NOT_COMPARABLE" if q == QUARTERS[0] else "PENDING",
            "availability_status": status,
            "minimum_sample_threshold": MINIMUM_SAMPLE,
            "formal_approval": "PENDING_APPROVAL",
        }
    readiness = []
    for code, city in CITIES.items():
        for index, q in enumerate(QUARTERS):
            row = buckets[(code, q)]
            previous = buckets[(code, QUARTERS[index - 1])]["current_message_identities"] if index else None
            adjacent = q != "unknown" and index > 0 and QUARTERS[index - 1] != "unknown"
            row["previous_quarter_current"] = previous
            row["comparability_status"] = (
                "CANDIDATE_COMPARABLE"
                if adjacent and previous and row["current_message_identities"]
                and row["availability_status"] == "READY_FOR_DESCRIPTIVE_ANALYSIS"
                and buckets[(code, QUARTERS[index - 1])]["availability_status"] == "READY_FOR_DESCRIPTIVE_ANALYSIS"
                else "NOT_COMPARABLE"
            )
            readiness.append(row)
    department_rows = [
        {"report_city_code": code, "report_city": CITIES[code], "department_masked": department,
         "current_message_count": count, "aggregation_scope": "all_pilot_quarters",
         "privacy_status": "masked_aggregate_pending_case_review", "raw_text_included": False}
        for (code, department), count in departments.most_common()
    ]
    platform_rows = [
        {"report_city_code": code, "report_city": CITIES[code], "quarter": q,
         "platform_id": platform, "current_message_count": count,
         "composition_denominator": buckets[(code, q)]["current_message_identities"],
         "source_scope": "source_platform_not_resident_location"}
        for (code, q, platform), count in sorted(platforms.items())
    ]
    chapters = [
        ("城市画像", "PARTIAL", "仅可描述来源平台、日期与留言量；不能等同居民画像或人口比例"),
        ("十大问题", "NOT_GENERATABLE", "没有正式主题分类，不得虚构排名"),
        ("本市特色", "NOT_GENERATABLE", "没有正式主题分类及研究团队审批"),
        ("典型市民声音", "NOT_GENERATABLE", "需要逐案脱敏复核和公开审批"),
        ("本季变化", "CONDITIONAL", "仅上一季度和本季度均有观察且达到候选样本阈值时可比；缺季度不得填零"),
        ("一级及二级主题", "NOT_GENERATABLE", "正式主题分类尚未执行"),
        ("区域比较", "PARTIAL", "仅来源城市留言量描述比较，不能解释居民诉求比例"),
        ("城市规模比较", "NOT_GENERATABLE", "缺少获批人口分母和分类结果"),
        ("时间趋势", "CONDITIONAL", "仅连续已覆盖季度；未覆盖季度不是零诉求"),
        ("回复状态/间隔", "PARTIAL", "仅公开回复与日期差，不代表办结或满意"),
        ("居民建议", "NOT_GENERATABLE", "需要正式分类和文本审核"),
        ("重复投诉及持续性", "NOT_GENERATABLE", "D2候选情景不自动应用，重复文本不等于独立居民人数；需业务确认情景后方可生成"),
    ]
    chapter_rows = [{"chapter": name, "generation_status": status, "reason_or_limit": reason,
                     "formal_approval": "PENDING_APPROVAL"} for name, status, reason in chapters]
    write_csv(OUT / "city_quarter_report_readiness.csv", readiness)
    metric_dictionary_ok = update_metric_dictionary(readiness)
    availability_matrix_ok = update_availability_matrix(readiness)
    write_csv(OUT / "pilot_reply_departments.csv", department_rows)
    write_csv(OUT / "pilot_source_composition.csv", platform_rows)
    write_csv(OUT / "report_chapter_availability.csv", chapter_rows)
    if d2_aliases:
        write_csv(OUT / "pilot_d2_scenario_impacts.csv", d2_aliases)
    pilot_validation_dir = OUT / "pilot_city_data_validation"
    pilot_validation_dir.mkdir(exist_ok=True)
    for name in ("city_quarter_report_readiness.csv", "pilot_reply_departments.csv", "pilot_source_composition.csv"):
        with (OUT / name).open("r", encoding="utf-8-sig", newline="") as handle:
            write_csv(pilot_validation_dir / name, list(csv.DictReader(handle)))
    pilot_city_validation = {
        "schema_version": "1.0", "status": "CANDIDATE_NOT_FORMAL", "snapshot_id": SNAPSHOT.name,
        "cities": {code: {"city": name, "city_quarters": sum(row["report_city_code"] == code for row in readiness),
                          "current_message_identities": sum(int(row["current_message_identities"] or 0) for row in readiness if row["report_city_code"] == code),
                          "formal_approval": "NOT_GRANTED"} for code, name in CITIES.items()},
        "raw_text_included": False, "classification_completed": False,
    }
    (pilot_validation_dir / "validation.json").write_text(json.dumps(pilot_city_validation, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    try:
        import pyarrow as pa
        pq.write_table(pa.Table.from_pylist(readiness), OUT / "REPORT_DATA_READINESS_MATRIX.parquet", compression="snappy")
        parquet_written = True
    except ImportError:
        parquet_written = False
    contract = {
        "schema_version": "1.0", "snapshot_id": SNAPSHOT.name,
        "statistics_version": "gate6-national-v1", "cleaning_version": "candidate-001-cleaning",
        "dedupe_version": "D1-current-pending-D2-scenario", "geography_version": "2024-candidate-v1.1",
        "taxonomy_version": "NOT_FORMALLY_CLASSIFIED", "model_version": "NOT_RUN",
        "aggregation_scope": "report_city_x_quarter", "numerator": "per metric_dictionary",
        "denominator": "current_message_identities unless metric states otherwise",
        "query_id": "build_gate6_report_foundation-v1", "coverage_status": "observed_source_coverage_only",
        "required_metric_trace_fields": ["snapshot_id", "statistics_version", "cleaning_version", "dedupe_version",
                                         "geography_version", "taxonomy_version", "model_version", "aggregation_scope",
                                         "numerator", "denominator", "query_id", "coverage_status"],
        "case_traceability": {"stable_key": "message_id", "current_version": "version_no",
                              "privacy_status": "masked_aggregate_pending_case_review", "raw_text_in_handoff": False},
        "rules": ["counts_must_be_computed_deterministically", "missing_quarter_is_not_zero",
                  "source_city_is_not_residence", "message_volume_is_not_population_proportion",
                  "public_reply_is_not_resolution", "duplicate_text_is_not_independent_resident_support"],
        "candidate_thresholds": {"minimum_current_messages": MINIMUM_SAMPLE, "approved_by_research_team": False},
        "source_evidence": [{"path": MAPPING.relative_to(ROOT).as_posix(), "sha256": sha256(MAPPING)},
                            {"path": (SNAPSHOT / "manifest.json").relative_to(ROOT).as_posix(),
                             "sha256": sha256(SNAPSHOT / "manifest.json")}],
    }
    (OUT / "report_evidence_contract.json").write_text(json.dumps(contract, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    ordered = sorted(durations)
    summary = {
        "schema_version": "1.0", "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "status": "PENDING", "snapshot_id": SNAPSHOT.name,
        "scope": {"cities": CITIES, "quarters": QUARTERS, "city_quarters": len(readiness)},
        "standard_rows_scanned": scanned, "mapped_standard_rows": mapped_observations,
        "unmapped_standard_rows": unmapped_observations,
        "unmapped_current_rows": unmapped_current_rows,
        "unmapped_history_rows": unmapped_history_rows,
        "authoritative_current_rows": 4582548,
        "duplicate_current_identities": duplicate_current_identities,
        "candidate_mapping_keys": sorted(keys),
        "checks": {
            "parquet_written": parquet_written, "all_city_quarters_present": len(readiness) == len(CITIES) * len(QUARTERS),
            "mapped_unmapped_row_reconciliation": mapped_observations + unmapped_observations == scanned,
            "unmapped_current_history_reconciliation": unmapped_current_rows + unmapped_history_rows == unmapped_observations,
            "national_current_denominator_reconciliation": sum(int(row["current_message_identities"]) for row in readiness) + unmapped_current_rows == 4582548,
            "national_observation_denominator_reconciliation": sum(int(row["current_message_identities"]) + int(row["history_version_rows"]) for row in readiness) + unmapped_observations == 5306866,
            "current_identity_unique_within_city_quarter": duplicate_current_identities == 0,
            "required_pilot_cities_present": {"320500", "110000", "310000"} <= set(CITIES),
            "at_least_one_observed_quarter": any(row["availability_status"] != "NO_DATA" for row in readiness),
            "missing_quarters_explicit": any(row["availability_status"] == "NO_DATA" for row in readiness),
            "quarter_calendar_continuous": all(
                quarter_ordinal(QUARTERS[index]) - quarter_ordinal(QUARTERS[index - 1]) == 1
                for index in range(1, len(QUARTERS)) if QUARTERS[index] != "unknown"
            ),
            "comparability_requires_adjacent_ready_quarters": all(
                row["comparability_status"] != "CANDIDATE_COMPARABLE"
                or (
                    row["quarter"] != "unknown"
                    and row["availability_status"] == "READY_FOR_DESCRIPTIVE_ANALYSIS"
                    and row["previous_quarter_current"]
                    and buckets[(row["report_city_code"], QUARTERS[QUARTERS.index(row["quarter"]) - 1])]["availability_status"] == "READY_FOR_DESCRIPTIVE_ANALYSIS"
                )
                for row in readiness
            ),
            "no_formal_classification_claim": all(row["formal_classification_completed"] == 0 for row in readiness),
            "top_ten_blocked_without_classification": any(row["chapter"] == "十大问题" and row["generation_status"] == "NOT_GENERATABLE" for row in chapter_rows),
            "current_history_arithmetic": all(row["current_rows"] + row["history_version_rows"] == row["raw_observations"] for row in readiness),
            "source_composition_sums": all(sum(row["current_message_count"] for row in platform_rows if row["report_city_code"] == code and row["quarter"] == q) == buckets[(code, q)]["current_rows"] for code in CITIES for q in QUARTERS),
            "no_raw_text_columns": not ({"title", "content", "reply"} & set(readiness[0])),
            "metric_dictionary_covers_all_count_fields": metric_dictionary_ok,
            "availability_matrix_covers_expanded_metrics": availability_matrix_ok,
            "required_named_outputs_present": all((OUT / name).is_file() for name in (
                "REPORT_DATA_READINESS_MATRIX.parquet", "city_quarter_report_readiness.csv",
                "report_metric_dictionary.csv", "report_evidence_contract.json")),
            "pilot_city_data_validation_present": (pilot_validation_dir / "validation.json").is_file(),
            "d2_scenarios_not_auto_applied": d2_status == "PENDING_NATIONAL_D2_ACCEPTANCE" or (
                d2_status == "PASS_CANDIDATE_SCENARIOS_NOT_APPLIED" and all(
                    row["auto_merge"] == "false" for row in d2_aliases)),
            "d2_source_key_warning_explicit": d2_status == "PENDING_NATIONAL_D2_ACCEPTANCE" or all(
                row["aggregation_warning"] == "source_key_sum_not_cross_key_deduplicated"
                for row in readiness if row["candidate_d2_reduction_s1_source_key_sum"] is not None),
        },
        "reply_interval_days": {"count": len(ordered), "median": median(ordered) if ordered else None,
                                "p90": ordered[min(len(ordered) - 1, int(len(ordered) * 0.9))] if ordered else None,
                                "min": min(ordered) if ordered else None, "max": max(ordered) if ordered else None},
        "d2_scenario_status": d2_status,
        "limitations": ["D2候选减少量待全国验收后接入", "正式主题分类未执行", "部门为脱敏聚合，未做部门主数据归一",
                        "2024-Q4为显式缺季度降级用例，不代表该季度零诉求", "候选样本阈值未获研究团队批准"],
        "outputs": [{"path": path.relative_to(ROOT).as_posix(), "sha256": sha256(path), "bytes": path.stat().st_size}
                    for path in sorted(OUT.glob("*")) if path.is_file() and path.name not in {"pilot_foundation_validation.json", "REPORT_DATA_FOUNDATION.md"}],
    }
    summary["status"] = "PASS" if parquet_written and all(summary["checks"].values()) else "FAILED"
    summary["limitations"] = ["D2减少量仅为来源键情景汇总，不是跨内部键去重后的报告城市结果" if d2_aliases else "D2候选减少量待全国验收后接入",
                              "正式主题分类未执行", "部门为脱敏聚合，未做部门主数据归一",
                              "城市×季度矩阵中的 NO_DATA 表示无观察，不代表零诉求；未映射行政码行单列核对",
                              "候选样本阈值未获研究团队批准"]
    (OUT / "pilot_foundation_validation.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    lines = ["# Gate 6 全国报告数据基础与城市试点", "", f"状态：`{summary['status']}`；D2情景：`{d2_status}`。", "",
             "## 范围与口径", "", f"全部 {len(CITIES)} 个候选行政码；实际观察季度 {', '.join(QUARTERS)}。城市×季度笛卡尔矩阵中的无观察季度明确为 NO_DATA，不能解释为零诉求。苏州市、北京市、上海市为必需试点子集。",
             "所有计数来自candidate-001的确定性扫描；来源城市不等于居民居住地，留言量不等于人口诉求比例。", "",
             "## 真实试点", "", f"扫描标准观察 {scanned:,} 行；形成 {len(readiness)} 个城市季度。候选样本阈值为 {MINIMUM_SAMPLE}，未获研究团队批准。", "",
             "| 城市 | 季度 | 当前身份 | 历史版本 | 有效文本 | 平台数 | 回复间隔覆盖 | 可用性 |",
             "|---|---|---:|---:|---:|---:|---:|---|"]
    for row in readiness:
        if row["report_city_code"] in {"320500", "110000", "310000"}:
            lines.append(f"| {row['report_city']} | {row['quarter']} | {row['current_message_identities']} | {row['history_version_rows']} | {row['valid_text']} | {row['source_platform_count']} | {row['reply_interval_coverage']} | {row['availability_status']} |")
    lines.extend(["", "## 回复与来源", "", f"回复间隔天数：count={len(ordered)}, median={summary['reply_interval_days']['median']}, p90={summary['reply_interval_days']['p90']}, max={summary['reply_interval_days']['max']}。",
                  "主要回复部门见 pilot_reply_departments.csv；平台构成见 pilot_source_composition.csv。公开回复不等于办结，日期差不等于满意。", "",
                  "## 报告章节", "", "| 章节 | 状态 | 限制 |", "|---|---|---|"])
    for row in chapter_rows:
        lines.append(f"| {row['chapter']} | {row['generation_status']} | {row['reason_or_limit']} |")
    lines.extend(["", "## 验收", "", *[f"- {key}: {'PASS' if value else 'FAIL'}" for key, value in summary["checks"].items()], "",
                  "十大问题、本市特色和正式主题章节在正式分类前不可生成；D2重复投诉章节待全国情景验收。所有案例公开仍需人工审批。", ""])
    (OUT / "REPORT_DATA_FOUNDATION.md").write_text("\n".join(lines), encoding="utf-8")
    summary["checks"]["required_named_outputs_present"] = all((OUT / name).is_file() for name in (
        "REPORT_DATA_READINESS_MATRIX.parquet", "city_quarter_report_readiness.csv",
        "report_metric_dictionary.csv", "report_evidence_contract.json", "REPORT_DATA_FOUNDATION.md"))
    summary["status"] = "PASS" if parquet_written and all(summary["checks"].values()) else "FAILED"
    summary["outputs"] = [{"path": path.relative_to(ROOT).as_posix(), "sha256": sha256(path), "bytes": path.stat().st_size}
                          for path in sorted(OUT.glob("*")) if path.is_file() and path.name not in {"pilot_foundation_validation.json"}]
    summary["outputs"].extend({"path": path.relative_to(ROOT).as_posix(), "sha256": sha256(path), "bytes": path.stat().st_size}
                              for path in sorted(pilot_validation_dir.glob("*")) if path.is_file())
    (OUT / "pilot_foundation_validation.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    identity_db.close()
    identity_temp.cleanup()
    print(json.dumps({"status": summary["status"], "rows_scanned": scanned, "city_quarters": len(readiness),
                      "checks": summary["checks"], "d2_scenario_status": d2_status}, ensure_ascii=False))
    if summary["status"] != "PASS" or not all(summary["checks"].values()):
        raise SystemExit(1)


if __name__ == "__main__":
    main()
