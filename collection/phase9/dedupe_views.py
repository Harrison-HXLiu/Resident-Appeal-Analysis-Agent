"""Traceable three research views + unified candidate dataset (atomic directory swap).

Outputs inside `<out_dir>/views/`:
- view_historical.parquet         (in_historical=True; identity_count semantics; statistics_eligible separate)
- view_new_people.parquet         (in_new_people=True; masked text; PENDING_ANNOTATION; 18/158 & model 4-dim null)
- view_unified/part_*.parquet     (is_canonical_in_unified=True canonical union; explicit common schema)
- unified_membership_bridge.parquet (every source row -> canonical_message_id + duplicate_match_rule)
Outside views/: THREE_VIEWS_MANIFEST.json (SHA256 of every parquet + reconciliation QA) and THREE_VIEWS_SUMMARY.json.
"""
from __future__ import annotations

import datetime as dt
import hashlib
import json
import math
import shutil
import statistics
from collections import Counter, defaultdict
from pathlib import Path
from typing import Any

from .hashes import HistoricalHashIndex

TAXONOMY_VERSION = "rads-taxonomy-v0.2-l2-confirmed"


def utc_now_iso() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat()


def percentile(sorted_vals: list[float], p: float) -> float | None:
    if not sorted_vals:
        return None
    if len(sorted_vals) == 1:
        return sorted_vals[0]
    k = (len(sorted_vals) - 1) * p
    f = int(math.floor(k))
    c = int(math.ceil(k))
    return sorted_vals[f] if f == c else sorted_vals[f] + (sorted_vals[c] - sorted_vals[f]) * (k - f)


def basic_dist(vals: list[float]) -> dict[str, Any]:
    vals = sorted(v for v in vals if v is not None and not (isinstance(v, float) and math.isnan(v)))
    return {
        "n": len(vals), "mean": round(statistics.fmean(vals), 4) if vals else None,
        "median": round(statistics.median(vals), 4) if vals else None,
        "p10": round(percentile(vals, 0.10), 4) if vals else None,
        "p90": round(percentile(vals, 0.90), 4) if vals else None,
    }


def load_people_snapshot_dirs(dirs: list[Path]) -> list[dict[str, Any]]:
    import pyarrow.parquet as pq
    by_tid: dict[str, dict[str, Any]] = {}
    for d in dirs:
        sdir = Path(d) / "shards"
        paths = sorted(sdir.glob("*.parquet")) if sdir.exists() else sorted(Path(d).glob("*.parquet"))
        for p in paths:
            for r in pq.read_table(p).to_pylist():
                if r.get("synthetic") in (True, 1):
                    continue
                if r.get("text_values_are_masked") not in (True, 1):
                    raise ValueError("refuse unmasked silver row in views input (masked-only contract)")
                tid = str(r.get("external_id") or "")
                if not tid:
                    continue
                prev = by_tid.get(tid)
                if prev is None or (int(r.get("version_no") or 1), str(r.get("collected_at") or "")) >= (int(prev.get("version_no") or 1), str(prev.get("collected_at") or "")):
                    by_tid[tid] = r
    return list(by_tid.values())


def classify_people_rows(people_rows: list[dict[str, Any]], *,
                         historical_identity_keys: set[str] | None = None,
                         hist_index: HistoricalHashIndex | None = None,
                         historical_canonical_by_identity: dict[str, str] | None = None) -> list[dict[str, Any]]:
    by_tid = {}
    for r in people_rows:
        if r.get("synthetic") in (True, 1):
            continue
        tid = str(r["external_id"])
        if tid not in by_tid or int(r.get("version_no") or 1) >= int(by_tid[tid].get("version_no") or 1):
            by_tid[tid] = r
    rows = sorted(by_tid.values(), key=lambda r: str(r["external_id"]))

    groups_cd: dict[str, list[int]] = defaultdict(list)
    groups_nb: dict[str, list[int]] = defaultdict(list)
    for i, r in enumerate(rows):
        if r.get("content_date_hash"):
            groups_cd[str(r["content_date_hash"])].append(i)
        if r.get("norm_body_hash"):
            groups_nb[str(r["norm_body_hash"])].append(i)

    dup_of_idx: dict[int, tuple[int, str]] = {}
    for rule_name, gdict in (("people_internal_content_date_exact", groups_cd), ("people_internal_normalized_body_exact_min40chars", groups_nb)):
        for idxs in gdict.values():
            if len(idxs) > 1:
                ordered = sorted(idxs, key=lambda i: (str(rows[i].get("post_date") or "9999"), str(rows[i]["external_id"])))
                keep = ordered[0]
                for j in ordered[1:]:
                    if j not in dup_of_idx:
                        dup_of_idx[j] = (keep, rule_name)

    n = len(rows)
    cd_hashes = [str(r.get("content_date_hash")) if r.get("content_date_hash") else "0" * 64 for r in rows]
    ch_hashes = [str(r.get("content_hash")) if r.get("content_hash") else "0" * 64 for r in rows]
    ik_hashes = [str(r.get("identity_key")) if r.get("identity_key") else "0" * 64 for r in rows]
    hist_cd_hit = hist_index.contains_content_date(cd_hashes) if hist_index is not None else [False] * n
    hist_ch_hit = hist_index.contains_content_hash(ch_hashes) if hist_index is not None else [False] * n
    hist_ik_hit = hist_index.contains_identity(ik_hashes) if hist_index is not None else [False] * n

    out = []
    for i, r in enumerate(rows):
        r = dict(r)
        r["in_new_people"] = True
        r["in_historical"] = False
        r["dataset_origin"] = "new_people_cn"
        r["synthetic"] = False
        r["classification_status"] = "PENDING_ANNOTATION"
        r["city_basis"] = "board_jurisdiction_city_from_official_forum_region" if r.get("city") else "board_province_only_city_null"
        hist_ik = (bool(hist_ik_hit[i])
                   or (historical_identity_keys is not None and r.get("identity_key") in historical_identity_keys)
                   or (historical_canonical_by_identity is not None and r.get("identity_key") in historical_canonical_by_identity))
        hist_cd = bool(hist_cd_hit[i])
        hist_ch = bool(hist_ch_hit[i])
        r["historical_identity_match"] = hist_ik
        r["historical_content_date_match"] = hist_cd
        r["historical_content_hash_match"] = hist_ch
        self_mid = str(r.get("message_id") or "")
        is_internal_dup = i in dup_of_idx
        r["is_duplicate_in_people"] = is_internal_dup

        rule = None
        dup_target = None
        dup_key = None
        if is_internal_dup:
            keep_idx, rule = dup_of_idx[i]
            dup_target = str(rows[keep_idx].get("message_id") or "")
            dup_key = f"people_tid:{rows[keep_idx]['external_id']}"
        elif hist_ik or hist_cd:
            if hist_ik and historical_canonical_by_identity:
                dup_target = historical_canonical_by_identity.get(str(r.get("identity_key")))
            rule = "cross_system_identity_exact" if hist_ik else "cross_system_content_date_exact"
            dup_key = "identity:" + str(r.get("identity_key")) if hist_ik else "content_date_hash:" + str(r.get("content_date_hash"))
            # also flag content_hash cross match in rule text if present without hist_cd
        elif hist_ch:
            rule = "cross_system_phase1_content_hash_exact"
            dup_key = "content_hash_p1:" + str(r.get("content_hash"))

        is_canon = (rule is None)
        r["is_canonical_in_unified"] = is_canon
        r["is_unique_new_vs_historical"] = (not hist_ik and not hist_cd and not hist_ch and not is_internal_dup)
        r["duplicate_match_rule"] = rule
        r["duplicate_of_canonical_id"] = dup_target if not is_canon else None
        r["canonical_message_id"] = (self_mid if is_canon else (dup_target or None))
        r["duplicate_group_key"] = (self_mid if is_canon else dup_key)
        out.append(r)
    return out


def _pa():
    import pyarrow as pa
    return pa


def _people_view_schema():
    pa = _pa()
    str_cols = [
        "schema_version", "source_id", "platform_id", "external_id", "source_url", "board_name", "province", "city", "district",
        "city_code", "reporting_city_id", "mapping_status", "post_date", "post_time", "time_precision", "reply_date", "reply_time",
        "first_reply_date", "first_reply_time", "quarter_effective", "title_masked", "content_masked", "reply_masked", "department_masked",
        "title", "content", "reply", "dept", "dept_basis", "ctype_raw", "platform_domain_raw", "platform_status_raw",
        "classification_status", "label_source", "taxonomy_version", "nature_label_status", "sentiment_label_status",
        "response_efficiency_status", "response_efficiency_basis", "response_mode_label_status", "collected_at", "record_id", "message_id",
        "identity_key", "content_hash", "content_date_hash", "norm_body_hash", "raw_hash", "duplicate_of_canonical_id", "canonical_message_id",
        "duplicate_match_rule", "duplicate_group_key", "dataset_origin", "city_basis", "quality_flags_json", "topic_l1_id", "topic_l2_id",
        "topic_l1_name", "topic_l2_name", "nature", "sentiment", "attribute_model_version", "response_mode", "topic_l2_secondary", "topic_l2_scores",
    ]
    int_cols = ["board_fid", "reply_count", "response_efficiency_days", "first_reply_interval_days", "version_no"]
    bool_cols = [
        "text_values_are_masked", "is_current", "valid_for_text_analysis", "valid_for_time", "valid_for_city", "valid_for_reply",
        "statistics_eligible", "in_new_people", "in_historical", "is_duplicate_in_people", "is_unique_new_vs_historical",
        "is_canonical_in_unified", "synthetic", "historical_identity_match", "historical_content_hash_match", "historical_content_date_match",
    ]
    fields = []
    for c in str_cols:
        fields.append(pa.field(c, pa.string()))
    for c in int_cols:
        fields.append(pa.field(c, pa.int64()))
    for c in bool_cols:
        fields.append(pa.field(c, pa.bool_()))
    return pa.schema(fields)


def _people_view_row(r: dict[str, Any]) -> dict[str, Any]:
    str_fields = {f.name for f in _people_view_schema() if _pa().types.is_string(f.type)}
    int_fields = {f.name for f in _people_view_schema() if _pa().types.is_integer(f.type)}
    bool_fields = {f.name for f in _people_view_schema() if _pa().types.is_boolean(f.type)}
    out = {}
    for k in str_fields:
        v = r.get(k)
        if isinstance(v, (dict, list)):
            v = json.dumps(v, ensure_ascii=False, sort_keys=True)
        elif v is not None:
            v = str(v)
        out[k] = v
    for k in int_fields:
        v = r.get(k)
        out[k] = int(v) if v is not None and v != "" else None
    for k in bool_fields:
        out[k] = bool(r.get(k)) if r.get(k) is not None else False
    out["quality_flags_json"] = json.dumps(r.get("quality_flags") or [], ensure_ascii=False)
    return out


_HIST_VIEW_SCHEMA_COLS = [
    ("dataset_origin", "string"), ("in_historical", "bool"), ("in_new_people", "bool"), ("is_canonical_in_unified", "bool"),
    ("message_id", "string"), ("identity_key", "string"), ("canonical_message_id", "string"),
    ("reporting_city_id", "string"), ("reporting_city_name", "string"), ("reporting_province", "string"), ("region_6_legacy", "string"),
    ("quarter_effective", "string"), ("post_date", "string"), ("reply_date", "string"), ("reply_interval_days", "int"),
    ("department_normalized", "string"), ("platform_raw", "string"), ("ctype_raw", "string"),
    ("statistics_eligible", "bool"), ("duplicate_status", "string"), ("geo_status", "string"),
    ("topic_l1_id", "string"), ("topic_l2_id", "string"), ("label_v3_status", "string"), ("classification_status", "string"),
    ("taxonomy_version", "string"), ("text_columns_included", "bool"), ("text_locator_note", "string"),
]


def _make_schema(spec):
    pa = _pa()
    tmap = {"string": pa.string(), "bool": pa.bool_(), "int": pa.int64()}
    return pa.schema([pa.field(n, tmap[t]) for n, t in spec])


def _hist_view_row(rr: dict[str, Any]) -> dict[str, Any]:
    st_elig = bool(rr.get("statistics_eligible"))
    l2 = rr.get("label_l2_id")
    l1 = rr.get("label_l1_id")
    return {
        "dataset_origin": "historical_phase1_identity", "in_historical": True, "in_new_people": False,
        "is_canonical_in_unified": st_elig, "message_id": rr.get("message_id"), "identity_key": rr.get("record_key"),
        "canonical_message_id": rr.get("canonical_message_id") or rr.get("message_id"),
        "reporting_city_id": rr.get("reporting_city_id"), "reporting_city_name": rr.get("reporting_city_name"),
        "reporting_province": rr.get("reporting_province"), "region_6_legacy": rr.get("reporting_region"),
        "quarter_effective": rr.get("quarter_effective"), "post_date": rr.get("post_date_effective"),
        "reply_date": rr.get("reply_date_effective"), "reply_interval_days": int(rr["reply_interval_days"]) if rr.get("reply_interval_days") is not None else None,
        "department_normalized": rr.get("department_normalized"), "platform_raw": rr.get("platform_raw"),
        "ctype_raw": rr.get("raw_category"), "statistics_eligible": st_elig, "duplicate_status": rr.get("duplicate_status"), "geo_status": rr.get("geo_status"),
        "topic_l1_id": l1, "topic_l2_id": l2, "label_v3_status": rr.get("label_v3_status"),
        "classification_status": ("LABELED_V02" if l2 and rr.get("label_v3_status") == "ok" else "HISTORICAL_LABEL_NOT_OK_OR_UNMATCHED"),
        "taxonomy_version": TAXONOMY_VERSION, "text_columns_included": False,
        "text_locator_note": "正文不重复分发：正式历史正文在受控 silver/全文索引中按 message_id 权限访问；本视图含身份、地域、时间、统计准入与 V0.2 标签",
    }


_BRIDGE_SPEC = [
    ("dataset_origin", "string"), ("record_id", "string"), ("message_id", "string"), ("external_id", "string"),
    ("source_url", "string"), ("in_historical", "bool"), ("in_new_people", "bool"), ("statistics_eligible", "bool"),
    ("is_canonical_in_unified", "bool"), ("canonical_message_id", "string"), ("duplicate_match_rule", "string"),
    ("duplicate_group_key", "string"), ("classification_status", "string"), ("post_date", "string"), ("post_year", "int"),
    ("reporting_city_id", "string"), ("province", "string"), ("reply_date", "string"),
]


def _bridge_from_people(r: dict[str, Any]) -> dict[str, Any]:
    self_mid = str(r.get("message_id") or "")
    is_canon = bool(r["is_canonical_in_unified"])
    pd_s = r.get("post_date")
    return {
        "dataset_origin": "new_people_cn", "record_id": str(r.get("record_id") or ""), "message_id": self_mid,
        "external_id": str(r["external_id"]), "source_url": str(r.get("source_url") or ""), "in_historical": False, "in_new_people": True,
        "statistics_eligible": bool(r.get("statistics_eligible")), "is_canonical_in_unified": is_canon,
        "canonical_message_id": str(r.get("canonical_message_id") or self_mid),
        "duplicate_match_rule": str(r.get("duplicate_match_rule") or "canonical"),
        "duplicate_group_key": str(r.get("duplicate_group_key") or self_mid), "classification_status": "PENDING_ANNOTATION",
        "post_date": str(pd_s or ""), "post_year": int(str(pd_s)[:4]) if pd_s and str(pd_s)[:4].isdigit() else None,
        "reporting_city_id": str(r["reporting_city_id"]) if r.get("reporting_city_id") else None,
        "province": r.get("province") or None, "reply_date": r.get("reply_date") or None,
    }


def _bridge_from_hist(hv: dict[str, Any]) -> dict[str, Any]:
    mid = str(hv.get("message_id") or "")
    is_canon = bool(hv["is_canonical_in_unified"])
    pd_s = hv.get("post_date")
    return {
        "dataset_origin": "historical_phase1_identity", "record_id": str(hv.get("identity_key") or ""), "message_id": mid,
        "external_id": str(hv.get("identity_key") or mid), "source_url": "", "in_historical": True, "in_new_people": False,
        "statistics_eligible": bool(hv["statistics_eligible"]), "is_canonical_in_unified": is_canon,
        "canonical_message_id": str(hv.get("canonical_message_id") or mid),
        "duplicate_match_rule": str(hv.get("classification_status") if is_canon else hv.get("duplicate_status") or "historical_not_statistics_eligible"),
        "duplicate_group_key": str(hv.get("canonical_message_id") or mid), "classification_status": str(hv.get("classification_status") or ""),
        "post_date": str(pd_s or ""), "post_year": int(str(pd_s)[:4]) if pd_s and str(pd_s)[:4].isdigit() else None,
        "reporting_city_id": hv.get("reporting_city_id"), "province": hv.get("reporting_province"), "reply_date": hv.get("reply_date"),
    }


_U_SPEC = [
    ("unified_key", "string"), ("canonical_message_id", "string"), ("dataset_origin", "string"),
    ("source_id", "string"), ("platform_id", "string"), ("external_id", "string"), ("source_url", "string"),
    ("province", "string"), ("city", "string"), ("reporting_city_id", "string"), ("post_date", "string"),
    ("post_year", "int"), ("quarter_effective", "string"), ("reply_date", "string"), ("reply_interval_days", "int"),
    ("dept", "string"), ("ctype_raw", "string"), ("title_masked", "string"), ("content_masked", "string"), ("reply_masked", "string"),
    ("text_included", "bool"), ("text_note", "string"), ("topic_l1_id", "string"), ("topic_l2_id", "string"),
    ("classification_status", "string"), ("taxonomy_version", "string"), ("nature", "string"), ("sentiment", "string"),
    ("response_efficiency_days", "int"), ("response_mode", "string"), ("statistics_eligible", "bool"),
    ("in_historical", "bool"), ("in_new_people", "bool"), ("is_canonical_in_unified", "bool"),
    ("collected_at", "string"), ("version_no", "int"), ("synthetic", "bool"),
]


def _u_from_people(r: dict[str, Any]) -> dict[str, Any]:
    eff = r.get("response_efficiency_days")
    pd_s = r.get("post_date")
    return {
        "unified_key": r.get("identity_key") or r.get("message_id"), "canonical_message_id": r.get("message_id"),
        "dataset_origin": "new_people_cn", "source_id": r.get("source_id") or "people_cn_leader_board",
        "platform_id": r.get("platform_id") or "liuyan.people.com.cn", "external_id": r.get("external_id"), "source_url": r.get("source_url"),
        "province": r.get("province"), "city": r.get("city"), "reporting_city_id": r.get("reporting_city_id"),
        "post_date": pd_s, "post_year": int(str(pd_s)[:4]) if pd_s and str(pd_s)[:4].isdigit() else None,
        "quarter_effective": r.get("quarter_effective"), "reply_date": r.get("reply_date"),
        "reply_interval_days": int(eff) if eff is not None else None, "dept": r.get("dept") or r.get("department_masked"), "ctype_raw": r.get("ctype_raw"),
        "title_masked": r.get("title_masked"), "content_masked": r.get("content_masked"), "reply_masked": r.get("reply_masked"),
        "text_included": True, "text_note": "脱敏文本内嵌；classification_status=PENDING_ANNOTATION（尚未批标，不进入主题统计分母）",
        "topic_l1_id": None, "topic_l2_id": None, "classification_status": "PENDING_ANNOTATION", "taxonomy_version": TAXONOMY_VERSION,
        "nature": None, "sentiment": None, "response_efficiency_days": int(eff) if eff is not None else None, "response_mode": None,
        "statistics_eligible": False, "in_historical": False, "in_new_people": True, "is_canonical_in_unified": True,
        "collected_at": r.get("collected_at"), "version_no": int(r.get("version_no") or 1), "synthetic": False,
    }


def _u_from_hist(hv: dict[str, Any]) -> dict[str, Any]:
    pd_s = hv.get("post_date")
    iv = hv.get("reply_interval_days")
    iv = int(iv) if iv is not None and int(iv) >= 0 else None
    return {
        "unified_key": hv.get("identity_key") or hv.get("message_id"), "canonical_message_id": hv.get("canonical_message_id") or hv.get("message_id"),
        "dataset_origin": "historical_phase1_identity", "source_id": hv.get("platform_raw") or "historical",
        "platform_id": hv.get("platform_raw") or "historical", "external_id": hv.get("message_id"), "source_url": None,
        "province": hv.get("reporting_province"), "city": hv.get("reporting_city_name"), "reporting_city_id": hv.get("reporting_city_id"),
        "post_date": pd_s, "post_year": int(str(pd_s)[:4]) if pd_s and str(pd_s)[:4].isdigit() else None,
        "quarter_effective": hv.get("quarter_effective"), "reply_date": hv.get("reply_date"), "reply_interval_days": iv,
        "dept": hv.get("department_normalized"), "ctype_raw": hv.get("ctype_raw"),
        "title_masked": None, "content_masked": None, "reply_masked": None, "text_included": False,
        "text_note": "正文不重复分发；按message_id在受控历史库访问；已有V0.2主题标签",
        "topic_l1_id": hv.get("topic_l1_id"), "topic_l2_id": hv.get("topic_l2_id"), "classification_status": hv.get("classification_status"),
        "taxonomy_version": TAXONOMY_VERSION, "nature": None, "sentiment": None,
        "response_efficiency_days": iv, "response_mode": None,
        "statistics_eligible": True, "in_historical": True, "in_new_people": False, "is_canonical_in_unified": True,
        "collected_at": None, "version_no": 1, "synthetic": False,
    }


def build_views(*, people_rows: list[dict[str, Any]], out_dir: Path,
                historical_meta_parquet: Path | None = None,
                hist_index_dir: Path | None = None,
                extra_notes: list[str] | None = None,
                unified_shard_rows: int = 500_000) -> dict[str, Any]:
    import pyarrow.parquet as pq

    out_dir = Path(out_dir)
    stage = out_dir / (".staging_" + dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%S%f"))
    views_dir = stage / "views"
    views_dir.mkdir(parents=True, exist_ok=True)

    # People input gate (unmasked rows rejected inside load_people_snapshot_dirs; direct callers validated here too)
    for r in people_rows:
        if r.get("text_values_are_masked") in (False, 0) and r.get("content") is not None:
            raise ValueError("unmasked People row rejected (text_values_are_masked is not True)")
        if r.get("synthetic") in (True, 1):
            raise ValueError("synthetic People row rejected")

    hist_index = HistoricalHashIndex(hist_index_dir) if hist_index_dir else None

    canonical_by_identity: dict[str, str] = {}
    if historical_meta_parquet and Path(historical_meta_parquet).exists():
        pf = pq.ParquetFile(historical_meta_parquet)
        for b in pf.iter_batches(batch_size=200_000, columns=["record_key", "canonical_message_id", "message_id", "statistics_eligible"]):
            for r in b.to_pylist():
                k = r.get("record_key")
                if k:
                    k = str(k)
                    if r.get("statistics_eligible") or k not in canonical_by_identity:
                        canonical_by_identity[k] = str(r.get("canonical_message_id") or r.get("message_id") or "")

    annotated = classify_people_rows(people_rows, hist_index=hist_index, historical_canonical_by_identity=canonical_by_identity)
    people_view_rows = [_people_view_row(r) for r in annotated]
    p_schema = _people_view_schema()
    p_path = views_dir / "view_new_people.parquet"
    pq.write_table(_table(people_view_rows, p_schema), p_path, compression="zstd")

    # Writers for unified dataset shards and bridge
    u_schema = _make_schema(_U_SPEC)
    b_schema = _make_schema(_BRIDGE_SPEC)
    h_schema = _make_schema(_HIST_VIEW_SCHEMA_COLS)

    unified_dir = views_dir / "view_unified"
    unified_dir.mkdir(parents=True, exist_ok=True)
    u_files: list[dict[str, Any]] = []
    u_writer = None
    u_rows_in_shard = 0
    u_shard_idx = 0
    u_total_rows = 0
    u_pending: list[dict[str, Any]] = []

    def open_u_writer():
        nonlocal u_writer, u_rows_in_shard, u_shard_idx
        p = unified_dir / f"part_{u_shard_idx:04d}.parquet"
        u_writer = pq.ParquetWriter(str(p), u_schema, compression="zstd")
        u_rows_in_shard = 0

    def close_u_writer():
        nonlocal u_writer, u_shard_idx, u_rows_in_shard
        if u_writer is not None:
            u_writer.close()
            p = unified_dir / f"part_{u_shard_idx:04d}.parquet"
            u_files.append({"file": p.relative_to(views_dir).as_posix(), "rows": u_rows_in_shard,
                            "bytes": p.stat().st_size, "sha256": hashlib.sha256(p.read_bytes()).hexdigest()})
            u_shard_idx += 1
            u_writer = None

    def enqueue_u(urows: list[dict[str, Any]], flush: bool = False) -> None:
        nonlocal u_rows_in_shard, u_total_rows
        u_pending.extend(urows)
        while u_pending and (flush or len(u_pending) >= 50_000):
            if u_writer is None:
                open_u_writer()
            take = min(len(u_pending), 50_000, unified_shard_rows - u_rows_in_shard)
            chunk = u_pending[:take]
            del u_pending[:take]
            u_writer.write_table(_table(chunk, u_schema))
            u_rows_in_shard += take
            u_total_rows += take
            if u_rows_in_shard >= unified_shard_rows:
                close_u_writer()

    enqueue_u([_u_from_people(r) for r in annotated if r["is_canonical_in_unified"]], flush=True)

    # Bridge writer
    b_path = views_dir / "unified_membership_bridge.parquet"
    b_writer = pq.ParquetWriter(str(b_path), b_schema, compression="zstd")
    b_total = 0
    p_bridge = [_bridge_from_people(r) for r in annotated]
    for i in range(0, len(p_bridge), 50_000):
        chunk = p_bridge[i:i + 50_000]
        b_writer.write_table(_table(chunk, b_schema))
        b_total += len(chunk)

    # Stream historical metadata into view_historical, unified, bridge and compute hist stats
    h_path = views_dir / "view_historical.parquet"
    h_writer = None
    hist_identity_total = hist_stats_eligible_total = hist_labeled_ok_elig = hist_reply_present_elig = 0
    hist_intervals: list[float] = []
    hist_years: Counter = Counter()
    hist_cities: set[str] = set()
    hist_provinces: set[str] = set()
    hist_unknown_city_rows = 0
    hist_unknown_prov_rows = 0
    hist_raw_cat: Counter = Counter()
    hist_label_status: Counter = Counter()

    if historical_meta_parquet and Path(historical_meta_parquet).exists():
        import sys
        pf = pq.ParquetFile(historical_meta_parquet)
        for batch_idx, b in enumerate(pf.iter_batches(batch_size=100_000), 1):
            hvs = []
            brs = []
            us = []
            for rr in b.to_pylist():
                hv = _hist_view_row(rr)
                hvs.append(hv)
                brs.append(_bridge_from_hist(hv))
                if hv["is_canonical_in_unified"]:
                    us.append(_u_from_hist(hv))
                hist_identity_total += 1
                if hv["statistics_eligible"]:
                    hist_stats_eligible_total += 1
                    if rr.get("reply_date_effective"):
                        hist_reply_present_elig += 1
                    iv = rr.get("reply_interval_days")
                    if iv is not None and int(iv) >= 0:
                        hist_intervals.append(float(iv))
                    if rr.get("post_date_effective"):
                        hist_years[str(rr["post_date_effective"])[:4]] += 1
                    if rr.get("reporting_city_id") and str(rr["reporting_city_id"]).upper() not in ("UNKNOWN", "NULL", "NONE"):
                        hist_cities.add(str(rr["reporting_city_id"]))
                    else:
                        hist_unknown_city_rows += 1
                    if rr.get("reporting_province") and str(rr["reporting_province"]).upper() not in ("UNKNOWN", "NULL", "NONE"):
                        hist_provinces.add(str(rr["reporting_province"]))
                    else:
                        hist_unknown_prov_rows += 1
                    hist_raw_cat[str(rr.get("raw_category") or "UNKNOWN")] += 1
                    hist_label_status[str(rr.get("label_v3_status") or "NULL")] += 1
                    if rr.get("label_l2_id") and rr.get("label_v3_status") == "ok":
                        hist_labeled_ok_elig += 1
            if h_writer is None:
                h_writer = pq.ParquetWriter(str(h_path), h_schema, compression="zstd")
            h_writer.write_table(_table(hvs, h_schema))
            b_writer.write_table(_table(brs, b_schema))
            b_total += len(brs)
            enqueue_u(us)
            if batch_idx % 5 == 0:
                print(f"[three_views] hist_batches={batch_idx} u_rows_so_far={u_total_rows}", file=sys.stderr, flush=True)
    enqueue_u([], flush=True)
    if h_writer is not None:
        h_writer.close()
    else:
        pq.write_table(_table([], h_schema), h_path, compression="zstd")
    close_u_writer()
    b_writer.close()

    # Reconciliation QA (all computed from written files)
    n_people_file = pq.ParquetFile(p_path).metadata.num_rows
    n_hist_file = pq.ParquetFile(h_path).metadata.num_rows
    n_u_sum_files = sum(f["rows"] for f in u_files)
    bridge_flags = Counter()
    bridge_dup_missing_target = 0
    noncanon_targets_missing = 0
    for b in pq.ParquetFile(b_path).iter_batches(batch_size=100_000):
        for r in b.to_pylist():
            bridge_flags["total"] += 1
            if r["is_canonical_in_unified"]:
                bridge_flags["canonical"] += 1
            else:
                bridge_flags["noncanonical"] += 1
                rule = str(r["duplicate_match_rule"] or "")
                # true duplicate rows (not quality/geo exclusion) must have non-null canonical target
                is_dup_rule = rule.startswith("cross_system_") or rule.startswith("people_internal_") or rule in ("duplicate_ingestion", "LABELED_V02")
                # bridge_from_hist sets duplicate_match_rule = duplicate_status for non-eligible rows: exact string 'duplicate_ingestion'
                if rule.startswith("cross_system_") or rule.startswith("people_internal_") or rule == "duplicate_ingestion":
                    if not r.get("canonical_message_id"):
                        bridge_dup_missing_target += 1
    qa_recon = {
        "bridge_total_equals_hist_plus_people": bridge_flags["total"] == n_hist_file + n_people_file,
        "view_historical_rows": n_hist_file,
        "view_new_people_rows": n_people_file,
        "view_unified_rows": u_total_rows,
        "view_unified_rows_sum_from_shards": n_u_sum_files,
        "bridge_canonical_count": bridge_flags["canonical"],
        "bridge_noncanonical_count": bridge_flags["noncanonical"],
        "bridge_canonical_equals_view_unified_rows": bridge_flags["canonical"] == u_total_rows,
        "duplicate_rows_missing_canonical_target": bridge_dup_missing_target,
    }
    qa_recon["all_reconciliation_pass"] = bool(
        qa_recon["bridge_total_equals_hist_plus_people"]
        and qa_recon["bridge_canonical_equals_view_unified_rows"]
        and n_u_sum_files == u_total_rows
        and bridge_dup_missing_target == 0
    )

    # People summary stats
    p_years = Counter(str(r["post_date"])[:4] for r in annotated if r.get("post_date"))
    p_cities = {r["reporting_city_id"] for r in annotated if r.get("reporting_city_id")}
    p_provs = {r["province"] for r in annotated if r.get("province")}
    p_eff = [float(r["response_efficiency_days"]) for r in annotated if r.get("response_efficiency_days") is not None and int(r["response_efficiency_days"]) >= 0]
    p_bl = [len(r.get("content_masked") or r.get("content") or "") for r in annotated]
    p_reply_present = sum(1 for r in annotated if r.get("reply_date"))
    people_stats = {
        "input_people_rows": len(people_rows), "standardized_unique_tid_rows": n_people_file,
        "canonical_in_unified_rows": sum(1 for r in annotated if r["is_canonical_in_unified"]),
        "unique_new_vs_historical_rows": sum(1 for r in annotated if r["is_unique_new_vs_historical"]),
        "duplicate_rows_not_canonical_in_unified": sum(1 for r in annotated if not r["is_canonical_in_unified"]),
        "duplicate_match_rule_counts": dict(Counter(r["duplicate_match_rule"] or "canonical" for r in annotated)),
        "years": dict(sorted(p_years.items())), "distinct_reporting_city_ids_mapped": len(p_cities), "distinct_provinces": len(p_provs),
        "mapping_status_counts": dict(Counter(r.get("mapping_status") or "UNKNOWN" for r in annotated)),
        "reply_present_rows": p_reply_present, "reply_completeness_rate_pct": round(p_reply_present * 100.0 / n_people_file, 3) if n_people_file else None,
        "response_efficiency_days_valid_distribution": basic_dist(p_eff),
        "masked_body_char_length_distribution": basic_dist([float(x) for x in p_bl]),
        "ctype_raw_top10": Counter(str(r.get("ctype_raw") or "UNKNOWN") for r in annotated).most_common(10),
        "platform_domain_top15": Counter(str(r.get("platform_domain_raw") or "UNKNOWN") for r in annotated).most_common(15),
        "pending_annotation_rows": sum(1 for r in annotated if r.get("classification_status") == "PENDING_ANNOTATION"),
        "city_null_rows": sum(1 for r in annotated if not r.get("reporting_city_id")),
    }
    hist_stats = {
        "identity_rows_in_view_historical": n_hist_file, "statistics_eligible_rows": hist_stats_eligible_total,
        "not_statistics_eligible_rows": n_hist_file - hist_stats_eligible_total,
        "labeled_v02_ok_and_statistics_eligible_rows": hist_labeled_ok_elig,
        "canonical_in_unified_rows": 0,
        "reply_present_rows_among_statistics_eligible": hist_reply_present_elig,
        "reply_completeness_rate_pct_among_statistics_eligible": round(hist_reply_present_elig * 100.0 / hist_stats_eligible_total, 3) if hist_stats_eligible_total else None,
        "reply_interval_days_distribution_among_statistics_eligible": basic_dist(hist_intervals),
        "years_among_statistics_eligible": dict(sorted(hist_years.items())),
        "distinct_reporting_city_ids_among_statistics_eligible": len(hist_cities),
        "distinct_provinces_among_statistics_eligible": len(hist_provinces),
        "unknown_geography_city_rows_among_statistics_eligible": hist_unknown_city_rows,
        "unknown_geography_province_rows_among_statistics_eligible": hist_unknown_prov_rows,
        "raw_category_top10": hist_raw_cat.most_common(10), "label_v3_status_counts": dict(hist_label_status),
    }
    # compute historical canonical in unified directly from unified row count - people canonical
    hist_canon_u = u_total_rows - people_stats["canonical_in_unified_rows"]
    hist_stats["canonical_in_unified_rows"] = hist_canon_u

    # Atomic publish views dir
    final_views = out_dir / "views"
    if final_views.exists():
        shutil.rmtree(final_views)
    shutil.move(str(views_dir), str(final_views))
    shutil.rmtree(stage, ignore_errors=True)

    files_manifest = []
    for p in sorted(final_views.rglob("*.parquet")):
        files_manifest.append({"path": p.relative_to(out_dir).as_posix(), "rows": int(pq.ParquetFile(p).metadata.num_rows), "bytes": p.stat().st_size, "sha256": hashlib.sha256(p.read_bytes()).hexdigest()})

    notes = [
        "数量增长不等于研究质量提高：本批人民网真实样本用于验证采集—清洗—脱敏—哈希兼容—去重—标准化—快照与三视图链路，当前受加速乐WAF cli_ip临时封禁与用户协议书面授权约束停止在线扩采，样本量远小于历史库，不可据此推断全平台结构比例。",
        "来源与结构差异：历史库来自337个地方政务/12345平台（头部平台集中度高），人民网为全国统一领导留言板；人民网公开列表窗口仅近两年（timeSpan=2），年份覆盖短于历史库；平台原始类型（建言/投诉求助/咨询/感谢）与13领域字段规范程度高于地方混合类别（地方原始类别约46% UNKNOWN且性质/主题混杂），但两者统计口径不同，比较时单列不混算。",
        "城市口径：人民网 city/reporting_city_id 来自公开板块层级（留言对象领导所属行政区），不是留言人常住地址；省级领导板块或部委板块不能唯一归属地级城市时 city/reporting_city_id 留空（MINISTRY_BOARD_NO_CITY / PROVINCE_LEVEL_BOARD_NO_PREFECTURE），不硬塞省会。",
        "标签与四维护栏：新增人民网行全部 classification_status=PENDING_ANNOTATION，18/158 主题标签与 nature/sentiment/response_mode 留空（response_efficiency_days 为基于已记录日期的确定性日历天数算术，单列口径与负值排除）；未并入任何正式生产表或8.3发布包。",
        "统一视图分母提示：view_unified 同时含已标注历史主记录与 PENDING_ANNOTATION 新记录；做主题占比研究统计时必须按 classification_status / statistics_eligible / dataset_origin 过滤，不能把待标注新记录当作已分类留言混入主题占比分母。",
    ] + list(extra_notes or [])

    manifest = {
        "schema": "rads-phase9-three-views-manifest-v1", "generated_at": utc_now_iso(),
        "release_stage": "ISOLATED_RESEARCH_CANDIDATE_VIEWS_NOT_FOR_PRODUCTION", "taxonomy_version": TAXONOMY_VERSION,
        "views": {
            "view_historical": {"path": "views/view_historical.parquet", "rows": n_hist_file, "text_included": False, "filter_rule": "in_historical == True"},
            "view_new_people": {"path": "views/view_new_people.parquet", "rows": n_people_file, "text_included": True, "filter_rule": "in_new_people == True"},
            "view_unified": {"path": "views/view_unified/", "rows": u_total_rows, "text_included_mixed_by_row": True, "filter_rule": "is_canonical_in_unified == True"},
            "unified_membership_bridge": {"path": "views/unified_membership_bridge.parquet", "rows": b_total, "filter_rule": "all source rows mapped to canonical_message_id"},
        },
        "files_sha256": files_manifest, "reconciliation_qa": qa_recon,
        "new_people_view_stats": people_stats, "historical_view_stats": hist_stats,
        "comparability_and_quality_notes": notes,
    }
    (out_dir / "THREE_VIEWS_MANIFEST.json").write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")
    (out_dir / "THREE_VIEWS_SUMMARY.json").write_text(json.dumps({
        "historical": hist_stats, "new_people": people_stats, "unified_canonical_rows": u_total_rows,
        "bridge_rows": b_total, "reconciliation_qa": qa_recon, "comparability_and_quality_notes": notes,
    }, ensure_ascii=False, indent=2), encoding="utf-8")
    return {"out_dir": str(out_dir), "summary": {
        "historical_rows": n_hist_file, "new_people_rows": n_people_file, "unified_canonical_rows": u_total_rows,
        "bridge_rows": b_total, "reconciliation_pass": qa_recon["all_reconciliation_pass"],
        "people_unique_new_vs_historical": people_stats["unique_new_vs_historical_rows"],
        "people_duplicate_rows_not_canonical": people_stats["duplicate_rows_not_canonical_in_unified"],
    }}


def _table(rows: list[dict[str, Any]], schema):
    import pyarrow as pa
    return pa.Table.from_pylist(rows, schema=schema)
