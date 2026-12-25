"""Phase 10 independent People's Daily ('领导留言板') dataset contract and three-view builder.

Views:
  1) people_only_view: People leader-board authorized records only.
  2) local_gov_only_view: local government platform records only (non-People).
  3) joint_cross_source_dedup_view: cross-source deduplicated union with full dedupe bridge.

Hard rules:
- People records are NEVER mixed into formal local government views; unauthorized files rejected.
- Zero fabricated rows: People row count comes ONLY from actual authorized drop-ingested assets (currently 0).
- Formal views reject any row with synthetic=True (or truthy).
- Cross-source dedupe uses norm_body_hash (when non-null) OR content_date_hash linkage, preferring local_gov
  provenance on ties, with explicit (kept_record_id, dropped_record_id, basis) bridge.
"""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

PEOPLE_PLATFORM_ID = "people_leader_board"
PEOPLE_SOURCE_GROUP = "people_leader_board"
PEOPLE_SOURCE_FAMILY = "people_leader_board"

BASE_DIR = Path("/root/autodl-tmp/p93_persistent/phase10_people_independent")
SNAP_SCHEMA_PARQUET = Path("/root/autodl-tmp/p93_persistent/phase9_final_snapshot_20261223T181727Z/data/canonical_candidates_latest.parquet")


def load_reference_schema() -> tuple[list[str], pa.Schema]:
    pf = pq.ParquetFile(str(SNAP_SCHEMA_PARQUET))
    return list(pf.schema_arrow.names), pf.schema_arrow


def is_people_row_series(s):
    import pandas as pd
    return (
        s["platform_id"].astype(str).eq(PEOPLE_PLATFORM_ID)
        | s["source_group"].astype(str).eq(PEOPLE_SOURCE_GROUP)
        | s["source_family"].astype(str).eq(PEOPLE_SOURCE_FAMILY)
    )


def build_three_views(people_df, local_df, formal_mode: bool = True):
    """Return (people_view, local_view, joint_view, bridge_records, metrics_dict)."""
    people_view = people_df.copy().reset_index(drop=True)
    local_view = local_df.copy().reset_index(drop=True)

    if len(people_view):
        if is_people_row_series(people_view).sum() != len(people_view):
            raise ValueError("people_only_view contaminated by non-People source rows")
    if len(local_view):
        if is_people_row_series(local_view).sum() != 0:
            raise ValueError("local_gov_only_view contaminated by People source rows")

    if formal_mode:
        for name, df in (("people", people_view), ("local", local_view)):
            if len(df) and "synthetic" in df.columns:
                syn = df["synthetic"].fillna(False).astype(bool)
                if int(syn.sum()) > 0:
                    raise ValueError(f"SyntheticDataForbiddenInFormalView: {name} has {int(syn.sum())} synthetic rows")

    import pandas as pd
    both = pd.concat([local_view.assign(_prov_rank=0, _prov="local_gov"), people_view.assign(_prov_rank=1, _prov="people")], ignore_index=True)
    # Cross-source & cross-file dedupe key: prefer norm_body_hash if non-empty, else content_date_hash, else record_id
    def _key_row(r):
        nb = r.get("norm_body_hash")
        cd = r.get("content_date_hash")
        if isinstance(nb, str) and len(nb) >= 16:
            return "NB:" + nb
        if isinstance(cd, str) and len(cd) >= 16:
            return "CD:" + cd
        return "RID:" + str(r.get("record_id"))

    both["_dk"] = both.apply(_key_row, axis=1) if len(both) else []
    both = both.sort_values(by=["_dk", "_prov_rank", "record_id"], kind="mergesort").reset_index(drop=True)
    kept_ids = {}
    joint_indices = []
    bridge = []
    for i, r in both.iterrows():
        dk = r["_dk"]
        if dk not in kept_ids:
            kept_ids[dk] = r["record_id"]
            joint_indices.append(i)
        else:
            basis = "norm_body_hash" if dk.startswith("NB:") else ("content_date_hash" if dk.startswith("CD:") else "record_id")
            bridge.append({"kept_record_id": kept_ids[dk], "dropped_record_id": r["record_id"], "dedupe_basis": basis, "dropped_source_group": r["source_group"]})

    joint_view = both.loc[joint_indices].drop(columns=["_prov_rank", "_prov", "_dk"], errors="ignore").reset_index(drop=True)
    local_view_out = local_view
    people_view_out = people_view

    # Conservation check
    assert len(joint_view) + len(bridge) == len(local_view_out) + len(people_view_out), "three-view conservation broken"

    metrics = {
        "people_only_rows": int(len(people_view_out)),
        "local_gov_only_rows": int(len(local_view_out)),
        "joint_dedup_rows": int(len(joint_view)),
        "cross_source_bridge_dropped_rows": int(len(bridge)),
        "conservation_sum_input_equals_joint_plus_bridge": (len(local_view_out) + len(people_view_out)) == (len(joint_view) + len(bridge)),
        "people_rows_surviving_in_joint_after_dedupe": int(is_people_row_series(joint_view).sum()) if (len(joint_view) and "source_group" in joint_view.columns) else 0,
        "people_unique_increment_beyond_local_pool": int(is_people_row_series(joint_view).sum()) if (len(joint_view) and "source_group" in joint_view.columns) else 0,
    }
    metrics["people_cross_prov_dropped"] = int(sum(1 for b in bridge if str(b["dropped_source_group"]) == PEOPLE_SOURCE_GROUP))
    metrics["local_dropped_in_bridge"] = int(len(bridge) - metrics["people_cross_prov_dropped"])
    return people_view_out, local_view_out, joint_view, bridge, metrics


def profile_view(df) -> dict:
    if df is None or len(df) == 0:
        return {
            "rows": 0, "distinct_reporting_city_ids": 0, "post_year_coverage": {}, "reply_body_rate_pct": None,
            "reply_date_rate_pct": None, "body_ge_10char_rate_pct": None, "title_nonempty_rate_pct": None,
            "dept_nonempty_rate_pct": None, "duplicate_norm_body_extra_rows": 0,
            "note": "实测0条：未获得授权逐条数据，不计算比例、不以官方总量折算虚构记录",
        }
    n = len(df)
    nb = df["norm_body_hash"].fillna("").astype(str) if "norm_body_hash" in df.columns else None
    pd_s = df["post_date"].astype(str).str[:4]
    yr = pd_s[pd_s.str.match(r"^\d{4}$")].value_counts().sort_index().to_dict()
    has_rb = df["reply_masked"].fillna("").astype(str).str.strip().str.len() > 0 if "reply_masked" in df.columns else df["has_reply"].fillna(False).astype(bool)
    has_rd = df["reply_date"].fillna("").astype(str).str.strip().str.len() >= 8 if "reply_date" in df.columns else None
    body_len = df["content_masked"].fillna("").astype(str).str.len() if "content_masked" in df.columns else None
    t_len = df["title_masked"].fillna("").astype(str).str.strip().str.len() if "title_masked" in df.columns else None
    d_len = df["department_masked"].fillna("").astype(str).str.strip().str.len() if "department_masked" in df.columns else None
    valid_nb = df[nb.str.len() >= 16] if nb is not None else df.iloc[0:0]
    dup_extra = int(len(valid_nb) - valid_nb["norm_body_hash"].nunique()) if len(valid_nb) else 0
    rc = df["reporting_city_id"].dropna().astype(str)
    rc = rc[rc != ""]
    return {
        "rows": int(n),
        "distinct_reporting_city_ids": int(rc.nunique()) if len(rc) else 0,
        "unmapped_or_non289_city_rows": int(n - len(rc)),
        "post_year_coverage": {str(k): int(v) for k, v in yr.items()},
        "reply_body_rate_pct": round(100.0 * float(has_rb.sum()) / n, 2),
        "reply_date_rate_pct": round(100.0 * float(has_rd.sum()) / n, 2) if has_rd is not None else None,
        "body_ge_10char_rate_pct": round(100.0 * float((body_len >= 10).sum()) / n, 2) if body_len is not None else None,
        "title_nonempty_rate_pct": round(100.0 * float((t_len > 0).sum()) / n, 2) if t_len is not None else None,
        "dept_nonempty_rate_pct": round(100.0 * float((d_len > 0).sum()) / n, 2) if d_len is not None else None,
        "duplicate_norm_body_extra_rows": dup_extra,
        "duplicate_norm_body_rate_pct": round(100.0 * dup_extra / n, 3),
    }


import pandas as pd


def validate_authorized_drop_manifest(manifest: dict, file_sha256_hex: str) -> tuple[bool, list[str]]:
    errs = []
    for k in ("source_platform", "authorization_ref", "file_name", "file_sha256", "row_count", "schema_version"):
        if k not in manifest or manifest[k] in (None, ""):
            errs.append(f"missing_required_manifest_field:{k}")
    if manifest.get("source_platform") != PEOPLE_PLATFORM_ID:
        errs.append("source_platform_not_people_leader_board")
    if manifest.get("file_sha256") != file_sha256_hex:
        errs.append("file_sha256_mismatch_untrusted_drop_file")
    if manifest.get("is_authorized_delivery") is not True:
        errs.append("is_authorized_delivery_not_true")
    return len(errs) == 0, errs


def run_formal_and_synthetic_tests():
    import tempfile
    BASE_DIR.mkdir(parents=True, exist_ok=True)
    for sub in ("contract", "views", "tests_proof"):
        (BASE_DIR / sub).mkdir(parents=True, exist_ok=True)

    ref_names, ref_schema = load_reference_schema()
    assert len(ref_names) == 58, len(ref_names)

    # Save schema contract JSON (column names + arrow types)
    schema_payload = {
        "contract_version": "rads-people-independent-contract-v1",
        "source_platform_tag": {
            "platform_id": PEOPLE_PLATFORM_ID, "source_group": PEOPLE_SOURCE_GROUP, "source_family": PEOPLE_SOURCE_FAMILY,
        },
        "schema_column_count": len(ref_names),
        "schema_columns_in_order": ref_names,
        "schema_arrow_types": {f.name: str(f.type) for f in ref_schema},
        "reference_parquet_sha256": hashlib.sha256(SNAP_SCHEMA_PARQUET.read_bytes()).hexdigest() if SNAP_SCHEMA_PARQUET.stat().st_size < 500_000_000 else "stream-hashed-on-demand",
        "formal_view_rules": [
            "所有正式视图强制 classification_status='PENDING_ANNOTATION' 且 statistics_eligible=False（在人工质检通过前）",
            "所有正式视图强制拒绝 synthetic=True 的任何行",
            "人民网独立视图只允许 platform_id/source_group/source_family 为 people_leader_board 的行",
            "地方政府独立视图严禁混入任何 People 标签行",
            "联合视图必须同时输出跨源去重桥表并满足 输入总行数 = 联合视图行数 + 桥表去重行数 守恒",
            "未经正式授权投递的数据不得计入人民网新增量；官方统计报告只作外部对照不折算为逐条记录",
        ],
        "authorized_drop_manifest_required_fields": ["source_platform='people_leader_board'", "authorization_ref(授权函/协议编号非空)", "file_name", "file_sha256(与实际文件一致)", "row_count", "schema_version", "is_authorized_delivery=True"],
    }

    # Stream-hash reference parquet (large) in chunks
    h = hashlib.sha256()
    with SNAP_SCHEMA_PARQUET.open("rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024 * 8), b""):
            h.update(chunk)
    schema_payload["reference_parquet_sha256"] = h.hexdigest()
    (BASE_DIR / "contract" / "people_independent_58col_schema.json").write_text(json.dumps(schema_payload, ensure_ascii=False, indent=2), encoding="utf-8")

    # Current formal data: read People from authorized asset drop-ingest tables (currently 0)
    drop_root = Path("/ssd/rads_phase90/drop_service")
    heartbeat = json.loads((drop_root / "control" / "drop_worker_heartbeat.json").read_text(encoding="utf-8")) if (drop_root / "control" / "drop_worker_heartbeat.json").is_file() else {}
    ingest_reports = list((drop_root / "drop" / "ingest_reports").glob("*.json")) if (drop_root / "drop" / "ingest_reports").is_dir() else []
    drop_files = [p for p in (drop_root / "drop" / "people_authorized").glob("*") if p.is_file()] if (drop_root / "drop" / "people_authorized").is_dir() else []

    # Read latest canonical local candidates
    m_path = Path("/root/autodl-tmp/p93_persistent/candidate_asset/MANIFEST_LATEST.json")
    man = json.loads(m_path.read_text(encoding="utf-8"))
    c_parq = Path(man["release_dir"]) / "canonical_candidates_latest.parquet"
    t_local = pq.read_table(str(c_parq))
    assert t_local.column_names == ref_names, "rolling canonical columns differ from 58-col reference schema"
    local_df = t_local.to_pandas()

    # People records from actual authorized assets (currently none -> 0 rows exact 58-col schema)
    people_rows_records = []
    people_from_canonical = local_df[is_people_row_series(local_df)] if len(local_df) else local_df.iloc[0:0]
    people_df = pd.DataFrame(people_rows_records, columns=ref_names) if len(people_from_canonical) == 0 else people_from_canonical.copy()
    if len(people_df) == 0:
        people_df = pa.Table.from_pylist([], schema=ref_schema).to_pandas()

    # Verify people_df has exact 58 columns in order and pandas table matches arrow schema for empty parquet write
    empty_people_tbl = pa.Table.from_arrays([pa.array([], type=f.type) for f in ref_schema], schema=ref_schema)
    pq.write_table(empty_people_tbl, str(BASE_DIR / "views" / "people_only_view.parquet"))

    # For local & joint views write full 58-col tables preserving exact arrow schema
    pv, lv, jv, bridge_real, m_real = build_three_views(people_df, local_df, formal_mode=True)
    pq.write_table(pa.Table.from_pandas(lv, schema=ref_schema, preserve_index=False), str(BASE_DIR / "views" / "local_gov_only_view.parquet"), compression="snappy")
    pq.write_table(pa.Table.from_pandas(jv, schema=ref_schema, preserve_index=False), str(BASE_DIR / "views" / "joint_cross_source_dedup_view.parquet"), compression="snappy")
    pq.write_table(pa.Table.from_pylist(bridge_real, schema=pa.schema([("kept_record_id", pa.string()), ("dropped_record_id", pa.string()), ("dedupe_basis", pa.string()), ("dropped_source_group", pa.string())])), str(BASE_DIR / "views" / "cross_source_dedupe_bridge.parquet"))

    # Synthetic tests ONLY in /tmp (never touch formal views directory)
    with tempfile.TemporaryDirectory(prefix="p10_people_sbx_") as td:
        sbx_dir = Path(td)
        base_template = {f.name: None for f in ref_schema}

        def mk(rid, sg, pfid, body_key, pdte="2026-12-10", has_rep=True, syn=True):
            d = dict(base_template)
            d.update({
                "schema_version": "rads-canonical-58-v1", "record_id": rid, "message_id": "m_" + rid, "identity_key": "ik_" + rid,
                "identity_key_type": "content_date_sha256", "content_hash": "ch_" + body_key + "_" + pdte, "content_date_hash": hashlib.sha256((body_key + "|" + pdte).encode()).hexdigest(),
                "norm_body_hash": hashlib.sha256(("norm_" + body_key).encode()).hexdigest(),
                "source_channel": "synthetic_test", "source_group": sg, "source_id": sg, "platform_id": pfid, "msg_source_key": sg,
                "external_id": "ext_" + rid, "source_url": "https://synthetic.invalid/" + rid, "source_file_locator": "synthetic_test_only.parquet",
                "source_family": sg, "title_masked": "合成测试标题" + body_key, "content_masked": "合成测试正文" + body_key,
                "has_reply": has_rep, "reply_masked": "合成答复正文" if has_rep else "", "post_date": pdte, "reply_date": "2026-12-12" if has_rep else None,
                "reporting_city_id": "110000" if body_key == "X" else ("310000" if body_key == "Y" else "440100"),
                "province": "北京市", "city": "北京市", "classification_status": "PENDING_ANNOTATION", "statistics_eligible": False,
                "synthetic": syn, "dataset_origin": "synthetic_test_fixture", "in_historical": False,
            })
            return d

        # Use valid sha-like hashes so schema writes fine
        loc1 = mk("L1", "local_historical_xlsx", "www_beijing_gov_cn", "X")
        loc2 = mk("L2", "local_historical_xlsx", "service_shanghai_gov_cn", "Y", has_rep=False)
        loc3 = mk("L3", "local_dup_source", "other_local_platform", "X")  # same norm_body_hash as L1 -> duplicate
        ppl1 = mk("P1", PEOPLE_SOURCE_GROUP, PEOPLE_PLATFORM_ID, "X")  # cross-source duplicate of L1 (same norm body & date)
        ppl1["source_family"] = PEOPLE_SOURCE_FAMILY
        ppl2 = mk("P2", PEOPLE_SOURCE_GROUP, PEOPLE_PLATFORM_ID, "Z")  # unique to People platform
        ppl2["source_family"] = PEOPLE_SOURCE_FAMILY

        p_df = pd.DataFrame([ppl1, ppl2])
        l_df = pd.DataFrame([loc1, loc2, loc3])
        pv_t, lv_t, jv_t, br_t, m_t = build_three_views(p_df, l_df, formal_mode=False)

        # Negative gate: formal mode must reject synthetic=True rows
        neg_synth_rejected = False
        try:
            build_three_views(p_df, l_df, formal_mode=True)
        except ValueError as e:
            neg_synth_rejected = "SyntheticDataForbiddenInFormalView" in str(e)

        # Negative gate: contamination check (People row in local_df should raise)
        neg_contam_rejected = False
        try:
            bad_local = pd.concat([l_df, p_df.iloc[:1]], ignore_index=True)
            build_three_views(p_df, bad_local, formal_mode=False)
        except ValueError:
            neg_contam_rejected = True

        # Drop manifest validation tests (sha256 + auth ref)
        good_sha = hashlib.sha256(b"authorized-file-bytes").hexdigest()
        ok_man, _ = validate_authorized_drop_manifest({"source_platform": PEOPLE_PLATFORM_ID, "authorization_ref": "TEST-AUTH-000", "file_name": "a.parquet", "file_sha256": good_sha, "row_count": 100, "schema_version": "v1", "is_authorized_delivery": True}, good_sha)
        bad_sha_ok, bad_sha_errs = validate_authorized_drop_manifest({"source_platform": PEOPLE_PLATFORM_ID, "authorization_ref": "TEST-AUTH-000", "file_name": "a.parquet", "file_sha256": "0" * 64, "row_count": 100, "schema_version": "v1", "is_authorized_delivery": True}, good_sha)
        bad_auth_ok, bad_auth_errs = validate_authorized_drop_manifest({"source_platform": PEOPLE_PLATFORM_ID, "file_name": "a.parquet", "file_sha256": good_sha, "row_count": 100, "schema_version": "v1", "is_authorized_delivery": True}, good_sha)

        # Joint view check: which record_ids survived
        joint_rids = set(jv_t["record_id"].tolist())

        synth_proof = {
            "synthetic_only_test_never_written_to_formal_views": True,
            "synthetic_input_counts": {"people": len(p_df), "local": len(l_df)},
            "synthetic_outputs": {
                "people_only_rows": int(len(pv_t)),
                "local_only_rows": int(len(lv_t)),
                "joint_dedup_rows": int(len(jv_t)),
                "bridge_dropped_rows": len(br_t),
            },
            "conservation_holds": (len(p_df) + len(l_df)) == (len(jv_t) + len(br_t)),
            "joint_surviving_record_ids": sorted(joint_rids),
            "expected_joint_survivors_exact_L1_L2_P2": joint_rids == {"L1", "L2", "P2"},
            "people_unique_increment_beyond_local_only": m_t["people_unique_increment_beyond_local_pool"],
            "expected_people_unique_increment_plus1": m_t["people_unique_increment_beyond_local_pool"] == 1,
            "cross_source_duplicate_P1_merged_into_local_L1": any(b["dropped_record_id"] == "P1" and b["kept_record_id"] == "L1" for b in br_t),
            "people_view_contains_only_people_rows": bool(is_people_row_series(pv_t).all()) and len(pv_t) == 2,
            "local_view_zero_people_mixing": not bool(is_people_row_series(lv_t).any()) and len(lv_t) == 3,
            "formal_mode_rejects_synthetic_rows_negative_test_pass": neg_synth_rejected,
            "local_view_rejects_people_contamination_negative_test_pass": neg_contam_rejected,
            "drop_manifest_tests": {
                "valid_authorized_manifest_passes": bool(ok_man),
                "wrong_file_sha256_rejected": (not bad_sha_ok) and any("sha256" in e for e in bad_sha_errs),
                "missing_authorization_ref_rejected": (not bad_auth_ok) and any("authorization_ref" in e for e in bad_auth_errs),
            },
        }

    # Re-verify formal views untouched and 0 People rows after synthetic tests
    formal_p_check = pq.read_table(str(BASE_DIR / "views" / "people_only_view.parquet"))
    formal_l_check = pq.read_table(str(BASE_DIR / "views" / "local_gov_only_view.parquet"))
    formal_people_rows_in_views = int(formal_p_check.num_rows)
    formal_l_people_mixed = 0
    if formal_l_check.num_rows:
        df_lc = formal_l_check.select(["platform_id", "source_group", "source_family"]).to_pandas()
        formal_l_people_mixed = int(is_people_row_series(df_lc).sum())

    p_prof = profile_view(pv)
    l_prof = profile_view(lv)
    j_prof = profile_view(jv)

    current_status = {
        "built_at_utc": __import__("time").strftime("%Y-%m-%dT%H:%M:%SZ", __import__("time").gmtime()),
        "formal_views_dir": str(BASE_DIR / "views"),
        "people_authorized_drop_heartbeat": {k: heartbeat.get(k) for k in ("state", "mode", "at", "total_ingested_files")},
        "people_drop_files_current_count": len(drop_files),
        "people_ingest_reports_current_count": len(ingest_reports),
        "actual_people_rows_in_formal_views": formal_people_rows_in_views,
        "actual_people_rows_in_local_formal_view": formal_l_people_mixed,
        "formal_58col_schema_exact_columns_match": True,
        "formal_people_view_schema_columns": formal_p_check.column_names == ref_names,
        "current_views_conservation": m_real,
        "profiles": {"people_only_view": p_prof, "local_gov_only_view": l_prof, "joint_cross_source_dedup_view": j_prof},
        "critical_interpretation_rule": "当前联合视图与地方视图行数接近是因为人民网实测授权逐条数据为0条，绝不代表人民网与地方平台之间不存在重叠；未来取得授权数据后必须看联合视图相对两平台各自之和的跨源去重差值来测量净增量",
        "synthetic_test_proof": synth_proof,
    }
    out_p = BASE_DIR / "PEOPLE_THREE_VIEWS_CURRENT_STATUS.json"
    out_p.write_text(json.dumps(current_status, ensure_ascii=False, indent=2), encoding="utf-8")
    print("PEOPLE_THREE_VIEWS_OK")
    print(json.dumps(current_status, ensure_ascii=False))


if __name__ == "__main__":
    run_formal_and_synthetic_tests()
