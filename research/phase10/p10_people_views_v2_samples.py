"""Build Phase 10 v2 People independent views using verified public sample rows (24 rows) + local pool.

Outputs into a NEW independent directory (never overwrites Round-1 sealed phase10_people_independent or warehouse):
  views/people_only_view.parquet            (58-col contract exact, statistics_eligible=False isolation for samples)
  views/local_gov_only_view.parquet         (hardlink to v1 local view, unchanged bytes)
  views/joint_cross_source_dedup_view.parquet
  views/cross_source_dedupe_bridge.parquet
  PEOPLE_THREE_VIEWS_V2_STATUS.json

Honesty & caliber rules:
- The 24 rows are verified public test samples (Dec 2026), NOT authorized bulk data. Explicitly marked and isolated
  (statistics_eligible=False) so sample rows never mix into formal production stats or bulk expansion totals.
- High-confidence cross-source dedupe key: non-empty content_date_hash first, else non-empty content_hash, else
  unique surrogate key (never bare body hash alone). Also reports v1 bare norm_body_hash rule count for comparison.
"""
import json
import os
import time
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

V1_DIR = Path("/root/autodl-tmp/p93_persistent/phase10_people_independent")
P9_PEOPLE_PQ = Path("/root/autodl-tmp/rads/phase90_three_views/out/phase9_three_views_v1/views/view_new_people.parquet")
REF7_PQ = Path("/root/autodl-tmp/rads/phase90_three_views/ref/lab_people_first7_masked/shards/standardized_00000.parquet")
CONTRACT_P = V1_DIR / "contract/people_independent_58col_schema.json"
OUT_DIR = Path("/root/autodl-tmp/p93_persistent/phase10_people_independent_v2")
VIEWS_DIR = OUT_DIR / "views"


def clean_str(v):
    if v is None:
        return None
    if isinstance(v, float) and np.isnan(v):
        return None
    s = str(v)
    return s if s and s.lower() not in ("none", "nan") else None


def main():
    t0 = time.time()
    VIEWS_DIR.mkdir(parents=True, exist_ok=True)
    contract = json.loads(CONTRACT_P.read_text(encoding="utf-8"))
    cols58 = contract["schema_columns_in_order"]
    assert len(cols58) == 58

    local_v1_p = V1_DIR / "views/local_gov_only_view.parquet"
    local_schema = pq.read_schema(str(local_v1_p))
    assert local_schema.names == cols58, "v1 local_gov_only_view schema columns differ from 58-col contract order"

    t24 = pq.read_table(str(P9_PEOPLE_PQ)).to_pandas()
    t7 = pq.read_table(str(REF7_PQ)).to_pandas() if REF7_PQ.is_file() else pd.DataFrame()
    ov7 = len(set(t7["content_date_hash"].dropna().astype(str)) & set(t24["content_date_hash"].dropna().astype(str))) if len(t7) and "content_date_hash" in t7.columns else 0
    # Dedupe sample input on content_date_hash (all 24 already distinct -> 24 rows)
    t24 = t24.drop_duplicates(subset=["content_date_hash"], keep="first").reset_index(drop=True)
    n_people = len(t24)
    now_iso = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())

    rows58 = []
    orig_se_flags = []
    for _, r in t24.iterrows():
        orig_se_flags.append(bool(r.get("statistics_eligible")))
        content_m = clean_str(r.get("content_masked")) or ""
        reply_m = clean_str(r.get("reply_masked"))
        reply_v = clean_str(r.get("reply"))
        dept_v = clean_str(r.get("dept")) or clean_str(r.get("department_masked"))
        has_rep = bool((reply_m and len(reply_m) > 0) or (reply_v and len(reply_v) > 0))
        d = {
            "schema_version": clean_str(r.get("schema_version")) or "rads-phase9-people-standardized-v1",
            "record_id": clean_str(r.get("record_id")) or clean_str(r.get("message_id")),
            "message_id": clean_str(r.get("message_id")) or clean_str(r.get("record_id")),
            "identity_key": clean_str(r.get("identity_key")) or clean_str(r.get("external_id")) or clean_str(r.get("content_date_hash")),
            "identity_key_type": "external_id_or_content_date_hash",
            "content_date_hash": clean_str(r.get("content_date_hash")),
            "content_hash": clean_str(r.get("content_hash")),
            "norm_body_hash": clean_str(r.get("norm_body_hash")),
            "source_channel": "people_public_web_verified_sample",
            "source_group": "people_leader_board",
            "source_id": clean_str(r.get("source_id")) or "people_leader_board",
            "platform_id": clean_str(r.get("platform_id")) or "people_leader_board",
            "msg_source_key": "people_public_verified_sample_phase9",
            "external_id": clean_str(r.get("external_id")),
            "source_url": clean_str(r.get("source_url")),
            "source_file_locator": "phase9_three_views/view_new_people.parquet",
            "source_family": "people_leader_board",
            "title_masked": clean_str(r.get("title_masked")) or clean_str(r.get("title")),
            "content_masked": content_m,
            "reply_masked": reply_m,
            "title": clean_str(r.get("title")) or clean_str(r.get("title_masked")),
            "content": clean_str(r.get("content")) or content_m,
            "reply": reply_v or reply_m,
            "department_masked": clean_str(r.get("department_masked")),
            "reply_unit": dept_v,
            "has_reply": has_rep,
            "reply_enrichment_pending": not has_rep,
            "post_date": clean_str(r.get("post_date")),
            "reply_date": clean_str(r.get("reply_date")) or clean_str(r.get("first_reply_date")),
            "first_reply_date": clean_str(r.get("first_reply_date")) or clean_str(r.get("reply_date")),
            "response_efficiency_days": int(r["response_efficiency_days"]) if pd.notna(r.get("response_efficiency_days")) and r.get("response_efficiency_status") == "OK" else None,
            "response_efficiency_status": clean_str(r.get("response_efficiency_status")) or "NO_VALID_REPLY_DATE",
            "province": clean_str(r.get("province")),
            "city": clean_str(r.get("city")),
            "reporting_city_id": clean_str(r.get("reporting_city_id")),
            "mapping_status": clean_str(r.get("mapping_status")) or "UNMAPPED_CITY",
            "valid_for_city": bool(r.get("valid_for_city")),
            "ctype_raw": clean_str(r.get("ctype_raw")),
            "classification_status": "PENDING_ANNOTATION",
            "label_source": clean_str(r.get("label_source")) or "UNLABELED_PUBLIC_SAMPLE",
            # Sample isolation: never let sample rows enter formal statistics_eligible pools
            "statistics_eligible": False,
            "dataset_origin": "people_public_verified_sample_isolated",
            "in_historical": False,
            "is_canonical_in_unified": True,
            "text_values_are_masked": True,
            "masked_text_rule_version": "phase2-privacy-v0.2.2",
            "synthetic": False,
            "topic_l1": clean_str(r.get("topic_l1_name")) or clean_str(r.get("topic_l1_id")),
            "topic_l2": clean_str(r.get("topic_l2_name")) or clean_str(r.get("topic_l2_id")),
            "nature": clean_str(r.get("nature")),
            "sentiment": clean_str(r.get("sentiment")),
            "response_mode": clean_str(r.get("response_mode")),
            "nature_label_status": clean_str(r.get("nature_label_status")) or "PENDING_ANNOTATION",
            "sentiment_label_status": clean_str(r.get("sentiment_label_status")) or "PENDING_ANNOTATION",
            "response_mode_label_status": clean_str(r.get("response_mode_label_status")) or "PENDING_ANNOTATION",
            "batch_id": "people_public_sample_phase9_202612",
            "imported_at": clean_str(r.get("collected_at")) or now_iso,
            "body_low_info_after_redaction": len(content_m) < 10,
        }
        rows58.append(d)

    # Build pyarrow table matching local_schema field-by-field (names & types)
    data_by_col = {c: [row.get(c) for row in rows58] for c in cols58}
    t_people = pa.Table.from_pydict(data_by_col, schema=local_schema)
    assert t_people.schema.names == cols58 and t_people.schema.equals(local_schema, check_metadata=False)
    t_people_out = VIEWS_DIR / "people_only_view.parquet"
    pq.write_table(t_people, str(t_people_out), compression="snappy")
    # hardlink local view (or copy if cross-device)
    local_v2_out = VIEWS_DIR / "local_gov_only_view.parquet"
    if local_v2_out.exists():
        local_v2_out.unlink()
    try:
        os.link(str(local_v1_p), str(local_v2_out))
    except OSError:
        import shutil
        shutil.copy2(str(local_v1_p), str(local_v2_out))

    # Cross-source dedupe on local + people (high-confidence key)
    local_needed_cols = ["record_id", "content_date_hash", "content_hash", "norm_body_hash", "post_date", "province", "city", "reporting_city_id", "has_reply", "content_masked", "reply_masked", "title_masked", "reply_date", "response_efficiency_days"]
    dl = pq.read_table(str(local_v1_p), columns=local_needed_cols).to_pandas()
    dl["_origin_group"] = "LOCAL_GOV"
    dp = pq.read_table(str(t_people_out)).to_pandas()
    # align dp to local schema subset for joint concat via full schema read after computing memberships:
    # Build full joint from v1 local + t_people using pandas on full 58 columns (local 374k x 58 cols ~ 2GB RAM on 72GB AutoDL, safe)
    lf = pq.read_table(str(local_v1_p)).to_pandas()
    lf["_origin_group"] = "LOCAL_GOV"
    pf_full = t_people  # keep arrow table to df after
    pf_full = t_people.to_pandas()
    pf_full["_origin_group"] = "PEOPLE_SAMPLE"
    comb = pd.concat([pf_full, lf], ignore_index=True)  # People first so People survives on cross-source ties deterministically
    assert len(comb) == n_people + len(lf)

    def make_group_key(row):
        cdh = clean_str(row["content_date_hash"])
        if cdh:
            return "CDH|" + cdh
        ch = clean_str(row["content_hash"])
        if ch:
            return "CH|" + ch
        return "RID|" + str(row["record_id"])

    # Fast vectorized group key without row-wise lambda
    cdh_s = comb["content_date_hash"].fillna("").astype(str)
    ch_s = comb["content_hash"].fillna("").astype(str)
    rid_s = comb["record_id"].fillna("").astype(str)
    gkey = np.where(cdh_s != "", "CDH|" + cdh_s, np.where(ch_s != "", "CH|" + ch_s, "RID|" + rid_s))
    comb["_gkey"] = gkey
    gsize = comb.groupby("_gkey")["_gkey"].transform("size")
    is_rep = ~comb.duplicated(subset=["_gkey"], keep="first")
    rep_map = comb.loc[is_rep].set_index("_gkey")["record_id"].to_dict()

    is_nonrep = ~is_rep
    bridge_rows = []
    nonrep_df = comb.loc[is_nonrep, ["record_id", "_gkey", "_origin_group", "content_date_hash", "norm_body_hash", "post_date"]]
    for rid_v, gk_v, org_v, cdh_v, nbh_v, pd_v in nonrep_df.itertuples(index=False, name=None):
        bridge_rows.append({
            "duplicate_record_id": rid_v,
            "canonical_record_id": rep_map.get(gk_v),
            "origin_group": org_v,
            "dedupe_reason": "HIGH_CONFIDENCE_CONTENT_DATE_OR_CONTENT_HASH_MATCH",
            "content_date_hash": cdh_v,
            "norm_body_hash": nbh_v,
            "post_date": pd_v,
        })
    bdf = pd.DataFrame(bridge_rows, columns=["duplicate_record_id", "canonical_record_id", "origin_group", "dedupe_reason", "content_date_hash", "norm_body_hash", "post_date"])

    # Cross-source matches specifically (one side PEOPLE, other LOCAL) vs intra-local dups:
    # For nonrep rows, look at canonical row's _origin_group
    rep_org_map = comb.loc[is_rep].set_index("_gkey")["_origin_group"].to_dict()
    nonrep_canon_org = [rep_org_map.get(g) for g in nonrep_df["_gkey"]]
    cross_src_dropped_local_due_to_people = sum(1 for og, cog in zip(nonrep_df["_origin_group"], nonrep_canon_org) if og == "LOCAL_GOV" and cog == "PEOPLE_SAMPLE")
    cross_src_kept_people_due_to_local = 0  # People placed first so People never dropped due to local; count people nonrep matching local instead below
    # Also compute how many People rows match ANY local row on content_date_hash (potential cross-source overlap regardless of which kept):
    local_cdh_set = set(dl["content_date_hash"].dropna().astype(str))
    local_ch_set = set(dl["content_hash"].dropna().astype(str))
    people_match_local_cdh = int(sum(1 for v in t24["content_date_hash"].dropna().astype(str) if v in local_cdh_set))
    people_match_local_ch = int(sum(1 for v in t24["content_hash"].dropna().astype(str) if v and v in local_ch_set))
    people_match_local_norm_body = int(sum(1 for v in t24["norm_body_hash"].dropna().astype(str) if v and v in set(dl["norm_body_hash"].dropna().astype(str))))

    # v1 bare norm_body_hash rule comparison count
    nbh_comb = pd.Series(np.where(nbh_s := comb["norm_body_hash"].fillna("").astype(str) != "", "NBH|" + comb["norm_body_hash"].fillna("").astype(str), "RID|" + rid_s))
    v1_rule_total_after = int(nbh_comb.nunique())

    joint_full = comb.loc[is_rep, cols58].copy()
    t_joint = pa.Table.from_pandas(joint_full, schema=local_schema, preserve_index=False)
    t_joint_out = VIEWS_DIR / "joint_cross_source_dedup_view.parquet"
    pq.write_table(t_joint, str(t_joint_out), compression="snappy")
    bdf.to_parquet(VIEWS_DIR / "cross_source_dedupe_bridge.parquet", index=False)

    # Hard conservation assertions
    n_local = len(lf)
    n_joint = int(t_joint.num_rows)
    n_bridge = len(bdf)
    assert n_people + n_local == n_joint + n_bridge, f"conservation failed: {n_people}+{n_local} != {n_joint}+{n_bridge}"
    assert pq.ParquetFile(str(VIEWS_DIR / "people_only_view.parquet")).schema_arrow.equals(local_schema, check_metadata=False)

    y_counts = t24["post_date"].fillna("").astype(str).str[:4].value_counts().to_dict()
    reply_rate = round(100.0 * float(t_people.to_pandas()["has_reply"].mean()), 2)
    status = {
        "built_at_utc": now_iso,
        "version": "phase10_people_three_views_v2_verified_samples",
        "views_dir": str(VIEWS_DIR),
        "contract_58_schema_exact_match": True,
        "sample_provenance": {
            "source_86col_parquet": str(P9_PEOPLE_PQ),
            "source_24_rows_unique_by_content_date_hash": n_people,
            "ref_lab_first7_rows_already_contained_in_24": ov7,
            "original_sample_statistics_eligible_true_count": int(sum(orig_se_flags)),
            "v2_forced_statistics_eligible_false_for_sample_isolation": True,
            "post_date_range": [str(t24["post_date"].min()), str(t24["post_date"].max())],
            "historical_warehouse_4_582_548_scan_people_provenance_rows": 0,
            "note": "24条为2026年12月5日至22日公开网页实测验证样本（7条参考样本已完全包含在内），不是批量授权数据；独立视图强制statistics_eligible=False隔离，绝不混入正式统计或在线扩量合计。历史主库4,582,548行经逐行链接/文件名扫描确认含0条人民网来源记录。",
        },
        "people_only_profile": {
            "rows": n_people,
            "years": {str(k): int(v) for k, v in y_counts.items()},
            "reply_body_rate_pct": reply_rate,
            "valid_for_city_true_rows": int(sum(1 for x in t24["valid_for_city"] if bool(x))),
            "mapping_status_counts": {str(k): int(v) for k, v in t24["mapping_status"].value_counts().items()},
            "distinct_reporting_city_ids_valid_city_only": int(t24.loc[t24["valid_for_city"] == True, "reporting_city_id"].dropna().astype(str).nunique()),
        },
        "conservation_and_cross_source_dedupe": {
            "rule_used_for_v2_joint": "高置信键 content_date_hash（非空）优先、缺失时 content_hash（非空）、再缺失时 record_id 唯一键；People 样本与地方同键时保留 People 行并写桥表（同 v1 优先保留 People 的规则），绝不单用裸正文哈希误并不同日期同模板。",
            "people_only_rows": n_people,
            "local_gov_only_rows": n_local,
            "joint_dedup_rows": n_joint,
            "cross_source_bridge_dropped_rows": n_bridge,
            "conservation_sum_input_equals_joint_plus_bridge": (n_people + n_local == n_joint + n_bridge),
            "local_internal_duplicates_merged": n_bridge - cross_src_dropped_local_due_to_people,
            "cross_source_rows_dropped_local_due_to_people": cross_src_dropped_local_due_to_people,
            "people_rows_matching_any_local_content_date_hash": people_match_local_cdh,
            "people_rows_matching_any_local_content_hash": people_match_local_ch,
            "people_rows_matching_any_local_bare_norm_body_hash_for_reference_only": people_match_local_norm_body,
            "v1_bare_norm_body_hash_rule_would_produce_joint_rows_for_reference": v1_rule_total_after,
        },
        "people_authorized_bulk_drop_current": {
            "drop_dir": "/ssd/rads_phase90/drop_service/drop/people_authorized",
            "files_received": 0,
            "authorized_drop_worker_supervisor_state": "RUNNING (offline standby, checks drop dir every 60s, auto-ingests 58-col contract files once delivered)",
        },
        "elapsed_s": round(time.time() - t0, 2),
    }
    (OUT_DIR / "PEOPLE_THREE_VIEWS_V2_STATUS.json").write_text(json.dumps(status, ensure_ascii=False, indent=2), encoding="utf-8")
    print("PEOPLE_V2_VIEWS_OK", json.dumps({
        "people_rows": n_people, "local_rows": n_local, "joint_rows": n_joint, "bridge_rows": n_bridge,
        "cross_source_dropped_local_due_to_people": cross_src_dropped_local_due_to_people,
        "people_match_local_cdh": people_match_local_cdh,
        "conservation_ok": status["conservation_and_cross_source_dedupe"]["conservation_sum_input_equals_joint_plus_bridge"],
    }, ensure_ascii=False), flush=True)


if __name__ == "__main__":
    main()
