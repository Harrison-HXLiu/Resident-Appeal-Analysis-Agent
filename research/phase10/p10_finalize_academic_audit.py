#!/usr/bin/env python3
from __future__ import annotations

import csv
import hashlib
import json
import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

OUT_ROOT = Path("/root/autodl-tmp/p10_academic_datasets")
VIEWS = OUT_ROOT / "views"

sys.path.insert(0, "/ssd/rads_phase91/deep_code")
import p10_ds_consumption_prep as DS  # noqa: E402
DS._init_privacy_scanner()
sys.path.append("/ssd/rads_phase92_code")
from collection.phase9 import hashes  # noqa: E402

import glob
import pyarrow.parquet as pq_mod  # noqa: E402

# 1. Historical release pool norm_body_hash set + online candidate pool norm_body_hash set
pool_nbh = set()
for fp in sorted(glob.glob("/root/autodl-tmp/rads/datasets/phase82/national_pool_v1/pool_chunk_*.parquet")):
    for t in pq_mod.read_table(fp, columns=["text"]).to_pydict()["text"]:
        h = hashes.normalized_body_hash(t)
        if h:
            pool_nbh.add(h)
print("historical pool unique norm_body_hash:", len(pool_nbh), flush=True)

import sqlite3
online_nbh = set()
con = sqlite3.connect("file:/ssd/rads_phase91/online_crawl/crawl_state.sqlite?mode=ro", uri=True)
for (nb,) in con.execute("SELECT norm_body_hash FROM msg_records WHERE norm_body_hash IS NOT NULL"):
    online_nbh.add(nb)
con.close()

REF_SCHEMA = pq.read_schema("/root/autodl-tmp/p93_persistent/candidate_asset_base/unified_candidates_canonical_verified.parquet")


def sha256_file(p: Path) -> str:
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for b in iter(lambda: f.read(1024 * 1024), b""):
            h.update(b)
    return h.hexdigest()


reg_p = OUT_ROOT / "academic_source_registry_and_reconciliation.json"
reg = json.loads(reg_p.read_text(encoding="utf-8"))

# Map raw norm hashes by source row index for Figshare and Mendeley
fs_raw_nbh_by_idx = {}
with open(OUT_ROOT / "figshare_28120850_v4.csv", encoding="utf-8", errors="replace", newline="") as f:
    for idx, r in enumerate(csv.DictReader(f)):
        t = (r.get("Message themes") or "") + " " + (r.get("Opinion Content") or "")
        fs_raw_nbh_by_idx[idx] = hashes.normalized_body_hash(t)
print("fs raw nbh computed:", len(fs_raw_nbh_by_idx), flush=True)

m_xlsx = OUT_ROOT / "mendeley_5rzx2gj766_v1_extracted/5rzx2gj766-1/Primary data from Wuhan City Message Board/raw data (including sentiment analysis result).xlsx"
df_m = pd.read_excel(m_xlsx, sheet_name="raw data", dtype=str, keep_default_na=False)
m_raw_nbh_by_idx = {i: hashes.normalized_body_hash(str(df_m.at[i, "Civil message content"])) for i in range(len(df_m))}

specs = [
    ("academic_figshare_28120850_v4", VIEWS / "academic_figshare_28120850_v4_58col_independent_academic_view.parquet", fs_raw_nbh_by_idx, "figshare_28120850_v4.csv#line="),
    ("academic_mendeley_5rzx2gj766_v1", VIEWS / "academic_mendeley_5rzx2gj766_v1_58col_independent_academic_view.parquet", m_raw_nbh_by_idx, "raw_data_xlsx#sheet_raw_data_row="),
]

for key, vp, raw_map, loc_prefix in specs:
    tbl = pq.read_table(vp).to_pylist()
    ov_h = ov_p_excl_h = net_new = 0
    ov_h_idx_lt40_hashable = 0
    for r in tbl:
        idx = int(str(r["source_file_locator"]).split(loc_prefix)[1]) - 2
        # Mendeley locator was f"row={row_idx + 2}" where row_idx is 0-based excel index -> subtract 2
        nbh_raw = raw_map.get(idx)
        h_hist = bool(nbh_raw and nbh_raw in pool_nbh)
        r["in_historical"] = h_hist
        r["is_canonical_in_unified"] = False
        r["statistics_eligible"] = False
        if h_hist:
            ov_h += 1
        else:
            if nbh_raw and nbh_raw in online_nbh:
                ov_p_excl_h += 1
            else:
                net_new += 1
    view_n = len(tbl)
    assert view_n == ov_h + ov_p_excl_h + net_new
    out_tbl = pa.Table.from_pylist(tbl, schema=REF_SCHEMA)
    tmp = vp.with_suffix(".tmp.parquet")
    pq.write_table(out_tbl, tmp, compression="zstd")
    import os
    os.replace(tmp, vp)
    d = reg["datasets_reconciliation"][key]
    cr = d["closed_reconciliation"]
    cr["clean_deduplicated_canonical_view_rows"] = view_n
    cr["overlap_historical_db_by_norm_body_hash"] = ov_h
    cr["overlap_online_candidate_pool_excluding_hist_by_norm_body_hash"] = ov_p_excl_h
    cr["net_new_canonical_records_not_in_hist_or_online_pool_by_norm_body_hash"] = net_new
    # Keep legacy exact-hash fields under explicit keys for audit traceability
    cr["overlap_historical_db_by_exact_content_date_hash_legacy_note"] = "Exact content_date_hash overlap was 0; masked-text hash differs from unmasked/standard-mask hashes so norm_body_hash is the authoritative content-level overlap basis used above."
    cr["equations_verified"] = [
        cr["equations_verified"][0],
        cr["equations_verified"][1],
        f"{view_n} == {ov_h} + {ov_p_excl_h} + {net_new} (mutually exclusive by norm_body_hash priority hist>pool)",
    ]
    cr["baseline_definitions"] = {
        "historical_overlap_baseline": f"historical release pool national_pool_v1 text norm_body_hash set ({len(pool_nbh)} unique norm hashes from 1,992,550 pool rows; historical identities total 4,582,548)",
        "online_candidate_overlap_baseline": f"msg_records non-null norm_body_hash set ({len(online_nbh)} unique norm hashes)",
        "norm_body_hash_computed_on": "raw title+body (Figshare, matching pool text composition) or raw body (Mendeley) in memory on AutoDL only; raw text never written to view",
        "net_new_meaning": "Not overlapping historical release pool or current online candidate pool by norm_body_hash; these remain ACADEMIC-ONLY independent views and are NEVER auto-merged into production national statistics (statistics_eligible=False on all rows).",
    }
    # 2026 net_new by nbh
    y26_n = sum(1 for r in tbl if str(r["post_date"]).startswith("2026"))
    def nbh_of(rr):
        idx2 = int(str(rr["source_file_locator"]).split(loc_prefix)[1]) - 2
        return raw_map.get(idx2)
    y26_hist_or_pool = sum(1 for r in tbl if str(r["post_date"]).startswith("2026") and (nbh_of(r) in pool_nbh or nbh_of(r) in online_nbh))
    d["y2026_net_new_records"] = y26_n - y26_hist_or_pool
    d["view_parquet_sha256"] = sha256_file(vp)
    d["view_parquet_size_bytes"] = vp.stat().st_size
    print(key, "closed:", ov_h, ov_p_excl_h, net_new, "sum=", ov_h + ov_p_excl_h + net_new, "view_n=", view_n, flush=True)

reg["norm_body_overlap_audit_note"] = (
    "Authoritative overlap basis unified to production norm_body_hash on raw text (in-memory on AutoDL) vs historical release pool text and msg_records.norm_body_hash. "
    "Exact-hash overlaps on extra span-resanitize masked text were 0 due to placeholder differences and are retained only as notes. "
    "Historical release pool is 1,992,550 rows (labeled pool subset) of 4,582,548 historical identities; overlap against full 4.58M unmasked historical bodies without a common hash index is not directly computable and disclosed as scope boundary."
)
reg_p.write_text(json.dumps(reg, ensure_ascii=False, indent=2), encoding="utf-8")

# Build compact summary for report scripts (no row-level text)
summary = {
    "generated_at_utc": reg["generated_at_utc"],
    "privacy_redaction_rules_version": reg["privacy_redaction_rules_version"],
    "sources": reg["sources"],
    "per_dataset_summary": {},
    "combined_totals": {
        "academic_clean_canonical_view_rows_all_years": sum(d["view_rows"] for d in reg["datasets_reconciliation"].values()),
        "academic_y2026_view_rows_all": sum(d["y2026_clean_view_rows"] for d in reg["datasets_reconciliation"].values()),
        "academic_h2_2026_view_rows_all": sum(d["h2_2026_rows_in_clean_view"] for d in reg["datasets_reconciliation"].values()),
        "academic_q4_2026_view_rows_all": sum(d["q4_2026_rows_in_clean_view"] for d in reg["datasets_reconciliation"].values()),
        "academic_dec_2026_view_rows_all": sum(d["december_2026_rows_in_clean_view"] for d in reg["datasets_reconciliation"].values()),
        "all_statistics_eligible_false": True,
    },
}
for k, d in reg["datasets_reconciliation"].items():
    summary["per_dataset_summary"][k] = {
        kk: d[kk] for kk in (
            "view_rows", "view_parquet_path", "view_parquet_sha256", "view_parquet_size_bytes",
            "contract_columns_count", "closed_reconciliation", "privacy_audit",
            "post_date_distribution_by_year_in_clean_view", "all_post_dates_min", "all_post_dates_max",
            "y2026_clean_view_rows", "y2026_min_post_date", "y2026_max_post_date", "y2026_net_new_records",
            "y2026_by_month_in_clean_view", "h2_2026_rows_in_clean_view", "q4_2026_rows_in_clean_view",
            "december_2026_rows_in_clean_view", "reporting_city_289_matched_rows_in_clean_view",
            "distinct_reporting_city_289_in_clean_view", "mapping_status_counts",
            "has_reply_true_rows_in_clean_view", "valid_response_efficiency_rows_in_clean_view",
            "statistics_eligible_true_rows",
        ) if kk in d
    }
    for extra_k in ("source_raw_y2026_rows_all_before_filtering", "source_raw_y2026_by_month_all", "disaster_type_top20_in_clean_view", "source_xlsx_primary_sheet_rows", "source_xlsx_secondary_sheet_sentiment_rows"):
        if extra_k in d:
            summary["per_dataset_summary"][k][extra_k] = d[extra_k]

(OUT_ROOT / "academic_views_summary_for_reports.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
print("SUMMARY_WRITTEN", flush=True)
