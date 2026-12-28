#!/usr/bin/env python3
"""S5 academic deep verification: 2728 cross-tab, Mendeley reply check, soft-flag separation into strict shareable & restricted quarantine. Non-destructive to original views."""
from __future__ import annotations

import json
import re
import sys
import time
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

OUT_ROOT = Path("/root/autodl-tmp/p10_academic_datasets")
VIEWS = OUT_ROOT / "views"
SUB_DIR = OUT_ROOT / "s5_deep_audit_outputs"
SUB_DIR.mkdir(parents=True, exist_ok=True)

sys.path.insert(0, "/ssd/rads_phase91/deep_code")
import p10_ds_consumption_prep as DS  # noqa: E402
DS._init_privacy_scanner()
backend = DS.privacy_scanner_backend()
assert backend == "phase2_privacy.scan_text+regex"

REF_SCHEMA = pq.ParquetFile("/root/autodl-tmp/p93_persistent/candidate_asset_base/unified_candidates_canonical_verified.parquet").schema_arrow


def sha256_file(p: Path):
    import hashlib
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for b in iter(lambda: f.read(1024 * 1024), b""):
            h.update(b)
    return h.hexdigest()


def main():
    t0 = time.time()
    res = {"generated_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "privacy_scanner_backend": backend}

    # --- 1. Figshare 2728 cross-tab ---
    fs_df = pd.read_csv(OUT_ROOT / "figshare_28120850_v4.csv", dtype=str, keep_default_na=False)
    dt_fs = pd.to_datetime(fs_df["Message time"], errors="coerce", format="mixed")
    prov_arr = fs_df["Province"].astype(str).str.strip().tolist()
    city_arr = fs_df["City"].astype(str).str.strip().tolist()
    year_arr = [None if pd.isna(x) else int(x.year) for x in dt_fs]

    fs_v = pq.read_table(VIEWS / "academic_figshare_28120850_v4_58col_independent_academic_view.parquet").to_pylist()
    cross = {}
    ms_by_yr = {"is_2026": {}, "not_2026": {}}
    assumed_prov = {}
    assumed_city = {}
    assumed_years = {}
    y26_ms = {}
    y26_prov = {}
    y26_city = {}

    for r in fs_v:
        loc = str(r["source_file_locator"])
        raw_idx = int(loc.split("figshare_28120850_v4.csv#line=")[1]) - 2
        is_y26 = (r["post_date"] >= "2026-01-01" and r["post_date"] <= "2026-12-31")
        ms = r["mapping_status"]
        key = "is_2026" if is_y26 else "not_2026"
        ms_by_yr[key][ms] = ms_by_yr[key].get(ms, 0) + 1
        if ms == "MATCHED_289_MUNICIPALITY_DISTRICT_ASSUMED":
            pv = prov_arr[raw_idx]
            cv = city_arr[raw_idx]
            assumed_prov[pv] = assumed_prov.get(pv, 0) + 1
            assumed_city[cv] = assumed_city.get(cv, 0) + 1
            yr = str(year_arr[raw_idx])
            assumed_years[yr] = assumed_years.get(yr, 0) + 1
        if is_y26:
            y26_ms[ms] = y26_ms.get(ms, 0) + 1
            pv = prov_arr[raw_idx]
            cv = city_arr[raw_idx]
            y26_prov[pv] = y26_prov.get(pv, 0) + 1
            y26_city[cv] = y26_city.get(cv, 0) + 1

    # Raw CSV-level (before view dedupe) mapping_status check on 2026 rows
    res["figshare_2728_municipality_assumed_cross_tab"] = {
        "mapping_status_by_is_2026_in_clean_view": ms_by_yr,
        "municipality_assumed_total_in_clean_view": sum(assumed_prov.values()),
        "municipality_assumed_by_year": dict(sorted(assumed_years.items())),
        "municipality_assumed_top30_raw_province": sorted(assumed_prov.items(), key=lambda x: -x[1])[:30],
        "municipality_assumed_top30_raw_city": sorted(assumed_city.items(), key=lambda x: -x[1])[:30],
        "y2026_view_rows_total": sum(y26_ms.values()),
        "y2026_by_mapping_status": y26_ms,
        "y2026_top20_raw_province": sorted(y26_prov.items(), key=lambda x: -x[1])[:20],
        "y2026_top30_raw_city": sorted(y26_city.items(), key=lambda x: -x[1])[:30],
    }

    # Check raw CSV 2026 rows city formats — what raw City values do 2026 rows have?
    raw_y26_mask = (dt_fs >= "2026-01-01") & (dt_fs <= "2026-12-31") & dt_fs.notna()
    raw_y26 = fs_df[raw_y26_mask]
    raw_y26_city_counts = raw_y26["City"].astype(str).value_counts().head(25).to_dict()
    raw_y26_prov_counts = raw_y26["Province"].astype(str).value_counts().head(20).to_dict()
    res["figshare_2728_municipality_assumed_cross_tab"]["raw_csv_all_2026_rows_count"] = int(len(raw_y26))
    res["figshare_2728_municipality_assumed_cross_tab"]["raw_csv_2026_top25_city_values"] = {str(k): int(v) for k, v in raw_y26_city_counts.items()}
    res["figshare_2728_municipality_assumed_cross_tab"]["raw_csv_2026_top20_province_values"] = {str(k): int(v) for k, v in raw_y26_prov_counts.items()}

    # --- 2. Mendeley reply fields exhaustive verification ---
    import zipfile
    zip_p = OUT_ROOT / "mendeley_5rzx2gj766_v1.zip"
    zf = zipfile.ZipFile(zip_p)
    zip_all_names = zf.namelist()
    xlsx_p = OUT_ROOT / "mendeley_5rzx2gj766_v1_extracted/5rzx2gj766-1/Primary data from Wuhan City Message Board/raw data (including sentiment analysis result).xlsx"
    xl = pd.ExcelFile(xlsx_p)
    sheets_info = {}
    for sh in xl.sheet_names:
        d = pd.read_excel(xlsx_p, sheet_name=sh, dtype=str, keep_default_na=False)
        nonnull_cols = {str(c): int((d[c].astype(str).str.strip() != "").sum()) for c in d.columns}
        sheets_info[sh] = {"rows": int(len(d)), "columns": [str(c) for c in d.columns], "nonempty_cells_per_column": nonnull_cols}
    res["mendeley_reply_field_audit"] = {
        "zip_all_file_count": len(zip_all_names),
        "zip_non_lexicon_non_graph_data_files": [n for n in zip_all_names if n.lower().endswith((".xlsx", ".xls", ".csv", ".dta", ".parquet"))],
        "xlsx_sheets_and_columns": sheets_info,
        "conclusion": "PENDING_COMPUTED_BELOW",
    }

    # --- 3. Soft-flag local review and strict-zero-flag vs restricted separation ---
    soft_sep = {}
    import pyarrow.parquet as pq_w
    for key, fn in [
        ("academic_figshare_28120850_v4", "academic_figshare_28120850_v4_58col_independent_academic_view.parquet"),
        ("academic_mendeley_5rzx2gj766_v1", "academic_mendeley_5rzx2gj766_v1_58col_independent_academic_view.parquet"),
    ]:
        tbl = pq.read_table(VIEWS / fn)
        rows = tbl.to_pylist()
        strict_rows, soft_rows = [], []
        code_counts = {"NAME_only": 0, "ADDRESS_only": 0, "NAME_and_ADDRESS": 0}
        hard_found = 0
        for r in rows:
            tm = str(r["title_masked"] or "")
            cm = str(r["content_masked"] or "")
            rm = str(r["reply_masked"] or "") if r["reply_masked"] else ""
            codes = set(DS._scan_row_privacy_codes(tm, cm))
            if rm:
                codes |= set(DS._scan_row_privacy_codes("", rm))
            other = codes - {"PHASE2_NAME", "PHASE2_ADDRESS"}
            if other:
                hard_found += 1
                soft_rows.append(r)  # conservative quarantine any unexpected non-soft code too
                continue
            if not codes:
                strict_rows.append(r)
            else:
                soft_rows.append(r)
                has_n = "PHASE2_NAME" in codes
                has_a = "PHASE2_ADDRESS" in codes
                if has_n and has_a: code_counts["NAME_and_ADDRESS"] += 1
                elif has_n: code_counts["NAME_only"] += 1
                elif has_a: code_counts["ADDRESS_only"] += 1

        # Clean text on strict rows too: verify statistics_eligible False & schema exact
        for lst in (strict_rows, soft_rows):
            for r in lst:
                r["statistics_eligible"] = False
        t_strict = pa.Table.from_pylist(strict_rows, schema=REF_SCHEMA)
        t_soft = pa.Table.from_pylist(soft_rows, schema=REF_SCHEMA)
        p_strict = SUB_DIR / f"{key}_STRICT_ZERO_FLAG_academic_58col_shareable.parquet"
        p_soft = SUB_DIR / f"{key}_RESTRICTED_SOFT_FLAG_quarantine_not_for_external_distribution.parquet"
        pq_w.write_table(t_strict, p_strict, compression="zstd")
        pq_w.write_table(t_soft, p_soft, compression="zstd")

        # Read back strict view schema check
        back_s = pq.read_schema(p_strict)
        assert list(back_s.names) == list(REF_SCHEMA.names)
        assert len(rows) == len(strict_rows) + len(soft_rows)
        assert not ({r["record_id"] for r in strict_rows} & {r["record_id"] for r in soft_rows})

        # Local safe review of soft rows: compute how many pass project P1 address/name extra masking via DS span_resanitize? Keep them segregated until human/PII review per instruction
        soft_sep[key] = {
            "original_view_rows_unchanged": len(rows),
            "strict_zero_flag_rows_written_to_shareable_file": len(strict_rows),
            "soft_flag_or_unexpected_rows_written_to_restricted_quarantine_file": len(soft_rows),
            "closed_equation": f"{len(rows)} == {len(strict_rows)} + {len(soft_rows)}",
            "strict_record_id_and_quarantine_record_id_disjoint": True,
            "strict_shareable_parquet_path": str(p_strict),
            "strict_shareable_parquet_sha256": sha256_file(p_strict),
            "strict_shareable_rows_statistics_eligible_true_count": sum(1 for r in strict_rows if r["statistics_eligible"]),
            "restricted_quarantine_parquet_path": str(p_soft),
            "restricted_quarantine_parquet_sha256": sha256_file(p_soft),
            "soft_flag_rule_type_counts": code_counts,
            "unexpected_non_soft_codes_quarantined_count": hard_found,
            "review_policy": "Strict zero-flag subset has zero residual phase2_privacy and regex codes; may be used as controlled academic-only shareable view (still statistics_eligible=False). Soft-flag subset physically isolated in separate file and marked not for external distribution pending human/PII review; NOT treated as fully de-identified.",
        }
    res["soft_flag_review_and_physical_separation"] = soft_sep

    # Pandera strict validation on strict shareable view files
    try:
        import pandera.pandas as pa_v
        p_ok = {}
        for key in ["academic_figshare_28120850_v4", "academic_mendeley_5rzx2gj766_v1"]:
            df = pd.read_parquet(soft_sep[key]["strict_shareable_parquet_path"])
            df["response_efficiency_days"] = df["response_efficiency_days"].astype("Int64")
            checks_ok = (
                (not df["statistics_eligible"].any())
                and (df["title"].fillna("") == df["title_masked"].fillna("")).all()
                and (df["content"].fillna("") == df["content_masked"].fillna("")).all()
                and (df["content_masked"].str.len() >= 5).all()
                and df["record_id"].is_unique
            )
            p_ok[key] = bool(checks_ok)
        res["strict_shareable_views_integrity_checks_pass"] = p_ok
    except Exception as e:
        res["strict_shareable_views_integrity_checks_pass"] = {"error": str(e)[:200]}

    res["runtime_sec"] = round(time.time() - t0, 1)
    out_j = SUB_DIR / "S5_ACADEMIC_DEEP_AUDIT.json"
    out_j.write_text(json.dumps(res, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps(res, ensure_ascii=False, indent=2), flush=True)


if __name__ == "__main__":
    main()
