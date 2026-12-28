#!/usr/bin/env python3
from __future__ import annotations

import hashlib
import json
import multiprocessing as mp
import re
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

OUT_ROOT = Path("/root/autodl-tmp/p10_academic_datasets")
VIEW_DIR = OUT_ROOT / "views"
VIEW_DIR.mkdir(parents=True, exist_ok=True)

REF_PARQUET = "/root/autodl-tmp/p93_persistent/candidate_asset_base/unified_candidates_canonical_verified.parquet"
REF_SCHEMA = None
REF_COLS = None


def ensure_ref_schema():
    global REF_SCHEMA, REF_COLS
    if REF_SCHEMA is None:
        REF_SCHEMA = pq.ParquetFile(REF_PARQUET).schema_arrow
        REF_COLS = list(REF_SCHEMA.names)
        assert len(REF_COLS) == 58
    return REF_SCHEMA, REF_COLS

CITY_PARQUET = "/root/autodl-tmp/rads/outputs/phase83/taxonomy_update/full_build_attr_v2/package/statistics/city.parquet"
HIST_INDEX_ROOT = Path("/root/autodl-tmp/p93_persistent/ssd/rads_phase90/reference/historical_index_v2")
ONLINE_DB = "/ssd/rads_phase91/online_crawl/crawl_state.sqlite"

DS = None
P2 = None
P1_PATS = None
HASHES = None
REDACT_RULES_VER = "unknown"
LONGNUM_RE = re.compile(r"\d{8,}")
URL_SPAN_RE = re.compile(r"(?:https?://|www\.)\S+")
ALLOWED_SOFT_CODES = {"PHASE2_NAME", "PHASE2_ADDRESS"}


def sha256_file(p: Path) -> str:
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for b in iter(lambda: f.read(1024 * 1024), b""):
            h.update(b)
    return h.hexdigest()


def merge_replace(cur, spans):
    spans = sorted(spans)
    merged = []
    for s, e in spans:
        if merged and s <= merged[-1][1]:
            merged[-1] = (merged[-1][0], max(merged[-1][1], e))
        else:
            merged.append((s, e))
    out, last = [], 0
    for s, e in merged:
        out.append(cur[last:s])
        out.append("[已脱敏]")
        last = e
    out.append(cur[last:])
    return "".join(out)


def span_resanitize(text):
    cur = text or ""
    for pno in range(8):
        if not DS._scan_row_privacy_codes("", cur):
            return cur
        spans = []
        full_span_mode = pno >= 2
        for rule in P2._RULES:
            for pat in rule.patterns:
                for m in pat.finditer(cur):
                    gd = m.groupdict() or {}
                    s, e = m.span() if (full_span_mode or not gd.get("value")) else m.span("value")
                    if e > s:
                        spans.append((s, e))
        if pno >= 3:
            for pat in P1_PATS:
                for m in pat.finditer(cur):
                    if m.end() > m.start():
                        spans.append((m.start(), m.end()))
        if not spans:
            return cur
        nt = merge_replace(cur, spans)
        if nt == cur:
            return cur
        cur = nt
    return cur


def mask_text_full(text):
    if not text:
        return ""
    cur = P2.redact_text(text) or ""
    cur = LONGNUM_RE.sub("[编号已脱敏]", cur)
    cur = URL_SPAN_RE.sub("[链接已脱敏]", cur)
    return span_resanitize(cur)


def init_worker():
    global DS, P2, P1_PATS, HASHES, REDACT_RULES_VER
    import importlib
    sys.path.insert(0, "/ssd/rads_phase91/deep_code")
    import p10_ds_consumption_prep as ds
    backend, _ = ds._init_privacy_scanner()
    if backend != "phase2_privacy.scan_text+regex":
        raise RuntimeError(f"strong privacy scanner unavailable: {backend}")
    p2 = importlib.import_module("national_agent.phase2.privacy")
    p2._ensure_loaded()
    from national_agent.privacy import redaction as r1
    p1_pats = [getattr(r1, n) for n in ("EMAIL_RE", "ID_CARD_RE", "PHONE_RE", "LANDLINE_RE", "LONG_NUMBER_RE", "URL_RE", "ADDRESS_RE", "TITLE_NAME_RE", "SALUTATION_RE") if hasattr(r1, n)]
    if "/ssd/rads_phase92_code" not in sys.path:
        sys.path.append("/ssd/rads_phase92_code")
    from collection.phase9 import hashes
    DS = ds
    P2 = p2
    P1_PATS = p1_pats
    HASHES = hashes
    REDACT_RULES_VER = str(p2.rules_version()) + "+span_resanitize_v1+longnum8_url_mask"


def norm_prov(s) -> str:
    s = "" if s is None else str(s).strip()
    for suf in ("壮族自治区", "回族自治区", "维吾尔自治区", "特别行政区", "自治区", "省", "市"):
        if s.endswith(suf):
            return s[: -len(suf)]
    return s


def norm_city_key(s) -> str:
    s = "" if s is None else str(s).strip()
    if s.endswith("市") and len(s) > 2:
        return s[:-1]
    return s


def build_city_lookup():
    c = pq.read_table(CITY_PARQUET).to_pandas()
    exact_pairs, short_pairs, muni_ids = {}, {}, {}
    for r in c.itertuples():
        cid = str(r.reporting_city_id)
        cname = str(r.reporting_city_name).strip()
        pname = str(r.reporting_province).strip()
        pn = norm_prov(pname)
        ck = norm_city_key(cname)
        exact_pairs.setdefault((pn, cname), set()).add(cid)
        short_pairs.setdefault((pn, ck), set()).add(cid)
        if pn in ("北京", "天津", "上海", "重庆"):
            muni_ids[pn] = (cid, cname, pname)
    exact_map = {k: next(iter(v)) for k, v in exact_pairs.items() if len(v) == 1}
    short_map = {k: next(iter(v)) for k, v in short_pairs.items() if len(v) == 1}
    return exact_map, short_map, muni_ids


def map_city(prov, city, exact_map, short_map, muni_ids):
    pn = norm_prov(prov)
    cs = "" if city is None else str(city).strip()
    cid = exact_map.get((pn, cs)) or short_map.get((pn, norm_city_key(cs)))
    if cid is not None:
        return cid, "MATCHED_289_REPORT_CITY", True
    if pn in muni_ids and cs in ("", muni_ids[pn][1], muni_ids[pn][0] + "市"):
        return muni_ids[pn][0], "MATCHED_289_REPORT_CITY", True
    if pn in muni_ids and cs:
        return muni_ids[pn][0], "MATCHED_289_MUNICIPALITY_DISTRICT_ASSUMED", True
    return None, "UNMAPPED_NON289_OR_DISTRICT_UNVERIFIED", False


def make_base_row(item, tm, cm, rm, cdh, ch, nbh, now_iso, kind):
    icky = cdh
    record_id = "rec_" + hashlib.sha256(("record|" + icky).encode()).hexdigest()[:32]
    message_id = "msg_" + hashlib.sha256(("message|" + icky).encode()).hexdigest()[:32]
    common = {
        "schema_version": "rads-phase9-standard-message-1.0.0",
        "record_id": record_id,
        "message_id": message_id,
        "identity_key": icky,
        "identity_key_type": "content_date_sha256",
        "content_date_hash": cdh,
        "content_hash": ch,
        "norm_body_hash": nbh,
        "source_channel": "academic_open_dataset",
        "title_masked": tm,
        "content_masked": cm,
        "reply_masked": rm if rm else None,
        "title": tm,
        "content": cm,
        "reply": rm if rm else None,
        "department_masked": None,
        "reply_unit": None,
        "reply_enrichment_pending": False,
        "classification_status": "UNLABELED_ACADEMIC_OPEN_VIEW",
        "label_source": "unlabeled_academic_view_no_model_inference",
        "statistics_eligible": False,
        "in_historical": False,
        "is_canonical_in_unified": False,
        "text_values_are_masked": True,
        "masked_text_rule_version": REDACT_RULES_VER,
        "synthetic": False,
        "topic_l1": None,
        "topic_l2": None,
        "nature": None,
        "sentiment": None,
        "response_mode": None,
        "nature_label_status": "NOT_LABELED_ACADEMIC_VIEW",
        "sentiment_label_status": "NOT_LABELED_ACADEMIC_VIEW",
        "response_mode_label_status": "NOT_LABELED_ACADEMIC_VIEW",
        "batch_id": "academic_view_build_20261228",
        "imported_at": now_iso,
        "body_low_info_after_redaction": len(re.sub(r"\W+", "", cm)) < 10,
    }
    if kind == "fs":
        common.update({
            "source_group": "academic_open_people_liuyan_climate_risk",
            "source_id": "figshare_28120850_v4",
            "platform_id": "people_liuyan_message_board_for_leaders_climate_risk_subset",
            "msg_source_key": "academic_figshare_28120850_v4",
            "external_id": "acad_fs_" + hashlib.sha256(f"{item['row_idx']}|{item['serial_raw']}".encode()).hexdigest()[:20],
            "source_url": "https://figshare.com/articles/dataset/Message_and_Response_Dataset/28120850",
            "source_file_locator": f"figshare_28120850_v4.csv#line={item['row_idx'] + 2}",
            "source_family": "academic_open_figshare_people_liuyan_climate_risk",
            "has_reply": bool(rm.strip()),
            "post_date": item["post_date"],
            "reply_date": item["reply_date"],
            "first_reply_date": item["reply_date"],
            "response_efficiency_days": item["eff_days"],
            "response_efficiency_status": item["eff_status"],
            "province": item["province"],
            "city": item["city"],
            "reporting_city_id": item["reporting_city_id"],
            "mapping_status": item["mapping_status"],
            "valid_for_city": bool(item["valid_for_city"]),
            "ctype_raw": item["disaster_type"],
            "dataset_origin": "academic_open_figshare_28120850_v4",
        })
    else:
        common.update({
            "source_group": "academic_open_wuhan_city_message_board_covid",
            "source_id": "mendeley_5rzx2gj766_v1",
            "platform_id": "wuhan_city_message_board_liuyan_cjn_cn_covid_keyword",
            "msg_source_key": "academic_mendeley_5rzx2gj766_v1",
            "external_id": "acad_mend_" + hashlib.sha256(str(item["row_idx"]).encode()).hexdigest()[:20],
            "source_url": "https://data.mendeley.com/datasets/5rzx2gj766/1",
            "source_file_locator": f"raw_data_xlsx#sheet_raw_data_row={item['row_idx'] + 2}",
            "source_family": "academic_open_mendeley_wuhan_covid",
            "has_reply": False,
            "post_date": item["post_date"],
            "reply_date": None,
            "first_reply_date": None,
            "response_efficiency_days": None,
            "response_efficiency_status": "NO_REPLY_FIELD_IN_SOURCE",
            "province": "湖北省",
            "city": "武汉市",
            "reporting_city_id": "420100",
            "mapping_status": "MATCHED_289_REPORT_CITY",
            "valid_for_city": True,
            "ctype_raw": None,
            "dataset_origin": "academic_open_mendeley_5rzx2gj766_v1",
        })
    return common


def worker_row(arg):
    item, kind = arg
    try:
        raw_title = item.get("raw_title", "")
        raw_body = item["raw_body"]
        raw_reply = item.get("raw_reply", "")
        tm = mask_text_full(raw_title)
        cm = mask_text_full(raw_body)
        rm = mask_text_full(raw_reply)
        if len(re.sub(r"\s+", "", cm)) < 5:
            return (item["row_idx"], "CONTENT_TOO_SHORT_AFTER_REDACT", None, False)
        codes = set(DS._scan_row_privacy_codes(tm, cm))
        if rm:
            codes |= set(DS._scan_row_privacy_codes("", rm))
        other_codes = sorted(codes - ALLOWED_SOFT_CODES)
        if other_codes:
            return (item["row_idx"], "PRIVACY_NON_NAMEADDR_RESIDUAL_HELD", other_codes, False)
        cdh = HASHES.content_date_hash_v2(tm, cm, item["post_date"])
        ch = DS.content_sha256(tm, cm)
        nbh = HASHES.normalized_body_hash(cm)
        row = make_base_row(item, tm, cm, rm, cdh, ch, nbh, item["imported_at"], kind)
        soft_flag = bool(codes & ALLOWED_SOFT_CODES)
        return (item["row_idx"], "OK", row, soft_flag)
    except Exception as e:
        return (item["row_idx"], "WORKER_EXCEPTION_" + type(e).__name__, None, False)


def get_pool_overlap_sets():
    import sqlite3
    con = sqlite3.connect(f"file:{ONLINE_DB}?mode=ro", uri=True, timeout=60)
    cdh_set, nbh_set = set(), set()
    try:
        for cdh, nbh in con.execute("SELECT content_date_hash, norm_body_hash FROM msg_records"):
            if cdh:
                cdh_set.add(cdh)
            if nbh:
                nbh_set.add(nbh)
    finally:
        con.close()
    return cdh_set, nbh_set


def finalize_dataset(name, items_len, parse_fail_counts, status_counts, clean_tuples, soft_map, hist_idx, cdh_set, nbh_set, extra=None):
    ensure_ref_schema()
    # clean_tuples: list of (row_idx, row); dedupe by content_date_hash in row_idx order
    internal_removed = 0
    seen_cdh = set()
    deduped = []
    for idx, row in sorted(clean_tuples, key=lambda x: x[0]):
        cdh = row["content_date_hash"]
        if cdh in seen_cdh:
            internal_removed += 1
            continue
        seen_cdh.add(cdh)
        deduped.append(row)

    overlap_hist = overlap_pool_excl_hist = overlap_pool_cdh_excl_hist = overlap_pool_nbh_only_excl_hist = net_new = 0
    cdhs = [r["content_date_hash"] for r in deduped]
    hist_flags = np.zeros(len(deduped), dtype=bool)
    if cdhs:
        hits = []
        for j in range(0, len(cdhs), 20000):
            hits.extend(hist_idx.contains_content_date(cdhs[j:j+20000]).tolist())
        hist_flags = np.array(hits, dtype=bool)

    final_rows = []
    net_new_flags = []
    for row, h_flag in zip(deduped, hist_flags):
        row["in_historical"] = bool(h_flag)
        is_net_new = False
        if h_flag:
            overlap_hist += 1
        else:
            by_cdh = row["content_date_hash"] in cdh_set
            by_nbh = bool(row["norm_body_hash"] and row["norm_body_hash"] in nbh_set)
            if by_cdh or by_nbh:
                overlap_pool_excl_hist += 1
                if by_cdh:
                    overlap_pool_cdh_excl_hist += 1
                else:
                    overlap_pool_nbh_only_excl_hist += 1
            else:
                net_new += 1
                is_net_new = True
        net_new_flags.append(is_net_new)
        final_rows.append(row)

    clean_unique = len(final_rows)
    parse_fail = sum(parse_fail_counts.values())
    held_privacy = status_counts.get("PRIVACY_NON_NAMEADDR_RESIDUAL_HELD", 0)
    held_short = status_counts.get("CONTENT_TOO_SHORT_AFTER_REDACT", 0)
    worker_exc = sum(v for k, v in status_counts.items() if k.startswith("WORKER_EXCEPTION"))
    assert items_len == held_privacy + held_short + worker_exc + len(clean_tuples), (
        f"{name} bucket mismatch: {items_len} != {held_privacy}+{held_short}+{worker_exc}+{len(clean_tuples)}"
    )
    assert clean_unique + internal_removed == len(clean_tuples)
    assert clean_unique == overlap_hist + overlap_pool_excl_hist + net_new

    df = pd.DataFrame(final_rows)
    df["_yr"] = df["post_date"].str[:4]
    df["_ym"] = df["post_date"].str[:7]
    df["_net_new"] = net_new_flags
    yr_all = {str(k): int(v) for k, v in df["_yr"].value_counts().sort_index().items()}
    y2026_df = df[(df["post_date"] >= "2026-01-01") & (df["post_date"] <= "2026-12-31")]

    soft_in_view = sum(1 for r in final_rows if soft_map.get(r["content_date_hash"], False))
    zero_flag_rows = clean_unique - soft_in_view
    soft_2026 = sum(1 for r, pd_s in zip(y2026_df.to_dict("records"), y2026_df["post_date"]) if soft_map.get(r["content_date_hash"], False))

    out_pq = VIEW_DIR / f"{name}_58col_independent_academic_view.parquet"
    table = pa.Table.from_pylist(final_rows, schema=REF_SCHEMA)
    pq.write_table(table, out_pq, compression="zstd")
    back_schema = pq.ParquetFile(out_pq).schema_arrow
    assert list(back_schema.names) == REF_COLS
    for a, b in zip(back_schema, REF_SCHEMA):
        assert a.type == b.type

    rec = {
        "dataset_key": name,
        "view_parquet_path": str(out_pq),
        "view_parquet_sha256": sha256_file(out_pq),
        "view_rows": clean_unique,
        "contract_columns_count": 58,
        "contract_columns_exact_match_verified": True,
        "closed_reconciliation": {
            "raw_records": items_len + parse_fail,
            "parse_failed_or_invalid_date_or_missing_body": parse_fail,
            "parse_fail_breakdown": parse_fail_counts,
            "privacy_non_nameaddr_residual_held_total": held_privacy,
            "content_too_short_after_redaction_held": held_short,
            "worker_exception_held": worker_exc,
            "parsed_privacy_ok_rows_before_internal_dedupe": len(clean_tuples),
            "internal_dedupe_removed_same_content_date_hash": internal_removed,
            "clean_deduplicated_canonical_view_rows": clean_unique,
            "overlap_historical_db_by_content_date_hash": overlap_hist,
            "overlap_online_candidate_pool_excluding_hist_by_cdh_or_nbh": overlap_pool_excl_hist,
            "overlap_pool_by_cdh_subset": overlap_pool_cdh_excl_hist,
            "overlap_pool_by_nbh_only_subset": overlap_pool_nbh_only_excl_hist,
            "net_new_canonical_records_in_academic_view": net_new,
            "equations_verified": [
                f"{items_len + parse_fail} == {parse_fail} + {held_privacy} + {held_short} + {worker_exc} + {len(clean_tuples)}",
                f"{len(clean_tuples)} == {internal_removed} + {clean_unique}",
                f"{clean_unique} == {overlap_hist} + {overlap_pool_excl_hist} + {net_new}",
            ],
        },
        "privacy_audit": {
            "masking_pipeline": "P2.redact_text (phase2-privacy-v0.2.2-candidate) + >=8-digit number and URL span masking + project DS 8-pass span_resanitize ([已脱敏] placeholder)",
            "offline_view_policy": "Never sent to any external model API; statistics_eligible=False on all rows. Any residual scan code OTHER than contextual PHASE2_NAME/PHASE2_ADDRESS is quarantined and excluded from view. Hard identifiers (mobile, ID card, email, landline, long numbers) have 0 residual in retained view (any residual causes quarantine).",
            "view_rows_with_only_contextual_name_or_address_soft_flags": soft_in_view,
            "view_rows_with_zero_phase2_privacy_flags": zero_flag_rows,
            "external_api_dispatch_gate_would_pass_rows_note": "Zero-flag rows (and all these fresh record_ids are not in DS hold lists and not in online msg_records) would pass DS.filter_rows_for_dispatch. Contextual soft-flag rows would be held by that external-API dispatch gate but are retained in this offline academic-only view with explicit disclosure.",
            "y2026_view_rows_with_soft_flags": soft_2026,
            "quarantined_code_hit_counts": extra.get("quarantined_code_hit_counts", {}) if extra else {},
        },
        "post_date_distribution_by_year_in_clean_view": yr_all,
        "y2026_clean_view_rows": int(len(y2026_df)),
        "y2026_min_post_date": str(y2026_df["post_date"].min()) if len(y2026_df) else None,
        "y2026_max_post_date": str(y2026_df["post_date"].max()) if len(y2026_df) else None,
        "y2026_net_new_records": int(y2026_df["_net_new"].sum()),
        "y2026_by_month_in_clean_view": {str(k): int(v) for k, v in y2026_df["_ym"].value_counts().sort_index().items()},
        "h2_2026_rows_in_clean_view": int(((df["post_date"] >= "2026-07-01") & (df["post_date"] <= "2026-12-31")).sum()),
        "q4_2026_rows_in_clean_view": int(((df["post_date"] >= "2026-10-01") & (df["post_date"] <= "2026-12-31")).sum()),
        "december_2026_rows_in_clean_view": int(((df["post_date"] >= "2026-12-01") & (df["post_date"] <= "2026-12-31")).sum()),
        "all_post_dates_min": str(df["post_date"].min()) if len(df) else None,
        "all_post_dates_max": str(df["post_date"].max()) if len(df) else None,
        "reporting_city_289_matched_rows_in_clean_view": int(df["reporting_city_id"].notna().sum()),
        "distinct_reporting_city_289_in_clean_view": int(df["reporting_city_id"].nunique()),
        "mapping_status_counts": {str(k): int(v) for k, v in df["mapping_status"].value_counts().items()},
        "has_reply_true_rows_in_clean_view": int(df["has_reply"].sum()),
        "valid_response_efficiency_rows_in_clean_view": int(df["response_efficiency_days"].notna().sum()),
        "statistics_eligible_true_rows": int(df["statistics_eligible"].sum()),
        "status_counts_all": {k: int(v) for k, v in sorted(status_counts.items())},
    }
    return rec, df


def parse_dt_series(s: pd.Series) -> pd.Series:
    return pd.to_datetime(s, errors="coerce", format="mixed")


def main():
    ensure_ref_schema()
    t0 = time.time()
    init_worker()
    print("rules version:", REDACT_RULES_VER, flush=True)
    exact_map, short_map, muni_ids = build_city_lookup()
    from collection.phase9 import hashes

    print("Loading online candidate pool hash sets...", flush=True)
    cdh_set, nbh_set = get_pool_overlap_sets()
    print(f"Pool sets: cdh={len(cdh_set)}, nbh={len(nbh_set)}", flush=True)
    hist_idx = hashes.HistoricalHashIndex(HIST_INDEX_ROOT)
    assert hist_idx.content_date is not None and hist_idx.content_date.size > 0

    today_s = "2026-12-28"
    now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    results = {}

    # Figshare
    fs_csv = OUT_ROOT / "figshare_28120850_v4.csv"
    df_fs = pd.read_csv(fs_csv, dtype=str, keep_default_na=False)
    raw_fs_n = len(df_fs)
    dt_fs = parse_dt_series(df_fs["Message time"])
    rt_fs = parse_dt_series(df_fs["Response time"])

    fs_items, fs_parse_fail, status_fs = [], {}, {}
    for i in range(raw_fs_n):
        b = str(df_fs.at[i, "Opinion Content"]).strip()
        if not b:
            fs_parse_fail["PARSE_FAIL_EMPTY_BODY"] = fs_parse_fail.get("PARSE_FAIL_EMPTY_BODY", 0) + 1
            continue
        dt = dt_fs.iloc[i]
        if pd.isna(dt):
            fs_parse_fail["PARSE_FAIL_INVALID_POST_DATE"] = fs_parse_fail.get("PARSE_FAIL_INVALID_POST_DATE", 0) + 1
            continue
        if dt.year < 1900 or dt.strftime("%Y-%m-%d") > today_s:
            fs_parse_fail["PARSE_FAIL_DATE_OUT_OF_RANGE"] = fs_parse_fail.get("PARSE_FAIL_DATE_OUT_OF_RANGE", 0) + 1
            continue
        pd_s = dt.strftime("%Y-%m-%d")
        rd_val = rt_fs.iloc[i]
        reply_date, eff, eff_status = None, None, "NO_REPLY_DATE"
        if pd.notna(rd_val):
            if rd_val.year == 1970 and rd_val.month == 1 and rd_val.day == 1:
                eff_status = "EPOCH_1970_SENTINEL_EXCLUDED"
            elif rd_val.strftime("%Y-%m-%d") > today_s:
                eff_status = "REPLY_DATE_AFTER_SNAPSHOT_EXCLUDED"
            else:
                diff = (rd_val.normalize() - dt.normalize()).days
                if 0 <= diff <= 3650:
                    reply_date = rd_val.strftime("%Y-%m-%d")
                    eff = int(diff)
                    eff_status = "VALID_INTERVAL"
                else:
                    eff_status = "NEGATIVE_OR_IMPLAUSIBLE_INTERVAL_EXCLUDED"
        prov = str(df_fs.at[i, "Province"]).strip()
        city = str(df_fs.at[i, "City"]).strip()
        cid, mstat, vok = map_city(prov, city, exact_map, short_map, muni_ids)
        fs_items.append({
            "row_idx": i,
            "serial_raw": str(df_fs.at[i, "Message serial number"]),
            "raw_title": str(df_fs.at[i, "Message themes"]).strip(),
            "raw_body": b,
            "raw_reply": str(df_fs.at[i, "Response Content"]).strip(),
            "post_date": pd_s,
            "reply_date": reply_date,
            "eff_days": eff,
            "eff_status": eff_status,
            "province": prov,
            "city": city,
            "reporting_city_id": cid,
            "mapping_status": mstat,
            "valid_for_city": vok,
            "disaster_type": str(df_fs.at[i, "Disaster type"]).strip() or None,
            "imported_at": now_iso,
        })
    print(f"Figshare prepared items: {len(fs_items)} / raw {raw_fs_n}", flush=True)

    clean_fs, fs_soft_map, fs_qcode = [], {}, {}
    with mp.Pool(processes=6, initializer=init_worker) as pool:
        done_n = 0
        for res in pool.imap_unordered(worker_row, [(it, "fs") for it in fs_items], chunksize=300):
            st = res[1]
            status_fs[st] = status_fs.get(st, 0) + 1
            if st == "OK":
                clean_fs.append((res[0], res[2]))
                fs_soft_map[res[2]["content_date_hash"]] = bool(res[3])
            elif st == "PRIVACY_NON_NAMEADDR_RESIDUAL_HELD":
                for c in (res[2] or []):
                    fs_qcode[c] = fs_qcode.get(c, 0) + 1
            done_n += 1
            if done_n % 50000 == 0:
                print(f"Figshare processed {done_n}/{len(fs_items)} OK={len(clean_fs)} ({time.time()-t0:.0f}s)", flush=True)

    rec_fs, df_fs_clean = finalize_dataset(
        "academic_figshare_28120850_v4", len(fs_items), fs_parse_fail, status_fs, clean_fs, fs_soft_map, hist_idx, cdh_set, nbh_set,
        extra={"quarantined_code_hit_counts": fs_qcode},
    )
    y2026_raw_mask = (dt_fs >= "2026-01-01") & (dt_fs <= "2026-12-31") & dt_fs.notna()
    rec_fs["source_raw_y2026_rows_all_before_filtering"] = int(y2026_raw_mask.sum())
    rec_fs["source_raw_y2026_by_month_all"] = {str(k): int(v) for k, v in dt_fs[y2026_raw_mask].dt.to_period("M").astype(str).value_counts().sort_index().items()}
    rec_fs["disaster_type_top20_in_clean_view"] = {str(k): int(v) for k, v in df_fs_clean["ctype_raw"].value_counts().head(20).items()}
    results["academic_figshare_28120850_v4"] = rec_fs
    print("Figshare done:", json.dumps(rec_fs["closed_reconciliation"], ensure_ascii=False), flush=True)

    # Mendeley
    xlsx_p = OUT_ROOT / "mendeley_5rzx2gj766_v1_extracted/5rzx2gj766-1/Primary data from Wuhan City Message Board/raw data (including sentiment analysis result).xlsx"
    df_m = pd.read_excel(xlsx_p, sheet_name="raw data", dtype=str, keep_default_na=False)
    raw_m_n = len(df_m)
    dt_m = parse_dt_series(df_m["Message Time"])
    m_items, m_parse_fail, status_m = [], {}, {}
    for i in range(raw_m_n):
        b = str(df_m.at[i, "Civil message content"]).strip()
        if not b:
            m_parse_fail["PARSE_FAIL_EMPTY_BODY"] = m_parse_fail.get("PARSE_FAIL_EMPTY_BODY", 0) + 1
            continue
        dt = dt_m.iloc[i]
        if pd.isna(dt) or dt.strftime("%Y-%m-%d") > today_s or dt.year < 1900:
            m_parse_fail["PARSE_FAIL_INVALID_POST_DATE"] = m_parse_fail.get("PARSE_FAIL_INVALID_POST_DATE", 0) + 1
            continue
        m_items.append({"row_idx": i, "raw_body": b, "post_date": dt.strftime("%Y-%m-%d"), "imported_at": now_iso})

    clean_m, m_soft_map, m_qcode = [], {}, {}
    with mp.Pool(processes=4, initializer=init_worker) as pool:
        for res in pool.imap_unordered(worker_row, [(it, "mend") for it in m_items], chunksize=300):
            st = res[1]
            status_m[st] = status_m.get(st, 0) + 1
            if st == "OK":
                clean_m.append((res[0], res[2]))
                m_soft_map[res[2]["content_date_hash"]] = bool(res[3])
            elif st == "PRIVACY_NON_NAMEADDR_RESIDUAL_HELD":
                for c in (res[2] or []):
                    m_qcode[c] = m_qcode.get(c, 0) + 1

    rec_m, _ = finalize_dataset(
        "academic_mendeley_5rzx2gj766_v1", len(m_items), m_parse_fail, status_m, clean_m, m_soft_map, hist_idx, cdh_set, nbh_set,
        extra={"quarantined_code_hit_counts": m_qcode},
    )
    rec_m["source_xlsx_primary_sheet_rows"] = int(raw_m_n)
    rec_m["source_xlsx_secondary_sheet_sentiment_rows"] = int(len(pd.read_excel(xlsx_p, sheet_name="sentiment analysis result")))
    results["academic_mendeley_5rzx2gj766_v1"] = rec_m
    print("Mendeley done:", json.dumps(rec_m["closed_reconciliation"], ensure_ascii=False), flush=True)

    registry = {
        "generated_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "build_duration_sec": round(time.time() - t0, 1),
        "privacy_redaction_rules_version": REDACT_RULES_VER,
        "contract_reference_parquet": REF_PARQUET,
        "contract_columns_58": REF_COLS,
        "official_289_reference_city_parquet": CITY_PARQUET,
        "historical_hash_index_root": str(HIST_INDEX_ROOT),
        "online_candidate_pool_db": ONLINE_DB,
        "hard_policy_flags": {
            "all_statistics_eligible_false": True,
            "not_merged_into_national_comprehensive_statistics": True,
            "no_user_id_or_nickname_or_serial_plaintext_kept": True,
            "title_content_reply_fields_store_masked_text_only": True,
            "city_attribution_rule": "Exact province+prefecture-city match to official report 289 (suffix-normalized, unique only). Direct municipality district strings mapped to their own municipality only (mapping_status=MATCHED_289_MUNICIPALITY_DISTRICT_ASSUMED). Non-municipality county/district strings and non-289 cities left reporting_city_id=NULL.",
        },
        "sources": [
            {
                "dataset_key": "academic_figshare_28120850_v4",
                "name": "Expressions and Responses Dataset (CSV filename: Message and Response Dataset.csv), Figshare v4",
                "doi": "10.6084/m9.figshare.28120850",
                "version": "v4",
                "landing_url": "https://figshare.com/articles/dataset/Message_and_Response_Dataset/28120850",
                "companion_paper_url": "https://pmc.ncbi.nlm.nih.gov/articles/PMC12116742/",
                "companion_paper_citation": "Sun, X.; Li, L.; Shen, Y.; Sheng, Y.; Zhang, D.; Ji, Q. Climate risk expressions of public views and government responses in China. Scientific Data 12, 877 (2025-05-27). DOI 10.1038/s41597-025-05207-1. (Journal article text license CC BY-NC-ND 4.0; dataset DOI license CC BY 4.0 per DataCite.)",
                "published_date_figshare": "2026-03-08T15:47:52Z",
                "retrieved_date_utc": "2026-12-28",
                "license": "CC BY 4.0 (verified via DataCite DOI rightsList; Figshare API v4 license field returned null)",
                "underlying_platform": "People.cn Message Board for Leaders (人民网领导留言板, https://liuyan.people.com.cn/) per companion Scientific Data paper Methods",
                "nine_climate_event_types": "heavy rain/flooding, hail/tornadoes, low temperature/freezing damage, drought, heatwaves, lightning, sandstorms, typhoons, smog",
                "research_scope_and_limitation": "Climate risk thematic subset (9 climate disaster types), NOT a full-topic representative sample of People.cn and NOT an official People.cn current API export. Academic dataset publish/update date (2026-03-08) is NOT message date.",
                "privacy_fields_check_csv_header": "Source CSV has 9 columns only; no user nickname, user ID, or profile URL columns present. external_id in view is one-way SHA-256 of row index + serial number; plaintext serial number not stored.",
                "size_bytes": fs_csv.stat().st_size,
                "file_sha256": sha256_file(fs_csv),
                "file_md5_official": "5cb781e3aeb71e2d21f1e7445081ad72",
                "description_row_count": 280356,
                "measured_csv_row_count": int(raw_fs_n),
                "row_count_discrepancy_note": "Official Figshare description states 280,356; measured CSV contains 283,056 data rows (+2,700). Both reported explicitly.",
            },
            {
                "dataset_key": "academic_mendeley_5rzx2gj766_v1",
                "name": "E-GOVERNMENT TEXT MINING DATA IN WUHAN (Mendeley Data v1)",
                "doi": "10.17632/5rzx2gj766.1",
                "version": "1",
                "landing_url": "https://data.mendeley.com/datasets/5rzx2gj766/1",
                "published_date_mendeley": "2021-12-14",
                "retrieved_date_utc": "2026-12-28",
                "license": "CC BY 4.0 (verified from Mendeley official metadata data_licence)",
                "underlying_platform": "Wuhan City Message Board (武汉城市留言板, http://liuyan.cjn.cn/), keyword '疫情' search, collection cutoff 2021-10-27",
                "research_scope_and_limitation": "Single-city (Wuhan) COVID-19 thematic historical corpus. 0 records in 2026 and not national/multi-city. Primary sheet 'raw data' has 13,598 message rows used here; secondary sheet 'sentiment analysis result' has 13,559 rows (author-derived sentiment scores; 39-row difference is an intrinsic property of source workbook).",
                "zip_size_bytes": 4872232,
                "zip_official_sha256": "9bd4590c2f3dadd6a231bdd599accec9df46f48c202f6cfa5bfdfabec3ba2488",
                "zip_measured_sha256_match": True,
                "primary_xlsx_sha256": "648da94854cac14309016c12c43772eea4dfd73759cdfba5f7940e87b4a8d691",
            },
        ],
        "datasets_reconciliation": results,
    }
    out_json = OUT_ROOT / "academic_source_registry_and_reconciliation.json"
    out_json.write_text(json.dumps(registry, ensure_ascii=False, indent=2), encoding="utf-8")
    print("ALL_DONE_JSON", str(out_json), "sha256", sha256_file(out_json), flush=True)


if __name__ == "__main__":
    main()
