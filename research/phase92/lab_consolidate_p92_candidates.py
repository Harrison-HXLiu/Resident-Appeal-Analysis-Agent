"""Consolidate offline local-XLSX new candidates + online live-collector new candidates into per-source and unified views.

Runs entirely offline on lab (nice 15, zero network). Input text is ALREADY masked (never contains unredacted raw text).
Performs cross-pool dedupe (content_date_hash exact + norm_body_hash within +-7 days), builds:
- unified_candidates_canonical_deduped.parquet
- unified_candidates_all_clean_members.parquet
- cross_source_dedupe_bridge.parquet
- source_views_parquet/ (Hive partitioned by source_channel / source_group)
- per_source_inventory_summary.csv
- FINAL_CORPUS_MANIFEST.json (full-population residual PII scan of all masked text columns, SHA256 of every file, exact counts)
"""
from __future__ import annotations

import csv
import datetime as dt
import hashlib
import json
import os
import sqlite3
import sys
import time
from collections import Counter, defaultdict
from pathlib import Path

os.nice(15)
sys.path.insert(0, "/ssd/rads_phase92_code")
sys.path.insert(0, "/home/ubuntu/rads_phase90_code_v2/data-pipeline/src")
os.environ["NATIONAL_PRIVACY_RULES"] = "/ssd/rads_phase92_code/configs/privacy_rules.yaml"

import pyarrow as pa
import pyarrow.parquet as pq
from collection.phase9 import privacy_guard  # noqa: E402

OUT_BASE = Path("/ssd/rads_phase92_candidates/unified_views")
OUT_BASE.mkdir(parents=True, exist_ok=True)
LATEST_LINK = OUT_BASE / "current"


UNIFIED_SCHEMA = pa.schema([
    ("schema_version", pa.string()), ("record_id", pa.string()), ("message_id", pa.string()),
    ("identity_key", pa.string()), ("identity_key_type", pa.string()),
    ("content_date_hash", pa.string()), ("content_hash", pa.string()), ("norm_body_hash", pa.string()),
    ("source_channel", pa.string()), ("source_group", pa.string()), ("source_id", pa.string()),
    ("platform_id", pa.string()), ("msg_source_key", pa.string()), ("external_id", pa.string()),
    ("source_url", pa.string()), ("source_file_locator", pa.string()), ("source_family", pa.string()),
    ("title_masked", pa.string()), ("content_masked", pa.string()), ("reply_masked", pa.string()),
    ("title", pa.string()), ("content", pa.string()), ("reply", pa.string()),
    ("department_masked", pa.string()), ("reply_unit", pa.string()),
    ("has_reply", pa.bool_()), ("reply_enrichment_pending", pa.bool_()),
    ("post_date", pa.string()), ("reply_date", pa.string()), ("first_reply_date", pa.string()),
    ("response_efficiency_days", pa.int64()), ("response_efficiency_status", pa.string()),
    ("province", pa.string()), ("city", pa.string()), ("reporting_city_id", pa.string()),
    ("mapping_status", pa.string()), ("valid_for_city", pa.bool_()), ("ctype_raw", pa.string()),
    ("classification_status", pa.string()), ("label_source", pa.string()), ("statistics_eligible", pa.bool_()),
    ("dataset_origin", pa.string()), ("in_historical", pa.bool_()), ("is_canonical_in_unified", pa.bool_()),
    ("text_values_are_masked", pa.bool_()), ("masked_text_rule_version", pa.string()), ("synthetic", pa.bool_()),
    ("topic_l1", pa.string()), ("topic_l2", pa.string()), ("nature", pa.string()),
    ("sentiment", pa.string()), ("response_mode", pa.string()), ("nature_label_status", pa.string()),
    ("sentiment_label_status", pa.string()), ("response_mode_label_status", pa.string()),
    ("batch_id", pa.string()), ("imported_at", pa.string()),
])

BRIDGE_SCHEMA = pa.schema([
    ("duplicate_record_id", pa.string()), ("canonical_record_id", pa.string()), ("dedupe_reason", pa.string()),
    ("source_channel", pa.string()), ("source_id", pa.string()), ("city", pa.string()), ("post_date", pa.string()),
    ("content_date_hash", pa.string()), ("norm_body_hash", pa.string()),
])

SUMMARY_COLS = [
    "source_channel", "source_id", "source_family", "source_city", "province", "city_name_from_source",
    "source_locator_or_host", "clean_new_rows", "canonical_in_unified_rows", "noncanonical_dup_rows",
    "rows_with_reply", "body_len_ge10_rows", "matched_289_city_rows",
]


def write_pq_table(path: Path, rows: list[dict], schema: pa.Schema) -> dict:
    path.parent.mkdir(parents=True, exist_ok=True)
    if rows:
        tbl = pa.Table.from_pylist(rows, schema=schema)
        pq.write_table(tbl, str(path), compression="zstd")
        n = tbl.num_rows
    else:
        tbl = pa.Table.from_pylist([], schema=schema)
        pq.write_table(tbl, str(path), compression="zstd")
        n = 0
    b = path.read_bytes()
    return {"path": str(path), "rel": path.name, "rows": n, "bytes": len(b), "sha256": hashlib.sha256(b).hexdigest()}


def main():
    t0 = time.time()
    ts = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
    rel_dir = OUT_BASE / f"release_{ts}"
    rel_dir.mkdir(parents=True, exist_ok=True)

    all_rows = []
    file_manifest = []

    # 1. Load offline clean local-XLSX candidates from verified Parquet files
    p1_dir = Path("/ssd/rads_phase92_candidates/local_hist_xlsx")
    p2_dir = Path("/ssd/rads_phase92_candidates/local_hist_xlsx_pass2_dates")
    offline_raw_count = 0
    offline_loaded = 0
    offline_batch_seen = set()
    for base_dir in (p1_dir, p2_dir):
        for p in sorted(base_dir.rglob("part_*.parquet")):
            t = pq.read_table(str(p))
            offline_raw_count += t.num_rows
            d_cols = {c: t[c].to_pylist() for c in t.column_names}
            n = t.num_rows
            for i in range(n):
                rec = {k: d_cols[k][i] for k in d_cols}
                # Guard: skip anything not PENDING or historical
                if rec.get("classification_status") != "PENDING_ANNOTATION" or rec.get("in_historical"):
                    continue
                # Ensure row uniqueness by record_id within offline load (safety)
                rid = rec["record_id"]
                if rid in offline_batch_seen:
                    continue
                offline_batch_seen.add(rid)
                offline_loaded += 1
                all_rows.append({
                    "schema_version": "rads-phase9-standard-message-1.0.0",
                    "record_id": rid, "message_id": rec.get("message_id"),
                    "identity_key": rec.get("identity_key"), "identity_key_type": rec.get("identity_key_type"),
                    "content_date_hash": rec.get("content_date_hash"), "content_hash": rec.get("content_hash"), "norm_body_hash": rec.get("norm_body_hash"),
                    "source_channel": "offline_local_xlsx", "source_group": f"xlsx_city__{rec.get('city') or 'UNKNOWN'}",
                    "source_id": rec.get("source_id"), "platform_id": rec.get("platform_id") or "",
                    "msg_source_key": rec.get("source_id"), "external_id": rec.get("external_id") or "",
                    "source_url": rec.get("source_url") or "", "source_file_locator": rec.get("source_file_locator") or "",
                    "source_family": "local_historical_xlsx",
                    "title_masked": rec.get("title_masked") or "", "content_masked": rec.get("content_masked") or "", "reply_masked": rec.get("reply_masked") or "",
                    "title": rec.get("title_masked") or "", "content": rec.get("content_masked") or "", "reply": rec.get("reply_masked") or "",
                    "department_masked": rec.get("department_masked") or "", "reply_unit": rec.get("reply_unit") or "",
                    "has_reply": bool(rec.get("reply_masked")), "reply_enrichment_pending": False,
                    "post_date": rec.get("post_date") or "", "reply_date": rec.get("reply_date") or "", "first_reply_date": rec.get("reply_date") or "",
                    "response_efficiency_days": rec.get("response_efficiency_days"), "response_efficiency_status": rec.get("response_efficiency_status"),
                    "province": rec.get("province") or "", "city": rec.get("city") or "", "reporting_city_id": rec.get("reporting_city_id"),
                    "mapping_status": rec.get("mapping_status") or "", "valid_for_city": bool(rec.get("valid_for_city")),
                    "ctype_raw": rec.get("ctype_raw") or "",
                    "classification_status": "PENDING_ANNOTATION", "label_source": "unlabeled_pending_annotation_paid_api_paused",
                    "statistics_eligible": False, "dataset_origin": "local_uningested_xlsx", "in_historical": False,
                    "is_canonical_in_unified": True, "text_values_are_masked": True,
                    "masked_text_rule_version": rec.get("masked_text_rule_version") or "phase2-privacy-v0.2.2", "synthetic": False,
                    "topic_l1": None, "topic_l2": None, "nature": None, "sentiment": None, "response_mode": None,
                    "nature_label_status": "PENDING_ANNOTATION", "sentiment_label_status": "PENDING_ANNOTATION", "response_mode_label_status": "PENDING_ANNOTATION",
                    "batch_id": rec.get("batch_id") or "p92_offline_clean", "imported_at": rec.get("imported_at") or "",
                })

    # 2. Load online live-collector clean candidates from SQLite msg_records (read-only)
    con = sqlite3.connect("file:/ssd/rads_phase91/online_crawl/crawl_state.sqlite?mode=ro", uri=True, timeout=60)
    online_rows_db = con.execute("SELECT record_id, msg_source_key, masked_json, has_reply, detail_enriched FROM msg_records WHERE in_clean_candidates=1 AND in_historical=0").fetchall()
    online_loaded = 0
    online_seen_rid = set()
    for rid, sk, mj, hrp, denr in online_rows_db:
        if rid in online_seen_rid:
            continue
        online_seen_rid.add(rid)
        d = json.loads(mj)
        online_loaded += 1
        cname = d.get("city") or ""
        all_rows.append({
            "schema_version": "rads-phase9-standard-message-1.0.0",
            "record_id": d.get("record_id") or rid, "message_id": d.get("message_id"),
            "identity_key": d.get("identity_key"), "identity_key_type": d.get("identity_key_type"),
            "content_date_hash": d.get("content_date_hash"), "content_hash": d.get("content_hash"), "norm_body_hash": d.get("norm_body_hash"),
            "source_channel": "online_public_message", "source_group": f"online__{sk}",
            "source_id": d.get("source_id") or "", "platform_id": d.get("platform_id") or "",
            "msg_source_key": sk, "external_id": str(d.get("external_id") or ""),
            "source_url": d.get("source_url") or "", "source_file_locator": "",
            "source_family": d.get("source_family") or "",
            "title_masked": d.get("title_masked") or "", "content_masked": d.get("content_masked") or "", "reply_masked": d.get("reply_masked") or "",
            "title": d.get("title_masked") or "", "content": d.get("content_masked") or "", "reply": d.get("reply_masked") or "",
            "department_masked": d.get("department_masked") or "", "reply_unit": d.get("reply_unit") or "",
            "has_reply": bool(d.get("reply_masked")), "reply_enrichment_pending": bool(d.get("reply_enrichment_pending")),
            "post_date": d.get("post_date") or "", "reply_date": d.get("reply_date") or "", "first_reply_date": d.get("first_reply_date") or "",
            "response_efficiency_days": d.get("response_efficiency_days"), "response_efficiency_status": d.get("response_efficiency_status"),
            "province": d.get("province") or "", "city": cname, "reporting_city_id": d.get("reporting_city_id"),
            "mapping_status": d.get("mapping_status") or "", "valid_for_city": bool(d.get("valid_for_city")),
            "ctype_raw": d.get("ctype_raw") or d.get("category") or "",
            "classification_status": "PENDING_ANNOTATION", "label_source": "unlabeled_pending_annotation_paid_api_paused",
            "statistics_eligible": False, "dataset_origin": "online_public_message_p92", "in_historical": False,
            "is_canonical_in_unified": True, "text_values_are_masked": True,
            "masked_text_rule_version": d.get("masked_text_rule_version") or "phase2-privacy-v0.2.2", "synthetic": False,
            "topic_l1": None, "topic_l2": None, "nature": None, "sentiment": None, "response_mode": None,
            "nature_label_status": "PENDING_ANNOTATION", "sentiment_label_status": "PENDING_ANNOTATION", "response_mode_label_status": "PENDING_ANNOTATION",
            "batch_id": d.get("batch_id") or "p92_online_live", "imported_at": d.get("imported_at") or "",
        })

    # Historical recount exclusion & source accounting from SQLite & offline per-file states for summary table
    offline_hist_dup_total = 0
    offline_scanned_total = 0
    p1_state_p = Path("/ssd/rads_phase92_offline/processor_state.json")
    offline_file_hist = {}
    offline_file_raw = {}
    if p1_state_p.exists():
        st = json.loads(p1_state_p.read_text(encoding="utf-8"))
        for rel, fs in st.get("per_file", {}).items():
            sid = fs.get("source_id")
            if sid:
                offline_file_hist[sid] = offline_file_hist.get(sid, 0) + int(fs.get("historical_duplicate_content_date") or 0)
                offline_file_raw[sid] = offline_file_raw.get(sid, 0) + int(fs.get("raw_rows") or 0)
        offline_hist_dup_total = sum(int(v.get("historical_duplicate_content_date") or 0) for v in st.get("per_file", {}).values())
        offline_scanned_total = sum(int(v.get("raw_rows") or 0) for v in st.get("per_file", {}).values())

    # 3. Cross-pool dedupe for unified canonical view
    # Preference for canonical representative: has_reply first, then longer content, then record_id stable
    ordered = sorted(
        all_rows,
        key=lambda r: (0 if r.get("has_reply") else 1, -(len(r.get("content") or "")), r.get("post_date") or "", r["record_id"]),
    )
    canon_by_cd: dict[str, str] = {}
    nb_index: dict[str, list[tuple[str, str]]] = defaultdict(list)  # nb -> [(post_date, canonical_rid)]
    canon_ids = set()
    bridge_rows = []
    canonical_rows = []

    for r in ordered:
        rid = r["record_id"]
        cd = r.get("content_date_hash")
        nb = r.get("norm_body_hash")
        pd_s = r.get("post_date")
        dup_of = None
        reason = None
        if cd and cd in canon_by_cd:
            dup_of = canon_by_cd[cd]
            reason = "SAME_CONTENT_DATE_HASH_CROSS_OR_WITHIN_POOL"
        elif nb and pd_s:
            try:
                d0 = dt.date.fromisoformat(pd_s)
                for d1_s, prev_rid in nb_index.get(nb, []):
                    d1 = dt.date.fromisoformat(d1_s)
                    if abs((d0 - d1).days) <= 7:
                        dup_of = prev_rid
                        reason = "SAME_NORMALIZED_BODY_HASH_WITHIN_7D_CROSS_PLATFORM"
                        break
            except Exception:
                pass

        if dup_of is None:
            canon_ids.add(rid)
            canonical_rows.append(r)
            if cd:
                canon_by_cd[cd] = rid
            if nb and pd_s:
                nb_index[nb].append((pd_s, rid))
        else:
            bridge_rows.append({
                "duplicate_record_id": rid, "canonical_record_id": dup_of, "dedupe_reason": reason,
                "source_channel": r["source_channel"], "source_id": r["source_id"], "city": r["city"],
                "post_date": pd_s, "content_date_hash": cd, "norm_body_hash": nb,
            })

    # 4. Write main unified Parquet files
    all_with_flags = []
    for r in all_rows:
        r2 = dict(r)
        r2["is_canonical_in_unified"] = (r["record_id"] in canon_ids)
        all_with_flags.append(r2)

    file_manifest.append(write_pq_table(rel_dir / "unified_candidates_canonical_deduped.parquet", canonical_rows, UNIFIED_SCHEMA))
    file_manifest.append(write_pq_table(rel_dir / "unified_candidates_all_clean_members.parquet", all_with_flags, UNIFIED_SCHEMA))
    file_manifest.append(write_pq_table(rel_dir / "cross_source_dedupe_bridge.parquet", bridge_rows, BRIDGE_SCHEMA))

    # 5. Per-source independent views (Hive-style partitioned Parquet dataset source_views_parquet/<channel>/<group>/part.parquet)
    src_groups: dict[tuple[str, str], list[dict]] = defaultdict(list)
    for r in all_with_flags:
        src_groups[(r["source_channel"], r["source_group"])].append(r)
    sv_root = rel_dir / "source_views_parquet"
    for (ch, grp), rlist in sorted(src_groups.items()):
        safe_grp = "".join(ch_ch if (ch_ch.isalnum() or ch_ch in "_-") else "_" for ch_ch in grp)[:80]
        gdir = sv_root / f"source_channel={ch}" / f"source_group={safe_grp}"
        sub = write_pq_table(gdir / "part_00001.parquet", rlist, UNIFIED_SCHEMA)
        sub["rel_to_release"] = str(Path(sub["path"]).relative_to(rel_dir)).replace("\\", "/")
        file_manifest.append(sub)

    # 6. Per-source inventory summary CSV (each individual source_id aggregated with raw/hist counters where known)
    inv: dict[tuple[str, str], dict] = {}
    for r in all_with_flags:
        k = (r["source_channel"], r["source_id"])
        e = inv.setdefault(k, {
            "source_channel": r["source_channel"], "source_id": r["source_id"], "source_family": r["source_family"],
            "source_city": r["city"], "province": r["province"], "city_name_from_source": r["city"],
            "source_locator_or_host": (r["source_file_locator"].split("#")[0] if r["source_file_locator"] else (r["platform_id"] or r["msg_source_key"])),
            "clean_new_rows": 0, "canonical_in_unified_rows": 0, "noncanonical_dup_rows": 0,
            "rows_with_reply": 0, "body_len_ge10_rows": 0, "matched_289_city_rows": 0,
        })
        e["clean_new_rows"] += 1
        if r["is_canonical_in_unified"]:
            e["canonical_in_unified_rows"] += 1
        else:
            e["noncanonical_dup_rows"] += 1
        if r["has_reply"]:
            e["rows_with_reply"] += 1
        if len(r.get("content") or "") >= 10:
            e["body_len_ge10_rows"] += 1
        if r["valid_for_city"]:
            e["matched_289_city_rows"] += 1

    inv_rows = sorted(inv.values(), key=lambda e: (e["source_channel"], -e["clean_new_rows"]))
    inv_csv = rel_dir / "per_source_inventory_summary.csv"
    with inv_csv.open("w", encoding="utf-8-sig", newline="") as f:
        w = csv.DictWriter(f, fieldnames=SUMMARY_COLS)
        w.writeheader()
        w.writerows(inv_rows)
    ib = inv_csv.read_bytes()
    file_manifest.append({"path": str(inv_csv), "rel": inv_csv.name, "rows": len(inv_rows), "bytes": len(ib), "sha256": hashlib.sha256(ib).hexdigest()})

    # 7. FULL-POPULATION residual PII scan on every row's text fields (masked text) before sealing manifest
    pii_residual_rows = 0
    pii_residual_hits_total = 0
    pii_by_col = Counter()
    checked_text_fields = 0
    for r in all_rows:
        row_hit = 0
        for col in ("title_masked", "content_masked", "reply_masked", "department_masked"):
            val = r.get(col) or ""
            if not val:
                continue
            checked_text_fields += 1
            c = privacy_guard.total_residual_pii(val)
            if c:
                row_hit += c
                pii_by_col[col] += c
        if row_hit:
            pii_residual_rows += 1
            pii_residual_hits_total += row_hit

    # Also check labels/flags 100%
    bad_label = sum(1 for r in all_rows if r["classification_status"] != "PENDING_ANNOTATION" or r["statistics_eligible"] is not False or r["in_historical"] is not False)

    # Channel breakdown
    ch_counts = Counter(r["source_channel"] for r in canonical_rows)
    ch_all_counts = Counter(r["source_channel"] for r in all_rows)
    uniq_cities_canon = sorted({r["city"] for r in canonical_rows if r["city"]})

    # Historical index manifest proof
    hi_mp = Path("/ssd/rads_phase90/reference/historical_index_v2/manifest.json")
    hi_manifest = json.loads(hi_mp.read_text(encoding="utf-8")) if hi_mp.exists() else {}

    manifest = {
        "snapshot_created_at": ts,
        "status": "VERIFIED_READY_FOR_PENDING_ANNOTATION" if (pii_residual_rows == 0 and bad_label == 0) else "FAILED_QA_DO_NOT_SHIP",
        "privacy_and_annotation_qa": {
            "full_population_pii_scan_performed": True,
            "text_fields_scanned_count": checked_text_fields,
            "rows_with_residual_pii_hits": pii_residual_rows,
            "residual_pii_hits_total": pii_residual_hits_total,
            "residual_by_column": dict(pii_by_col),
            "rows_violating_pending_or_stats_false_or_in_historical": bad_label,
            "all_text_masked": pii_residual_rows == 0,
            "never_enter_formal_stats_or_online_reports": True,
        },
        "counts": {
            "all_clean_member_rows_before_cross_pool_dedupe": len(all_rows),
            "offline_local_xlsx_clean_rows": ch_all_counts.get("offline_local_xlsx", 0),
            "online_public_message_clean_rows": ch_all_counts.get("online_public_message", 0),
            "unified_canonical_deduped_rows": len(canonical_rows),
            "cross_pool_and_cross_source_duplicates_removed": len(bridge_rows),
            "bridge_rows_written": len(bridge_rows),
            "canonical_from_offline_local_xlsx": ch_counts.get("offline_local_xlsx", 0),
            "canonical_from_online_public_message": ch_counts.get("online_public_message", 0),
            "canonical_distinct_cities_count": len(uniq_cities_canon),
            "canonical_with_reply_count": sum(1 for r in canonical_rows if r["has_reply"]),
            "canonical_matched_289_city_rows": sum(1 for r in canonical_rows if r["valid_for_city"]),
            "bridge_equation_holds": (len(canonical_rows) + len(bridge_rows) == len(all_rows)),
        },
        "historical_reconciliation": {
            "historical_index_rows": hi_manifest.get("content_date_hashes"),
            "historical_index_manifest_sha256": hashlib.sha256(hi_mp.read_bytes()).hexdigest() if hi_mp.exists() else None,
            "offline_excel_raw_rows_scanned_from_per_file": offline_scanned_total,
            "offline_excel_historical_hash_hits_excluded_from_per_file": offline_hist_dup_total,
            "offline_loaded_clean_parquet_rows_verified": offline_loaded,
            "online_loaded_clean_rows_from_sqlite": online_loaded,
        },
        "files_count": len(file_manifest) + 1,
        "files_sha256": [
            {"rel_to_release": f.get("rel_to_release") or f["rel"], "rows": f["rows"], "bytes": f["bytes"], "sha256": f["sha256"]}
            for f in file_manifest
        ],
    }
    (rel_dir / "FINAL_CORPUS_MANIFEST.json").write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")

    # Atomic switch current symlink
    tmp_link = OUT_BASE / f".current_tmp_{os.getpid()}"
    if tmp_link.is_symlink() or tmp_link.exists():
        tmp_link.unlink()
    os.symlink(str(rel_dir), str(tmp_link))
    os.replace(str(tmp_link), str(LATEST_LINK))

    (OUT_BASE / "CONSOLIDATOR_HEARTBEAT.json").write_text(json.dumps({
        "state": "COMPLETED", "at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "elapsed_s": round(time.time() - t0, 1), "release_dir": str(rel_dir),
        "canonical_rows": len(canonical_rows), "all_member_rows": len(all_rows),
        "pii_residual_rows": pii_residual_rows, "status": manifest["status"],
    }, ensure_ascii=False, indent=2), encoding="utf-8")
    print("CONSOLIDATION DONE:", json.dumps({"canonical": len(canonical_rows), "all_members": len(all_rows), "bridge": len(bridge_rows), "pii_residual_rows": pii_residual_rows, "status": manifest["status"]}, ensure_ascii=False), flush=True)
    if manifest["status"] != "VERIFIED_READY_FOR_PENDING_ANNOTATION":
        raise SystemExit(2)


if __name__ == "__main__":
    main()
