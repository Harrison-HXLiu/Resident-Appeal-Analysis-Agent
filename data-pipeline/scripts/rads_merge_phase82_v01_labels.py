#!/usr/bin/env python3
"""Merge Phase 8.2 V0.1 candidate labels into a formal V3 facts copy (controlled env only).

Mapping:
- direct: pid = substr(sha1('p82:' || message_id), 1, 16) (same as pool builder);
- dedup inheritance (optional, controlled env): labels of a deduplicated pool
  representative (unique content_hash) are inherited by formal identities that
  share the same v3_content_hash (the same content_hash->message_id dedup rule
  used by build_national_pool_sanitized.py). Each match records v3_label_match_method.
- optional streaming pass applies reviewed geography overrides + duplicate_ingestion
  marking (statistics_eligible) to avoid loading the full formal facts into memory.
  Overrides are the existing reviewed geography_overrides_v1.yaml rules only.

Output still contains message_id/raw facts and MUST stay in the controlled
environment (never upload to AutoDL, Git or delivery).
"""
from __future__ import annotations

import argparse
import glob
import hashlib
import json
import shutil
import sys
import time
from pathlib import Path

import polars as pl

TAXONOMY_VERSION = "rads-taxonomy-v0.1-l1-confirmed"
DEFAULT_RELEASE_ID = "rads-phase82-v3_r16-research-candidate"


def make_pid(message_id: str) -> str:
    return hashlib.sha1(("p82:" + str(message_id)).encode("utf-8")).hexdigest()[:16]


def load_labels(labels_path: Path) -> pl.DataFrame:
    labels = pl.read_parquet(labels_path)
    required = {"pid", "l1_id", "l2_id", "v3_status"}
    missing = required - set(labels.columns)
    if missing:
        raise ValueError(f"labels export missing columns: {sorted(missing)}")
    n = labels.height
    unique = labels["pid"].n_unique()
    if unique != n:
        raise ValueError(f"labels export has duplicate pid: rows={n} unique={unique}")
    out = labels.rename({"v3_status": "label_v3_status"})
    keep = ["pid", "l1_id", "l2_id", "label_v3_status"]
    for opt in ("parse_ok", "legal_l2", "mean_logprob"):
        if opt in out.columns:
            out = out.rename({opt: f"v01_{opt}"})
            keep.append(f"v01_{opt}")
    return out.select(keep)


def load_pool_content_map(pool_chunks) -> dict[str, str]:
    """pid -> content_hash map from the pseudonymized dedup pool chunks."""
    s = str(pool_chunks)
    if any(ch in s for ch in "*?["):
        paths = sorted(glob.glob(s))
    else:
        paths = sorted(glob.glob(str(Path(s) / "pool_chunk_*.parquet")))
    if not paths:
        raise ValueError(f"no pool chunks found for {s}")
    out: dict[str, str] = {}
    for p in paths:
        t = pl.read_parquet(p, columns=["pid", "content_hash"]).select(["pid", "content_hash"])
        for pid, ch in zip(t["pid"].to_list(), t["content_hash"].to_list()):
            if pid is None or ch is None:
                continue
            prev = out.get(pid)
            if prev is not None and prev != ch:
                raise ValueError(f"pid {pid} has multiple content_hash values")
            out[pid] = ch
    if not out:
        raise ValueError("empty pool content map")
    return out


def _label_lookup(labels: pl.DataFrame, pool_content_map: dict[str, str] | None):
    rows = labels.to_dicts()
    pid_to_label = {r["pid"]: r for r in rows}
    ch_to_label = {}
    if pool_content_map is not None:
        for pid, r in pid_to_label.items():
            ch = pool_content_map.get(pid)
            if ch is None:
                raise ValueError(f"label pid {pid} missing from pool content map")
            ch_to_label[ch] = r
    return pid_to_label, ch_to_label


def merge_facts(facts: pl.DataFrame, labels: pl.DataFrame, release_id: str = DEFAULT_RELEASE_ID,
                pool_content_map: dict[str, str] | None = None, taxonomy_version: str = TAXONOMY_VERSION) -> tuple[pl.DataFrame, dict]:
    """In-memory merge (synthetic/small data). Streaming variant below for full facts."""
    if "message_id" not in facts.columns:
        raise ValueError("facts table must contain message_id for pid mapping")
    rename_legacy = {}
    for col in ("v3_topic_l1_id", "v3_topic_l2_id", "v3_status", "v3_model_confidence", "v3_l1_confidence", "v3_l2_confidence", "has_v3_topic"):
        if col in facts.columns:
            rename_legacy[col] = f"legacy_{col}"
    base = facts.rename(rename_legacy)
    pids = pl.Series("pid", [make_pid(m) for m in base["message_id"].to_list()], dtype=pl.String)
    base = base.with_columns(pids)
    joined = base.join(labels, on="pid", how="left")
    direct = pl.col("l1_id").is_not_null()
    l1_exprs = [pl.when(direct).then(pl.col("l1_id")).otherwise(None).alias("v3_topic_l1_id"),
                pl.when(direct).then(pl.col("l2_id")).otherwise(None).alias("v3_topic_l2_id"),
                pl.when(direct).then(pl.col("label_v3_status")).otherwise(pl.lit("not_in_rescan_pool")).alias("v3_status"),
                direct.alias("has_v3_topic")]
    opt_cols = [c for c in ("v01_parse_ok", "v01_legal_l2", "v01_mean_logprob") if c in joined.columns]
    out = joined.with_columns([
        *l1_exprs,
        pl.when(direct).then(pl.lit("pid")).otherwise(pl.lit("unmapped")).alias("v3_label_match_method"),
        pl.lit(None, dtype=pl.Float64).alias("v3_l1_confidence"),
        pl.lit(None, dtype=pl.Float64).alias("v3_l2_confidence"),
        pl.lit(None, dtype=pl.Float64).alias("v3_model_confidence"),
        pl.lit(taxonomy_version).alias("v3_taxonomy_version"),
        pl.lit(release_id).alias("v3_release_id"),
    ]).drop(["pid", "l1_id", "l2_id", "label_v3_status"])
    inherited_n = 0
    if pool_content_map is not None and "v3_content_hash" in base.columns:
        pid_to_label, ch_to_label = _label_lookup(labels, pool_content_map)
        if ch_to_label:
            ch_rows = []
            for ch, r in ch_to_label.items():
                rr = {"content_hash": ch, "inh_l1": r["l1_id"], "inh_l2": r["l2_id"], "inh_status": r["label_v3_status"]}
                for c in opt_cols:
                    rr[f"inh_{c}"] = r.get(c)
                ch_rows.append(rr)
            lab_ch = pl.DataFrame(ch_rows)
            # direct label columns from first join are in out; re-add from joined? use out columns
            out = out.join(lab_ch, left_on="v3_content_hash", right_on="content_hash", how="left")
            direct_mask = pl.col("v3_label_match_method") == "pid"
            inh_mask = (pl.col("v3_label_match_method") == "unmapped") & pl.col("inh_l1").is_not_null()
            out = out.with_columns([
                pl.when(direct_mask).then(pl.col("v3_topic_l1_id")).when(inh_mask).then(pl.col("inh_l1")).otherwise(None).alias("v3_topic_l1_id"),
                pl.when(direct_mask).then(pl.col("v3_topic_l2_id")).when(inh_mask).then(pl.col("inh_l2")).otherwise(None).alias("v3_topic_l2_id"),
                pl.when(direct_mask).then(pl.col("v3_status")).when(inh_mask).then(pl.col("inh_status")).otherwise(pl.lit("not_in_rescan_pool")).alias("v3_status"),
                (direct_mask | inh_mask).alias("has_v3_topic"),
                pl.when(direct_mask).then(pl.lit("pid")).when(inh_mask).then(pl.lit("content_hash_dedup")).otherwise(pl.lit("unmapped")).alias("v3_label_match_method"),
            ] + [pl.when(direct_mask).then(pl.col(c)).when(inh_mask).then(pl.col(f"inh_{c}")).otherwise(None).alias(c) for c in opt_cols]
            ).drop(["content_hash", "inh_l1", "inh_l2", "inh_status"] + [f"inh_{c}" for c in opt_cols])
            inherited_n = int(inh_mask.sum())
    n = out.height
    direct_n = int((out["v3_label_match_method"] == "pid").sum())
    matched_n = int(out["has_v3_topic"].sum())
    ok_n = int(out.filter(pl.col("v3_status") == "ok").height)
    flagged_n = int(out.filter(pl.col("v3_status") == "flagged").height)
    unmatched_n = int(out.filter(pl.col("v3_status") == "not_in_rescan_pool").height)
    report = {
        "schema": "rads-phase82-v01-facts-merge-v2",
        "rows": n,
        "matched_rows": matched_n,
        "matched_direct_rows": direct_n,
        "matched_inherited_rows": inherited_n,
        "unmatched_rows": unmatched_n,
        "ok_rows": ok_n,
        "flagged_rows": flagged_n,
        "label_rows": labels.height,
        "unmatched_policy": "flag_as_not_in_rescan_pool_preserve_identity_rows",
        "inheritance_policy": "content_hash_dedup_exact_only" if pool_content_map is not None else "disabled",
        "taxonomy_version": taxonomy_version,
        "release_id": release_id,
        "legacy_topic_columns_preserved_as": sorted(rename_legacy.values()),
    }
    return out, report


def _canonical_geo(rule):
    from national_agent.phase42.geo import macro_region_from_province, province_from_code, region_from_province
    province = province_from_code(rule.canonical_official_code) or ""
    region = region_from_province(province)
    return {
        "reporting_city_id": rule.canonical_official_code,
        "reporting_city_name": rule.canonical_city_name,
        "reporting_province": province,
        "reporting_region": region,
        "reporting_macro_region": macro_region_from_province(province),
        "geo_mapping_status": "override_canonical",
    }


def build_override_lookup(facts_path: Path, overrides_path: Path):
    """Existing reviewed overrides: message_id -> override fields (only scoped rows)."""
    from national_agent.phase42.duplicates import load_overrides
    from national_agent.phase42.overrides import compute_duplicate_marks
    rules = load_overrides(overrides_path)
    marks = compute_duplicate_marks(facts_path, rules)
    dup_map = marks["duplicate_map"]
    rule_by_key = {(r.platform_raw, r.duplicate_city_key): r for r in rules}
    geo_by_key = {r.duplicate_city_key: _canonical_geo(r) for r in rules}
    platforms = sorted({r.platform_raw for r in rules})
    keys = sorted({r.duplicate_city_key for r in rules})
    scoped = (
        pl.scan_parquet(facts_path)
        .select(["message_id", "platform_raw", "city_code_source"])
        .filter(pl.col("platform_raw").is_in(platforms) & pl.col("city_code_source").is_in(keys))
        .collect()
    )
    lookup = {}
    dup_in_lookup = 0
    for rec in scoped.iter_rows(named=True):
        rule = rule_by_key.get((rec["platform_raw"], rec["city_code_source"]))
        if rule is None:
            continue
        geo = geo_by_key[rule.duplicate_city_key]
        mid = rec["message_id"]
        is_dup = mid in dup_map
        if is_dup:
            dup_in_lookup += 1
        lookup[mid] = {
            **geo,
            "geo_status": "duplicate_ingestion" if is_dup else "reassigned_by_override",
            "canonical_message_id": dup_map.get(mid) if is_dup else None,
            "statistics_eligible": not is_dup,
        }
    report = {
        "override_rules": len(rules),
        "duplicate_group_count": marks["group_count"],
        "duplicate_rows": len(dup_map),
        "duplicate_rows_in_lookup": dup_in_lookup,
        "scoped_override_rows": len(lookup),
        "reassigned_only_rows": len(lookup) - dup_in_lookup,
    }
    return lookup, report


def merge_facts_streaming(facts_in: Path, labels_path: Path, facts_out: Path,
                          pool_chunks=None, overrides_path: Path | None = None,
                          release_id: str = DEFAULT_RELEASE_ID,
                          taxonomy_version: str = TAXONOMY_VERSION,
                          batch_size: int = 100000) -> dict:
    """Low-memory controlled merge: labels (PID + content_hash dedup inheritance) and
    optional reviewed geography overrides / statistics_eligible, streamed by row groups."""
    import pyarrow as pa
    import pyarrow.compute as pc
    import pyarrow.parquet as pq

    # Build small override lookup first (polars temporary memory is released before labels/pool maps load).
    override_lookup, ov_report = ({}, None)
    if overrides_path is not None:
        override_lookup, ov_report = build_override_lookup(Path(facts_in), Path(overrides_path))

    labels = load_labels(labels_path)
    label_rows = labels.height
    has_ok = "v01_parse_ok" in labels.columns
    has_lg = "v01_legal_l2" in labels.columns
    has_mlp = "v01_mean_logprob" in labels.columns
    _l1 = labels["l1_id"].to_list()
    _l2 = labels["l2_id"].to_list()
    _st = labels["label_v3_status"].to_list()
    _ok = labels["v01_parse_ok"].to_list() if has_ok else None
    _lg = labels["v01_legal_l2"].to_list() if has_lg else None
    _mlp = labels["v01_mean_logprob"].to_list() if has_mlp else None
    pid_to_idx = {pid: i for i, pid in enumerate(labels["pid"].to_list())}
    ch_to_idx: dict[str, int] = {}
    pool_content_rows = None
    if pool_chunks:
        pool_map = load_pool_content_map(pool_chunks)
        pool_content_rows = len(pool_map)
        for i, pid in enumerate(labels["pid"].to_list()):
            ch = pool_map.get(pid)
            if ch is None:
                raise ValueError(f"label pid {pid} missing from pool content map")
            if ch in ch_to_idx:
                raise ValueError(f"duplicate content_hash in label pool: {ch}")
            ch_to_idx[ch] = i
        del pool_map
    del labels

    pf = pq.ParquetFile(facts_in)
    schema_names = pf.schema_arrow.names
    has_message_id = "message_id" in schema_names
    has_pid = "pid" in schema_names
    if not has_message_id and not has_pid:
        raise ValueError("facts table must contain message_id or a precomputed pid column")
    if overrides_path is not None and not has_message_id:
        raise ValueError("geography overrides require message_id; pre-apply overrides before redaction")
    rename_legacy = {}
    for col in ("v3_topic_l1_id", "v3_topic_l2_id", "v3_status", "v3_model_confidence", "v3_l1_confidence", "v3_l2_confidence", "has_v3_topic"):
        if col in schema_names:
            rename_legacy[col] = f"legacy_{col}"
    legacy_names = [rename_legacy.get(n, n) for n in schema_names]
    geo_cols = ["reporting_city_id", "reporting_city_name", "reporting_province", "reporting_region", "reporting_macro_region", "geo_mapping_status", "geo_status"]

    facts_out.parent.mkdir(parents=True, exist_ok=True)
    tmp_out = facts_out.with_suffix(".stream.tmp.parquet")
    writer = None
    counters = {"rows": 0, "direct": 0, "inherited": 0, "unmapped": 0, "ok": 0, "flagged": 0, "eligible": 0}
    t0 = time.time()
    n_batches = 0

    for batch in pf.iter_batches(batch_size=batch_size):
        tab = pa.Table.from_batches([batch]).rename_columns(legacy_names)
        mids = tab["message_id"].to_pylist() if has_message_id else None
        chs = tab["v3_content_hash"].to_pylist()
        n = tab.num_rows
        pids = [make_pid(m) for m in mids] if mids is not None else tab["pid"].to_pylist()
        l1 = [None] * n; l2 = [None] * n; st = ["not_in_rescan_pool"] * n; has = [False] * n; method = ["unmapped"] * n
        ok_ = [None] * n; lg_ = [None] * n; mlp_ = [None] * n
        for i in range(n):
            ix = pid_to_idx.get(pids[i])
            m = "pid"
            if ix is None and chs[i] is not None:
                ix = ch_to_idx.get(chs[i])
                m = "content_hash_dedup" if ix is not None else "unmapped"
            if ix is not None:
                l1[i] = _l1[ix]; l2[i] = _l2[ix]; st[i] = _st[ix]; has[i] = True; method[i] = m
                if has_ok: ok_[i] = _ok[ix]
                if has_lg: lg_[i] = _lg[ix]
                if has_mlp: mlp_[i] = _mlp[ix]
                if m == "pid": counters["direct"] += 1
                else: counters["inherited"] += 1
                if _st[ix] == "ok": counters["ok"] += 1
                elif _st[ix] == "flagged": counters["flagged"] += 1
            else:
                counters["unmapped"] += 1
        counters["rows"] += n
        new_cols = {
            "v3_topic_l1_id": pa.array(l1, type=pa.string()),
            "v3_topic_l2_id": pa.array(l2, type=pa.string()),
            "v3_status": pa.array(st, type=pa.string()),
            "has_v3_topic": pa.array(has, type=pa.bool_()),
            "v3_l1_confidence": pa.array([None] * n, type=pa.float64()),
            "v3_l2_confidence": pa.array([None] * n, type=pa.float64()),
            "v3_model_confidence": pa.array([None] * n, type=pa.float64()),
            "v3_taxonomy_version": pa.array([taxonomy_version] * n, type=pa.string()),
            "v3_release_id": pa.array([release_id] * n, type=pa.string()),
            "v3_label_match_method": pa.array(method, type=pa.string()),
        }
        # optional label metadata (already collected in the main loop)
        if has_ok:
            new_cols["v01_parse_ok"] = pa.array(ok_, type=pa.bool_())
        if has_lg:
            new_cols["v01_legal_l2"] = pa.array(lg_, type=pa.bool_())
        if has_mlp:
            new_cols["v01_mean_logprob"] = pa.array(mlp_, type=pa.float64())
        for k, v in new_cols.items():
            if k in tab.column_names:
                # should not exist after legacy rename; replace defensively
                idx = tab.column_names.index(k)
                tab = tab.set_column(idx, k, v)
            else:
                tab = tab.append_column(k, v)
        if overrides_path is not None:
            # statistics_eligible / canonical_message_id
            elig = [True] * n
            canon = [None] * n
            geo_new = {c: tab[c].to_pylist() for c in geo_cols}
            hit = 0
            for i in range(n):
                ov = override_lookup.get(mids[i])
                if ov is not None:
                    hit += 1
                    elig[i] = bool(ov["statistics_eligible"])
                    canon[i] = ov["canonical_message_id"]
                    for c in geo_cols:
                        geo_new[c][i] = ov.get(c)
            for c in geo_cols:
                typ = tab.schema.field(c).type
                tab = tab.set_column(tab.column_names.index(c), c, pa.array(geo_new[c], type=typ))
            if "statistics_eligible" in tab.column_names:
                tab = tab.set_column(tab.column_names.index("statistics_eligible"), "statistics_eligible", pa.array(elig, type=pa.bool_()))
            else:
                tab = tab.append_column("statistics_eligible", pa.array(elig, type=pa.bool_()))
            if "canonical_message_id" in tab.column_names:
                tab = tab.set_column(tab.column_names.index("canonical_message_id"), "canonical_message_id", pa.array(canon, type=pa.string()))
            else:
                tab = tab.append_column("canonical_message_id", pa.array(canon, type=pa.string()))
            counters["eligible"] += sum(elig)
        elif "statistics_eligible" not in tab.column_names:
            # no overrides: preserve legacy all-eligible semantics explicitly
            tab = tab.append_column("statistics_eligible", pa.array([True] * n, type=pa.bool_()))
            counters["eligible"] += n
        else:
            counters["eligible"] += int(pc.sum(pc.cast(tab["statistics_eligible"], pa.int64())).as_py() or 0)
        if writer is None:
            writer = pq.ParquetWriter(tmp_out, tab.schema, compression="zstd")
        writer.write_table(tab)
        n_batches += 1
        if n_batches % 5 == 0:
            print(f"[merge-stream] batches={n_batches} rows={counters['rows']} elapsed={time.time()-t0:.1f}s", flush=True)
    if writer is not None:
        writer.close()
    tmp_out.replace(facts_out)
    report = {
        "schema": "rads-phase82-v01-facts-merge-stream-v1",
        "rows": counters["rows"],
        "matched_rows": counters["direct"] + counters["inherited"],
        "matched_direct_rows": counters["direct"],
        "matched_inherited_rows": counters["inherited"],
        "unmatched_rows": counters["unmapped"],
        "ok_rows": counters["ok"],
        "flagged_rows": counters["flagged"],
        "label_rows": label_rows,
        "statistics_eligible_rows": counters["eligible"],
        "pool_content_rows": pool_content_rows,
        "unmatched_policy": "flag_as_not_in_rescan_pool_preserve_identity_rows",
        "inheritance_policy": "content_hash_dedup_exact_only" if ch_to_idx else "disabled",
        "override": ov_report,
        "taxonomy_version": taxonomy_version,
        "release_id": release_id,
        "legacy_topic_columns_preserved_as": sorted(rename_legacy.values()),
        "elapsed_s": round(time.time() - t0, 1),
    }
    return report


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--facts-in", required=True, help="formal research_facts_v3.parquet (controlled env only)")
    ap.add_argument("--labels", required=True, help="candidate labels parquet (pid + labels)")
    ap.add_argument("--facts-out", required=True)
    ap.add_argument("--report-out", required=True)
    ap.add_argument("--release-id", default=DEFAULT_RELEASE_ID)
    ap.add_argument("--taxonomy-version", default=TAXONOMY_VERSION)
    ap.add_argument("--pool-chunks", default=None, help="pseudonymized pool chunks/dir for content_hash inheritance")
    ap.add_argument("--apply-overrides", action="store_true", help="apply reviewed geography_overrides_v1.yaml")
    ap.add_argument("--geography-overrides", default=None)
    args = ap.parse_args(argv)
    out_path = Path(args.facts_out)
    if args.pool_chunks or args.apply_overrides:
        defaults = Path(__file__).resolve().parents[1] / "configs" / "geography_overrides_v1.yaml"
        ovp = Path(args.geography_overrides) if args.geography_overrides else defaults
        report = merge_facts_streaming(Path(args.facts_in), Path(args.labels), out_path,
                                       pool_chunks=args.pool_chunks,
                                       overrides_path=ovp if args.apply_overrides else None,
                                       release_id=args.release_id, taxonomy_version=args.taxonomy_version)
    else:
        labels = load_labels(Path(args.labels))
        facts = pl.read_parquet(args.facts_in)
        out, report = merge_facts(facts, labels, args.release_id)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out.write_parquet(out_path, compression="zstd")
    report.update({
        "generated_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
        "facts_in": str(args.facts_in),
        "labels": str(args.labels),
        "facts_out": str(out_path),
        "facts_out_bytes": out_path.stat().st_size,
        "warning": "Output contains raw formal facts; keep in controlled environment only; never upload to AutoDL/Git/delivery.",
    })
    rp = Path(args.report_out)
    rp.parent.mkdir(parents=True, exist_ok=True)
    rp.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({k: report.get(k) for k in ("rows", "matched_rows", "matched_direct_rows", "matched_inherited_rows", "unmatched_rows", "ok_rows", "flagged_rows", "label_rows", "statistics_eligible_rows")}, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
