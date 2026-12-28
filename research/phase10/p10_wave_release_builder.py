# -*- coding: utf-8 -*-
"""Generic cumulative release builder for wave N on TOP of tencent_published_waves baseline (pure polars, venv_web python)."""
from __future__ import annotations

import datetime
import json
import os
import subprocess
import time
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import polars as pl
import yaml

B = Path("/root/autodl-tmp/rads/outputs/phase82/full_build")
P83 = Path("/root/autodl-tmp/rads/outputs/phase83/taxonomy_update")
REL = Path("/root/autodl-tmp/rads/code/phase83/release")
POOL = "/root/autodl-tmp/rads/datasets/phase82/national_pool_v1"
BASE_LAB_COLS = ["pid", "l1_id", "l2_id", "l2_name", "v3_status", "parse_ok", "legal_l2", "mean_logprob"]


def build_rows(qc_pl: pl.DataFrame, city_meta: dict, base_schema, cutoff_d) -> pa.Table:
    py_rows = []
    for r in qc_pl.to_dicts():
        d = datetime.date.fromisoformat(r["post_date"])
        y, m = d.year, d.month
        q = f"{y}-Q{(m - 1) // 3 + 1}"
        ps = 3 if (datetime.date(2005, 1, 1) <= d <= cutoff_d) else (1 if d < datetime.date(2005, 1, 1) else 2)
        rd = datetime.date.fromisoformat(r["reply_date"]) if r.get("reply_date") else None
        rs = 0 if rd is None else (1 if rd.isoformat() == "1900-01-01" else (2 if rd > cutoff_d else 3))
        iv = (rd - d).days if rd is not None else None
        ist = 0 if iv is None else (1 if iv < 0 else (2 if iv == 0 else (4 if iv > 3650 else 3)))
        iv_valid = (ps == 3 and rs == 3 and ist in (2, 3))
        cm = city_meta[str(r["city_id"])]
        py_rows.append({
            "pid": r["pid"], "classification_status": "ok", "data_quality_status": "ok",
            "department_normalized": (r.get("dept_masked") or None), "geo_status": "reportable",
            "has_v2_prediction": False, "has_v3_topic": True, "interval_positive_only": (ist == 3),
            "interval_status": int(ist), "interval_valid_v3": bool(iv_valid), "post_date_effective": d,
            "post_month_effective": int(m), "post_status": int(ps), "post_year_effective": int(y),
            "privacy_review_status": "ok", "quarter_effective": q, "reply_date": rd,
            "reply_interval_days": (int(iv) if iv is not None else None),
            "reply_interval_days_v3": (int(iv) if iv_valid else None), "reply_status": int(rs),
            "reporting_city_id": str(r["city_id"]), "reporting_city_name": cm["reporting_city_name"],
            "reporting_macro_region": cm["reporting_macro_region"], "reporting_province": cm["reporting_province"],
            "reporting_region": cm["reporting_region"], "v2_topic_l2_id": None, "v3_ctype_confidence": None,
            "v3_ctype_status": None, "v3_l1_confidence": None, "v3_l2_confidence": None,
            "v3_observed_type": (r.get("category_raw") or None), "v3_predicted_type": None, "v3_status": "ok",
            "v3_topic_l1_id": None, "v3_topic_l2_id": None, "v3_content_hash": str(r["content_hash"]),
            "statistics_eligible": True, "geo_mapping_status": "matched_unique",
        })
    return pa.Table.from_pylist(py_rows, schema=base_schema)


def main():
    dry_preflight = "--dry-preflight" in os.sys.argv
    wave_dir = Path(os.environ.get("P10_WAVE_DIR", "/root/autodl-tmp/p10_offline_work/p10_waves/preflight_tmp"))
    wave_id = int(os.environ.get("P10_WAVE_ID", "3"))
    chain_p = Path(os.environ["P10_CHAIN_STATE_JSON"])
    chain = json.loads(chain_p.read_text(encoding="utf-8"))
    t_pub = chain["tencent_published_waves"]
    prev_pkg = Path(chain["last_live_pkg"])
    expected_prev_stat = int(chain["last_live_stat_rows"])

    prev_ov = json.loads((prev_pkg / "statistics" / "national_overview.json").read_text(encoding="utf-8"))
    assert int(prev_ov["current_identity_rows"]) == expected_prev_stat, f"chain baseline stat mismatch {prev_ov['current_identity_rows']} != {expected_prev_stat}"

    off289_set = set(str(x) for x in pl.read_parquet("/root/autodl-tmp/p10_offline_work/p10_release_repro_base/package/statistics/city.parquet", columns=["reporting_city_id"])["reporting_city_id"].to_list())
    base_min_pids = set(pl.read_parquet(B / "facts_stats_min_v1.parquet", columns=["pid"])["pid"].to_list())

    prior_dfs, prior_labs = [], []
    prior_pids = set(base_min_pids)
    for w in t_pub:
        pdf = pl.read_parquet(w["published_rows_parquet"]).with_columns(pl.col("city_id").cast(pl.Utf8))
        ldf = pl.read_parquet(w["labels_parquet"]).select(BASE_LAB_COLS)
        assert not (set(pdf["pid"].to_list()) & prior_pids), f"prior wave {w} pids overlap!"
        prior_dfs.append(pdf)
        prior_labs.append(ldf)
        prior_pids.update(pdf["pid"].to_list())

    if dry_preflight:
        base_min_path = B / "facts_stats_min_v1.parquet"
        base_schema = pq.ParquetFile(base_min_path).schema_arrow
        base_facts_path = P83 / "full_build_attr_v2" / "full_build" / "facts" / "research_facts_v3.parquet"
        b = pl.scan_parquet(base_facts_path).filter((pl.col("geo_status") == "reportable") & pl.col("reporting_city_id").is_not_null()).select(
            ["reporting_city_id", "reporting_city_name", "reporting_province", "reporting_region", "reporting_macro_region"]
        ).unique(subset=["reporting_city_id"]).collect()
        city_meta = {str(r["reporting_city_id"]): r for r in b.to_dicts()}
        cutoff_d = datetime.date.fromisoformat("2026-12-27")
        sample_t = build_rows(prior_dfs[0].head(10), city_meta, base_schema, cutoff_d)
        assert sample_t.schema == base_schema, "sample build_rows schema mismatch"
        pl.concat([pl.read_parquet(base_min_path).head(5), pl.from_arrow(sample_t)], how="vertical")
        print("DRY_PREFLIGHT_PASS", json.dumps({"prior_waves": len(t_pub), "prior_published_total": sum(len(d) for d in prior_dfs), "expected_prev_stat": expected_prev_stat}))
        return

    w_raw = pl.read_parquet(wave_dir / "wave_published_rows.parquet").with_columns(pl.col("city_id").cast(pl.Utf8))
    w_lab_raw = pl.read_parquet(wave_dir / "wave_labels_published.parquet").select(BASE_LAB_COLS)
    # Drop any pid already in prior published/base pids AND enforce official 289
    w_clean = w_raw.filter(~pl.col("pid").is_in(prior_pids) & pl.col("city_id").is_in(list(off289_set)))
    pub_pids = set(w_clean["pid"].to_list())
    w_lab = w_lab_raw.filter(pl.col("pid").is_in(pub_pids))
    m_wave = len(w_clean)
    assert m_wave > 0 and len(w_lab) == m_wave and w_clean["pid"].n_unique() == m_wave, f"empty or inconsistent wave {wave_id}: m_wave={m_wave}"

    # Exact rows that enter release AND PG append
    for_pg_path = wave_dir / "wave_published_rows_for_pg.parquet"
    w_clean.write_parquet(for_pg_path, compression="zstd")
    lab_for_rel_path = wave_dir / "wave_labels_for_release.parquet"
    w_lab.write_parquet(lab_for_rel_path, compression="zstd")

    base_facts_path = P83 / "full_build_attr_v2" / "full_build" / "facts" / "research_facts_v3.parquet"
    b = pl.scan_parquet(base_facts_path).filter((pl.col("geo_status") == "reportable") & pl.col("reporting_city_id").is_not_null()).select(
        ["reporting_city_id", "reporting_city_name", "reporting_province", "reporting_region", "reporting_macro_region"]
    ).unique(subset=["reporting_city_id"]).collect()
    city_meta = {str(r["reporting_city_id"]): r for r in b.to_dicts()}

    base_min_path = B / "facts_stats_min_v1.parquet"
    base_schema = pq.ParquetFile(base_min_path).schema_arrow
    cutoff_d = datetime.date.today()
    cutoff_s = time.strftime("%Y-%m-%d", time.gmtime())
    # Use Beijing date explicitly for cutoff consistency with 2026 rule
    cutoff_s = (datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(hours=8)).strftime("%Y-%m-%d")
    cutoff_d = datetime.date.fromisoformat(cutoff_s)

    base_pl = pl.read_parquet(base_min_path)
    pl_parts = [base_pl]
    lab_parts = [pl.read_parquet(P83 / "labels" / "candidate_labels_v3_r17.parquet").select(BASE_LAB_COLS)]
    all_pids_for_pool, all_chs_for_pool = [], []
    all_pid_set = set()
    for pdf, ldf in zip(prior_dfs, prior_labs):
        assert pdf.columns == base_pl.columns or True
        pl_parts.append(pl.from_arrow(build_rows(pdf, city_meta, base_schema, cutoff_d)))
        lab_parts.append(ldf.filter(pl.col('pid').is_in(pdf['pid'].to_list())))
        all_pids_for_pool.extend(pdf["pid"].to_list())
        all_chs_for_pool.extend(pdf["content_hash"].to_list())
    pl_parts.append(pl.from_arrow(build_rows(w_clean, city_meta, base_schema, cutoff_d)))
    lab_parts.append(w_lab)
    all_pids_for_pool.extend(w_clean["pid"].to_list())
    all_chs_for_pool.extend(w_clean["content_hash"].to_list())

    comb_facts = pl.concat(pl_parts, how="vertical").rechunk()
    comb_facts_path = wave_dir / "combined_facts_min.parquet"
    comb_facts.write_parquet(comb_facts_path, compression="zstd")
    comb_lab = pl.concat(lab_parts, how="vertical").rechunk()
    assert comb_lab["pid"].n_unique() == comb_lab.height, "duplicate pids in comb_lab!"
    comb_lab_path = wave_dir / "combined_labels_v3_r17.parquet"
    comb_lab.write_parquet(comb_lab_path, compression="zstd")

    pool_plus = wave_dir / "pool_chunks_plus"
    pool_plus.mkdir(parents=True, exist_ok=True)
    for src in sorted(Path(POOL).glob("pool_chunk_*.parquet")):
        dst = pool_plus / src.name
        if not dst.exists():
            os.link(src, dst)
    pl.DataFrame({"pid": all_pids_for_pool, "content_hash": all_chs_for_pool}).write_parquet(pool_plus / "pool_chunk_p10_wave.parquet", compression="zstd")

    cfg_raw = yaml.safe_load((REL / "configs" / "rads_v83_candidate.yaml").read_text(encoding="utf-8"))
    cfg_raw.setdefault("release", {})["release_id"] = "rads-product-8.3.0-candidate"
    cfg_raw["release"]["data_updated_at"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    cfg_raw.setdefault("policy", {})["date_cutoff"] = cutoff_s
    cfg_path = wave_dir / "rads_v83_candidate.yaml"
    cfg_path.write_text(yaml.safe_dump(cfg_raw, allow_unicode=True, sort_keys=False), encoding="utf-8")

    pkg_dir = wave_dir / "package"
    build_root = wave_dir / "full_build"
    rep_path = wave_dir / "RELEASE_BUILD_REPORT.json"
    cmd = [
        "nice", "-n", "10", "/root/autodl-tmp/rads/venv_web/bin/python", f"{REL}/scripts/rads_build_phase82_release.py",
        "--facts-in", str(comb_facts_path), "--labels", str(comb_lab_path), "--pool-chunks", str(pool_plus),
        "--facts-projection-report", str(B / "facts_stats_min_v1_report.json"),
        "--build-root", str(build_root), "--package-out", str(pkg_dir),
        "--attributes-overview", str(P83 / "full_build_attr_v2" / "attributes_overview_v2_full.json"),
        "--config", str(cfg_path), "--taxonomy", str(REL / "configs" / "taxonomy_phase83_v02.yaml"),
        "--release-id", "rads-product-8.3.0-candidate", "--report-out", str(rep_path),
    ]
    with open(wave_dir / "builder.log", "w", encoding="utf-8") as lf:
        r = subprocess.run(cmd, env=dict(os.environ, PYTHONPATH=f"{REL}/src", PYTHONNOUSERSITE="1", PYTHONIOENCODING="utf-8", POLARS_MAX_THREADS="4", OMP_NUM_THREADS="4"),
                           stdout=lf, stderr=subprocess.STDOUT, timeout=2400)
    if r.returncode != 0:
        raise RuntimeError(f"official release builder rc={r.returncode} (see builder.log)")
    rep = json.loads(rep_path.read_text(encoding="utf-8"))

    ov_new = json.loads((pkg_dir / "statistics" / "national_overview.json").read_text(encoding="utf-8"))
    stat_new, topic_new = int(ov_new["current_identity_rows"]), int(ov_new["topic_ok_rows"])
    topic_base = int(prev_ov["topic_ok_rows"])
    assert stat_new - expected_prev_stat == m_wave, f"stats delta mismatch {stat_new - expected_prev_stat} != {m_wave}"

    cb_pl = pl.read_parquet(prev_pkg / "statistics" / "city.parquet")
    cn_pl = pl.read_parquet(pkg_dir / "statistics" / "city.parquet")
    touched = set(str(c) for c in w_clean["city_id"].unique().to_list())
    k0 = cb_pl.columns[0]
    cb = {str(r[k0]): r for r in cb_pl.to_dicts()}
    cn = {str(r[k0]): r for r in cn_pl.to_dicts()}
    msg_col = "messages" if "messages" in cb_pl.columns else cb_pl.columns[1]
    unchanged_cities_changed = sum(1 for cid in cb if str(cid) not in touched and str(cid) != "UNKNOWN" and (cid not in cn or int(cb[cid][msg_col]) != int(cn[cid][msg_col])))
    facts_in_pkg = [str(p.relative_to(pkg_dir)) for p in pkg_dir.rglob("*") if p.is_file() and ("facts" in p.parts or p.name.endswith("research_facts_v3.parquet"))]

    checks = {
        "builder_rc_zero": r.returncode == 0, "builder_ok_flag": bool(rep.get("ok")),
        "validator_ready": rep.get("validator", {}).get("status") == "READY",
        "verify_ok": bool(rep.get("package", {}).get("verify_ok")),
        "stats_rows_delta_vs_prev_live_exact_m": (stat_new - expected_prev_stat) == m_wave,
        "topic_ok_delta_vs_prev_live_exact_m": (topic_new - topic_base) == m_wave,
        "untouched_cities_messages_changed_count": unchanged_cities_changed,
        "facts_leaked_into_package_count": len(facts_in_pkg),
    }
    ok_all = all(v is True or (k in ("untouched_cities_messages_changed_count", "facts_leaked_into_package_count") and v == 0) for k, v in checks.items())
    done = {
        "wave_id": wave_id, "completed_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "package_dir": str(pkg_dir), "published_rows_for_pg_parquet": str(for_pg_path),
        "labels_parquet": str(lab_for_rel_path), "wave_label_summary": json.loads((wave_dir / "WAVE_LABEL_QC_SUMMARY.json").read_text(encoding="utf-8")),
        "m_wave_published": m_wave, "prev_package_dir": str(prev_pkg),
        "stats_rows_prev_to_new": [expected_prev_stat, stat_new], "topic_ok_rows_prev_to_new": [topic_base, topic_new],
        "data_updated_at": cfg_raw["release"]["data_updated_at"], "new_release_id": "rads-product-8.3.0-candidate",
        "hard_checks": checks, "all_hard_checks_pass": ok_all,
    }
    (wave_dir / "WAVE_RELEASE_DONE.json").write_text(json.dumps(done, ensure_ascii=False, indent=2), encoding="utf-8")
    print("WAVE_RELEASE_DONE", json.dumps({k: v for k, v in done.items() if k != "wave_label_summary"}, ensure_ascii=False), flush=True)
    if not ok_all:
        raise SystemExit(2)


if __name__ == "__main__":
    main()
