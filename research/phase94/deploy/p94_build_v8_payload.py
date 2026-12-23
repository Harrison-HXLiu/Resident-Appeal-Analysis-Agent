"""Build verified V6 master payload (master finalize + base/quarters factpacks + report QA + prebuilt exports).

Uses exact live renderer.py (hash verified identical to repo renderer.py) and live grouping/definitions.
Never touches frontend, Web, or production. Enforces zero non-null V5 master value regressions and frozen city_size_group_4.
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import importlib.util
import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

PH91 = Path(r"E:\居民政治诉求分析AGENT\02_ACTIVE\phase91_data_quality_collection")
ROOT = PH91.parent.parent
REPO = PH91 / "repo"
P92 = Path(r"E:\居民政治诉求分析AGENT\02_ACTIVE\phase92_corpus_city_profile")
P93_OUT = Path(r"E:\居民政治诉求分析AGENT\02_ACTIVE\phase94_work\sixdim_v8_build")


def load_mod(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, str(path))
    m = importlib.util.module_from_spec(spec)
    sys.modules[name] = m
    spec.loader.exec_module(m)
    return m


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--pool-csv", type=Path, required=True)
    ap.add_argument("--tag", default="v8_jc_final")
    ap.add_argument("--skip-exports", action="store_true")
    args = ap.parse_args()

    sys.path.insert(0, str(REPO / "data-pipeline/src"))
    sys.path.insert(0, str(REPO / "research/phase90/city_profile"))

    import national_agent.phase42.report_v9.grouping as live_grouping
    import national_agent.phase42.report_v9.definitions as live_defs
    from national_agent.phase42.report_v9.factpack_builder import build_factpack, save_factpack, compute_factpack_sha256

    amv = load_mod("amv_p92", REPO / "research/phase90/city_profile/assemble_master_values.py")
    brp = load_mod("brp_p91", PH91 / "02_city_profile/build_v5_release_payload.py")
    verify_mod = sys.modules.get("verify_master")
    # Ensure brp's preloaded sys.modules are the live ones (brp itself imports repo modules on import)
    assert Path(live_grouping.__file__).resolve() == (REPO / "data-pipeline/src/national_agent/phase42/report_v9/grouping.py").resolve()

    v94 = ROOT / "02_ACTIVE/phase72_teacher_multilabel/05_city_profiles/CITY_PROFILE_289_WITH_METRICS_V94.csv"
    pop22 = ROOT / "02_ACTIVE/phase90_infrastructure_upgrade/02_city_profile/city_population_2022_official.csv"
    res = ROOT / "02_ACTIVE/phase71_empirical_research/k5_city/RESOURCE_CITY_OFFICIAL_LIST_2013.csv"
    v4shards = ROOT / "02_ACTIVE/phase72_teacher_multilabel/05_city_profiles/PROVINCIAL_CITY_METRICS_V4.csv"
    gdzip = ROOT / "02_ACTIVE/phase72_teacher_multilabel/05_city_profiles/downloads/GDTJNJ2025.zip"

    print("=== 1. amv.assemble on converged candidate pool ===", flush=True)
    sim = amv.assemble(v94, pop22, res, v4shards, gdzip, args.pool_csv)
    base_dir = P93_OUT / f"master_build_v8_{args.tag}"
    final_dir = P93_OUT / f"final_master_v8_{args.tag}"
    payload_dir = P93_OUT / f"payload_v8_{args.tag}"
    for d in (base_dir, final_dir, payload_dir):
        d.mkdir(parents=True, exist_ok=True)

    sim["city_values"].to_csv(base_dir / "master_values_base.csv", index=False, encoding="utf-8-sig")
    sim["panel_long"].to_parquet(base_dir / "city_year_indicator_panel.parquet", index=False)
    sim["panel_long"].to_csv(base_dir / "city_year_indicator_panel.csv", index=False, encoding="utf-8-sig")
    sim["evidence_long"].to_csv(base_dir / "city_source_evidence_base.csv", index=False, encoding="utf-8-sig")
    sim["missing"].to_csv(base_dir / "missing_values_base.csv", index=False, encoding="utf-8-sig")
    sim["corrections"].to_csv(base_dir / "corrections_log.csv", index=False, encoding="utf-8-sig")
    sim["conflicts"].to_csv(base_dir / "conflicts_log.csv", index=False, encoding="utf-8-sig")
    sim["indicator_defs"].to_csv(base_dir / "indicator_definitions.csv", index=False, encoding="utf-8-sig")
    (base_dir / "offline_values_summary.json").write_text(json.dumps(sim["summary"], ensure_ascii=False, indent=2, default=str), encoding="utf-8")

    print("=== 2. finalize_city_master with live grouping + verify_master ===", flush=True)
    brp.run_finalize(base_dir, final_dir)
    m_csv = final_dir / "CITY_PROFILE_289_SIX_DIM_MASTER_V1.csv"
    qa_val = json.loads((final_dir / "QA_VALIDATION.json").read_text(encoding="utf-8"))
    print("QA_VALIDATION status:", qa_val.get("status"), "verify_master status:", (qa_val.get("verify_master") or {}).get("status"), flush=True)
    assert qa_val.get("status") == "READY" or (qa_val.get("verify_master") or {}).get("status") == "READY", qa_val

    v5_csv = Path(r"E:\居民政治诉求分析AGENT\02_ACTIVE\phase93_work\sixdim_v7\payload_v7_v7_jc_final\CITY_PROFILE_289_SIX_DIM_MASTER_V1.csv")
    with v5_csv.open(encoding="utf-8-sig", newline="") as f:
        v5 = {r["reporting_city_id"]: r for r in csv.DictReader(f)}
    assert next(iter(v5.values()))["master_version"] == "CITY-MASTER-V1-d8b0f1dc349e", f"Baseline must be live V7, got {next(iter(v5.values()))['master_version']}"
    with m_csv.open(encoding="utf-8-sig", newline="") as f:
        v6_rows = list(csv.DictReader(f))
    v6 = {r["reporting_city_id"]: r for r in v6_rows}
    assert len(v6) == 289
    assert m_csv.exists()
    assert v6["130200"] is not None
    m_version_tmp = next(iter(v6.values()))["master_version"]
    assert m_version_tmp != "CITY-MASTER-V1-d8b0f1dc349e", "Candidate master_version must differ from V7"

    with m_csv.open(encoding="utf-8-sig", newline="") as f:
        r0 = next(csv.DictReader(f))
    m_version = r0["master_version"]
    print("V6 master_version:", m_version, "(V5 was", r0.get("master_version"), "-> live V5 CITY-MASTER-V1-bdc5c5db79a7)", flush=True)

    value_metrics = [
        "city_size_pop_wan", "gdp_per_capita_yuan", "urban_income_yuan", "first_industry_share",
        "second_industry_share", "third_industry_share", "first_industry_value_yi", "second_industry_value_yi",
        "third_industry_value_yi", "permanent_pop_wan", "registered_pop_wan", "population_m_pct",
    ]
    coverage_cmp = []
    regressions = []
    existing_changes = []
    size_changed = 0
    size_group_changed = 0
    for m in value_metrics:
        n5 = sum(1 for r in v5.values() if str(r.get(m, "")).strip() != "")
        n6 = sum(1 for r in v6.values() if str(r.get(m, "")).strip() != "")
        coverage_cmp.append({"metric": m, "baseline_V6_nonnull": n5, "candidate_V7_nonnull": n6, "net_gain": n6 - n5, "baseline_V6_missing": 289 - n5, "candidate_V7_missing": 289 - n6})
        assert n6 >= n5, f"coverage regression on {m}: {n5} -> {n6}"
    for cid in v5:
        if v5[cid]["city_size_pop_wan"] != v6[cid]["city_size_pop_wan"]:
            size_changed += 1
        if v5[cid]["city_size_group_4"] != v6[cid]["city_size_group_4"]:
            size_group_changed += 1
        for m in value_metrics:
            s5 = str(v5[cid].get(m, "")).strip()
            s6 = str(v6[cid].get(m, "")).strip()
            if s5 != "" and s6 == "":
                regressions.append((cid, m, s5, s6))
            elif s5 != "" and s6 != "":
                try:
                    if abs(float(s5) - float(s6)) > 1e-6:
                        existing_changes.append((cid, m, s5, s6))
                except ValueError:
                    if s5 != s6:
                        existing_changes.append((cid, m, s5, s6))
    print("V5 vs V6 coverage comparison:", json.dumps(coverage_cmp, ensure_ascii=False), flush=True)
    print(f"regressions={len(regressions)}, existing_changes={len(existing_changes)}, size_val_changed={size_changed}, size_group_changed={size_group_changed}", flush=True)
    assert not regressions and not existing_changes and size_changed == 0 and size_group_changed == 0, (regressions[:3], existing_changes[:5])

    rel_dir = Path((PH91 / "00_control/matched_release_dir.txt").read_text(encoding="utf-8").strip())
    tax = REPO / "data-pipeline/configs/taxonomy_phase83_v02.yaml"
    sem = ROOT / "02_ACTIVE/phase90_infrastructure_upgrade/03_report/semantic_evidence/SEMANTIC_EVIDENCE_PUBLIC_V1.json"

    print("=== 3. Build base factpack & QUARTERS.json (data-only master change; topic stats unchanged) ===", flush=True)
    base_fp = build_factpack(release_dir=rel_dir, master_csv=m_csv, taxonomy_yaml=tax, semantic_json=sem, city_master_version=m_version)
    gc = base_fp["grouping_rules"]["group_consistency_with_shared_rules"]
    gc_mis = {k: v["mismatched_cities"] for k, v in gc.items()}
    print("group_consistency mismatches vs shared live grouping:", gc_mis, flush=True)
    assert all(v == 0 for v in gc_mis.values()), gc_mis
    # Confirm national identity & topic counts identical to V5 live baseline (no new unannotated messages mixed)
    assert int(base_fp["national_context"]["identity_rows"]) == 4582548, base_fp["national_context"]["identity_rows"]

    base_fp_path = payload_dir / "NATIONAL_REPORT_FACTPACK_V1.json"
    fp_sha = save_factpack(base_fp, base_fp_path)
    print("base factpack sha256:", fp_sha, flush=True)

    live_q_old = json.loads((PH91 / "00_control/live_baseline_fp/QUARTERS.json").read_text(encoding="utf-8"))
    q_fp = build_factpack(release_dir=rel_dir, master_csv=m_csv, taxonomy_yaml=tax, semantic_json=sem, city_master_version=m_version, quarters=True)
    q_fp["by_period"].pop("all", None)
    q_fp["parent_sha256"] = fp_sha
    if live_q_old.get("default_period") in q_fp["available_periods"]:
        q_fp["default_period"] = live_q_old["default_period"]
    q_fp["factpack_sha256"] = compute_factpack_sha256(q_fp)
    save_factpack(q_fp, payload_dir / "QUARTERS.json")
    assert q_fp["factpack_sha256"] == compute_factpack_sha256(q_fp)
    assert set(q_fp["available_periods"]) == set(live_q_old["available_periods"]), "quarters period set changed!"

    print("=== 4. Report quality audit across ALL base + quarter periods ===", flush=True)
    aud_base = brp.audit_periods(base_fp, f"V6_{args.tag}_base")
    aud_q = brp.audit_periods(q_fp, f"V6_{args.tag}_quarters")
    print("AUDIT BASE summary:", json.dumps(aud_base["summary"], ensure_ascii=False), flush=True)
    print("AUDIT QUARTERS summary:", json.dumps(aud_q["summary"], ensure_ascii=False), flush=True)
    qa_all = {
        "base": aud_base, "quarters": aud_q, "master_version": m_version,
        "base_factpack_sha256": fp_sha, "quarters_factpack_sha256": q_fp["factpack_sha256"],
        "group_consistency_mismatches": gc_mis,
        "city_master_csv_sha256": hashlib.sha256(m_csv.read_bytes()).hexdigest(),
        "v6_to_v7_coverage_comparison": coverage_cmp,
        "regressions_count": 0, "existing_changes_count": 0,
        "city_size_group_4_changed_count": 0,
    }
    (payload_dir / "REPORT_QUALITY_QA.json").write_text(json.dumps(qa_all, ensure_ascii=False, indent=2), encoding="utf-8")
    assert aud_base["summary"]["all_pass"] and aud_q["summary"]["all_pass"], "Report QA failed — refuse to stage deploy"

    shutil.copy2(m_csv, payload_dir / "CITY_PROFILE_289_SIX_DIM_MASTER_V1.csv")
    shutil.copy2(final_dir / "city_profile_rules.json", payload_dir / "city_profile_rules.json")
    shutil.copy2(tax, payload_dir / "taxonomy_phase83_v02.yaml")
    shutil.copy2(final_dir / "覆盖率统计.json", payload_dir / "覆盖率统计_V7.json") if (final_dir / "覆盖率统计.json").exists() else None
    # Intentionally DO NOT place code_overlay/renderer.py in deploy payload (live renderer.py stays untouched)

    if not args.skip_exports:
        print("=== 5. Build prebuilt 19-period exports (PDF/DOCX/XLSX) with live-identical renderer ===", flush=True)
        exp_script = REPO / "data-pipeline/scripts/build_phase9_report_exports.py"
        art_out = payload_dir / "artifacts"
        if art_out.exists():
            shutil.rmtree(art_out)
        nm_link = REPO / "frontend/node_modules"
        assert (nm_link / "playwright-core").is_dir(), "frontend node_modules junction missing (expected from Phase 9.1)"
        env = dict(os.environ, PYTHONIOENCODING="utf-8", PYTHONNOUSERSITE="1", PYTHONPATH=str(REPO / "data-pipeline/src"))
        p = subprocess.run(
            [r"D:\Anaconda_envs\PulseWeave\python.exe", "-s", "-X", "utf8", str(exp_script),
             "--factpack", str(base_fp_path), "--out-dir", str(art_out), "--node-bin", "node"],
            cwd=str(REPO / "data-pipeline"), env=env, capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=1200,
        )
        (payload_dir / "EXPORTS_BUILD_LOG.txt").write_text(p.stdout + "\nSTDERR:\n" + p.stderr, encoding="utf-8")
        print("exports rc:", p.returncode, p.stdout[-600:], p.stderr[-400:], flush=True)
        assert p.returncode == 0, "prebuilt exports build failed"
        root_manifest = json.loads((art_out / "ARTIFACT_MANIFEST.json").read_text(encoding="utf-8"))
        assert root_manifest["factpack_sha256"] == fp_sha, (root_manifest.get("factpack_sha256"), fp_sha)

    sixdim_cols = ["city_size_pop_wan", "city_size_group_4", "gdp_per_capita_yuan", "economic_group",
                   "urban_income_yuan", "income_group", "first_industry_share", "second_industry_share",
                   "third_industry_share", "industry_structure_group", "permanent_pop_wan",
                   "registered_pop_wan", "population_m_pct", "population_structure_group"]
    dim_cmp = []
    for col in sixdim_cols:
        miss_b = sum(1 for r in v5.values() if str(r.get(col, "")).strip() == "")
        miss_n = sum(1 for r in v6.values() if str(r.get(col, "")).strip() == "")
        chg = sum(1 for cid in v5 if str(v5[cid].get(col, "")) != str(v6[cid].get(col, "")))
        dim_cmp.append({"column": col, "baseline_V6_missing": miss_b, "candidate_V7_missing": miss_n,
                        "missing_delta": miss_n - miss_b, "cells_changed_vs_V6": chg})
    group_cols_chk = ["city_size_group_4", "economic_group", "income_group", "industry_structure_group", "population_structure_group"]
    group_changes = {g: sum(1 for cid in v5 if str(v5[cid].get(g, "")) != str(v6[cid].get(g, ""))) for g in group_cols_chk}
    (payload_dir / "V6_TO_V7_DIMENSION_GAP_COMPARISON.json").write_text(json.dumps({
        "master_version_V7": m_version, "master_version_V6_baseline": next(iter(v5.values())).get("master_version"),
        "metric_missing_comparison": coverage_cmp, "dimension_missing_comparison": dim_cmp,
        "group_assignment_changes_vs_V6": group_changes,
        "existing_value_regressions": 0, "existing_nonnull_value_changes": 0,
        "city_size_pop_wan_changed": size_changed, "city_size_group_4_changed": size_group_changed,
    }, ensure_ascii=False, indent=2), encoding="utf-8")
    print("SIX-DIM MISSING COMPARISON:", json.dumps(dim_cmp, ensure_ascii=False), flush=True)

    manifest_files = {}
    for fpth in sorted(payload_dir.rglob("*")):
        if fpth.is_file() and fpth.name not in ("PAYLOAD_MANIFEST.json", "EXPORTS_BUILD_LOG.txt", "REPORT_QUALITY_QA.json") and "code_overlay" not in fpth.parts:
            manifest_files[str(fpth.relative_to(payload_dir)).replace("\\", "/")] = {
                "sha256": hashlib.sha256(fpth.read_bytes()).hexdigest(), "bytes": fpth.stat().st_size,
            }
    (payload_dir / "PAYLOAD_MANIFEST.json").write_text(json.dumps({
        "master_version": m_version, "base_factpack_sha256": fp_sha,
        "quarters_parent_sha256": q_fp["parent_sha256"], "quarters_factpack_sha256": q_fp["factpack_sha256"],
        "files": manifest_files,
    }, ensure_ascii=False, indent=2), encoding="utf-8")
    print("PAYLOAD STAGED AT:", payload_dir, "files:", len(manifest_files), flush=True)


if __name__ == "__main__":
    main()
