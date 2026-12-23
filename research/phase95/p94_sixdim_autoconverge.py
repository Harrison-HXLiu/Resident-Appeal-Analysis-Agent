"""Phase 9.4 autonomous six-dim candidate convergence on AutoDL (offline CPU only, zero network, zero production writes).

Runs amv.assemble + exact master builder/grouping on a fixed converged V8 base pool plus new harvested official candidates.
Monotone zero-regression gate against live V7 master values ensures only pure gap-filling additions enter the candidate pool.
Caches on input fingerprint so idle cycles return in milliseconds.
"""
from __future__ import annotations

import csv
import hashlib
import importlib.util
import json
import os
import sys
import time
from pathlib import Path

import pandas as pd

VALUE_METRICS = [
    "city_size_pop_wan", "gdp_per_capita_yuan", "urban_income_yuan", "first_industry_share",
    "second_industry_share", "third_industry_share", "first_industry_value_yi", "second_industry_value_yi",
    "third_industry_value_yi", "permanent_pop_wan", "registered_pop_wan", "population_m_pct",
]
STRICT_ZERO_METRICS = [
    "city_size_pop_wan", "gdp_per_capita_yuan", "urban_income_yuan", "first_industry_share",
    "second_industry_share", "third_industry_share", "first_industry_value_yi", "second_industry_value_yi", "third_industry_value_yi",
]
POP_COLS = ["permanent_pop_wan", "registered_pop_wan", "population_m_pct"]
GAP_METRICS = [
    ("city_size_group_4", "city_size_pop_wan"),
    ("gdp_per_capita_yuan", "gdp_per_capita_year"),
    ("urban_income_yuan", "urban_income_year"),
    ("industry_structure_group", "industry_share_year"),
    ("population_structure_group", "pop_struct_year"),
]


def load_module_from_path(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, str(path))
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


def load_amv_and_grouping(engine_dir: Path):
    amv_path = engine_dir / "assemble_master_values.py"
    ev_path = engine_dir / "evidence_rules.py"
    # Ensure sibling evidence_rules resolves from engine_dir
    if str(engine_dir) not in sys.path:
        sys.path.insert(0, str(engine_dir))
    # If evidence_rules loaded from different file, load ours explicitly into sys.modules
    if "evidence_rules" in sys.modules:
        try:
            if Path(sys.modules["evidence_rules"].__file__).resolve() != ev_path.resolve():
                load_module_from_path("evidence_rules", ev_path)
        except Exception:
            load_module_from_path("evidence_rules", ev_path)
    import types
    geo_mod = load_module_from_path("p94_autoconv_geo_standalone", engine_dir / "geo_standalone.py")
    # Ensure national_agent / phase42 parent namespace exists without clobbering existing national_agent package __path__
    if "national_agent" not in sys.modules:
        na = types.ModuleType("national_agent")
        na.__path__ = []
        sys.modules["national_agent"] = na
    if "national_agent.phase42" not in sys.modules:
        ph = types.ModuleType("national_agent.phase42")
        ph.__path__ = []
        sys.modules["national_agent.phase42"] = ph
    sys.modules["national_agent.phase42.geo"] = geo_mod
    sys.modules["national_agent.phase42"].geo = geo_mod
    amv = load_module_from_path("p94_autoconv_amv", amv_path)
    grouping = load_module_from_path("p94_autoconv_grouping", engine_dir / "grouping.py")
    sys.path.insert(0, str(engine_dir))
    lm = load_module_from_path("p94_autoconv_light_master", engine_dir / "p94_sixdim_light_master.py")
    return amv, grouping, lm


def atomic_write(path: Path, text: str) -> None:
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(text, encoding="utf-8")
    os.replace(str(tmp), str(path))


def compute_violations(v7_rows: dict, m_rows: dict):
    regressions, strict_changes, pop_violations, group_violations = [], [], [], []
    for cid in v7_rows:
        for m in VALUE_METRICS:
            s0 = str(v7_rows[cid].get(m, "")).strip()
            s1 = str(m_rows[cid].get(m, "")).strip()
            if s0 != "" and s1 == "":
                regressions.append((cid, m, s0, s1))
            elif s0 != "" and s1 != "" and m in STRICT_ZERO_METRICS:
                try:
                    same = abs(float(s0) - float(s1)) <= 1e-6
                except ValueError:
                    same = (s0 == s1)
                if not same:
                    strict_changes.append((cid, m, s0, s1))
        v7_pop_empty = str(v7_rows[cid].get("population_structure_group", "")).strip() == ""
        v8_pop_filled = str(m_rows[cid].get("population_structure_group", "")).strip() != ""
        for m in POP_COLS:
            s0 = str(v7_rows[cid].get(m, "")).strip()
            s1 = str(m_rows[cid].get(m, "")).strip()
            if s0 != "" and s1 == "":
                pop_violations.append((cid, m))
                continue
            if s0 != "" and s1 != "":
                try:
                    same = abs(float(s0) - float(s1)) <= 1e-6
                except ValueError:
                    same = (s0 == s1)
                if not same and not (v7_pop_empty and v8_pop_filled):
                    pop_violations.append((cid, m))
        for gm in ("economic_group", "income_group", "industry_structure_group"):
            g0 = str(v7_rows[cid].get(gm, "")).strip()
            g1 = str(m_rows[cid].get(gm, "")).strip()
            if g0 != "" and g1 != g0:
                group_violations.append((cid, gm))
    size_chg = sum(1 for cid in v7_rows if v7_rows[cid]["city_size_pop_wan"] != m_rows[cid]["city_size_pop_wan"])
    size_grp_chg = sum(1 for cid in v7_rows if v7_rows[cid]["city_size_group_4"] != m_rows[cid]["city_size_group_4"])
    return regressions, strict_changes, pop_violations, group_violations, size_chg, size_grp_chg


def run_autoconverge_cycle(engine_dir, out_dir, harvest_json_path, force: bool = False, now: float | None = None, max_passes: int = 32) -> dict:
    t0 = time.time()
    now_f = float(now if now is not None else t0)
    now_iso = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(now_f))
    ed = Path(engine_dir)
    od = Path(out_dir)
    od.mkdir(parents=True, exist_ok=True)
    cfg = json.loads((ed / "engine_config.json").read_text(encoding="utf-8"))

    base_pool_df = pd.read_csv(ed / cfg["base_pool_csv"], dtype=str, keep_default_na=False)
    cols15 = list(base_pool_df.columns)
    v7_master_df = pd.read_csv(ed / cfg["v7_master_baseline_csv"], dtype=str, keep_default_na=False, encoding="utf-8-sig")
    v7_rows = {str(r["reporting_city_id"]): dict(r) for _, r in v7_master_df.iterrows()}
    base_master_ver = str(v7_master_df["master_version"].iloc[0]) if "master_version" in v7_master_df.columns and len(v7_master_df) else "UNKNOWN_BASELINE"

    harv_p = Path(harvest_json_path)
    harv_rows_raw = []
    if harv_p.is_file():
        hj = json.loads(harv_p.read_text(encoding="utf-8"))
        for r in hj.get("rows", []):
            d = {c: str(r.get(c, "")) for c in cols15}
            d["reference_year"] = str(int(float(d["reference_year"])))
            d["value"] = str(d["value"])
            harv_rows_raw.append(d)

    # Compute fingerprint over base pool + harvested candidate keys + rejected keys ledger
    rej_ledger_p = od / "rejected_addition_keys.json"
    rej_keys = set()
    if (ed / "initial_rejected_keys.json").is_file():
        for item in json.loads((ed / "initial_rejected_keys.json").read_text(encoding="utf-8")):
            rej_keys.add(tuple(item))
    if rej_ledger_p.is_file():
        for item in json.loads(rej_ledger_p.read_text(encoding="utf-8")):
            rej_keys.add(tuple(item))

    fp_src = json.dumps({
        "base": [tuple(r) for r in base_pool_df[cols15].itertuples(index=False, name=None)],
        "harv": sorted(set((d["city_id"], d["metric"], d["reference_year"], d["value"], d["source_url"]) for d in harv_rows_raw)),
        "rej_n": len(rej_keys),
    }, ensure_ascii=False, sort_keys=True)
    fingerprint = hashlib.sha256(fp_src.encode("utf-8")).hexdigest()[:24]

    status_p = od / "AUTOCONVERGE_STATUS.json"
    master_out_p = od / "CITY_PROFILE_289_SIX_DIM_MASTER_V1_V8_CANDIDATE.csv"
    pool_out_p = od / "pool_v8_autoconverged_latest.csv"
    if not force and status_p.is_file() and master_out_p.is_file() and pool_out_p.is_file():
        try:
            prev = json.loads(status_p.read_text(encoding="utf-8"))
            if prev.get("input_fingerprint") == fingerprint and prev.get("status") == "CONVERGED_ZERO_REGRESSION":
                out = dict(prev)
                out["last_checked_utc"] = now_iso
                out["reused_cached"] = True
                atomic_write(status_p, json.dumps(out, ensure_ascii=False, indent=2))
                return out
        except Exception:
            pass

    amv, grouping, lm = load_amv_and_grouping(ed)
    def _resolve_in(key):
        raw_p = Path(str(cfg["inputs"][key]))
        if raw_p.is_absolute():
            return raw_p
        cand = ed / raw_p
        return cand if cand.exists() else raw_p
    in_cfg = {k: _resolve_in(k) for k in ("v94", "pop22", "res", "v4shards", "gdzip")}
    base_pool_tuples = set(tuple(r) for r in base_pool_df[cols15].itertuples(index=False, name=None))

    new_cands = []
    seen_new = set()
    for d in harv_rows_raw:
        t = tuple(d[c] for c in cols15)
        k4 = (d["city_id"], d["metric"], d["reference_year"], d["value"])
        if t in base_pool_tuples or k4 in rej_keys or k4 in seen_new:
            continue
        seen_new.add(k4)
        new_cands.append(d)

    # Base pool as pandas (already ordered: hand first, v7 pool, surviving harv)
    def eval_pool(new_add_list):
        add_df = pd.DataFrame(new_add_list, columns=cols15) if new_add_list else pd.DataFrame(columns=cols15)
        pool_df = pd.concat([base_pool_df[cols15], add_df[cols15]], ignore_index=True).drop_duplicates(subset=cols15, keep="first")
        tmp_pool = od / "_autoconv_pool_eval_tmp.csv"
        pool_df.to_csv(tmp_pool, index=False, encoding="utf-8-sig")
        sim = amv.assemble(in_cfg["v94"], in_cfg["pop22"], in_cfg["res"], in_cfg["v4shards"], in_cfg["gdzip"], tmp_pool)
        by_cid, ver, csv_text, cols_o = lm.build_master_from_city_values(sim["city_values"], grouping)
        return sim, by_cid, ver, csv_text, cols_o

    active_new = list(new_cands)
    passes = 0
    for passes in range(1, max_passes + 1):
        sim, m_rows, m_ver, m_csv_text, m_cols = eval_pool(active_new)
        reg, sc, pv, gv, s_chg, sg_chg = compute_violations(v7_rows, m_rows)
        if not reg and not sc and not pv and not gv and s_chg == 0 and sg_chg == 0:
            break
        to_remove_keys = set()
        for cid, m, _, _ in reg + sc:
            to_remove_keys.add((cid, m))
        for cid, m in pv:
            # remove added perm/reg rows for that city
            to_remove_keys.add((cid, "permanent_pop_wan"))
            to_remove_keys.add((cid, "registered_pop_wan"))
            to_remove_keys.add((cid, m))
        for cid, gm in gv:
            if gm == "economic_group":
                for mm in ("gdp_yi", "permanent_pop_wan", "gdp_per_capita_yuan"):
                    to_remove_keys.add((cid, mm))
            elif gm == "income_group":
                to_remove_keys.add((cid, "urban_income_yuan"))
            else:
                for mm in ("gdp_yi", "first_industry_share", "second_industry_share", "third_industry_share",
                           "first_industry_value_yi", "second_industry_value_yi", "third_industry_value_yi"):
                    to_remove_keys.add((cid, mm))
        next_new = []
        removed_now = 0
        for d in active_new:
            k2 = (d["city_id"], d["metric"])
            k4 = (d["city_id"], d["metric"], d["reference_year"], d["value"])
            match = k2 in to_remove_keys
            if match:
                rej_keys.add(k4)
                removed_now += 1
            else:
                next_new.append(d)
        if removed_now == 0:
            # fallback remove all active_new for cities with violations
            bad_cids = set(x[0] for x in reg + sc + pv + gv)
            next_new = [d for d in active_new if d["city_id"] not in bad_cids]
            removed_now = len(active_new) - len(next_new)
        if removed_now == 0 and gv:
            # Quantile cutpoint shifts are global: dropping only the re-labeled city's own rows cannot fix them.
            # Greedy minimal leave-one-city-out removal over candidate cities contributing the affected metric family
            # so existing V8 group labels are preserved while keeping compatible gap-filling additions.
            metric_fam_by_gm = {
                "industry_structure_group": {"gdp_yi", "first_industry_share", "second_industry_share", "third_industry_share",
                                             "first_industry_value_yi", "second_industry_value_yi", "third_industry_value_yi"},
                "economic_group": {"gdp_yi", "permanent_pop_wan", "gdp_per_capita_yuan"},
                "income_group": {"urban_income_yuan"},
            }
            fam_ms = set()
            for _c, _gm in gv:
                fam_ms |= metric_fam_by_gm.get(_gm, set())
            cur_active = list(active_new)
            for _step in range(8):
                base_score = len(gv)
                cand_cids_g = sorted({d["city_id"] for d in cur_active if d["metric"] in fam_ms})[:30]
                best_try = None
                for cc_try in cand_cids_g:
                    trial_active = [d for d in cur_active if not (d["city_id"] == cc_try and d["metric"] in fam_ms)]
                    if len(trial_active) == len(cur_active):
                        continue
                    _s, _mr, _, _, _ = eval_pool(trial_active)
                    r2, s2, p2, g2, sc2, sgc2 = compute_violations(v7_rows, _mr)
                    viol_n = len(r2) + len(s2) + len(p2) + len(g2) + sc2 + sgc2
                    if viol_n < base_score and (best_try is None or viol_n < best_try[0]):
                        best_try = (viol_n, cc_try, trial_active)
                if best_try is None:
                    # Last resort: drop all candidate industry/pop metric rows of the offending family to guarantee zero label flips
                    cur_active = [d for d in cur_active if d["metric"] not in fam_ms]
                    break
                for d in cur_active:
                    if d not in best_try[2]:
                        rej_keys.add((d["city_id"], d["metric"], d["reference_year"], d["value"]))
                cur_active = best_try[2]
                gv = []  # re-evaluated on next outer pass below
                if best_try[0] == 0:
                    break
            next_new = cur_active
            removed_now = len(active_new) - len(next_new)
            if removed_now > 0:
                active_new = next_new
                sim, m_rows, m_ver, m_csv_text, m_cols = eval_pool(active_new)
                reg, sc, pv, gv, s_chg, sg_chg = compute_violations(v7_rows, m_rows)
                if not reg and not sc and not pv and not gv and s_chg == 0 and sg_chg == 0:
                    break
            continue
        if removed_now == 0:
            break
        active_new = next_new
    # Mandatory final re-evaluation and hard zero-violation gate on final active_new (covers all break paths)
    sim, m_rows, m_ver, m_csv_text, m_cols = eval_pool(active_new)
    reg, sc, pv, gv, s_chg, sg_chg = compute_violations(v7_rows, m_rows)
    if reg or sc or pv or gv or s_chg or sg_chg:
        raise RuntimeError(
            f"ACV_FINAL_ZERO_REGRESSION_ASSERT_FAILED passes={passes} reg={len(reg)} sc={len(sc)} pv={len(pv)} "
            f"gv={len(gv)} s_chg={s_chg} sg_chg={sg_chg} sample_gv={gv[:5]}"
        )

    # Persist rejected ledger bounded
    atomic_write(rej_ledger_p, json.dumps(sorted(rej_keys), ensure_ascii=False))

    # Final pool CSV (dedup 15 cols keeping first)
    add_final_df = pd.DataFrame(active_new, columns=cols15) if active_new else pd.DataFrame(columns=cols15)
    final_pool_df = pd.concat([base_pool_df[cols15], add_final_df[cols15]], ignore_index=True).drop_duplicates(subset=cols15, keep="first")
    atomic_write(pool_out_p, final_pool_df.to_csv(index=False, encoding="utf-8-sig", lineterminator="\r\n"))
    atomic_write(master_out_p, "﻿" + m_csv_text)

    gap_summary = []
    newly_filled = []
    for m, ycol in GAP_METRICS:
        n0 = sum(1 for r in v7_rows.values() if str(r.get(m, "")).strip() != "")
        n1 = sum(1 for r in m_rows.values() if str(r.get(m, "")).strip() != "")
        gap_summary.append({"metric": m, "v7_missing": 289 - n0, "v8_missing": 289 - n1, "gap_reduction": n1 - n0})
    for cid in sorted(v7_rows):
        for m, ycol in GAP_METRICS:
            s0 = str(v7_rows[cid].get(m, "")).strip()
            s1 = str(m_rows[cid].get(m, "")).strip()
            if s0 == "" and s1 != "":
                newly_filled.append({"cid": cid, "city_name": m_rows[cid].get("city_name"), "metric": m, "value": s1, "year": m_rows[cid].get(ycol)})

    complete_v7 = sum(1 for r in v7_rows.values() if all(str(r.get(m, "")).strip() != "" for m, _ in GAP_METRICS))
    complete_v8 = sum(1 for r in m_rows.values() if all(str(r.get(m, "")).strip() != "" for m, _ in GAP_METRICS))

    out = {
        "status": "CONVERGED_ZERO_REGRESSION",
        "generated_at_utc": now_iso,
        "duration_s": round(time.time() - t0, 2),
        "network_io_performed": False,
        "deployed_to_production": False,
        "reused_cached": False,
        "input_fingerprint": fingerprint,
        "passes": passes,
        "v7_master_version": base_master_ver,
        "baseline_master_version": base_master_ver,
        "candidate_master_version": m_ver,
        "hard_gates": {
            "value_metrics_regressions": len(reg), "strict_existing_changes": len(sc), "pop_violations": len(pv),
            "group_label_violations": len(gv), "city_size_changed": s_chg, "city_size_group_4_changed": sg_chg,
        },
        "six_dim_all_complete_cities_v7": complete_v7,
        "six_dim_all_complete_cities_v8": complete_v8,
        "gap_summary": gap_summary,
        "newly_filled_details": newly_filled,
        "pool_base_rows": len(base_pool_df),
        "autoconv_extra_surviving_new_rows": len(active_new),
        "pool_total_rows": len(final_pool_df),
        "outputs": {
            "master_candidate_csv": str(master_out_p),
            "pool_csv": str(pool_out_p),
        },
    }
    atomic_write(status_p, json.dumps(out, ensure_ascii=False, indent=2))
    return out
