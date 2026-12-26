import os
import sys
import json
import subprocess
import pandas as pd

WORK = r"E:\居民政治诉求分析AGENT\02_ACTIVE\phase10_2026_research"
REF = os.path.join(WORK, "data_ref")
OUT = os.path.join(WORK, "outputs")
TDIR = os.path.join(OUT, "tables")
DELIV = os.path.join(WORK, "deliverables")


def load_json(p):
    return json.load(open(p, encoding="utf-8"))


def load_all(refresh_autodl=False):
    d = {}
    # Frozen snapshot contract (12-26): never fetch live mid-run; read single frozen_stats.json only.
    fs_p = os.path.join(REF, "frozen_stats.json")
    fs = load_json(fs_p)
    if False and refresh_autodl:
        py = r"D:\Anaconda_envs\PulseWeave\python.exe"
        env = dict(os.environ, PYTHONNOUSERSITE="1", PYTHONIOENCODING="utf-8")
        r1 = subprocess.run([py, "-s", "-B", os.path.join(WORK, "scripts", "rads_ssh.py"), "--run-remote-py", os.path.join(WORK, "scripts", "autodl_collect_tech_pack.py")], capture_output=True, text=True, encoding="utf-8", errors="replace", env=env, timeout=420)
        subprocess.run([py, "-s", "-B", os.path.join(WORK, "scripts", "rads_ssh.py"), "--run-remote-py", os.path.join(WORK, "scripts", "autodl_export_hosts_robots.py")], capture_output=True, text=True, encoding="utf-8", errors="replace", env=env, timeout=420)
        sys.path.insert(0, os.path.join(WORK, "scripts"))
        from rads_ssh import run_remote
        rc_p, out_p, err_p = run_remote("cat /root/autodl-tmp/p93_persistent/phase10_metrics/p10_technical_pack.json", timeout=180)
        if rc_p == 0 and out_p.strip().startswith("{"):
            open(os.path.join(REF, "p10_technical_pack.json"), "w", encoding="utf-8").write(out_p)
        rc_r, out_r, err_r = run_remote("cat /root/autodl-tmp/p93_persistent/phase10_metrics/p10_hosts_robots_now.json", timeout=180)
        if rc_r == 0 and out_r.strip():
            open(os.path.join(REF, "p10_hosts_robots_now.json"), "w", encoding="utf-8").write(out_r)
        try:
            pk_now = json.loads(out_p)
            ml = pk_now.get("manifest_latest", {})
            of = pk_now.get("online_pool_fresh", {})
            rg = pk_now.get("rate_gate_post_anchor", {})
            snap_line = {
                "collected_at_utc": pk_now.get("collected_at_utc"),
                "canonical_unique_rows": ml.get("canonical_unique_rows"),
                "canonical_2026": (pk_now.get("rolling_canonical_2026_breakdown") or {}).get("canonical_post_date_in_2026_rows"),
                "online_clean_nonhist": of.get("clean_nonhist_total"),
                "online_y2026": of.get("y2026_all_caliber"),
                "online_y2026_h2": of.get("y2026_h2_jul_dec"),
                "pc_clean": {k: v.get("clean_nonhist") for k, v in (pk_now.get("priority_cities_fresh") or {}).items()},
                "pc_y2026": {k: v.get("y2026") for k, v in (pk_now.get("priority_cities_fresh") or {}).items()},
                "rate_min_gap_s": rg.get("min_interval_s"),
                "rate_lt_12_64": rg.get("count_lt_12_64s"),
                "supervisor_running": pk_now.get("supervisor_running_count"),
            }
            with open(os.path.join(REF, "pack_snapshots_history.jsonl"), "a", encoding="utf-8") as hf:
                hf.write(json.dumps(snap_line, ensure_ascii=False) + "\n")
            # refresh monitor history jsonl as well
            rc_h, out_h, _ = run_remote("cat /root/autodl-tmp/p93_persistent/phase10_metrics/p10_metrics_history.jsonl", timeout=120)
            if rc_h == 0 and out_h.strip():
                open(os.path.join(REF, "p10_metrics_history.jsonl"), "w", encoding="utf-8").write(out_h)
        except Exception as e:
            print("snapshot history append warning:", e)

    d["pack"] = fs["pack"]
    d["acc"] = fs["acc"]
    d["acc_fixed"] = fs["acc"]
    d["frozen"] = fs
    d["hrob"] = load_json(os.path.join(REF, "p10_hosts_robots_now.json"))
    d["s04"] = fs["hist"]["s04"]
    d["s05a"] = load_json(os.path.join(OUT, "s05a_geo_unknown_sixcities.json"))
    d["s05b"] = load_json(os.path.join(OUT, "s05b_sensitivity_summary.json"))
    d["s05c"] = load_json(os.path.join(OUT, "s05c_2026_sensitivity.json"))
    d["sya"] = load_json(os.path.join(OUT, "sanya_special_10q.json"))
    d["hza"] = load_json(os.path.join(OUT, "hangzhou_special_9q.json"))
    d["excel_meta"] = load_json(os.path.join(OUT, "s06_excel_manifest.json"))

    def csv(n, dtype=None):
        return pd.read_csv(os.path.join(TDIR, n), dtype=dtype or {"城市ID": str})

    d["ov"] = csv("01_overview_289.csv")
    d["cy_b"] = csv("02_city_year_baseline.csv")
    d["cy_r"] = csv("02b_city_year_dedup_rep.csv")
    d["cm_b"] = csv("03_city_month_baseline.csv")
    d["cm_r"] = csv("03b_city_month_dedup_rep.csv")
    d["cont"] = csv("04_continuity_289.csv")
    d["conc"] = csv("05_concentration_by_year.csv", dtype={"统计口径": str})
    d["dup"] = csv("09_duplication_289.csv")
    d["geo"] = csv("08_geo_mixing_289.csv", dtype={"采集城市ID": str})
    d["q"] = csv("10_content_quality_289.csv")
    d["topic"] = csv("11_topic_structure_289.csv")
    d["pop"] = csv("06_population_match_long.csv")
    d["suit"] = csv("14_sample_suitability_289.csv")
    d["loo"] = csv("13_city_leave_one_out_impact.csv")
    d["anoms"] = csv("07_anomaly_events_all_s04.csv")
    d["four_methods"] = csv("extra_four_methods_l1_compare.csv", dtype={"一级编码": str})
    d["decomp"] = csv("extra_yearly_change_decomposition.csv")
    d["sixdim_imp"] = csv("extra_sixdim_group_impact.csv")
    d["pref337"] = pd.read_csv(os.path.join(TDIR, "extra_337_prefecture_reconciliation.csv"), dtype=str)
    d["ctrl20"] = csv("extra_control_20_cities.csv")
    return d


def utc_to_bj(iso_s):
    if not iso_s:
        return "—"
    from datetime import datetime, timezone, timedelta
    s = str(iso_s).strip().replace("Z", "+00:00")
    dt = datetime.fromisoformat(s)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    bj = dt.astimezone(timezone(timedelta(hours=8)))
    return bj.strftime("%Y-%m-%d %H:%M:%S")


def n0(v):
    if v is None:
        return "—"
    try:
        return f"{int(round(float(v))):,}"
    except Exception:
        return str(v)


def f2(v, digits=2):
    if v is None:
        return "—"
    try:
        if pd.isna(v):
            return "—"
        return f"{float(v):,.{digits}f}"
    except Exception:
        return str(v)
