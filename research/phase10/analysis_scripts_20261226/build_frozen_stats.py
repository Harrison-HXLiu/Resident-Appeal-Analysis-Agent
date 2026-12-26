"""Build single immutable frozen_stats.json for all Phase 10 Excel annexes and DOCX reports (12-26).

Combines:
- Unified frozen live+release pack (sha256 verified b05f3e02...) with single BEGIN tx and single fixed release_dir;
- s04 frozen historical static summary + monthly CSV cross-checks (cm_b, cm_r, cy_b, cy_r);
- V2 high-confidence dedupe audit outputs (d03);
- 45-unit geo assignment and 289/extended candidate summaries (d04);
- People v2 verified sample three-view status (24 isolated sample rows);
- Pre-2026 backlog cleanup audit JSON;
- Six-dim V9 independent candidate hard-gate report (d05).

All downstream reports & Excel scripts read ONLY frozen_stats.json (plus static historical CSV/JSON audit files
already covered by recorded hashes) for live/release/2026/V2/geo/People/sixdim numbers.
"""
import hashlib
import json
import os
import time

import pandas as pd

ROOT = r"E:\居民政治诉求分析AGENT"
WORK = os.path.join(ROOT, r"02_ACTIVE\phase10_2026_research")
REF = os.path.join(WORK, "data_ref")
OUT = os.path.join(WORK, "outputs")
TDIR = os.path.join(OUT, "tables")


def lj(p):
    return json.load(open(p, encoding="utf-8"))


def sha256_file(p):
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


unified_p = os.path.join(REF, "p10_unified_frozen_pack.json")
unified = lj(unified_p)
unified_sha = sha256_file(unified_p)
expected_sidecar = open(os.path.join(REF, "p10_unified_frozen_pack.json.sha256"), encoding="ascii").read().strip()
assert unified_sha == expected_sidecar, f"unified pack sha256 mismatch vs sidecar: {unified_sha} != {expected_sidecar}"

pack = unified["pack"]
acc = unified["acc"]
s04 = lj(os.path.join(OUT, "s04_summary.json"))
s5c = lj(os.path.join(OUT, "s05c_2026_sensitivity.json"))

cm_b = pd.read_csv(os.path.join(TDIR, "03_city_month_baseline.csv"), dtype={"城市ID": str})
cm_r = pd.read_csv(os.path.join(TDIR, "03b_city_month_dedup_rep.csv"), dtype={"城市ID": str})
cy_b = pd.read_csv(os.path.join(TDIR, "02_city_year_baseline.csv"), dtype={"城市ID": str})
cy_r = pd.read_csv(os.path.join(TDIR, "02b_city_year_dedup_rep.csv"), dtype={"城市ID": str})

months = [f"2026-{i:02d}" for i in range(1, 13)]


def month_sums(df):
    out = {}
    for m in months:
        out[m] = int(df[m].sum()) if m in df.columns else 0
    return out


hist_289_2026_m = month_sums(cm_b)
hist_289_dedup_2026_m = month_sums(cm_r)
assert sum(hist_289_2026_m.values()) == int(cy_b["2026"].sum()) == int(s04["national_2026_elig_eff_rows_in_289"]) == 173219
assert sum(hist_289_dedup_2026_m.values()) == int(cy_r["2026"].sum()) == 125573

m15_2026 = sum(hist_289_2026_m[m] for m in months[:5])
m15_2025 = int(sum(cm_b[m].sum() for m in [f"2025-{i:02d}" for i in range(1, 6)]))
y2025_total = int(sum(cm_b[c].sum() for c in cm_b.columns if str(c).startswith("2025-")))
assert m15_2026 == int(s04["national_2026_m15_elig_eff_in_289"]) == 169369
assert m15_2025 == int(s04["national_2025_m15_elig_eff_in_289"]) == 116887
assert y2025_total == 320128

nat_2026_289 = int(s04["national_2026_elig_eff_rows_in_289"])
m15_share_2026_pct = round(100.0 * m15_2026 / nat_2026_289, 2)
m15_share_2025_pct = round(100.0 * m15_2025 / y2025_total, 2)
yoy_m15_pct = round((m15_2026 / m15_2025 - 1.0) * 100.0, 2)
yoy_full_vs_2025_pct = round((nat_2026_289 / y2025_total - 1.0) * 100.0, 2)
same_win_2025 = int(s04["national_2025_same_win_elig_eff_in_289"])
yoy_same_win_pct = round((nat_2026_289 / same_win_2025 - 1.0) * 100.0, 2)

# Sanya shares in dedup calibers
sanya_cy_r_2026 = int(cy_r.loc[cy_r["城市名称"] == "三亚市", "2026"].iloc[0])
sanya_cy_r_share_pct = round(100.0 * sanya_cy_r_2026 / sum(hist_289_dedup_2026_m.values()), 2)
sanya_v2_shares = lj(os.path.join(REF, "v2_sanya_2026_shares.json"))

# V2 monthly dicts from d03 CSVs
v2_nm = pd.read_csv(os.path.join(REF, "dedupe_v2_report", "v2_national_month_2026_before_after.csv"), dtype={"ym": str})
v2_m_all = {m: 0 for m in months}
v2_m_all_rep = {m: 0 for m in months}
for _, r in v2_nm.iterrows():
    ym = str(r.iloc[0])
    if ym in v2_m_all:
        v2_m_all[ym] = int(r["raw_rows"])
        v2_m_all_rep[ym] = int(r["v2_rep_rows"])
assert sum(v2_m_all.values()) == 178313
assert sum(v2_m_all_rep.values()) == 133253

v2_e_nm = pd.read_csv(os.path.join(REF, "dedupe_v2_report", "v2_month_2026_in289_elig_before_after.csv"), dtype={"ym": str})
v2_m_289e_rep = {m: 0 for m in months}
for _, r in v2_e_nm.iterrows():
    ym = str(r.iloc[0])
    if ym in v2_m_289e_rep:
        v2_m_289e_rep[ym] = int(r["v2_rep_elig_289"])

v2_fast = lj(os.path.join(REF, "dedupe_v2_report", "v2_fast_audit_summary.json"))
geo_sum = lj(os.path.join(REF, "geo_candidates_v2", "geo_candidates_v2_summary.json"))
peo_v2 = lj(os.path.join(REF, "people_views_v2_status.json"))
cleanup_sum = lj(os.path.join(REF, "p10_cleanup_pre2026_backlog_20261226.json"))
sixdim_v9 = lj(os.path.join(REF, "sixdim_v9_candidate", "sixdim_v9_hard_gate_report.json"))

# Cross-consistency assertions inside frozen_stats
assert acc["canonical_rows_total"] == pack["rolling_canonical_2026_breakdown"]["canonical_total_now"] == int(pack["manifest_latest"]["canonical_unique_rows"])
assert sum(v["rows"] for v in acc["2026_by_bloodline_detail"].values()) == int(pack["rolling_canonical_2026_breakdown"]["canonical_post_date_in_2026_rows"])
assert pack["date_window_caliber"]["end_bj"] == time.strftime("%Y-%m-%d", time.gmtime(time.time() + 8 * 3600))

fs = {
    "frozen_stats_version": "phase10-frozen-stats-2026-12-26-v2-unified",
    "frozen_created_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
    "cutoff_utc": pack["collected_at_utc"],
    "release_manifest_built_at_utc": acc["manifest_built_at_utc"],
    "release_dir": acc["release_dir"],
    "date_window_caliber": pack["date_window_caliber"],
    "provenance_sha256": {
        "p10_unified_frozen_pack_json": unified_sha,
        "canonical_release_parquet_remote_sha256": unified["canonical_parquet_sha256"],
    },
    "pack": pack,
    "acc": acc,
    "hist": {
        "s04": s04,
        "hist_289_2026_by_month": hist_289_2026_m,
        "hist_289_dedup_2026_by_month": hist_289_dedup_2026_m,
        "hist_289_2026_m15": m15_2026,
        "hist_289_2025_m15": m15_2025,
        "hist_289_2025_total": y2025_total,
        "hist_289_2025_same_win": same_win_2025,
        "hist_289_2026_m15_share_of_2026_pct": m15_share_2026_pct,
        "hist_289_2025_m15_share_of_2025_pct": m15_share_2025_pct,
        "hist_289_yoy_m15_pct": yoy_m15_pct,
        "hist_289_yoy_2026_vs_2025_full_pct": yoy_full_vs_2025_pct,
        "hist_289_yoy_2026_vs_2025_same_win_pct": yoy_same_win_pct,
        "s05c_national_2026_rows_dedup_elig": int(s5c["national_2026_rows_dedup_elig"]),
        "cy_r_289_dedup_2026_total": sum(hist_289_dedup_2026_m.values()),
        "sanya_cy_r_dedup_2026": sanya_cy_r_2026,
        "sanya_cy_r_share_pct": sanya_cy_r_share_pct,
        "s03_identity_year_2026_all": int(s04["national_2026_elig_eff_rows_all_incl_unknown"]) + 793,
    },
    "s03_reaudit_and_v2": {
        "summary": v2_fast,
        "v2_month_2026_all_raw": v2_m_all,
        "v2_month_2026_all_rep": v2_m_all_rep,
        "v2_month_2026_in289_elig_rep": v2_m_289e_rep,
        "v2_rep_2026_all_sum": sum(v2_m_all_rep.values()),
        "v2_rep_2026_in289_elig_sum": sum(v2_m_289e_rep.values()),
        "sanya_v2_2026_shares": sanya_v2_shares,
        "note_on_s04_178313": "全库身份层有效year=2026为178,313（含未通过statistics_eligible但有效日期的记录）；全口径统计资格year=2026为177,520（s04值）；289内统计资格year=2026为173,219。裸post_date前缀2026为178,397，多出的84条为year=-1的未来/无效年份标记记录。三层严格分开使用。",
    },
    "geo_candidates": geo_sum,
    "people_v2_samples": peo_v2,
    "backlog_cleanup": cleanup_sum,
    "sixdim_v9_candidate": sixdim_v9,
}

# Final hard reconciliation assertions before write
assert fs["s03_reaudit_and_v2"]["v2_rep_2026_all_sum"] == v2_fast["national_2026"]["y2026_v2_rep_rows"] == 133253
assert fs["s03_reaudit_and_v2"]["v2_rep_2026_in289_elig_sum"] == v2_fast["national_2026"]["in_289_elig_2026_v2_rep"] == 129223
assert geo_sum["partitions_conservation"]["sum_A_B_C_identity_rows"] == 4582548
assert geo_sum["partitions_conservation"]["sum_A_B_C_v2_rep_rows"] == 2667222
assert peo_v2["conservation_and_cross_source_dedupe"]["conservation_sum_input_equals_joint_plus_bridge"] is True
assert sixdim_v9["hard_gates_all_zero"] is True

out_p = os.path.join(REF, "frozen_stats.json")
tmp = out_p + ".tmp"
with open(tmp, "w", encoding="utf-8") as f:
    json.dump(fs, f, ensure_ascii=False, indent=2)
os.replace(tmp, out_p)
fs_sha = sha256_file(out_p)

manifest = {
    "frozen_stats_path": out_p,
    "frozen_stats_sha256": fs_sha,
    "frozen_created_utc": fs["frozen_created_utc"],
    "cutoff_utc": fs["cutoff_utc"],
    "cutoff_bj": __import__("report_data").utc_to_bj(fs["cutoff_utc"]) if False else None,
    "release_manifest_built_at_utc": fs["release_manifest_built_at_utc"],
    "release_dir": fs["release_dir"],
    "unified_pack_sha256": unified_sha,
}
from datetime import datetime, timezone, timedelta
manifest["cutoff_bj"] = datetime.fromisoformat(fs["cutoff_utc"].replace("Z", "+00:00")).astimezone(timezone(timedelta(hours=8))).strftime("%Y-%m-%d %H:%M:%S")
with open(os.path.join(OUT, "frozen_stats_manifest.json"), "w", encoding="utf-8") as f:
    json.dump(manifest, f, ensure_ascii=False, indent=2)

print("FROZEN_STATS_OK sha256=", fs_sha)
print(json.dumps({
    "cutoff_utc": fs["cutoff_utc"], "cutoff_bj": manifest["cutoff_bj"],
    "hist_2026_289": nat_2026_289, "m15_2026": m15_2026, "m15_share_pct": m15_share_2026_pct,
    "m15_2025": m15_2025, "yoy_m15_pct": yoy_m15_pct,
    "hist_289_dedup_2026": sum(hist_289_dedup_2026_m.values()), "sanya_cy_r_share": sanya_cy_r_share_pct,
    "v2_sanya_share": sanya_v2_shares["sanya_share_in_289_v2_2026_elig_pct"],
    "v2_rep_2026_all": sum(v2_m_all_rep.values()), "v2_rep_2026_289e": sum(v2_m_289e_rep.values()),
    "release_canon_total": acc["canonical_rows_total"], "release_2026": int(pack["rolling_canonical_2026_breakdown"]["canonical_post_date_in_2026_rows"]), "release_online_2026": acc["2026_online_all_origin_total_rows"],
    "live_online_clean": pack["online_pool_fresh"]["clean_nonhist_total"], "live_online_2026": pack["online_pool_fresh"]["y2026_all_caliber"], "live_online_h2": pack["online_pool_fresh"]["y2026_h2_jul_dec"],
}, ensure_ascii=False, indent=2))
