"""Unified frozen snapshot orchestrator (run on AutoDL).

Guarantees:
- ONE immutable release_dir frozen once from MANIFEST_LATEST.json (saved to a frozen manifest copy used by BOTH acc and pack).
- acc computed by p10_candidate_pack_acceptance on that exact frozen release_dir.
- pack SQLite metrics computed inside ONE explicit BEGIN read-only transaction (autodl_collect_tech_pack.py).
- Hard cross-assertions between acc and pack (totals, 2026 totals, monthly sums, bloodline sums, date buckets).
- Writes p10_unified_frozen_pack.json containing pack, acc, frozen_manifest, canonical parquet sha256.
"""
import hashlib
import json
import os
import shutil
import subprocess
import sys
import time
from pathlib import Path

VENV_PY = "/root/autodl-tmp/rads/venv/bin/python"
CODE_DIR = "/ssd/rads_phase91/deep_code"
LIVE_MAN = Path("/root/autodl-tmp/p93_persistent/candidate_asset/MANIFEST_LATEST.json")
FROZEN_MAN = Path("/ssd/rads_phase91/online_crawl/p10_frozen_manifest_used.json")
ACC_OUT = Path("/ssd/rads_phase91/online_crawl/p10_acc_frozen_used.json")
PACK_OUT = Path("/ssd/rads_phase91/online_crawl/p10_tech_pack_frozen.json")
UNIFIED_OUT = Path("/ssd/rads_phase91/online_crawl/p10_unified_frozen_pack.json")


def sha256_file(p: Path) -> str:
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for chunk in iter(lambda: f.read(4 * 1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def main():
    t0 = time.time()
    shutil.copyfile(LIVE_MAN, FROZEN_MAN)
    man = json.loads(FROZEN_MAN.read_text(encoding="utf-8"))
    print("Frozen release_dir:", man["release_dir"], "built_at:", man.get("built_at_utc"), flush=True)

    for k, v in (
        ("P10_ACC_MANIFEST_PATH", str(FROZEN_MAN)),
        ("P10_ACC_OUT_PATH", str(ACC_OUT)),
        ("P10_FROZEN_MANIFEST_JSON", str(FROZEN_MAN)),
        ("P10_TECH_PACK_OUT_PATH", str(PACK_OUT)),
        ("PYTHONDONTWRITEBYTECODE", "1"),
    ):
        os.environ[k] = v
    env = dict(os.environ)

    sys.path.insert(0, CODE_DIR)
    import p10_candidate_pack_acceptance as pacc
    pacc.main()
    acc = json.loads(ACC_OUT.read_text(encoding="utf-8"))

    r = subprocess.run([VENV_PY, "-s", "-B", str(Path(CODE_DIR) / "p10_frozen_tech_pack_runner.py")], env=env, capture_output=True, text=True, timeout=600)
    if r.returncode != 0:
        raise RuntimeError(f"tech pack runner failed rc={r.returncode}: {r.stderr[-1500:]}\n{r.stdout[-1000:]}")
    print(r.stdout.strip(), flush=True)
    pack = json.loads(PACK_OUT.read_text(encoding="utf-8"))

    # Hard cross-source consistency assertions (acc vs pack vs frozen manifest)
    checks = []
    def chk(name, cond, detail=""):
        checks.append({"name": name, "pass": bool(cond), "detail": detail})
        assert cond, f"UNIFIED FROZEN ASSERTION FAILED: {name} {detail}"

    chk("release_dir_equal_acc_pack_manifest", acc["release_dir"] == pack["manifest_latest"]["release_dir"] == man["release_dir"], acc["release_dir"])
    chk("manifest_built_at_equal", acc["manifest_built_at_utc"] == pack["manifest_latest"]["built_at_utc"])
    chk("canonical_total_acc_eq_pack_rolling", acc["canonical_rows_total"] == pack["rolling_canonical_2026_breakdown"]["canonical_total_now"], f"{acc['canonical_rows_total']} vs {pack['rolling_canonical_2026_breakdown']['canonical_total_now']}")
    chk("canonical_total_acc_eq_manifest_declared", acc["canonical_rows_total"] == pack["manifest_latest"]["canonical_unique_rows"], f"{acc['canonical_rows_total']} vs manifest {pack['manifest_latest']['canonical_unique_rows']}")

    acc_2026_sum = sum(int(v["rows"]) for v in acc["2026_by_bloodline_detail"].values())
    pack_2026 = int(pack["rolling_canonical_2026_breakdown"]["canonical_post_date_in_2026_rows"])
    chk("canonical_2026_bloodline_sum_eq_pack_2026", acc_2026_sum == pack_2026, f"{acc_2026_sum} vs {pack_2026}")
    chk("canonical_2026_month_sum_eq_annual", sum(pack["rolling_canonical_2026_breakdown"]["canonical_2026_by_month"].values()) == pack_2026)
    for b, v in acc["2026_by_bloodline_detail"].items():
        chk(f"bloodline_month_sum_{b}", sum(v["by_month"].values()) == v["rows"])
    chk("canonical_month_keys_all_2026", all("2026-01" <= k <= "2026-12" for k in pack["rolling_canonical_2026_breakdown"]["canonical_2026_by_month"]))

    online_blood_sum = sum(int(v["rows"]) for k, v in acc["2026_by_bloodline_detail"].items() if k.startswith("在线自动采集新增"))
    chk("acc_online_bloodline_sum_eq_online_total", online_blood_sum == int(acc["2026_online_all_origin_total_rows"]), f"{online_blood_sum} vs {acc['2026_online_all_origin_total_rows']}")
    chk("date_bucket_counts_sum_eq_total", sum(int(v) for v in acc["date_consistency"]["date_bucket_counts"].values()) == int(acc["canonical_rows_total"]))

    op = pack["online_pool_fresh"]
    chk("online_2026_monthly_sum_eq_annual", sum(int(x[1]) for x in op["y2026_by_month"]) == int(op["y2026_all_caliber"]), f"{op['y2026_by_month']}")
    chk("online_2026_h2_eq_month_subset", sum(int(x[1]) for x in op["y2026_by_month"] if str(x[0]) >= "2026-07") == int(op["y2026_h2_jul_dec"]))
    chk("online_all_pending_not_elig_consistent", int(op["pending_annotation_and_not_elig_rows"]) == int(op["clean_nonhist_total"]), f"{op['pending_annotation_and_not_elig_rows']} vs {op['clean_nonhist_total']}")

    canon_p = Path(man["release_dir"]) / "canonical_candidates_latest.parquet"
    canon_sha = sha256_file(canon_p)

    unified = {
        "frozen_created_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "frozen_manifest_used": man,
        "pack": pack,
        "acc": acc,
        "canonical_parquet_path": str(canon_p),
        "canonical_parquet_sha256": canon_sha,
        "cross_consistency_checks_passed": checks,
        "checks_passed_count": len(checks),
        "elapsed_s": round(time.time() - t0, 2),
    }
    tmp = UNIFIED_OUT.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(unified, ensure_ascii=False, indent=2), encoding="utf-8")
    os.replace(tmp, UNIFIED_OUT)
    file_sha = sha256_file(UNIFIED_OUT)
    Path(str(UNIFIED_OUT) + ".sha256").write_text(file_sha + "\n", encoding="ascii")
    print("UNIFIED_FROZEN_OK", json.dumps({
        "unified_path": str(UNIFIED_OUT),
        "sha256": file_sha,
        "checks_passed": len(checks),
        "release_dir": man["release_dir"],
        "canonical_total": acc["canonical_rows_total"],
        "canonical_2026": pack_2026,
        "online_2026_release": acc["2026_online_all_origin_total_rows"],
        "online_clean_total_live": op["clean_nonhist_total"],
        "online_y2026_live": op["y2026_all_caliber"],
        "online_y2026_h2_live": op["y2026_h2_jul_dec"],
        "today_bj": pack["date_window_caliber"]["end_bj"],
        "elapsed_s": unified["elapsed_s"],
    }, ensure_ascii=False), flush=True)


if __name__ == "__main__":
    main()
