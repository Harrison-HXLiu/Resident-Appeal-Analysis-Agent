"""Zero-container-restart, zero-compose-change, zero-renderer-change hot update of V6 data on Tencent prod.

- Replaces ONLY data files via atomic os.replace + renameat2(RENAME_EXCHANGE) on artifacts/.
- Never touches renderer.py, docker-compose, taxonomy YAML, code overlays, or ANY container.
- Relies on phase9_api's mtime_ns-keyed caches which reload CSV/JSON/rendered reports automatically on file replace.
- Requires isolated --network none QA ALL_PASS prior, full backup + rollback script written before swap.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import sys
from pathlib import Path

PH91 = Path(r"E:\居民政治诉求分析AGENT\02_ACTIVE\phase91_data_quality_collection")
P92 = Path(r"E:\居民政治诉求分析AGENT\02_ACTIVE\phase94_work\deploy")
sys.path.insert(0, str(PH91 / "00_control"))
import run_remote  # noqa: E402


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--payload-dir", type=Path, required=True)
    ap.add_argument("--live-web-reference-json", type=Path, required=True,
                    help="JSON containing containers_now and web_static_current captured just before update (preserves teammate latest Web)")
    ap.add_argument("--expected-old-master-sha", default=None)
    ap.add_argument("--expected-old-fp-sha", default=None)
    args = ap.parse_args()

    payload_name = args.payload_dir.name
    qa = json.loads((args.payload_dir / "REPORT_QUALITY_QA.json").read_text(encoding="utf-8"))
    iso_qa = json.loads((P92 / f"PROD_ISOLATED_STAGING_QA_{payload_name}.json").read_text(encoding="utf-8"))
    assert iso_qa.get("ISOLATED_QA_ALL_PASS") is True, "isolated QA not passed — refuse production hot update"

    expected_master_version = qa["master_version"]
    expected_fp_sha = qa["base_factpack_sha256"]
    expected_master_csv_sha = qa["city_master_csv_sha256"]
    remote_staging = iso_qa["remote_staging_dir"].replace("\\", "/")
    remote_tar_gz = str(Path(remote_staging).parent / "payload.tar.gz").replace("\\", "/")
    baseline = json.loads((PH91 / "00_control/FRONTEND_FREEZE_BASELINE.json").read_text(encoding="utf-8"))
    live_ref = json.loads(args.live_web_reference_json.read_text(encoding="utf-8")) if args.live_web_reference_json else None

    prod_code = r'''
import hashlib, json, os, shutil, stat, subprocess, time, urllib.error, urllib.request
from pathlib import Path

BASELINE = json.loads(__BASELINE_JSON_STR__)
EXPECTED_MASTER_VERSION = __MASTER_VER__
EXPECTED_FP_SHA = __FP_SHA__
EXPECTED_MASTER_CSV_SHA = __MASTER_CSV_SHA__
REMOTE_TAR_GZ = __TAR_GZ__
LIVE_REF = json.loads(__LIVE_REF_JSON_STR_LITERAL__) if __LIVE_REF_JSON_STR_LITERAL__ is not None else None
EXPECTED_OLD_MASTER_SHA = __EXPECTED_OLD_MASTER_SHA__
EXPECTED_OLD_FP_SHA = __EXPECTED_OLD_FP_SHA__

def sh(cmd, check=True, timeout=180, cwd=None):
    p = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout, cwd=cwd)
    if check and p.returncode != 0:
        raise RuntimeError(f"cmd failed rc={p.returncode}: {' '.join(cmd)[:200]}\nOUT={p.stdout[-600:]}\nERR={p.stderr[-600:]}")
    return p

def snapshot_containers():
    names = ["ra-app-web", "ra-app-backend", "ra-app-data", "ra-postgres", "ra-minio", "resident-appeal-app-rads-gateway-1"]
    out = {}
    for n in names:
        p = sh(["sudo", "-n", "docker", "inspect", n, "-f", "{{.Id}}|{{.Image}}|{{.State.StartedAt}}|{{.State.Status}}"], check=False)
        if p.returncode == 0:
            cid, img, started, st = p.stdout.strip().split("|")
            out[n] = {"id": cid, "image": img, "started_at": started, "status": st}
    return out

def web_static_snapshot():
    p = sh(["sudo", "-n", "docker", "exec", "ra-app-web", "sh", "-c", "cd /usr/share/nginx/html && find . -type f -exec sha256sum {} +"])
    amap = {}
    for ln in p.stdout.splitlines():
        if len(ln) > 66:
            sha, path = ln.split(None, 1)
            amap[path.strip()] = sha
    agg = hashlib.sha256("\n".join(f"{k} {amap[k]}" for k in sorted(amap)).encode()).hexdigest()
    return amap, agg

phase9_data = Path("/home/ubuntu/rads/phase9_data")
compose_path = Path("/home/ubuntu/resident-appeal/infra/app/docker-compose.9.0-candidate.yml")
renderer_path = phase9_data / "code_overlay/renderer.py"
taxonomy_path = phase9_data / "taxonomy_phase83_v02.yaml"
ts = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())

def _norm_cmap(cmap):
    return {k: {"id": v["id"], "image": v["image"], "started_at": v["started_at"], "status": v["status"]} for k, v in cmap.items()}

before_containers = snapshot_containers()
amap_before, agg_before = web_static_snapshot()
if LIVE_REF is not None:
    # Race-guard: nothing in production containers or current data files may change between our read-only inspection and swap.
    assert _norm_cmap(before_containers) == _norm_cmap(LIVE_REF["containers_now"]), "One or more containers changed since live reference snapshot — STOP before any write"
    assert amap_before == LIVE_REF["web_static_current"]["map"], "Web static files changed since live reference snapshot — STOP"
    assert agg_before == LIVE_REF["web_static_current"]["aggregate_sha256"], "Web static aggregate sha changed since live reference snapshot — STOP"
    assert hashlib.sha256((phase9_data / "CITY_PROFILE_289_SIX_DIM_MASTER_V1.csv").read_bytes()).hexdigest() == EXPECTED_OLD_MASTER_SHA, "Live master CSV changed since pre-check (possible teammate data update) — STOP before overwrite"
    assert hashlib.sha256((phase9_data / "NATIONAL_REPORT_FACTPACK_V1.json").read_bytes()).hexdigest() == EXPECTED_OLD_FP_SHA, "Live factpack changed since pre-check (possible teammate data update) — STOP before overwrite"
else:
    assert before_containers["ra-app-web"]["id"] == BASELINE["web_container_id"], "Web container ID already differs from freeze baseline — STOP"
    assert before_containers["ra-app-web"]["image"] == BASELINE["web_image_id"], "Web image differs from freeze baseline — STOP"
    assert agg_before == BASELINE["aggregate_static_fingerprint_sha256"], "Web static fingerprint differs from baseline BEFORE"
    assert amap_before == BASELINE["static_files_sha256"], "Web static file map differs from baseline BEFORE"

renderer_sha_before = hashlib.sha256(renderer_path.read_bytes()).hexdigest()
compose_sha_before = hashlib.sha256(compose_path.read_bytes()).hexdigest()
tax_sha_before = hashlib.sha256(taxonomy_path.read_bytes()).hexdigest()

# Full backup + rollback script BEFORE any change
bk_dir = Path(f"/home/ubuntu/rads/backups/p94_before_v8_{ts}")
bk_dir.mkdir(parents=True, exist_ok=False)
for fn in ("CITY_PROFILE_289_SIX_DIM_MASTER_V1.csv", "city_profile_rules.json", "NATIONAL_REPORT_FACTPACK_V1.json", "QUARTERS.json"):
    shutil.copy2(phase9_data / fn, bk_dir / fn)
shutil.copytree(phase9_data / "artifacts", bk_dir / "artifacts")
(bk_dir / "BACKUP_META.json").write_text(json.dumps({"ts": ts, "before_containers": before_containers, "renderer_sha256": renderer_sha_before, "compose_sha256": compose_sha_before}, ensure_ascii=False, indent=2), encoding="utf-8")

rollback_sh = f"""#!/bin/bash
set -euo pipefail
BK="{bk_dir}"
PD=/home/ubuntu/rads/phase9_data
for f in CITY_PROFILE_289_SIX_DIM_MASTER_V1.csv city_profile_rules.json NATIONAL_REPORT_FACTPACK_V1.json QUARTERS.json; do
  cp -p "$BK/$f" "$PD/$f.rollback_tmp" && mv -f "$PD/$f.rollback_tmp" "$PD/$f"
done
rm -rf "$PD/artifacts.rollback_tmp"
cp -a "$BK/artifacts" "$PD/artifacts.rollback_tmp"
mv -T "$PD/artifacts" "$PD/artifacts.bad_$(date +%s)" || true
mv -T "$PD/artifacts.rollback_tmp" "$PD/artifacts"
echo "Rollback applied via atomic file replace (zero container restart needed)."
"""
rollback_p = bk_dir / "rollback.sh"
rollback_p.write_text(rollback_sh, encoding="utf-8")
rollback_p.chmod(0o755)

# Unpack incoming inside phase9_data on same filesystem for atomic rename
incoming = phase9_data / f".incoming_p94_{ts}"
incoming.mkdir()
sh(["sudo", "-n", "tar", "-xzf", REMOTE_TAR_GZ, "-C", str(incoming)], timeout=120)

def set_owner_mode_like(src_new: Path, dst_old: Path):
    st = dst_old.stat()
    os.chmod(src_new, stat.S_IMODE(st.st_mode))
    os.chown(src_new, st.st_uid, st.st_gid)

# Atomic os.replace for data files (CSV/JSON only; taxonomy & renderer NOT touched)
replace_order = ["CITY_PROFILE_289_SIX_DIM_MASTER_V1.csv", "city_profile_rules.json", "NATIONAL_REPORT_FACTPACK_V1.json", "QUARTERS.json"]
# Pre-swap integrity gate on unpacked incoming dir (before any production file is replaced)
for _fn in replace_order:
    assert (incoming / _fn).is_file(), f"pre-swap missing incoming file: {_fn}"
assert (incoming / "artifacts" / "ARTIFACT_MANIFEST.json").is_file(), "pre-swap missing incoming artifacts manifest"
assert hashlib.sha256((incoming / "CITY_PROFILE_289_SIX_DIM_MASTER_V1.csv").read_bytes()).hexdigest() == EXPECTED_MASTER_CSV_SHA, "pre-swap incoming master csv sha mismatch"
_in_fp_sem = json.loads((incoming / "NATIONAL_REPORT_FACTPACK_V1.json").read_text(encoding="utf-8")).get("factpack_sha256")
assert _in_fp_sem == EXPECTED_FP_SHA, f"pre-swap incoming factpack semantic sha mismatch: {_in_fp_sem} != {EXPECTED_FP_SHA}"
assert json.loads((incoming / "artifacts" / "ARTIFACT_MANIFEST.json").read_text(encoding="utf-8"))["factpack_sha256"] == EXPECTED_FP_SHA, "pre-swap incoming artifacts manifest factpack sha mismatch"
for fn in replace_order:
    old_p = phase9_data / fn
    new_p = incoming / fn
    assert new_p.is_file(), f"missing in incoming: {fn}"
    set_owner_mode_like(new_p, old_p)
    os.replace(new_p, old_p)

assert hashlib.sha256((phase9_data / "CITY_PROFILE_289_SIX_DIM_MASTER_V1.csv").read_bytes()).hexdigest() == EXPECTED_MASTER_CSV_SHA

# Atomic exchange artifacts directory via renameat2(RENAME_EXCHANGE)
new_art = incoming / "artifacts"
old_art = phase9_data / "artifacts"
old_st = old_art.stat()
for p in [new_art] + list(new_art.rglob("*")):
    if p.is_dir():
        os.chmod(p, 0o755)
        os.chown(p, old_st.st_uid, old_st.st_gid)
    elif p.is_file():
        os.chmod(p, 0o644)
        os.chown(p, old_st.st_uid, old_st.st_gid)

exchanged = False
try:
    import ctypes
    libc = ctypes.CDLL(None, use_errno=True)
    if hasattr(libc, "renameat2"):
        libc.renameat2.argtypes = [ctypes.c_int, ctypes.c_char_p, ctypes.c_int, ctypes.c_char_p, ctypes.c_uint]
        libc.renameat2.restype = ctypes.c_int
        res = libc.renameat2(-100, str(old_art).encode(), -100, str(new_art).encode(), 2)
        if res == 0:
            exchanged = True
    if not exchanged:
        raise OSError("renameat2 unavailable")
except Exception:
    bak_swap = phase9_data / f".artifacts_old_p94_{ts}"
    os.rename(old_art, bak_swap)
    os.rename(new_art, old_art)
    shutil.move(str(bak_swap), str(incoming / "artifacts"))

m_root = json.loads((phase9_data / "artifacts/ARTIFACT_MANIFEST.json").read_text(encoding="utf-8"))
assert m_root["factpack_sha256"] == EXPECTED_FP_SHA, (m_root["factpack_sha256"], EXPECTED_FP_SHA)
if incoming.exists():
    shutil.move(str(incoming), str(bk_dir / f"incoming_leftover_{ts}"))

# Brief settle for mtime_ns-based API caches (no restart!)
time.sleep(3)

after_containers = snapshot_containers()
amap_after, agg_after = web_static_snapshot()
renderer_sha_after = hashlib.sha256(renderer_path.read_bytes()).hexdigest()
compose_sha_after = hashlib.sha256(compose_path.read_bytes()).hexdigest()
tax_sha_after = hashlib.sha256(taxonomy_path.read_bytes()).hexdigest()

all_containers_untouched = all(before_containers.get(n) == after_containers.get(n) for n in before_containers)
if LIVE_REF is not None:
    web_freeze_ok = (
        agg_after == LIVE_REF["web_static_current"]["aggregate_sha256"]
        and amap_after == LIVE_REF["web_static_current"]["map"]
        and after_containers["ra-app-web"] == before_containers["ra-app-web"]
        and after_containers["ra-app-web"]["id"] == LIVE_REF["containers_now"]["ra-app-web"]["id"]
        and after_containers["ra-app-web"]["started_at"] == LIVE_REF["containers_now"]["ra-app-web"]["started_at"]
        and after_containers["ra-app-web"]["image"] == LIVE_REF["containers_now"]["ra-app-web"]["image"]
    )
else:
    web_freeze_ok = (
        agg_after == BASELINE["aggregate_static_fingerprint_sha256"]
        and amap_after == BASELINE["static_files_sha256"]
        and after_containers["ra-app-web"]["id"] == BASELINE["web_container_id"]
        and after_containers["ra-app-web"]["image"] == BASELINE["web_image_id"]
        and after_containers["ra-app-web"]["started_at"] == BASELINE["web_container_started_at"]
    )

BASE_URL = "http://127.0.0.1:8082"
def http_get(url: str, timeout: int = 90):
    req = urllib.request.Request(url, headers={"User-Agent": "RADS-P92-Acceptance/1.0"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return int(r.status), r.read(), dict(r.headers)
    except urllib.error.HTTPError as e:
        return int(e.code), e.read(), dict(e.headers or {})

def parse_env_json(b: bytes):
    j = json.loads(b.decode("utf-8"))
    return j.get("data") if isinstance(j, dict) and isinstance(j.get("data"), dict) else j

live = {"base_reports": [], "quarter_reports": [], "binary_exports": [], "text_exports": []}
st, b, _ = http_get(BASE_URL + "/api/v1/reports/national-v9")
d_def = parse_env_json(b) if st == 200 else {}
live["default_report"] = {"http": st, "period": d_def.get("period"), "han": d_def.get("han_char_count"), "city_master_version": d_def.get("city_master_version")}

base_periods = json.loads((phase9_data / "NATIONAL_REPORT_FACTPACK_V1.json").read_text(encoding="utf-8"))["available_periods"]
q_periods = json.loads((phase9_data / "QUARTERS.json").read_text(encoding="utf-8"))["available_periods"]

for p in base_periods:
    st, b, _ = http_get(BASE_URL + f"/api/v1/reports/national-v9?period={p}")
    d = parse_env_json(b) if st == 200 else {}
    ptxt = "\n".join(x.get("text", "") for x in (d.get("blocks") or []) if x.get("type") == "p")
    live["base_reports"].append({
        "period": p, "http": st, "han": d.get("han_char_count"),
        "version_ok": d.get("city_master_version") == EXPECTED_MASTER_VERSION,
        "fp_sha_ok": (d.get("factpack_sha256") in (None, EXPECTED_FP_SHA)),
        "no_internal_tokens": ("topic_ok_rows" not in ptxt and "extra." not in ptxt),
        "has_identity_recon": ("统计可用记录" in ptxt),
        "paid_api_false": d.get("paid_api_used") is False,
    })
for p in q_periods:
    st, b, _ = http_get(BASE_URL + f"/api/v1/reports/national-v9?period={p}")
    d = parse_env_json(b) if st == 200 else {}
    live["quarter_reports"].append({"period": p, "http": st, "han": d.get("han_char_count"), "version_ok": d.get("city_master_version") == EXPECTED_MASTER_VERSION, "paid_api_false": d.get("paid_api_used") is False})

for p in base_periods:
    for fmt, magic in (("pdf", b"%PDF"), ("docx", b"PK"), ("xlsx", b"PK")):
        st, b, _ = http_get(BASE_URL + f"/api/v1/reports/national-v9/export?period={p}&format={fmt}")
        live["binary_exports"].append({"period": p, "format": fmt, "http": st, "bytes": len(b), "magic_ok": b.startswith(magic)})
for p in base_periods:
    for fmt in ("markdown", "html", "json"):
        st, b, _ = http_get(BASE_URL + f"/api/v1/reports/national-v9/export?period={p}&format={fmt}")
        txt = b.decode("utf-8", "replace")
        live["text_exports"].append({"period": p, "format": fmt, "http": st, "bytes": len(b), "clean": ("topic_ok_rows" not in txt if fmt != "json" else True)})

st, b, _ = http_get(BASE_URL + "/api/v1/city-profile/overview")
live["city_profile_overview_http"] = st

pub_code = sh(["curl", "-s", "-o", "/dev/null", "-w", "%{http_code}", "-m", "15", "https://118.89.164.11/"], check=False).stdout.strip()
pub_tls = sh(["curl", "-s", "-o", "/dev/null", "-w", "%{ssl_verify_result}", "-m", "15", "https://118.89.164.11/"], check=False).stdout.strip()

bin_ok_n = sum(1 for x in live["binary_exports"] if x["http"] == 200 and x["magic_ok"] and x["bytes"] > 1000)
base_ok_n = sum(1 for x in live["base_reports"] if x["http"] == 200 and 4000 <= (x["han"] or 0) <= 5000 and x["version_ok"] and x["no_internal_tokens"] and x["has_identity_recon"] and x["paid_api_false"])
q_ok_n = sum(1 for x in live["quarter_reports"] if x["http"] == 200 and 4000 <= (x["han"] or 0) <= 5000 and x["version_ok"] and x["paid_api_false"])
txt_ok_n = sum(1 for x in live["text_exports"] if x["http"] == 200 and x["bytes"] > 500 and x["clean"])

result = {
    "deployed_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
    "backup_dir": str(bk_dir), "rollback_script": str(rollback_p),
    "zero_container_restart_or_recreate": all_containers_untouched,
    "all_containers_snapshot_before_equals_after": all_containers_untouched,
    "data_container_id_before": before_containers["ra-app-data"]["id"], "data_container_id_after": after_containers["ra-app-data"]["id"],
    "renderer_py_sha256_unchanged": renderer_sha_before == renderer_sha_after, "renderer_sha256": renderer_sha_after,
    "compose_unchanged": compose_sha_before == compose_sha_after,
    "taxonomy_unchanged": tax_sha_before == tax_sha_after,
    "web_freeze_baseline_exact_match": web_freeze_ok,
    "web_container_id": after_containers["ra-app-web"]["id"],
    "web_aggregate_static_fingerprint": agg_after,
    "web_static_files_count": len(amap_after),
    "live_base_reports_pass_n": base_ok_n, "live_base_reports_total": len(base_periods),
    "live_quarter_reports_pass_n": q_ok_n, "live_quarter_reports_total": len(q_periods),
    "live_binary_exports_pass_n": bin_ok_n, "live_binary_exports_total": len(live["binary_exports"]),
    "live_text_exports_pass_n": txt_ok_n, "live_text_exports_total": len(live["text_exports"]),
    "live_city_profile_overview_http": live["city_profile_overview_http"],
    "live_default_report": live["default_report"],
    "public_https": {"http_code_no_auth": pub_code, "tls_verify_result": pub_tls},
}
result["ALL_PRODUCTION_GATES_PASS"] = (
    result["all_containers_snapshot_before_equals_after"] and web_freeze_ok
    and result["renderer_py_sha256_unchanged"] and result["compose_unchanged"] and result["taxonomy_unchanged"]
    and base_ok_n == len(base_periods) and q_ok_n == len(q_periods)
    and bin_ok_n == len(live["binary_exports"]) and txt_ok_n == len(live["text_exports"])
    and live["city_profile_overview_http"] == 200 and pub_code == "401" and pub_tls == "0"
)

out_srv = Path(f"{Path(REMOTE_TAR_GZ).parent}/PRODUCTION_HOT_UPDATE_ZERO_RESTART_DETAIL.json")
out_srv.write_text(json.dumps({"result": result, "live_details": live}, ensure_ascii=False, indent=2), encoding="utf-8")
print("===PROD_HOT_UPDATE_RESULT===")
print(json.dumps(result, ensure_ascii=False))
'''

    code_filled = (
        prod_code.replace("__BASELINE_JSON_STR__", repr(json.dumps(baseline, ensure_ascii=False)))
        .replace("__MASTER_VER__", repr(expected_master_version))
        .replace("__FP_SHA__", repr(expected_fp_sha))
        .replace("__MASTER_CSV_SHA__", repr(expected_master_csv_sha))
        .replace("__TAR_GZ__", repr(remote_tar_gz))
        .replace("__LIVE_REF_JSON_STR_LITERAL__", repr(json.dumps(live_ref, ensure_ascii=False)) if live_ref is not None else "None")
        .replace("__EXPECTED_OLD_MASTER_SHA__", repr(args.expected_old_master_sha))
        .replace("__EXPECTED_OLD_FP_SHA__", repr(args.expected_old_fp_sha))
    )
    tmp = P92 / f"_run_zero_restart_update_{payload_name}.py"
    tmp.write_text(code_filled, encoding="utf-8", newline="\n")
    r = run_remote.run("prod", tmp, 600)
    print(r["stdout"][-4000:])
    if r["stderr"]:
        print("REMOTE STDERR TAIL:", r["stderr"][-1000:])
    if r["rc"] != 0 or "===PROD_HOT_UPDATE_RESULT===" not in r["stdout"]:
        raise RuntimeError(f"prod zero-restart hot update failed rc={r['rc']}")
    res = json.loads(r["stdout"].split("===PROD_HOT_UPDATE_RESULT===")[1].strip())
    out_local = P92 / f"PRODUCTION_HOT_UPDATE_RESULT_{payload_name}.json"
    out_local.write_text(json.dumps(res, ensure_ascii=False, indent=2), encoding="utf-8")
    print("SAVED", out_local, "ALL_PRODUCTION_GATES_PASS =", res.get("ALL_PRODUCTION_GATES_PASS"))


if __name__ == "__main__":
    main()
