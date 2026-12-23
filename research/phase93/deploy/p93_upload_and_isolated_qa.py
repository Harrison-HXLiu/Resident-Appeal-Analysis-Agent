"""Upload V6 clean data-only bundle to Tencent prod staging and run --network none --rm isolated QA.

- Bundle contains ONLY data files (master CSV, rules JSON, base factpack, QUARTERS.json, taxonomy YAML for QA mount, artifacts).
- NEVER includes or modifies renderer.py / code_overlay / compose / Web / backend.
- Isolated QA container mounts LIVE prod renderer.py read-only and runs phase9_api checks with --network none --rm.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import shutil
import subprocess
import sys
import tarfile
import time
from pathlib import Path

PH91 = Path(r"E:\居民政治诉求分析AGENT\02_ACTIVE\phase91_data_quality_collection")
P92 = Path(r"E:\居民政治诉求分析AGENT\02_ACTIVE\phase93_work\deploy")
TSH = r"E:\居民政治诉求分析AGENT\02_ACTIVE\phase83_taxonomy_update\05_deploy\tsh_local.sh"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--payload-dir", type=Path, required=True)
    args = ap.parse_args()

    PAYLOAD_SRC = args.payload_dir
    STAGE_LOCAL = P92 / f"_deploy_bundle_{PAYLOAD_SRC.name}"
    if STAGE_LOCAL.exists():
        shutil.rmtree(STAGE_LOCAL)
    STAGE_LOCAL.mkdir(parents=True)

    for fn in ("CITY_PROFILE_289_SIX_DIM_MASTER_V1.csv", "city_profile_rules.json", "NATIONAL_REPORT_FACTPACK_V1.json",
               "QUARTERS.json", "taxonomy_phase83_v02.yaml"):
        shutil.copy2(PAYLOAD_SRC / fn, STAGE_LOCAL / fn)

    shutil.copytree(PAYLOAD_SRC / "artifacts", STAGE_LOCAL / "artifacts",
                    ignore=shutil.ignore_patterns("chart_pngs", "_node_jobs.json", "_node_results.json", "BUILD_SUMMARY.json"))
    assert not (STAGE_LOCAL / "code_overlay").exists(), "code_overlay must NOT be in bundle"

    # Verify per-period manifests reference only existing files
    for mp in (STAGE_LOCAL / "artifacts").glob("*/ARTIFACT_MANIFEST.json"):
        m = json.loads(mp.read_text(encoding="utf-8"))
        for k, ent in m["files"].items():
            assert (mp.parent / ent["path"]).is_file(), (mp, k, ent["path"])

    # Cross-file consistency QA on clean bundle
    qa_script = PH91 / "03_report/qa_cross_file_exports.py"
    if qa_script.exists():
        rqa = subprocess.run([r"D:\Anaconda_envs\PulseWeave\python.exe", "-s", "-X", "utf8", str(qa_script), str(STAGE_LOCAL)],
                             capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=300)
        print("qa_cross_file_exports rc:", rqa.returncode, rqa.stdout[-600:], rqa.stderr[-300:], flush=True)
        assert rqa.returncode == 0, "cross-file export QA failed"
        cross_qa_p = STAGE_LOCAL / "CROSS_FILE_CONSISTENCY_QA.json"
        if cross_qa_p.exists():
            shutil.move(str(cross_qa_p), str(P92 / f"CROSS_FILE_CONSISTENCY_QA_{PAYLOAD_SRC.name}.json"))
        (STAGE_LOCAL / "CROSS_FILE_CONSISTENCY_QA.json").unlink(missing_ok=True)

    tar_path = P92 / f"payload_{PAYLOAD_SRC.name}.tar.gz"
    with tarfile.open(tar_path, "w:gz", compresslevel=6) as tf:
        for p in sorted(STAGE_LOCAL.rglob("*")):
            if p.is_file():
                tf.add(str(p), arcname=str(p.relative_to(STAGE_LOCAL)).replace("\\", "/"))
    print("bundle tar.gz bytes:", tar_path.stat().st_size, flush=True)

    remote_dir = f"/home/ubuntu/rads/phase93_staging/{time.strftime('%Y%m%dT%H%M%SZ', time.gmtime())}"
    cmd_mk = ["bash", TSH, f"mkdir -p {remote_dir} && cat > {remote_dir}/payload.tar.gz"]
    p = subprocess.Popen(cmd_mk, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    with tar_path.open("rb") as f:
        shutil.copyfileobj(f, p.stdin, length=1024 * 1024)
    p.stdin.close()
    rc = p.wait(timeout=600)
    if rc != 0:
        raise RuntimeError(f"stream upload failed rc={rc}: {p.stderr.read().decode('utf-8', 'replace')[-500:]}")
    print("uploaded payload.tar.gz to remote_dir:", remote_dir, flush=True)

    # Save remote_dir for hot-update script
    (P92 / f"REMOTE_STAGING_DIR_{PAYLOAD_SRC.name}.txt").write_text(remote_dir, encoding="utf-8")

    qa_host_code = r'''
import json, subprocess, hashlib
from pathlib import Path

remote_dir = REMOTE_DIR_PLACEHOLDER
st = subprocess.run(["tar", "-tzf", f"{remote_dir}/payload.tar.gz"], capture_output=True, text=True, timeout=60)
assert st.returncode == 0, st.stderr[-300:]
subprocess.run(["mkdir", "-p", f"{remote_dir}/unpacked"], check=True)
subprocess.run(["tar", "-xzf", f"{remote_dir}/payload.tar.gz", "-C", f"{remote_dir}/unpacked"], check=True, timeout=120)
u = Path(f"{remote_dir}/unpacked")

img_live = subprocess.run(["sudo", "-n", "docker", "inspect", "ra-app-data", "-f", "{{.Image}}"], capture_output=True, text=True, check=True).stdout.strip()
assert img_live == "sha256:682479bf4984abb5ce7cb707a8fe98c701b8aa5c8b6350e8ce4ae9ff2edde904", f"unexpected live data image {img_live}"

# Live renderer sha256 recorded so we verify it is NOT touched later
live_renderer_sha = hashlib.sha256(Path("/home/ubuntu/rads/phase9_data/code_overlay/renderer.py").read_bytes()).hexdigest()

qa_in_container = r"""
import hashlib, json, sys
from pathlib import Path
sys.path.insert(0, '/app/src')
from national_agent.phase42 import phase9_api as api
from national_agent.phase42.report_v9.renderer import render_report
from national_agent.phase42.report_v9.validate import validate_report
import polars as pl

out = {}
fp_base = api._load_factpack_or_503()
fp_sha = api._factpack_hash(fp_base)
out["base_factpack_sha256"] = fp_sha
out["base_factpack_stored_hash"] = fp_base.get("factpack_sha256")
out["city_master_version_expected"] = fp_base.get("city_master_version")

q_fp, q_path, q_periods = None, None, []
quarters_file = Path('/srv/rads/phase9_test/QUARTERS.json')
assert quarters_file.is_file()
q_raw = json.loads(quarters_file.read_text(encoding='utf-8'))
q_periods = list(q_raw['available_periods'])
for p in fp_base['available_periods']:
    src_fp, src_path, pp, _ = api._report_source(p)
    assert pp == p, (p, pp)
for p in q_periods:
    src_fp, src_path, pp, _ = api._report_source(p)
    assert pp == p, (p, pp)
out["report_source_all_base_and_quarters_ok"] = True
out["base_periods_n"] = len(fp_base['available_periods'])
out["quarter_periods_n"] = len(q_periods)

fp_def, _, p_def, avail = api._report_source(None)
out["default_period_resolved"] = p_def

api_render_ok_base = 0
for p in fp_base['available_periods']:
    rep = api._get_rendered_report(None, p)
    assert 4000 <= int(rep['han_char_count']) <= 5000
    assert rep['paid_api_used'] is False
    p_texts = [b['text'] for b in rep['blocks'] if b.get('type') == 'p']
    assert not any('topic_ok_rows' in t or 'extra.cutpoints' in t for t in p_texts)
    assert all(k in rep['downloads'] for k in ('markdown', 'html', 'pdf', 'xlsx', 'docx', 'factpack'))
    r_clean = render_report(fp_base, p)
    v = validate_report(r_clean, fp_base)
    assert v['status'] == 'PASS', (p, v['problems'][:3])
    api_render_ok_base += 1
out["base_api_render_and_template_validate_pass"] = api_render_ok_base

api_render_ok_q = 0
for p in q_periods:
    rep = api._get_rendered_report(None, p)
    assert 4000 <= int(rep['han_char_count']) <= 5000
    assert 'pdf' not in rep['downloads'] and 'docx' not in rep['downloads'] and 'xlsx' not in rep['downloads']
    r_clean = render_report(q_raw, p)
    v = validate_report(r_clean, q_raw)
    assert v['status'] == 'PASS', (p, v['problems'][:3])
    api_render_ok_q += 1
out["quarter_api_render_and_template_validate_pass"] = api_render_ok_q

bin_ok = 0
for p in fp_base['available_periods']:
    for fmt in ('pdf', 'docx', 'xlsx'):
        target = api._artifact_from_manifest(fmt, p, fp_sha)
        assert Path(target).is_file()
        b = Path(target).read_bytes()
        if fmt == 'pdf':
            assert b.startswith(b'%PDF')
        else:
            assert b.startswith(b'PK')
        bin_ok += 1
out["prebuilt_binary_artifacts_checked_ok"] = bin_ok

import csv
with open('/srv/rads/phase9_test/CITY_PROFILE_289_SIX_DIM_MASTER_V1.csv', encoding='utf-8-sig', newline='') as f:
    master_rows = list(csv.DictReader(f))
m_by_id = {r['reporting_city_id']: r for r in master_rows}
group_cols = {
    'city_size': 'city_size_group_4', 'economic': 'economic_group', 'income': 'income_group',
    'industry': 'industry_structure_group', 'population': 'population_structure_group', 'region': 'region_official',
}
idx_path = None
for cand in (Path('/qa_release_src/statistics/city_quarter_index.parquet'), Path('/srv/rads/current/statistics/city_quarter_index.parquet')):
    if cand.is_file():
        t = pl.read_parquet(cand)
        if int(t['topic_ok_rows'].sum()) == int(fp_base['denominator_reconciliation']['index_topic_ok_sum']):
            idx_path = cand
            break
assert idx_path is not None, 'no mounted city_quarter_index matches factpack index_topic_ok_sum'
idx = pl.read_parquet(idx_path)
gt_total_mismatches = 0
gt_details = {}
for p in (['2025-ALL', '2026-H1', '2026-Q1']):
    if p in fp_base['by_period'] and p in fp_base['available_periods']:
        six_fp = fp_base['by_period'][p]['six_dim_structure']
    else:
        six_fp = q_raw['by_period'][p]['six_dim_structure']
    if p.endswith('-ALL'):
        qs = [f"{p[:4]}-Q{i}" for i in range(1, 5)]
    elif '-H1' in p:
        qs = [f"{p[:4]}-Q1", f"{p[:4]}-Q2"]
    elif '-Q' in p:
        qs = [p]
    else:
        qs = [f"{p[:4]}-Q1", f"{p[:4]}-Q2", f"{p[:4]}-Q3", f"{p[:4]}-Q4"]
    sub = idx.filter(pl.col('quarter_effective').is_in(qs))
    by_city = sub.group_by('reporting_city_id').agg(pl.col('topic_ok_rows').sum().alias('ok')).to_dicts()
    mis_p = 0
    for d in six_fp['dimensions']:
        gcol = group_cols[d['key']]
        gt = {}
        for cid, m in m_by_id.items():
            g = (m.get(gcol) or '').strip()
            if g:
                gt.setdefault(g, [0, 0])[0] += 1
        for r in by_city:
            m = m_by_id.get(r['reporting_city_id'])
            if m and (m.get(gcol) or '').strip():
                gt.setdefault(m[gcol], [0, 0])[1] += int(r['ok'])
        fpg = {g['group']: g for g in d['groups']}
        for g, (ncity, nok) in gt.items():
            fg = fpg.get(g)
            if not fg or int(fg['cities']) != ncity or int(fg['topic_ok_rows']) != nok:
                mis_p += 1
    gt_details[p] = mis_p
    gt_total_mismatches += mis_p
out["six_dim_ground_truth_mismatches"] = gt_total_mismatches
out["six_dim_ground_truth_by_period"] = gt_details
out["master_csv_version_first_row"] = master_rows[0]['master_version']
assert master_rows[0]['master_version'] == fp_base['city_master_version']
assert int(fp_base['national_context']['identity_rows']) == 4582548

out["ISOLATED_QA_ALL_PASS"] = (gt_total_mismatches == 0 and bin_ok == 57 and out["base_api_render_and_template_validate_pass"] == 19 and out["quarter_api_render_and_template_validate_pass"] == len(q_periods))
print("===ISOLATED_QA_JSON===")
print(json.dumps(out, ensure_ascii=False, indent=2))
"""

release_host = "/home/ubuntu/rads/releases/rads-product-8.3.0-candidate"
cmd = [
    "sudo", "-n", "docker", "run", "--rm", "-i", "--network", "none",
    "--entrypoint", "python",
    "-e", "RADS_CITY_PROFILE=/srv/rads/phase9_test/CITY_PROFILE_289_SIX_DIM_MASTER_V1.csv",
    "-e", "RADS_PHASE9_FACTPACK=/srv/rads/phase9_test/NATIONAL_REPORT_FACTPACK_V1.json",
    "-e", "RADS_PHASE9_ARTIFACTS_DIR=/srv/rads/phase9_test/artifacts",
    "-e", "RADS_PHASE9_CITY_RULES_JSON=/srv/rads/phase9_test/city_profile_rules.json",
    "-e", "RADS_TAXONOMY_YAML=/srv/rads/phase9_test/taxonomy_phase83_v02.yaml",
    "-e", "QA_RELEASE_DIR=/qa_release_src",
    "-v", f"{u}:/srv/rads/phase9_test:ro",
    "-v", "/home/ubuntu/rads/phase9_data/code_overlay/renderer.py:/app/src/national_agent/phase42/report_v9/renderer.py:ro",
    "-v", f"{release_host}:/qa_release_src:ro",
    "-v", "/home/ubuntu/rads/current:/srv/rads/current:ro",
    img_live, "-",
]
p = subprocess.run(cmd, input=qa_in_container, text=True, capture_output=True, timeout=300)
print("ISOLATED CONTAINER RC:", p.returncode)
print("ISOLATED STDOUT TAIL:\n", p.stdout[-3000:])
print("ISOLATED STDERR TAIL:\n", p.stderr[-1500:])
if p.returncode != 0 or "===ISOLATED_QA_JSON===" not in p.stdout:
    raise RuntimeError("isolated QA failed")
qj = json.loads(p.stdout.split("===ISOLATED_QA_JSON===")[1].strip())
qj["remote_staging_dir"] = str(u)
qj["isolated_image_id"] = img_live
qj["live_renderer_sha256_before"] = live_renderer_sha
print("ISOLATED_QA_RESULT_JSON:" + json.dumps(qj, ensure_ascii=False))
'''

    sys.path.insert(0, str(PH91 / "00_control"))
    import run_remote

    tmp_h = P92 / f"_run_isolated_qa_p93_{args.payload_dir.name}.py"
    tmp_h.write_text(qa_host_code.replace("REMOTE_DIR_PLACEHOLDER", repr(remote_dir)), encoding="utf-8", newline="\n")
    r = run_remote.run("prod", tmp_h, 420)
    print(r["stdout"][-3500:])
    if r["stderr"]:
        print("REMOTE STDERR TAIL:", r["stderr"][-800:])
    if r["rc"] != 0 or "ISOLATED_QA_RESULT_JSON:" not in r["stdout"]:
        raise RuntimeError(f"prod isolated QA failed rc={r['rc']}")
    qj_line = [l for l in r["stdout"].splitlines() if l.startswith("ISOLATED_QA_RESULT_JSON:")][0]
    qj = json.loads(qj_line[len("ISOLATED_QA_RESULT_JSON:"):])
    out_qa = P92 / f"PROD_ISOLATED_STAGING_QA_{args.payload_dir.name}.json"
    out_qa.write_text(json.dumps(qj, ensure_ascii=False, indent=2), encoding="utf-8")
    print("SAVED", out_qa, "ISOLATED_QA_ALL_PASS =", qj.get("ISOLATED_QA_ALL_PASS"))
    assert qj.get("ISOLATED_QA_ALL_PASS") is True


if __name__ == "__main__":
    main()
