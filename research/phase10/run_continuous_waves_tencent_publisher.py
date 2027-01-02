# -*- coding: utf-8 -*-
"""Continuous local CAS-verified Tencent publisher for AutoDL multi-wave engine (PulseWeave python)."""
from __future__ import annotations

import hashlib
import json
import os
import subprocess
import sys
import time
from pathlib import Path

import jieba

ROOT = Path(r"E:\居民政治诉求分析AGENT\02_ACTIVE\phase10_2026_research")
TOOLS = ROOT / "_workspaces" / "tools"
if str(TOOLS) not in sys.path:
    sys.path.insert(0, str(TOOLS))
import p10_publish_recovery_policy as PRP
WORK = ROOT / "_workspaces" / "p10_waves_local"
WORK.mkdir(parents=True, exist_ok=True)
STATE_P = WORK / "publisher_state.json"
STATUS_P = WORK / "publisher_status.json"
EVIDENCE_DIR = ROOT / "outputs" / "post_round2_expansion_20261226"
AUTODL = str(Path.home() / ".rads_ctl" / "autodlssh.sh")
TCSH = str(Path.home() / ".rads_ctl" / "tencentssh.sh")

AUTODL_ROOT = "/root/autodl-tmp/p10_offline_work/p10_waves"
POINTER = f"{AUTODL_ROOT}/LATEST_AWAITING_TENCENT.json"
MAX_LIFE_S = 7 * 24 * 3600
MIN_SWITCH_GAP_S = 900  # 15 min min gap between ra-app-data recreations
EXPECTED_WEB_ID = "83c1954904b8206d33d76a51fdb54c86891689d3c6b65d94e38a260ebb545476"
EXPECTED_BACKEND_ID = "343862ceb2f5fe143f04bc912d0cd965e1592e5caf09ffa5698cd691e19711ec"
EXPECTED_WEB_INDEX_SHA256 = "6c975810335a6ec9ff21c9eac8b6144376c391e01320aaeb0abbed5a40cbaefd"
EXPECTED_WEB_IMAGE = "sha256:c5024ea2100fd5daf1affaae766d890431ddfbd44ea78b713ffc7752a02fac25"
EXPECTED_WEB_STATIC_TREE_SHA256 = "cd3552dbd2f974f6d42b0f7ae46074e5fb603c371019f71839ade6b1573822b8"
EXPECTED_WEB_STATIC_FILE_COUNT = 79
EXPECTED_WEB_STARTED_PREFIX = "2026-12-23T04:49:58"
EXPECTED_BACKEND_STARTED_PREFIX = "2026-12-23T01:34:34"
DEFAULT_EXPECTED_DATA_MOUNT = "/home/ubuntu/rads/releases/rads-product-8.3.0-candidate-p10-b2"


def prod_baseline_snapshot():
    code = r'''
import subprocess, json
def ins(name, fmt):
    return subprocess.run(["sudo","-n","docker","inspect","--format",fmt,name], capture_output=True, text=True, check=True).stdout.strip()
ms = json.loads(subprocess.run(["sudo","-n","docker","inspect","ra-app-data"], capture_output=True, text=True, check=True).stdout)[0]["Mounts"]
src = next((m["Source"] for m in ms if m["Destination"]=="/srv/rads/candidate"), None)
idx_sha = subprocess.run(["sudo","-n","docker","exec","ra-app-web","sha256sum","/usr/share/nginx/html/index.html"], capture_output=True, text=True, check=True).stdout.split()[0]
tree_out = subprocess.run(["sudo","-n","docker","exec","ra-app-web","sh","-c","find /usr/share/nginx/html -type f | sort | xargs sha256sum | sha256sum && find /usr/share/nginx/html -type f | wc -l"], capture_output=True, text=True, check=True).stdout.strip().splitlines()
print(json.dumps({"web_id": ins("ra-app-web","{{.Id}}"), "backend_id": ins("ra-app-backend","{{.Id}}"), "web_image": ins("ra-app-web","{{.Image}}"), "web_started": ins("ra-app-web","{{.State.StartedAt}}"), "backend_started": ins("ra-app-backend","{{.State.StartedAt}}"), "data_mount_src": src, "web_index_sha256": idx_sha, "web_static_tree_sha256": tree_out[0].split()[0], "web_static_file_count": int(tree_out[1])}))
'''
    return json.loads(run_cmd(["bash", TCSH, "python3 -"], input_bytes=code.encode("utf-8"), timeout=60).stdout.decode("utf-8").strip())


def baseline_mismatches(st, snap):
    exp_mount = st.get("expected_data_mount_src") or DEFAULT_EXPECTED_DATA_MOUNT
    bad = {}
    if snap.get("web_id") != EXPECTED_WEB_ID:
        bad["web_id_changed"] = snap.get("web_id")
    if snap.get("backend_id") != EXPECTED_BACKEND_ID:
        bad["backend_id_changed"] = snap.get("backend_id")
    if snap.get("web_index_sha256") != EXPECTED_WEB_INDEX_SHA256:
        bad["web_index_sha256_changed"] = snap.get("web_index_sha256")
    exp_tree = st.get("expected_web_static_tree_sha256") or EXPECTED_WEB_STATIC_TREE_SHA256
    exp_scnt = int(st.get("expected_web_static_file_count") or EXPECTED_WEB_STATIC_FILE_COUNT)
    if snap.get("web_static_tree_sha256") != exp_tree or int(snap.get("web_static_file_count") or 0) != exp_scnt:
        bad["web_static_tree_or_count_changed"] = {"obs": snap.get("web_static_tree_sha256"), "cnt": snap.get("web_static_file_count")}
    if snap.get("web_image") and snap.get("web_image") != EXPECTED_WEB_IMAGE:
        bad["web_image_changed"] = snap.get("web_image")
    if snap.get("web_started") and not str(snap.get("web_started")).startswith(EXPECTED_WEB_STARTED_PREFIX):
        bad["web_started_at_changed"] = snap.get("web_started")
    if snap.get("backend_started") and not str(snap.get("backend_started")).startswith(EXPECTED_BACKEND_STARTED_PREFIX):
        bad["backend_started_at_changed"] = snap.get("backend_started")
    if snap.get("data_mount_src") != exp_mount:
        bad["data_mount_src_changed"] = {"observed": snap.get("data_mount_src"), "expected": exp_mount}
    return bad


NO_WIN = getattr(subprocess, "CREATE_NO_WINDOW", 0x08000000)


def run_cmd(cmd, input_bytes=None, timeout=900, check=True):
    p = subprocess.run(cmd, input=input_bytes, capture_output=True, timeout=timeout, creationflags=NO_WIN)
    if check and p.returncode != 0:
        raise RuntimeError(f"cmd rc={p.returncode}: {' '.join(map(str, cmd[:5]))}\nout={p.stdout[-600:].decode('utf-8','replace')}\nerr={p.stderr[-600:].decode('utf-8','replace')}")
    return p


def save_state(st):
    tmp = STATE_P.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(st, ensure_ascii=False, indent=2), encoding="utf-8")
    os.replace(tmp, STATE_P)


def save_status(obj):
    obj["ts_utc"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    STATUS_P.write_text(json.dumps(obj, ensure_ascii=False, indent=2), encoding="utf-8")


def remote_write_atomic(remote_path: str, text: str):
    tmp_p = remote_path + ".upload_tmp"
    run_cmd(["bash", AUTODL, f"cat > {tmp_p}"], input_bytes=text.encode("utf-8"), timeout=60)
    run_cmd(["bash", AUTODL, f"mv {tmp_p} {remote_path}"], timeout=60)


def live_8082_state():
    code = '''import urllib.request, json
n = json.loads(urllib.request.urlopen("http://127.0.0.1:8082/api/v1/statistics/national", timeout=15).read().decode())
v = json.loads(urllib.request.urlopen("http://127.0.0.1:8082/api/v1/data/versions", timeout=15).read().decode())
print(json.dumps({"stat": n["data"]["overview"]["current_identity_rows"], "rel": (v.get("data") or {}).get("release_id") or v.get("release_id")}))
'''
    return json.loads(run_cmd(["bash", TCSH, "python3 -"], input_bytes=code.encode(), timeout=40).stdout.decode().strip())


def pg_wave_row_count(wave_id):
    sql = f"SELECT count(*) FROM p10_incr.research_identity WHERE release_id = 'p10-incr-wave{int(wave_id)}'"
    b64 = __import__("base64").b64encode(sql.encode("utf-8")).decode("ascii")
    out = run_cmd(["bash", TCSH, "python3 /home/ubuntu/rads/p10_deploy/pg_scalar_stdin.py " + b64], timeout=60).stdout.decode("utf-8", "replace").strip()
    return int(out)


def write_ack_and_continue(st, wave_id, wave_dir_remote, status_str, extra=None):
    if not str(status_str).startswith("PASS") and str(status_str) != "ABORTED_LIVE_ALREADY_NEW_BUT_NO_SWITCH_RESULT":
        try:
            if pg_wave_row_count(wave_id) > 0:
                py_bin = r"D:\Anaconda_envs\PulseWeave\python.exe"
                cenv = dict(os.environ, PYTHONNOUSERSITE="1", PYTHONIOENCODING="utf-8")
                cr = subprocess.run([py_bin, "-s", "-X", "utf8", str(TOOLS / "pg_cleanup_failed_release.py"), str(int(wave_id))], capture_output=True, text=True, encoding="utf-8", env=cenv, timeout=600, creationflags=NO_WIN)
                (WORK / f"wave_{int(wave_id)}_pg_cleanup_after_fail.log").write_text((cr.stdout or "") + "\nSTDERR\n" + (cr.stderr or ""), encoding="utf-8")
                if cr.returncode != 0:
                    status_str = str(status_str) + "_PG_ORPHAN_CLEANUP_FAILED_NEEDS_ATTENTION"
        except Exception as _ce:
            (WORK / f"wave_{int(wave_id)}_pg_cleanup_after_fail_err.log").write_text(str(_ce), encoding="utf-8")
    ack = {"wave_id": wave_id, "status": status_str, "verified_live_stat_rows_after": 0, "finished_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), **(extra or {})}
    remote_write_atomic(f"{wave_dir_remote}/TENCENT_PUBLISH_RESULT.json", json.dumps(ack, ensure_ascii=False, indent=2))
    st["handled_waves"][str(wave_id)] = {"status": status_str, "at_utc": ack["finished_at_utc"], "verified_live_stat_rows_after": int(ack.get("verified_live_stat_rows_after") or 0), "ack": ack}
    save_state(st)


def acquire_single_instance_mutex():
    import ctypes
    m = ctypes.windll.kernel32.CreateMutexW(None, False, "Local\\RADS_P10_Publisher_Mutex_v1")
    if ctypes.windll.kernel32.GetLastError() == 183:
        return None
    return m


def main():
    mutex_handle = acquire_single_instance_mutex()
    if mutex_handle is None:
        return
    st = json.loads(STATE_P.read_text(encoding="utf-8")) if STATE_P.exists() else {"handled_waves": {}, "last_switch_epoch": 0.0}
    st.setdefault("expected_data_mount_src", DEFAULT_EXPECTED_DATA_MOUNT)
    save_state(st)
    t0 = time.time()
    while True:
      try:
        r_p = run_cmd(["bash", AUTODL, f"cat {POINTER}"], check=False, timeout=60)
        if r_p.returncode != 0 or not r_p.stdout.strip():
            save_status({"state": "IDLE_NO_AWAITING_WAVE", "handled_waves_count": len(st["handled_waves"])})
            time.sleep(60)
            continue
        try:
            ptr = json.loads(r_p.stdout.decode("utf-8"))
        except Exception:
            time.sleep(20)
            continue
        wave_id = int(ptr["wave_id"])
        wave_dir_remote = str(ptr["wave_dir"])
        wkey = str(wave_id)

        # Skip if remote ack already written for this wave (restart idempotency)
        r_ack = run_cmd(["bash", AUTODL, f"cat {wave_dir_remote}/TENCENT_PUBLISH_RESULT.json"], check=False, timeout=60)
        if r_ack.returncode == 0 and r_ack.stdout.strip():
            st["handled_waves"][wkey] = st["handled_waves"].get(wkey) or {"status": "ALREADY_ACKED_ON_REMOTE", "at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}
            save_state(st)
            time.sleep(20)
            continue
        if PRP.ack_should_be_rewritten_on_remote(remote_ack_exists=(r_ack.returncode == 0 and bool(r_ack.stdout.strip())), wave_handled_locally=(wkey in st["handled_waves"])):
            rec = st["handled_waves"].get(wkey) or {}
            ack_obj = rec.get("ack")
            if not isinstance(ack_obj, dict):
                st_str = str(rec.get("status") or "")
                if st_str.startswith(("PASS_", "ABORTED_", "FAILED_")):
                    vstat = int(rec.get("verified_live_stat_rows_after") or live_8082_state()["stat"])
                    ack_obj = {"wave_id": wave_id, "status": st_str, "verified_live_stat_rows_after": vstat, "finished_at_utc": rec.get("at_utc") or time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "rewritten_after_lost_remote_ack": True}
            if isinstance(ack_obj, dict):
                remote_write_atomic(f"{wave_dir_remote}/TENCENT_PUBLISH_RESULT.json", json.dumps(ack_obj, ensure_ascii=False, indent=2))
                save_status({"state": "REWRITTEN_LOST_REMOTE_ACK_FROM_LOCAL_RECORD", "wave_id": wave_id, "status": ack_obj.get("status")})
            save_state(st)
            time.sleep(20)
            continue

        try:
            snap0 = prod_baseline_snapshot()
            bad0 = baseline_mismatches(st, snap0)
            if bad0:
                save_status({"state": "PAUSED_PROD_BASELINE_CHANGED_NO_WRITE", "wave_id": wave_id, "mismatches": bad0, "policy": "paused_before_pg_and_switch; colleague deployment or unexpected data mount protected"})
                (EVIDENCE_DIR / "publisher_paused_baseline_alert.json").write_text(json.dumps({"wave_id": wave_id, "mismatches": bad0, "snapshot": snap0, "at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}, ensure_ascii=False, indent=2), encoding="utf-8")
                time.sleep(180)
                continue
            save_status({"state": "STARTING_WAVE_PUBLISH", "wave_id": wave_id, "m_wave": ptr.get("m_wave_published")})
            rel_done = json.loads(run_cmd(["bash", AUTODL, f"cat {wave_dir_remote}/WAVE_RELEASE_DONE.json"], timeout=60).stdout.decode("utf-8"))
            assert rel_done["all_hard_checks_pass"] is True and int(rel_done["m_wave_published"]) == int(ptr["m_wave_published"])
            m_wave = int(rel_done["m_wave_published"])
            prev_stat, new_stat = int(rel_done["stats_rows_prev_to_new"][0]), int(rel_done["stats_rows_prev_to_new"][1])

            # Enforce min 15 min spacing between data container recreations
            gap_rem = MIN_SWITCH_GAP_S - (time.time() - float(st.get("last_switch_epoch") or 0))
            if gap_rem > 0:
                save_status({"state": "PACING_MIN_15MIN_BETWEEN_SWITCHES", "wave_id": wave_id, "sleep_s": int(gap_rem)})
                time.sleep(gap_rem)

            live0 = live_8082_state()
            pg_rows_existing = pg_wave_row_count(wave_id)
            dec = PRP.precheck_publish_decision(int(live0["stat"]), prev_stat, new_stat, pg_rows_existing, m_wave)
            already_live = bool(dec["already_live"])
            if dec["action"] == "ABORT_CAS_LIVE_STAT_CHANGED":
                write_ack_and_continue(st, wave_id, wave_dir_remote, f"ABORTED_CAS_PRECHECK_LIVE_STAT_MISMATCH({live0['stat']}_EXPECTED_{prev_stat})", {"verified_live_stat_rows_after": int(live0["stat"])})
                continue
            if dec["action"] == "PAUSE_PG_PARTIAL_NO_WRITE":
                save_status({"state": "PAUSED_PG_PARTIAL_ROWS_NO_WRITE", "wave_id": wave_id, "pg_rows_for_release_id": pg_rows_existing, "m_wave": m_wave})
                time.sleep(300)
                continue

            local_wd = WORK / f"wave_{wave_id:03d}"
            local_wd.mkdir(parents=True, exist_ok=True)
            pg_res_p = local_wd / "pg_ingest_result.json"
            pg_tag = f"p10-incr-wave{wave_id}"

            if not already_live:
                if dec["pg_action"] == "SKIP_INGEST_ALREADY_COMMITTED_IN_PG":
                    # PG batch already committed before crash/network drop -> never re-insert; synthesize verified receipt and resume switch
                    pg_res = {"new_rows_inserted": m_wave, "release_id_for_new_rows": pg_tag, "recovered_existing_committed_pg_batch": True, "production_historical_tables_untouched": True, "verified_pg_rows_for_release_id": pg_rows_existing}
                    pg_res_p.write_text(json.dumps(pg_res, ensure_ascii=False, indent=2), encoding="utf-8")
                else:
                    if pg_res_p.exists():
                        pg_res = json.loads(pg_res_p.read_text(encoding="utf-8"))
                        assert int(pg_res["new_rows_inserted"]) == m_wave and pg_res["release_id_for_new_rows"] == pg_tag
                    else:
                        py_bin = r"D:\Anaconda_envs\PulseWeave\python.exe"
                        env = dict(os.environ, PYTHONNOUSERSITE="1", PYTHONIOENCODING="utf-8",
                                   P10_INGEST_PARQUET=rel_done["published_rows_for_pg_parquet"],
                                   P10_INGEST_RELEASE_ID=pg_tag,
                                   P10_INGEST_RESULT_JSON=str(pg_res_p))
                        p2 = subprocess.run([py_bin, "-s", "-X", "utf8", str(TOOLS / "pg_ingest_increment.py")], capture_output=True, text=True, encoding="utf-8", env=env, timeout=1800, creationflags=NO_WIN)
                        (local_wd / "pg_ingest_stdout.log").write_text(p2.stdout + "\n---STDERR---\n" + p2.stderr, encoding="utf-8")
                        if p2.returncode != 0 or not pg_res_p.exists():
                            # Re-query PG in case transaction COMMITTED before transport error: only skip if exact release rows verified
                            pg_after_err = pg_wave_row_count(wave_id)
                            if pg_after_err == m_wave:
                                pg_res = {"new_rows_inserted": m_wave, "release_id_for_new_rows": pg_tag, "recovered_after_transport_error_commit_verified": True, "production_historical_tables_untouched": True, "verified_pg_rows_for_release_id": pg_after_err}
                                pg_res_p.write_text(json.dumps(pg_res, ensure_ascii=False, indent=2), encoding="utf-8")
                            else:
                                write_ack_and_continue(st, wave_id, wave_dir_remote, "FAILED_PG_INGEST_ROLLED_BACK_NO_SWITCH", {})
                                continue
                        else:
                            pg_res = json.loads(pg_res_p.read_text(encoding="utf-8"))
                assert int(pg_res["new_rows_inserted"]) == m_wave and pg_res["production_historical_tables_untouched"] is True

            # Package upload to unique new dir
            new_rel_dir = f"/home/ubuntu/rads/releases/rads-product-8.3.0-candidate-p10-wave{wave_id}"
            r_tdir = run_cmd(["bash", TCSH, f"test -f {new_rel_dir}/RELEASE_MANIFEST.json && echo EXIST || echo MISSING"], timeout=30).stdout.decode().strip()
            if r_tdir != "EXIST":
                raw = run_cmd(["bash", AUTODL, f"cd {rel_done['package_dir']} && tar -czf - ."], timeout=300).stdout
                tsha = hashlib.sha256(raw).hexdigest()
                tmp_tgz = f"/home/ubuntu/rads/releases/.p10_w{wave_id}_pkg_upload.tar.gz"
                run_cmd(["bash", TCSH, f"cat > {tmp_tgz}"], input_bytes=raw, timeout=300)
                assert run_cmd(["bash", TCSH, f"sha256sum {tmp_tgz}"], timeout=60).stdout.decode().split()[0] == tsha
                up_py = f'''
import tarfile, os, json, shutil
from pathlib import Path
target = Path("{new_rel_dir}")
ext = Path("/home/ubuntu/rads/releases/.p10_w{wave_id}_extract_tmp")
if ext.exists():
    shutil.rmtree(ext)
ext.mkdir()
with tarfile.open("{tmp_tgz}", "r:gz") as tf:
    tf.extractall(ext, filter="data")
m = json.loads((ext / "RELEASE_MANIFEST.json").read_text(encoding="utf-8"))
assert m.get("release_id") == "rads-product-8.3.0-candidate"
assert not any(p.name == "research_facts_v3.parquet" for p in ext.rglob("*"))
os.replace(ext, target)
Path("{tmp_tgz}").unlink()
print("INSTALLED")
'''
                run_cmd(["bash", TCSH, "python3 -"], input_bytes=up_py.encode("utf-8"), timeout=180)

            # Probes from this wave's published rows
            meta_py = f'''
import pandas as pd, json
df = pd.read_parquet({json.dumps(rel_done["published_rows_for_pg_parquet"])})
sample_titles, seen_t = [], set()
for r in df.sort_values("post_date", ascending=False).to_dict("records"):
    t = r["title_masked"] or ""
    if len(t) < 6 or t in seen_t:
        continue
    seen_t.add(t)
    sample_titles.append({{"title": t, "city_id": str(r["city_id"])}})
    if len(sample_titles) >= 20:
        break
print("META_JSON" + json.dumps({{"sample_titles": sample_titles}}, ensure_ascii=False))
'''
            out_m = run_cmd(["bash", AUTODL, "/root/autodl-tmp/rads/venv/bin/python -"], input_bytes=meta_py.encode("utf-8"), timeout=120).stdout.decode("utf-8")
            mdata = json.loads(out_m.split("META_JSON")[1].strip())
            stop_words = {"关于", "请问", "咨询", "反映", "投诉", "建议", "领导", "你好", "您好", "问题", "希望", "请求", "情况", "我们", "本人"}
            probes, seen_kw = [], set()
            for item in mdata["sample_titles"]:
                for w in jieba.lcut(item["title"]):
                    if w in stop_words or w in seen_kw or len(w) < 2 or len(w) > 6 or not all("\u4e00" <= ch <= "\u9fff" for ch in w):
                        continue
                    probes.append({"keyword": w, "city_id": item["city_id"]})
                    seen_kw.add(w)
                    break
                if len(probes) >= 5:
                    break

            sw_res_name = f"WAVE_{wave_id}_SWITCH_RESULT.json"
            if already_live:
                # Already switched in previous attempt -> fetch existing result if present, else verify live QA via remote script skip
                r_old = run_cmd(["bash", TCSH, f"cat /home/ubuntu/rads/p10_deploy/{sw_res_name}"], check=False, timeout=60)
                if r_old.returncode == 0 and r_old.stdout.strip():
                    sw_res = json.loads(r_old.stdout.decode("utf-8"))
                else:
                    write_ack_and_continue(st, wave_id, wave_dir_remote, "ABORTED_LIVE_ALREADY_NEW_BUT_NO_SWITCH_RESULT", {"verified_live_stat_rows_after": new_stat})
                    continue
            else:
                # Final CAS check immediately before switch
                live_pre = live_8082_state()
                if int(live_pre["stat"]) != prev_stat:
                    write_ack_and_continue(st, wave_id, wave_dir_remote, f"ABORTED_FINAL_CAS_LIVE_CHANGED({live_pre['stat']})", {"verified_live_stat_rows_after": int(live_pre["stat"])})
                    continue
                b64doc = __import__("base64").b64encode(b"SELECT count(*) FROM p10_incr.search_document").decode("ascii")
                doc_cnt = int(run_cmd(["bash", TCSH, "python3 /home/ubuntu/rads/p10_deploy/pg_scalar_stdin.py " + b64doc], timeout=60).stdout.decode().strip())
                cfg = {
                    "new_release_dir": new_rel_dir, "new_release_id": "rads-product-8.3.0-candidate",
                    "old_release_id": live_pre["rel"], "pg_batch_tag": pg_tag,
                    "snapshot_id": f"p10-wave{wave_id}", "new_data_updated_at": rel_done["data_updated_at"],
                    "search_table_envs": {
                        "RADS_SEARCH_IDENTITY_TABLE": "p10_incr.research_identity",
                        "RADS_SEARCH_LABELS_TABLE": "p10_incr.research_identity_labels_phase83",
                        "RADS_SEARCH_INDEX_TABLE": "p10_incr.search_document_index_phase83",
                        "RADS_SEARCH_DOCUMENT_TABLE": "p10_incr.search_document",
                        "RADS_SEARCH_COVERAGE_TABLE": "p10_incr.search_coverage_phase83",
                    },
                    "expected_search_doc_count": doc_cnt,
                    "expected_new_release_rows_in_pg": m_wave,
                    "result_json_name": sw_res_name,
                    "fulltext_probes": probes[:5],
                    "prod_ri_count_before": 4582548,
                }
                cfg_p_local = local_wd / f"wave_{wave_id}_switch_config.json"
                cfg_p_local.write_text(json.dumps(cfg, ensure_ascii=False, indent=2), encoding="utf-8")
                cfg_remote = f"/home/ubuntu/rads/p10_deploy/wave_{wave_id}_switch_config.json"
                run_cmd(["bash", TCSH, f"cat > {cfg_remote}"], input_bytes=json.dumps(cfg, ensure_ascii=False).encode("utf-8"), timeout=60)
                run_cmd(["bash", TCSH, f"python3 /home/ubuntu/rads/p10_deploy/stage_and_switch_batch1.py {cfg_remote} > /home/ubuntu/rads/p10_deploy/switch_wave_{wave_id}_stdout.log 2>&1"], timeout=1500, check=False)
                sw_res = json.loads(run_cmd(["bash", TCSH, f"cat /home/ubuntu/rads/p10_deploy/{sw_res_name}"], timeout=60).stdout.decode("utf-8"))
                st["last_switch_epoch"] = time.time()
                save_state(st)

            live_after = live_8082_state()
            status_str = sw_res.get("status")
            if int(live_after["stat"]) == new_stat:
                st["expected_data_mount_src"] = new_rel_dir
                save_state(st)
            (EVIDENCE_DIR / f"腾讯云第{wave_id}波增量入库与上线验收凭据.json").write_text(json.dumps({
                "wave_id": wave_id, "status": status_str, "m_wave_published_this_wave": m_wave,
                "verified_live_stat_rows_before_expected_after": [prev_stat, new_stat, live_after["stat"]],
                "release_build_summary": {k: rel_done[k] for k in ("data_updated_at", "m_wave_published", "stats_rows_prev_to_new", "hard_checks")},
                "switch_result": sw_res,
            }, ensure_ascii=False, indent=2), encoding="utf-8")

            ack = {"wave_id": wave_id, "status": status_str, "verified_live_stat_rows_after": int(live_after["stat"]), "finished_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}
            remote_write_atomic(f"{wave_dir_remote}/TENCENT_PUBLISH_RESULT.json", json.dumps(ack, ensure_ascii=False, indent=2))
            st["handled_waves"][wkey] = {"status": status_str, "at_utc": ack["finished_at_utc"], "verified_live_stat_rows_after": int(live_after["stat"]), "ack": ack}
            save_state(st)
            save_status({"state": "WAVE_FINISHED", "wave_id": wave_id, "status": status_str, "m_wave": m_wave})

        except Exception as e:
            import traceback
            (WORK / f"wave_{wave_id}_error.log").write_text(traceback.format_exc(), encoding="utf-8")
            save_status({"state": "WAVE_PUBLISHER_EXCEPTION_WILL_RETRY_OR_CHECK_CAS", "wave_id": wave_id, "error": str(e)[:300]})
            time.sleep(180)
      except Exception as e:
        import traceback
        with open(WORK / "publisher_loop_errors.log", "a", encoding="utf-8") as _lf:
            _lf.write("\n=== " + time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()) + " ===\n" + traceback.format_exc() + "\n")
        try:
            save_status({"state": "LOOP_TRANSIENT_ERROR_RETRYING", "error_type": type(e).__name__})
        except Exception:
            pass
        time.sleep(30)


if __name__ == "__main__":
    main()
