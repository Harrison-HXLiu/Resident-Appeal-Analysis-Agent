# -*- coding: utf-8 -*-
"""Continuous bounded multi-wave Phase-10 engine on AutoDL (72h life, >=120 fresh DS-ok off289 pool per wave, linear tencent-published chain)."""
from __future__ import annotations

import glob
import json
import os
import subprocess
import sys
import time
import traceback
from pathlib import Path

sys.path.insert(0, "/root/autodl-tmp/p10_offline_work/p10_batch3_labels")
import p10_batch3_autodl_watcher as B3W  # proven selection + DS gate helpers (main guarded)
import pandas as pd
import pyarrow.parquet as pq

ROOT_W = Path("/root/autodl-tmp/p10_offline_work/p10_waves")
ROOT_W.mkdir(parents=True, exist_ok=True)
CHAIN_P = ROOT_W / "chain_state.json"
POINTER_P = ROOT_W / "LATEST_AWAITING_TENCENT.json"
STATUS_P = ROOT_W / "engine_status.json"
POOL_STATUS_P = ROOT_W / "pool_status.json"
LABELER = Path("/root/autodl-tmp/p10_offline_work/p10_wave_gpu_labels.py")
REL_BUILDER = Path("/root/autodl-tmp/p10_offline_work/p10_wave_release_builder.py")

TRIGGER_MIN = 120
TIMEOUT_SMALLBATCH_MIN = 30
MAX_WAIT_TIMEOUT_S = 2 * 3600
WAVE_MAX = 1500
POLL_S = 600
MAX_LIFE_S = 7 * 24 * 3600


def atomic_write_json(p: Path, obj):
    tmp = p.with_suffix(p.suffix + ".tmp")
    tmp.write_text(json.dumps(obj, ensure_ascii=False, indent=2), encoding="utf-8")
    os.replace(tmp, p)


def write_status(obj):
    obj["ts_utc"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    atomic_write_json(STATUS_P, obj)


def confirmed_or_pending_wave_dirs(chain):
    ok_dirs = set()
    for w in chain.get("tencent_published_waves", []):
        p = Path(w["published_rows_parquet"]).resolve()
        ok_dirs.add(p.parent)
    for dstr in chain.get("pending_tencent_queue", []):
        ok_dirs.add(Path(dstr).resolve())
    return ok_dirs


def reconcile_pending_queue(chain):
    # Keep ALL currently queued waves (with or without ack) until main loop consumes ack and removes them explicitly
    q = []
    for dstr in chain.get("pending_tencent_queue", []):
        wd = Path(dstr)
        if (wd / "WAVE_RELEASE_DONE.json").is_file():
            if str(wd.resolve()) not in [str(Path(x).resolve()) for x in q]:
                q.append(str(wd.resolve()))
    # Add orphan built wave dirs not in published chain, not abandoned, not already queued
    pub_ids = {int(w["wave_id"]) for w in chain.get("tencent_published_waves", [])}
    aban = {str(Path(x).resolve()) for x in chain.get("abandoned_wave_dirs", [])}
    for wd_p in sorted(ROOT_W.glob("wave_*")):
        if not wd_p.is_dir():
            continue
        if not (wd_p / "WAVE_RELEASE_DONE.json").is_file():
            continue
        try:
            wid = int(wd_p.name.split("_")[-1])
        except Exception:
            continue
        wres = str(wd_p.resolve())
        if wid not in pub_ids and wres not in aban and wres not in [str(Path(x).resolve()) for x in q]:
            q.append(wres)
    def _wkey(x):
        nm = Path(x).name.split("_")[-1]
        return int(nm) if nm.isdigit() else 999999
    q.sort(key=_wkey)
    chain["pending_tencent_queue"] = q
    if q:
        oldest = Path(q[0])
        rel_done = json.loads((oldest / "WAVE_RELEASE_DONE.json").read_text(encoding="utf-8"))
        chain["awaiting_tencent_wave"] = int(rel_done["wave_id"])
        chain["awaiting_wave_dir"] = str(oldest)
        atomic_write_json(POINTER_P, {"wave_id": int(rel_done["wave_id"]), "wave_dir": str(oldest), "m_wave_published": rel_done["m_wave_published"], "queue_depth": len(q)})
    else:
        chain["awaiting_tencent_wave"] = None
        chain.pop("awaiting_wave_dir", None)
        if POINTER_P.exists():
            POINTER_P.unlink()
    atomic_write_json(CHAIN_P, chain)
    return chain


def consume_oldest_ack_if_ready(chain):
    q = chain.get("pending_tencent_queue", [])
    if not q:
        return chain, False
    wd0 = Path(q[0])
    ack_p = wd0 / "TENCENT_PUBLISH_RESULT.json"
    if not ack_p.exists():
        return chain, False
    ack = json.loads(ack_p.read_text(encoding="utf-8"))
    rel_done = json.loads((wd0 / "WAVE_RELEASE_DONE.json").read_text(encoding="utf-8"))
    wid0 = int(rel_done["wave_id"])
    # Remove from queue BEFORE mutating baseline atomically
    chain["pending_tencent_queue"] = q[1:]
    if ack.get("status") == "PASS_INCREMENT_PUBLISHED_ON_TENCENT":
        # Idempotency guard: only append if wave_id not already recorded
        if not any(int(w["wave_id"]) == wid0 for w in chain.get("tencent_published_waves", [])):
            chain["tencent_published_waves"].append({
                "wave_id": wid0,
                "published_rows_parquet": str(wd0 / "wave_published_rows_for_pg.parquet"),
                "labels_parquet": str(wd0 / "wave_labels_for_release.parquet"),
            })
        chain["last_live_pkg"] = str(wd0 / "package")
        chain["last_live_stat_rows"] = int(ack["verified_live_stat_rows_after"])
        chain["consecutive_errors"] = 0
        print(f"WAVE_{wid0}_CONFIRMED_ON_TENCENT chain_stat={chain['last_live_stat_rows']} remaining_q={len(chain['pending_tencent_queue'])}", flush=True)
    else:
        wres = str(wd0.resolve())
        if wres not in chain.get("abandoned_wave_dirs", []):
            chain.setdefault("abandoned_wave_dirs", []).append(wres)
        print(f"WAVE_{wid0}_NOT_PUBLISHED status={ack.get('status')} (released back to pool, chain baseline unchanged)", flush=True)
    atomic_write_json(CHAIN_P, chain)
    chain = reconcile_pending_queue(chain)
    return chain, True

def wave_prior_used_pairs(chain):
    used_rids, used_nb, used_ch = set(), set(), set()
    ok_dirs = confirmed_or_pending_wave_dirs(chain)
    for d in ok_dirs:
        p = d / "input_selected.parquet"
        if p.exists():
            try:
                cols = list(pd.read_parquet(p).columns)
                usec = [c for c in ("record_id", "norm_body_hash", "content_hash") if c in cols]
                ddf = pd.read_parquet(p, columns=usec)
                if "record_id" in ddf: used_rids.update(str(x) for x in ddf["record_id"].dropna())
                if "norm_body_hash" in ddf: used_nb.update(str(x) for x in ddf["norm_body_hash"].dropna())
                if "content_hash" in ddf: used_ch.update(str(x) for x in ddf["content_hash"].dropna())
            except Exception:
                pass
    return used_rids, used_nb, used_ch


def main():
    DS = B3W.DS
    DS._init_privacy_scanner()
    off289_set = set(pd.read_parquet(B3W.OFF289_PARQ)["reporting_city_id"].astype(str).tolist())
    hist_hashes = set()
    pf = pq.ParquetFile("/root/autodl-tmp/rads/outputs/phase83/taxonomy_update/full_build_attr_v2/full_build/facts/research_facts_v3.parquet")
    for b in pf.iter_batches(batch_size=300000, columns=["v3_content_hash"]):
        hist_hashes.update(x for x in b.column("v3_content_hash").to_pylist() if x)

    if CHAIN_P.exists():
        chain = json.loads(CHAIN_P.read_text(encoding="utf-8"))
    else:
        chain = {
            "tencent_published_waves": [
                {"wave_id": 1, "published_rows_parquet": "/root/autodl-tmp/p10_offline_work/p10_batch1_release/batch1_published_rows.parquet",
                 "labels_parquet": "/root/autodl-tmp/p10_offline_work/p10_batch1_labels/batch1_labels_qc_pass.parquet"},
                {"wave_id": 2, "published_rows_parquet": "/root/autodl-tmp/p10_offline_work/p10_batch2_labels/batch2_published_rows_for_pg.parquet",
                 "labels_parquet": "/root/autodl-tmp/p10_offline_work/p10_batch2_labels/batch2_labels_published.parquet"},
            ],
            "next_wave_id": 3,
            "last_live_pkg": "/root/autodl-tmp/p10_offline_work/p10_batch2_release/package",
            "last_live_stat_rows": 4564915,
            "consecutive_errors": 0,
        }
        atomic_write_json(CHAIN_P, chain)

    chain = reconcile_pending_queue(chain)
    t_start = time.time()
    last_poll = 0.0
    while time.time() - t_start < MAX_LIFE_S:
        # 1. Durable pending Tencent queue reconciliation & ack consumption
        chain, did_consume = consume_oldest_ack_if_ready(chain)
        if did_consume:
            time.sleep(20)
            last_poll = 0.0
            continue
        if chain.get("pending_tencent_queue"):
            qdirs = chain["pending_tencent_queue"]
            wd0 = Path(qdirs[0])
            wid0 = int((json.loads((wd0 / "WAVE_RELEASE_DONE.json").read_text(encoding="utf-8")))["wave_id"])
            write_status({"state": "AWAITING_TENCENT_PUBLISH_ACK", "wave_id": wid0, "queue_depth": len(qdirs)})
            time.sleep(30)
            continue

        # 2. Pool selection on 10-min cadence
        if time.time() - last_poll < POLL_S and chain.get("_never_poll", 0) == 0:
            write_status({"state": "IDLE_BETWEEN_POOL_POLLS", "tencent_published_waves_count": len(chain["tencent_published_waves"]), "tencent_chain_stat_rows": chain["last_live_stat_rows"]})
            time.sleep(30)
            continue
        last_poll = time.time()
        try:
            ok_all, n_held, skip = B3W.select_and_gate(off289_set, hist_hashes)
            wr, wnb, wch = wave_prior_used_pairs(chain)
            fresh = [r for r in ok_all if str(r["record_id"]) not in wr and (not r.get("norm_body_hash") or r["norm_body_hash"] not in wnb) and (not r.get("content_hash") or r["content_hash"] not in wch)]
            bc = {"y26": len(fresh), "h2": sum(1 for r in fresh if r["post_date"] >= "2026-07-01"),
                  "q4": sum(1 for r in fresh if r["post_date"] >= "2026-10-01"), "dec": sum(1 for r in fresh if r["post_date"] >= "2026-12-01")}
            last_trig = float(chain.get("last_wave_trigger_epoch") or 0.0)
            timeout_trigger = len(fresh) >= TIMEOUT_SMALLBATCH_MIN and (time.time() - last_trig) >= MAX_WAIT_TIMEOUT_S
            atomic_write_json(POOL_STATUS_P, {"at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "fresh_ds_ok_official_289_unselected": len(fresh), "ds_held_now": n_held, "period_counts": bc, "trigger_threshold": TRIGGER_MIN, "timeout_smallbatch_min": TIMEOUT_SMALLBATCH_MIN, "timeout_trigger": timeout_trigger})
            write_status({"state": "POOL_CHECKED", "fresh_count": len(fresh), "trigger_threshold": TRIGGER_MIN, "timeout_trigger": timeout_trigger})
            if len(fresh) < TRIGGER_MIN and not timeout_trigger:
                time.sleep(30)
                continue
            chain["last_wave_trigger_epoch"] = time.time()

            wave_id = int(chain["next_wave_id"])
            wd = ROOT_W / f"wave_{wave_id:03d}"
            wd.mkdir(parents=True, exist_ok=True)
            sel = fresh[:WAVE_MAX]
            sel_df = pd.DataFrame(sel)
            tmp1 = wd / "input_rows.tmp.parquet"
            sel_df.to_parquet(tmp1, index=False, compression="zstd")
            os.replace(tmp1, wd / "input_rows.parquet")
            tmp2 = wd / "input_selected.parquet.tmp.parquet"
            sel_df.to_parquet(tmp2, index=False, compression="zstd")
            os.replace(tmp2, wd / "input_selected.parquet")

            write_status({"state": "RUNNING_WAVE_LABELS", "wave_id": wave_id, "input_n": len(sel)})
            env_l = dict(os.environ, PYTHONNOUSERSITE="1", PYTHONIOENCODING="utf-8", P10_WAVE_DIR=str(wd))
            with open(wd / "labeler.log", "wb") as lf:
                rl = subprocess.run(["/root/autodl-tmp/rads/venv/bin/python", "-B", str(LABELER)], stdin=subprocess.DEVNULL, stdout=lf, stderr=subprocess.STDOUT, env=env_l, timeout=3600)
            if rl.returncode != 0 or not (wd / "WAVE_LABEL_QC_SUMMARY.json").exists():
                raise RuntimeError(f"wave {wave_id} labeler rc={rl.returncode}")

            write_status({"state": "RUNNING_WAVE_RELEASE_BUILD", "wave_id": wave_id})
            env_r = dict(os.environ, PYTHONNOUSERSITE="1", PYTHONIOENCODING="utf-8", P10_WAVE_DIR=str(wd), P10_WAVE_ID=str(wave_id), P10_CHAIN_STATE_JSON=str(CHAIN_P))
            with open(wd / "release_build.log", "wb") as rf:
                rr = subprocess.run(["/root/autodl-tmp/rads/venv_web/bin/python", "-B", str(REL_BUILDER)], stdin=subprocess.DEVNULL, stdout=rf, stderr=subprocess.STDOUT, env=env_r, timeout=2400)
            rel_done_p = wd / "WAVE_RELEASE_DONE.json"
            if rr.returncode != 0 or not rel_done_p.exists():
                raise RuntimeError(f"wave {wave_id} release builder rc={rr.returncode}")
            rel_done = json.loads(rel_done_p.read_text(encoding="utf-8"))
            if not rel_done.get("all_hard_checks_pass") or int(rel_done.get("m_wave_published") or 0) <= 0:
                raise RuntimeError(f"wave {wave_id} hard checks failed or empty batch: {rel_done.get('hard_checks')} m={rel_done.get('m_wave_published')}")

            chain["next_wave_id"] = wave_id + 1
            atomic_write_json(wd / "AUTODL_WAVE_READY.json", rel_done)
            atomic_write_json(CHAIN_P, chain)
            chain = reconcile_pending_queue(chain)
            write_status({"state": "WAVE_READY_FOR_TENCENT", "wave_id": wave_id, "m_wave": rel_done["m_wave_published"], "pending_queue_depth": len(chain.get("pending_tencent_queue", []))})
            print(f"WAVE_{wave_id}_READY m_wave={rel_done['m_wave_published']}", flush=True)

        except Exception as e:
            tb = traceback.format_exc()
            (ROOT_W / f"engine_error_{int(time.time())}.log").write_text(tb, encoding="utf-8")
            print("WAVE_CYCLE_ERROR", str(e)[:300], flush=True)
            chain["consecutive_errors"] = int(chain.get("consecutive_errors") or 0) + 1
            if "wd" in locals() and not (Path(wd) / "WAVE_RELEASE_DONE.json").exists() and str(Path(wd).resolve()) not in chain.get("abandoned_wave_dirs", []):
                chain.setdefault("abandoned_wave_dirs", []).append(str(Path(wd).resolve()))
            # If wave_id was allocated/incremented, skip cleanly to next id (input rows already in exclusion ledger)
            if "wave_id" in locals():
                chain["next_wave_id"] = max(int(chain["next_wave_id"]), int(wave_id) + 1)
            atomic_write_json(CHAIN_P, chain)
            if POINTER_P.exists():
                POINTER_P.unlink()
            if chain["consecutive_errors"] >= 3:
                atomic_write_json(ROOT_W / "ENGINE_HALTED_CIRCUIT_BREAKER.json", {"at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "consecutive_errors": chain["consecutive_errors"], "last_error": str(e)[:500]})
                raise SystemExit(2)
            time.sleep(600)
            last_poll = time.time()

    atomic_write_json(ROOT_W / "ENGINE_MAX_LIFETIME_EXIT.json", {"at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "chain_state": chain})


if __name__ == "__main__":
    main()
