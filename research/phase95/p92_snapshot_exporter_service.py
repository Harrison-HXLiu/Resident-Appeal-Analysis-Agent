"""Phase 9.4 snapshot & unified candidate dataset exporter daemon (offline, zero network I/O).

Keeps Phase 9.3 base snapshot export behavior unchanged (10-min releases + atomic current symlink + keep 12 +
EXPORTER_HEARTBEAT.json), and additionally runs the unified cross-pool candidate dataset build (Quality V2 base +
Pass 3 increment + AutoDL online increments, exact V2 schema) into the persistent candidate_asset directory.

SIGTERM clean exit. Runs under supervisord at nice(19).
"""
from __future__ import annotations

import json
import os
import signal
import sqlite3
import sys
import time
from pathlib import Path

for _p in (
    "/ssd/rads_phase92_code/configs",
    "/home/ubuntu/rads_phase90_code_v2/data-pipeline/src",
    "/root/autodl-tmp/p93_persistent/home_ubuntu/rads_phase90_code_v2/data-pipeline/src",
    "/ssd/rads_phase92_code",
    "/root/autodl-tmp/p93_persistent/ssd/rads_phase92_code",
    "/ssd/rads_phase91/deep_code",
):
    if os.path.isdir(_p) and _p not in sys.path:
        sys.path.insert(0, _p)

import p92_message_collector as MSG_MOD  # noqa: E402
import p94_unified_dataset as UNI  # noqa: E402
import p94_stats_candidate_harvester as HARV  # noqa: E402
import p94_sixdim_autoconverge as ACV  # noqa: E402

WORK = Path("/ssd/rads_phase91/online_crawl")
OUT_BASE = WORK / "msg_snapshots"
STOP_FILE = OUT_BASE / "STOP_EXPORTER"
INTERVAL_S = 600.0


def main() -> None:
    try:
        os.nice(19)
    except Exception:
        pass
    OUT_BASE.mkdir(parents=True, exist_ok=True)
    releases = OUT_BASE / "releases"
    releases.mkdir(exist_ok=True)
    cur_link = OUT_BASE / "current"

    stop_flag = {"stop": False}

    def on_term(signum, frame):
        stop_flag["stop"] = True

    signal.signal(signal.SIGTERM, on_term)
    signal.signal(signal.SIGINT, on_term)

    city_meta = json.loads(Path("/ssd/rads_phase91/deep_code/city289_meta.json").read_text(encoding="utf-8"))
    db_path = WORK / "crawl_state.sqlite"

    while not stop_flag["stop"] and not STOP_FILE.exists():
        t0 = time.time()
        try:
            import shutil as _shx
            if _shx.disk_usage(str(WORK)).free < 8 * 1024**3:
                hb_low = {"at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "state": "RUNNING_LOW_DISK_SKIPPING_WRITES", "min_free_gib_required": 8}
                tmp_low = OUT_BASE / "EXPORTER_HEARTBEAT.json.tmp"
                tmp_low.write_text(json.dumps(hb_low, ensure_ascii=False, indent=2), encoding="utf-8")
                os.replace(str(tmp_low), str(OUT_BASE / "EXPORTER_HEARTBEAT.json"))
                time.sleep(30.0)
                continue
        except OSError:
            pass
        hb = {}
        uni_err = None
        try:
            con = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True, timeout=30)
            m_ext = MSG_MOD.MessageExtension.__new__(MSG_MOD.MessageExtension)
            m_ext.con = con
            m_ext.work = WORK
            m_ext.msg_root = WORK / "msg_sources"
            (m_ext.msg_root / "exports").mkdir(parents=True, exist_ok=True)
            m_ext.city_meta = city_meta
            rel_name = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
            rel_dir = releases / rel_name
            rel_dir.mkdir(parents=True, exist_ok=True)
            summary = m_ext.export_snapshots(rel_dir)
            con.close()

            tmp_link = OUT_BASE / f".current_{os.getpid()}"
            if tmp_link.exists() or tmp_link.is_symlink():
                tmp_link.unlink()
            os.symlink(str(rel_dir), str(tmp_link))
            os.replace(str(tmp_link), str(cur_link))

            uni_summary = {}
            try:
                uman = UNI.run_cycle(WORK)
                uni_summary = {
                    "canonical_unique": uman["record_count_distinctions"]["canonical_unique_rows_after_cross_pool_dedupe"],
                    "retained_members": uman["record_count_distinctions"]["retained_source_member_rows_after_quality_gate"],
                    "bridge_rows": uman["record_count_distinctions"]["cross_source_dedupe_bridge_rows"],
                    "net_change_vs_v2_369207": uman["net_change_relative_to_quality_v2_canonical_baseline"]["net_canonical_change_vs_v2_369207"],
                    "new_groups_this_cycle": uman["record_count_distinctions"]["genuinely_new_canonical_groups_this_cycle_vs_previous_snapshot"],
                    "reply_updates_this_cycle": uman["record_count_distinctions"]["existing_canonical_reply_updates_this_cycle"],
                    "release_dir": uman["release_dir"],
                }
                (UNI.CAND_ROOT / "LAST_CYCLE_ERROR.txt").unlink(missing_ok=True)
            except Exception as ue:
                import traceback
                uni_err = f"{type(ue).__name__}: {str(ue)[:300]}"
                UNI.CAND_ROOT.mkdir(parents=True, exist_ok=True)
                (UNI.CAND_ROOT / "LAST_CYCLE_ERROR.txt").write_text(f"{time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime())}\n{traceback.format_exc()[-1500:]}", encoding="utf-8")

            harv_summary = {}
            harv_err = None
            try:
                harv_summary = HARV.run_harvest_cycle(WORK, Path("/root/autodl-tmp/p93_persistent/sixdim_candidates"), max_files_per_cycle=500)
            except Exception as he:
                import traceback
                harv_err = f"{type(he).__name__}: {str(he)[:300]}"
                hdir = Path("/root/autodl-tmp/p93_persistent/sixdim_candidates")
                hdir.mkdir(parents=True, exist_ok=True)
                (hdir / "LAST_HARVEST_ERROR.txt").write_text(f"{time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime())}\n{traceback.format_exc()[-1500:]}", encoding="utf-8")

            acv_summary = {}
            acv_err = None
            try:
                ed_dir = Path("/root/autodl-tmp/p93_persistent/sixdim_engine")
                if (ed_dir / "engine_config.json").is_file():
                    acv_full = ACV.run_autoconverge_cycle(
                        ed_dir, ed_dir / "out",
                        "/root/autodl-tmp/p93_persistent/sixdim_candidates/verified_official_candidates_latest.json",
                    )
                    acv_summary = {
                        "status": acv_full.get("status"), "reused_cached": acv_full.get("reused_cached"),
                        "candidate_master_version": acv_full.get("candidate_master_version"),
                        "six_dim_all_complete_v8": acv_full.get("six_dim_all_complete_cities_v8"),
                        "gap_summary": acv_full.get("gap_summary"),
                        "autoconv_extra_surviving_new_rows": acv_full.get("autoconv_extra_surviving_new_rows"),
                    }
            except Exception as ae:
                import traceback
                acv_err = f"{type(ae).__name__}: {str(ae)[:300]}"

            hb = {
                "at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "state": "RUNNING",
                "latest_release_dir": str(rel_dir), "current_symlink": str(cur_link),
                "clean_rows_total_all_sources": summary["clean_rows_total_all_sources"],
                "unified_canonical_deduped_rows": summary["unified_canonical_deduped_rows"],
                "unified_canonical_with_reply": summary["unified_canonical_with_reply"],
                "unified_candidate_dataset": uni_summary,
                "unified_dataset_error": uni_err,
                "sixdim_harvester": harv_summary,
                "sixdim_harvester_error": harv_err,
                "sixdim_autoconverge": acv_summary,
                "sixdim_autoconverge_error": acv_err,
                "elapsed_s": round(time.time() - t0, 2),
            }
            tmp_hb = OUT_BASE / "EXPORTER_HEARTBEAT.json.tmp"
            tmp_hb.write_text(json.dumps(hb, ensure_ascii=False, indent=2), encoding="utf-8")
            os.replace(str(tmp_hb), str(OUT_BASE / "EXPORTER_HEARTBEAT.json"))
            with (OUT_BASE / "export_history.jsonl").open("a", encoding="utf-8") as f:
                f.write(json.dumps({"at": hb["at"], "clean_rows_total": summary["clean_rows_total_all_sources"], "canonical_deduped": summary["unified_canonical_deduped_rows"], "with_reply": summary["unified_canonical_with_reply"], "release": str(rel_dir), "unified_candidate_canonical": uni_summary.get("canonical_unique")}, ensure_ascii=False) + "\n")
            if sum(1 for _ in (OUT_BASE / "export_history.jsonl").open("r", encoding="utf-8")) > 8000:
                lines = (OUT_BASE / "export_history.jsonl").read_text(encoding="utf-8", errors="replace").splitlines()[-4000:]
                tl = OUT_BASE / "export_history.jsonl.tmp"
                tl.write_text("\n".join(lines) + "\n", encoding="utf-8")
                os.replace(str(tl), str(OUT_BASE / "export_history.jsonl"))

            all_rel = sorted(releases.iterdir(), key=lambda p: p.name)
            for old in all_rel[:-12]:
                import shutil
                shutil.rmtree(str(old), ignore_errors=True)
        except Exception as e:
            (OUT_BASE / "EXPORTER_ERROR.txt").write_text(f"{time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime())} {type(e).__name__}: {str(e)[:300]}", encoding="utf-8")
        else:
            (OUT_BASE / "EXPORTER_ERROR.txt").unlink(missing_ok=True)

        end = time.monotonic() + INTERVAL_S
        while not stop_flag["stop"] and not STOP_FILE.exists() and time.monotonic() < end:
            time.sleep(1.0)


if __name__ == "__main__":
    main()
