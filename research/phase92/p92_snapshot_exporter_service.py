"""Lightweight offline snapshot exporter for Phase 9.2 online message candidates.

Zero network I/O. Reads crawl_state.sqlite (WAL, read-only queries) and writes Parquet snapshots
into timestamped release directories with atomic 'current' symlink swap. SIGTERM clean exit.
"""
from __future__ import annotations

import json
import os
import signal
import sqlite3
import sys
import time
from pathlib import Path

sys.path.insert(0, "/ssd/rads_phase91/deep_code")

import p92_message_collector as MSG_MOD  # noqa: E402

WORK = Path("/ssd/rads_phase91/online_crawl")
OUT_BASE = WORK / "msg_snapshots"
STOP_FILE = OUT_BASE / "STOP_EXPORTER"
INTERVAL_S = 600.0


def main() -> None:
    os.nice(19)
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
            con = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True, timeout=30)
            m_ext = MSG_MOD.MessageExtension.__new__(MSG_MOD.MessageExtension)
            m_ext.con = con
            m_ext.work = WORK
            m_ext.msg_root = WORK / "msg_sources"
            (m_ext.msg_root / "exports").mkdir(parents=True, exist_ok=True)
            m_ext.city_meta = city_meta
            # bind privacy_guard / hashes lazily for rule version strings if needed (export uses stored JSON only)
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

            hb = {
                "at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "state": "RUNNING",
                "latest_release_dir": str(rel_dir), "current_symlink": str(cur_link),
                "clean_rows_total_all_sources": summary["clean_rows_total_all_sources"],
                "unified_canonical_deduped_rows": summary["unified_canonical_deduped_rows"],
                "unified_canonical_with_reply": summary["unified_canonical_with_reply"],
                "elapsed_s": round(time.time() - t0, 2),
            }
            (OUT_BASE / "EXPORTER_HEARTBEAT.json").write_text(json.dumps(hb, ensure_ascii=False, indent=2), encoding="utf-8")
            with (OUT_BASE / "export_history.jsonl").open("a", encoding="utf-8") as f:
                f.write(json.dumps({"at": hb["at"], "clean_rows_total": summary["clean_rows_total_all_sources"], "canonical_deduped": summary["unified_canonical_deduped_rows"], "with_reply": summary["unified_canonical_with_reply"], "release": str(rel_dir)}, ensure_ascii=False) + "\n")
            # prune old releases keeping newest 12
            all_rel = sorted(releases.iterdir(), key=lambda p: p.name)
            for old in all_rel[:-12]:
                import shutil
                shutil.rmtree(str(old), ignore_errors=True)
        except Exception as e:
            (OUT_BASE / "EXPORTER_ERROR.txt").write_text(f"{time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime())} {type(e).__name__}: {str(e)[:300]}", encoding="utf-8")

        end = time.monotonic() + INTERVAL_S
        while not stop_flag["stop"] and not STOP_FILE.exists() and time.monotonic() < end:
            time.sleep(1.0)


if __name__ == "__main__":
    main()
