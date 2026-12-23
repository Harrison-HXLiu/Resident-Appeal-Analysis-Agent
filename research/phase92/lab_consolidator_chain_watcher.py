"""Detached lab watcher: waits for clean offline Excel rerun COMPLETED_VERIFIED, then runs unified consolidator."""
from __future__ import annotations
import json
import os
import subprocess
import time
from pathlib import Path

W = Path("/ssd/rads_phase92_offline")


def main():
    os.nice(19)
    st_path = W / "clean_rerun_driver_status.json"
    while True:
        st = json.loads(st_path.read_text(encoding="utf-8")) if st_path.exists() else {}
        if st.get("state") == "COMPLETED_VERIFIED":
            break
        if st.get("state") == "RECONCILIATION_FAILED":
            raise RuntimeError("offline clean rerun reconciliation failed; do not consolidate")
        time.sleep(30)

    logf = open(W / "consolidator_run.log", "wb")
    p = subprocess.Popen(
        ["nice", "-n", "15", "/ssd/envs/cty/bin/python", "-s", "-X", "utf8", "/ssd/rads_phase92_offline/lab_consolidate_p92_candidates.py"],
        stdin=subprocess.DEVNULL, stdout=logf, stderr=subprocess.STDOUT, start_new_session=True,
    )
    (W / "consolidator_chain_status.json").write_text(json.dumps({
        "state": "CONSOLIDATOR_LAUNCHED", "pid": p.pid, "at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
    }, ensure_ascii=False, indent=2), encoding="utf-8")


if __name__ == "__main__":
    main()
