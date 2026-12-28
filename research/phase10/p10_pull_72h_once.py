# -*- coding: utf-8 -*-
"""One-shot windowless 72h maturity artifact puller (no console window, exits after pull or final timeout)."""
import calendar
import hashlib
import json
import subprocess
import time
from pathlib import Path

OUT_DIR = Path(r"E:\居民政治诉求分析AGENT\02_ACTIVE\phase10_2026_research\outputs\post_round2_expansion_20261226")
OUT_DIR.mkdir(parents=True, exist_ok=True)
DEST = OUT_DIR / "P10_72H_NEW_CONC_MATURITY.json"
RECEIPT = OUT_DIR / "P10_72H_PULL_RECEIPT.json"
TCSH = str(Path.home() / ".rads_ctl" / "tencentssh.sh")
AUTODL = str(Path.home() / ".rads_ctl" / "autodlssh.sh")
REMOTE = "/ssd/rads_phase91/online_crawl/p10_maturity_windows/P10_72H_NEW_CONC_MATURITY.json"

TARGET_EPOCH = calendar.timegm(time.strptime("2026-12-29T08:50:00Z", "%Y-%m-%dT%H:%M:%SZ"))
MIN_REMOTE_MTIME = calendar.timegm(time.strptime("2026-12-29T08:35:00Z", "%Y-%m-%dT%H:%M:%SZ"))
NO_WIN = getattr(subprocess, "CREATE_NO_WINDOW", 0x08000000)


def run(cmd, timeout=90):
    return subprocess.run(cmd, capture_output=True, timeout=timeout, creationflags=NO_WIN)


def log_status(obj):
    obj["ts_utc"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    RECEIPT.write_text(json.dumps(obj, ensure_ascii=False, indent=2), encoding="utf-8")


now = time.time()
if now < TARGET_EPOCH:
    time.sleep(TARGET_EPOCH - now)

for attempt in range(1, 10):
    try:
        mtime_p = run(["bash", AUTODL, f"stat -c %Y {REMOTE}"], timeout=40)
        mtime = int(mtime_p.stdout.decode().strip()) if mtime_p.returncode == 0 and mtime_p.stdout.strip() else 0
        if mtime < MIN_REMOTE_MTIME:
            log_status({"state": "WAITING_REMOTE_72H_MATURITY_FILE", "attempt": attempt, "remote_mtime": mtime})
            time.sleep(600)
            continue
        raw = run(["bash", AUTODL, f"cat {REMOTE}"], timeout=60).stdout
        rsha = run(["bash", AUTODL, f"sha256sum {REMOTE}"], timeout=40).stdout.decode().split()[0]
        lsha = hashlib.sha256(raw).hexdigest()
        doc = json.loads(raw.decode("utf-8"))
        tmp = DEST.with_suffix(".json.tmp")
        tmp.write_bytes(raw)
        import os
        os.replace(tmp, DEST)
        log_status({
            "state": "PULLED_AND_SHA256_VERIFIED" if lsha == rsha else "SHA256_MISMATCH",
            "attempt": attempt,
            "local_path": str(DEST),
            "local_sha256": lsha,
            "remote_sha256": rsha,
            "remote_mtime_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(mtime)),
            "matured_flag_in_doc": doc.get("matured"),
        })
        break
    except Exception as e:
        log_status({"state": "PULL_ERROR_RETRYING", "attempt": attempt, "error": str(e)[:200]})
        time.sleep(300)
else:
    log_status({"state": "GAVE_UP_AFTER_9_ATTEMPTS"})
