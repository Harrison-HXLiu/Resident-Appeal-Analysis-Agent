#!/usr/bin/env python3
"""Phase 8.2 — validate completed full-scan shards against FULL_SCAN_MANIFEST_V1.json:
JSON parse, n == manifest shard rows, pred parquet readable, row count == n, sample_id unique.
Optional --quarantine-invalid renames bad .json/.pred.parquet to *.bad so the resume runner will redo them."""
from __future__ import annotations

import argparse
import glob
import json
import time
from pathlib import Path

import pandas as pd

BASE = Path("/root/autodl-tmp/rads/outputs/phase82/national_rescan_v2_2026")
MAN = BASE / "FULL_SCAN_MANIFEST_V1.json"
OUT_DIR = BASE / "full_scan_v1"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--quarantine-invalid", action="store_true")
    ap.add_argument("--out", default=str(BASE / "FULL_SCAN_VALIDATION_V1.json"))
    args = ap.parse_args()
    man = json.load(open(MAN, encoding="utf-8"))
    exp = {int(s["shard"]): int(s["rows"]) for s in man["shards"]}
    jsons = sorted(glob.glob(str(OUT_DIR / "shard_*.json")))
    valid = 0; missing_pred = 0; bad = []
    for jf in jsons:
        tag_s = Path(jf).name.replace("shard_", "").replace(".json", "")
        try:
            shard = int(tag_s)
            e = exp[shard]
        except Exception:
            continue
        pf = jf.replace(".json", ".pred.parquet")
        ok = True; reason = ""
        j = None
        try:
            j = json.load(open(jf, encoding="utf-8"))
            if int(j.get("n", -1)) != e:
                ok = False; reason = f"json_n={j.get('n')} expected={e}"
        except Exception as ex:
            ok = False; reason = "json_parse_error:" + str(ex)[:80]
        if ok and not Path(pf).exists():
            ok = False; reason = "pred_missing"; missing_pred += 1
        if ok:
            try:
                d = pd.read_parquet(pf, columns=["sample_id"])
                if len(d) != e:
                    ok = False; reason = f"pred_rows={len(d)} expected={e}"
                elif d["sample_id"].astype(str).nunique() != e:
                    ok = False; reason = "duplicate_sample_id"
            except Exception as ex:
                ok = False; reason = "pred_parse_error:" + str(ex)[:80]
        if ok:
            valid += 1
        else:
            bad.append({"shard": shard, "file": Path(jf).name, "reason": reason})
            if args.quarantine_invalid:
                for f in (jf, pf):
                    p = Path(f)
                    if p.exists():
                        try:
                            p.rename(p.with_suffix(p.suffix + ".bad"))
                        except Exception:
                            pass
    done_shards = len(jsons)
    res = {"schema": "rads-full-scan-validation-v1", "generated_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
           "shards_with_json": done_shards, "valid_complete_shards": valid, "bad_shards": len(bad), "bad_details": bad[:50],
           "quarantined": bool(args.quarantine_invalid), "total_expected_shards": int(man["n_shards"]),
           "status": "PASS" if not bad else "HAS_INVALID", "note": "If bad shards exist, run run_p82_full_scan.sh again (it will redo only missing/invalid shards after quarantine)."}
    Path(args.out).write_text(json.dumps(res, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({k: res[k] for k in ["shards_with_json", "valid_complete_shards", "bad_shards", "status"]}, ensure_ascii=False))


if __name__ == "__main__":
    main()
