"""RADS Phase 7.2 - T1 batch validation driver.

Reuses validate_batches.check() against the T1 input/output directories and keeps
its own hash-registration state so that a changed input file can never be silently
re-registered as COMPLETED.

Usage:
  python validate_t1_batches.py            validate all T1 batches
  python validate_t1_batches.py --selftest run negative tests
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import pandas as pd  # noqa: E402

import validate_batches as vb  # noqa: E402

K = vb.K
IN_DIR = K / "input_batches_t1"
OUT_DIR = K / "output_t1"
STATE = K / "BATCH_STATE_T1.json"


def main() -> None:
    l1s, l2p, l3p = vb.load_tax()
    if len(sys.argv) > 1 and sys.argv[1] == "--selftest":
        vb.run_selftest(l1s, l2p, l3p)
        return

    state = json.loads(STATE.read_text(encoding="utf-8")) if STATE.exists() else {"batches": {}}
    names = sorted(p.stem for p in IN_DIR.glob("t1_batch_*.jsonl"))
    results = [vb.check(n, l1s, l2p, l3p, in_dir=IN_DIR, out_dir=OUT_DIR) for n in names]

    for r in results:
        prev = state["batches"].get(r["batch"])
        if prev and prev.get("input_sha256") and prev["input_sha256"] != r["input_sha256"]:
            r["passed"] = False
            r["reason"] = "input hash changed since registration; must re-annotate"
            r["hash_tampered"] = True
        if r["passed"]:
            state["batches"][r["batch"]] = {
                "status": "COMPLETED", "rows": r["out_count"],
                "input_sha256": r["input_sha256"], "output_sha256": r["output_sha256"],
                "taxonomy_version": vb.TAXONOMY_VERSION, "schema_version": vb.SCHEMA_VERSION,
                "codebook_version": vb.CODEBOOK_VERSION,
                "verified_at": pd.Timestamp.now().isoformat()}
        elif r.get("reason") != "missing file":
            state["batches"][r["batch"]] = {
                "status": "INCOMPLETE",
                "reason": r.get("reason") or f"schema_errors={r['schema_errors']}",
                "input_sha256": r["input_sha256"], "output_sha256": r.get("output_sha256")}
    state["policy"] = ("COMPLETED only if count/ID/schema/hierarchy/secondary-exclusivity/"
                       "version/input-hash all pass; input hash change invalidates the batch")
    STATE.write_text(json.dumps(state, ensure_ascii=False, indent=2), encoding="utf-8")

    done = [r for r in results if r["passed"]]
    print(f"T1 batches {len(done)}/{len(results)} passed | rows {sum(r['out_count'] for r in done)}")
    for r in results:
        if not r["passed"]:
            print(f"  FAIL {r['batch']}: {r.get('reason')} schema_errors={r.get('schema_errors')}")
            for e in r.get("error_samples", []):
                print(f"      {e}")


if __name__ == "__main__":
    main()
