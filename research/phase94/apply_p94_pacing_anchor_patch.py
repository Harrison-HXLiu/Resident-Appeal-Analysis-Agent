"""Reproducible patch for official_global_collector_lab.py pacing anchor ordering (Phase 9.4).

Problem fixed: anchor timestamps (self.last_wire_mono/last_wire_wall) were set BEFORE self.db.set_meta()
which performs a SQLite commit. Under concurrent WAL commit latency jitter (e.g. 150ms fsync stall),
http_audit.ts_wall_start (recorded after set_meta returns) differed from the anchor by the variable commit
duration, compressing measured adjacent ts_wall_start gaps (observed min 12.49963s, 0.37ms below 12.5s floor).

Fix: persist meta using a pre-commit timestamp for restart recovery, then set in-memory anchor
self.last_wire_mono / self.last_wire_wall AFTER the commit as the last statements before return.

Usage: python apply_p94_pacing_anchor_patch.py --input <orig.py> --output <out.py> [--expect-sha SHA256]
"""
from __future__ import annotations

import argparse, hashlib
from pathlib import Path

BASE_SHA256 = "792c10b24b64d18003fcda5fc64563d08753e3bf00de7822622759513f437316"
BASE_BYTES = 67929

OLD = (
    "        self.last_wire_mono = time.monotonic()\n"
    "        self.last_wire_wall = time.time()\n"
    "        self.db.set_meta(\"last_wire_wall\", repr(self.last_wire_wall))\n"
    "        return True\n"
)
NEW = (
    "        _persist_wall = time.time()\n"
    "        self.db.set_meta(\"last_wire_wall\", repr(_persist_wall))\n"
    "        self.last_wire_mono = time.monotonic()\n"
    "        self.last_wire_wall = time.time()\n"
    "        return True\n"
)


def patch_bytes(raw: bytes) -> bytes:
    text = raw.decode("utf-8").replace("\r\n", "\n")
    assert text.count(OLD) == 1, f"anchor block count {text.count(OLD)} != 1"
    out = text.replace(OLD, NEW, 1).encode("utf-8")
    compile(out, "<official_global_collector_lab>", "exec")
    return out


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--input", type=Path, required=True)
    ap.add_argument("--output", type=Path, required=True)
    ap.add_argument("--expect-sha", default=BASE_SHA256)
    args = ap.parse_args()
    raw = args.input.read_bytes()
    sha = hashlib.sha256(raw).hexdigest()
    if args.expect_sha and sha != args.expect_sha:
        raise AssertionError(f"base sha mismatch: {sha} != {args.expect_sha}")
    out = patch_bytes(raw)
    args.output.write_bytes(out)
    print("P94 PACING PATCH OK out_sha256=" + hashlib.sha256(out).hexdigest() + " bytes=" + str(len(out)))


if __name__ == "__main__":
    main()
