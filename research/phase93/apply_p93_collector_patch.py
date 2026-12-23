"""Reproducible patch for p92_message_collector.py adding msg_reply_refresh kind mapping.

Base input: Phase 9.2 lab p92_message_collector.py
  sha256 = 05def73af6b898c0b975de7b2cd2ff585ae2f86a9b9e6b9269a364cd6f5114cc (100,354 bytes)
Output: Phase 9.3 patched p92_message_collector.py
  sha256 = d57f4492e3e40592543181285a7f0ef0b9c8dcd7fc015d121cb3c23b1ed37107 (100,426 bytes)

Also verify official_global_collector_lab.py is untouched (sha256 792c10b2..., 67,929 bytes).
Usage: python apply_p93_collector_patch.py --input <p92_message_collector.py> --output <out.py>
"""
from __future__ import annotations

import argparse, hashlib
from pathlib import Path

EXPECTED_BASE_SHA = "05def73af6b898c0b975de7b2cd2ff585ae2f86a9b9e6b9269a364cd6f5114cc"
EXPECTED_OUT_SHA = "d57f4492e3e40592543181285a7f0ef0b9c8dcd7fc015d121cb3c23b1ed37107"

OLD = (
    "    def run_task(self, gc: Any, row: Any) -> bool:\n"
    "        source_key = row[\"msg_source_key\"]\n"
    "        kind = row[\"kind\"]\n"
    "        qurl = row[\"url\"]\n"
)
NEW = (
    "    def run_task(self, gc: Any, row: Any) -> bool:\n"
    "        source_key = row[\"msg_source_key\"]\n"
    "        kind = row[\"kind\"]\n"
    "        if kind == \"msg_reply_refresh\":\n"
    "            kind = \"msg_detail\"\n"
    "        qurl = row[\"url\"]\n"
)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--input", type=Path, required=True)
    ap.add_argument("--output", type=Path, required=True)
    args = ap.parse_args()
    raw = args.input.read_bytes()
    sha = hashlib.sha256(raw).hexdigest()
    assert sha == EXPECTED_BASE_SHA, f"Unexpected base sha256 {sha}; refuse to patch unverified base"
    text = raw.decode("utf-8").replace("\r\n", "\n")
    assert text.count(OLD) == 1, "Anchor run_task block count != 1"
    patched = text.replace(OLD, NEW, 1).encode("utf-8")
    out_sha = hashlib.sha256(patched).hexdigest()
    assert out_sha == EXPECTED_OUT_SHA, f"Output sha mismatch: {out_sha}"
    compile(patched, str(args.output), "exec")
    args.output.write_bytes(patched)
    print("PATCH OK sha256:", out_sha)


if __name__ == "__main__":
    main()
