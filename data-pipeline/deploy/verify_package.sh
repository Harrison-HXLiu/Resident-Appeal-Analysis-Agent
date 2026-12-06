#!/usr/bin/env bash
# Verify the extracted release package against its manifest.
set -euo pipefail

PACKAGE_DIR="${1:-/opt/rads/current}"

python - "$PACKAGE_DIR" <<'PY'
import json
import hashlib
import sys
from pathlib import Path

root = Path(sys.argv[1])
manifest_path = root / "RELEASE_MANIFEST.json"
if not manifest_path.exists():
    raise SystemExit(f"MANIFEST_MISSING: {manifest_path}")
manifest = json.loads(manifest_path.read_text(encoding="utf-8"))

bad = []
for entry in manifest["files"]:
    path = root / entry["path"]
    if not path.exists():
        bad.append(f"MISSING {entry['path']}")
        continue
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    if h.hexdigest() != entry["sha256"]:
        bad.append(f"HASH_MISMATCH {entry['path']}")

if bad:
    print("\n".join(bad))
    raise SystemExit("PACKAGE_VERIFICATION_FAILED")
print(f"OK files={manifest['file_count']} bytes={manifest['total_bytes']} version={manifest['package_version']}")
PY
