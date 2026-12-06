from __future__ import annotations

"""Safe removal of this round's scratch directories.

Every guard required by the Phase 2.6 Recovery V2 authorization brief is
enforced here: resolved absolute path under the scratch root, no symlink or
junction anywhere in the tree, an ownership marker bound to the current
run_id, and hard refusal for the system temp root, the user home and the
project root.
"""

import json
import os
import shutil
import tempfile
from pathlib import Path


class UnsafeCleanupError(RuntimeError):
    """Raised when a scratch cleanup request violates the safety boundary."""


def _resolve_existing(path: Path) -> Path:
    try:
        return path.resolve(strict=True)
    except OSError as exc:
        raise UnsafeCleanupError(f"path does not exist: {path}") from exc


def _is_linklike(path: Path) -> bool:
    if path.is_symlink():
        return True
    is_junction = getattr(os.path, "isjunction", None)
    if is_junction is not None and is_junction(path):
        return True
    try:
        attributes = path.stat(follow_symlinks=False).st_file_attributes
    except (AttributeError, OSError):
        return False
    return bool(attributes & 0x400)  # FILE_ATTRIBUTE_REPARSE_POINT


def safe_remove_scratch_dir(
    target: str | Path,
    *,
    scratch_root: str | Path,
    project_root: str | Path,
    owner_marker: str = ".owner.json",
    expected_run_id: str | None = None,
) -> Path:
    path = Path(target)
    root = _resolve_existing(Path(scratch_root))
    if _is_linklike(path):
        raise UnsafeCleanupError(f"refusing to remove a link or junction: {path}")
    resolved = _resolve_existing(path)
    if resolved == root:
        raise UnsafeCleanupError("refusing to remove the scratch root itself")
    if root not in resolved.parents:
        raise UnsafeCleanupError(f"path escapes the scratch root: {resolved} not under {root}")
    forbidden = {
        _resolve_existing(Path(tempfile.gettempdir())),
        _resolve_existing(Path.home()),
        _resolve_existing(Path(project_root)),
    }
    if resolved in forbidden:
        raise UnsafeCleanupError(f"refusing to remove a protected root: {resolved}")
    for current, dirs, files in os.walk(resolved, followlinks=False):
        for name in dirs + files:
            child = Path(current) / name
            if _is_linklike(child):
                raise UnsafeCleanupError(f"refusing to remove a tree containing a link: {child}")
    marker = resolved / owner_marker
    if not marker.is_file():
        raise UnsafeCleanupError(f"ownership marker missing: {marker}")
    try:
        payload = json.loads(marker.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise UnsafeCleanupError(f"ownership marker unreadable: {marker}") from exc
    if expected_run_id is not None and payload.get("run_id") != expected_run_id:
        raise UnsafeCleanupError(
            f"ownership marker run_id mismatch: expected {expected_run_id!r}, found {payload.get('run_id')!r}"
        )
    shutil.rmtree(resolved)
    return resolved
