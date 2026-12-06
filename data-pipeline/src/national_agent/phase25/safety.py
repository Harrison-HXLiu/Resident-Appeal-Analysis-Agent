"""Protected-path guards for Phase 2.5 candidate experiments."""
from __future__ import annotations

from contextlib import contextmanager
import os
import threading
import time
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[4]
PROTECTED_RELATIVE_PATHS = (
    "data",
    "__MACOSX",
    "_phase0_audit",
    "_phase1_evidence",
    "_phase2_data_evidence",
    "_upstream",
    "warehouse",
    "national-agent",
    "_phase25_overnight/privacy_review",
)
CONTROLLED_PRIVACY_RELATIVE_PATH = "_phase25_overnight/privacy_review"


def ensure_safe_output_path(
    path: str | Path,
    *,
    project_root: str | Path = PROJECT_ROOT,
    allow_controlled_privacy_review: bool = False,
) -> Path:
    """Reject outputs inside protected data, evidence, code, or formal warehouses."""
    root = Path(project_root).resolve()
    resolved = Path(path).resolve()
    for relative in PROTECTED_RELATIVE_PATHS:
        protected = (root / relative).resolve()
        if relative == CONTROLLED_PRIVACY_RELATIVE_PATH and allow_controlled_privacy_review:
            continue
        if resolved == protected or resolved.is_relative_to(protected):
            raise ValueError(f"Phase 2.5 output must not enter protected path: {resolved}")
    return resolved


_LOCK_STATE = threading.local()


def _acquire_lock(descriptor: int) -> bool:
    if os.name == "nt":
        import msvcrt

        os.lseek(descriptor, 0, os.SEEK_SET)
        try:
            msvcrt.locking(descriptor, msvcrt.LK_NBLCK, 1)
        except OSError:
            return False
        return True
    import fcntl

    try:
        fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        return False
    return True


def _release_lock(descriptor: int) -> None:
    if os.name == "nt":
        import msvcrt

        os.lseek(descriptor, 0, os.SEEK_SET)
        msvcrt.locking(descriptor, msvcrt.LK_UNLCK, 1)
    else:
        import fcntl

        fcntl.flock(descriptor, fcntl.LOCK_UN)


@contextmanager
def output_directory_lock(
    path: str | Path,
    *,
    timeout: float = 30.0,
    project_root: str | Path = PROJECT_ROOT,
    allow_controlled_privacy_review: bool = False,
):
    """Serialize Phase 2.5 writers for one output directory across processes."""
    directory = ensure_safe_output_path(
        path,
        project_root=project_root,
        allow_controlled_privacy_review=allow_controlled_privacy_review,
    )
    directory.mkdir(parents=True, exist_ok=True)
    lock_path = directory / ".phase25-output.lock"
    active = getattr(_LOCK_STATE, "active", None)
    if active and active[0] == lock_path:
        _LOCK_STATE.active = (lock_path, active[1] + 1)
        try:
            yield directory
        finally:
            _LOCK_STATE.active = (lock_path, active[1])
        return
    descriptor = os.open(lock_path, os.O_RDWR | os.O_CREAT, 0o600)
    acquired = False
    try:
        if os.fstat(descriptor).st_size == 0:
            os.write(descriptor, b"\0")
        deadline = time.monotonic() + float(timeout)
        while True:
            if _acquire_lock(descriptor):
                acquired = True
                break
            if time.monotonic() >= deadline:
                raise TimeoutError(f"timed out acquiring Phase 2.5 output lock: {lock_path}")
            time.sleep(0.05)
        _LOCK_STATE.active = (lock_path, 1)
        yield directory
    finally:
        if acquired:
            _release_lock(descriptor)
        _LOCK_STATE.active = None
        os.close(descriptor)
