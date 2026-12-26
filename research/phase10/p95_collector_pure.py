"""Pure stdlib-only helpers for Phase 9.5 main collector (no side effects on import, unit-testable anywhere)."""
from __future__ import annotations

BIG_DOC_MAX_BYTES = 256 * 1024 * 1024  # finite hard cap 256 MiB for official large PDF/ZIP attachments
DISK_WRITE_FLOOR_BYTES = 10 * 1024 * 1024 * 1024  # 10 GiB minimum free space floor for binary file writes


def disk_free_bytes_for(path) -> int:
    try:
        import shutil
        return int(shutil.disk_usage(str(path)).free)
    except Exception:
        return 100 * 1024 * 1024 * 1024


def pdf_integrity_check(body: bytes, truncated_flag: bool = False) -> tuple[bool, str]:
    """Reject truncated/short downloads; require PDF header and %%EOF in last 8KB. Pure function, zero I/O."""
    if truncated_flag:
        return False, "download_truncated_flag_set"
    if not body or len(body) < 1024:
        return False, "pdf_too_small_under_1024b"
    if not body.startswith(b"%PDF-"):
        return False, "missing_pdf_magic_header"
    if b"%%EOF" not in body[-8192:]:
        return False, "missing_pdf_eof_marker_in_last_8kb"
    return True, "ok"


def choose_band_index(top_bands: list, turn: int, last_picked: dict, max_starve_steps: int = 6) -> tuple[int, bool]:
    """Weighted fair index into top_bands with starvation guard. Returns (index_into_top_bands, starvation_forced)."""
    if not top_bands:
        return 0, False
    n = min(len(top_bands), 3)
    top3 = list(top_bands[:n])
    for b in top3:
        lp = int(last_picked.get(b, 0))
        if lp > 0 and (turn - lp) > max_starve_steps:
            return top3.index(b), True
    if top3 == [145, 144, 143]:
        # Band 145 (priority details/reply) 50%, Band 144 (new 2026 msg lists/frontier) 33.3%, Band 143 (history/stats) 16.7%
        seq = [0, 1, 0, 2, 0, 1]
        return seq[(int(turn) - 1) % len(seq)], False
    return (int(turn) - 1) % n, False
