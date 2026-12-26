# -*- coding: utf-8 -*-
"""Phase 10 12-30 unified-snapshot read-only data layer & cross-consistency gates (NO live fetches, NO default-zero fills).

Principles enforced in code:
- One explicit BEGIN read-only transaction for ledger SQLite reads; no network calls ever.
- Missing required files/keys raise SnapshotIntegrityError (never silently default numbers to 0 or reuse stale hardcoded values).
- Online staging stock (msg_records) vs fixed-release canonical candidates are kept in separate named fields with explicit timestamps.
- Caliber denominators (raw identity vs stats-eligible vs V2/V2.1 representative) never mixed inside one ratio check.
"""
from __future__ import annotations

import hashlib
import json
import sqlite3
from pathlib import Path


class SnapshotIntegrityError(RuntimeError):
    pass


def _sha256(p: Path) -> str:
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for chunk in iter(lambda: f.read(4 * 1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def _load_json_strict(p: Path) -> dict:
    if not p.exists():
        raise SnapshotIntegrityError(f"required JSON missing: {p}")
    try:
        d = json.loads(p.read_text(encoding="utf-8"))
    except Exception as e:
        raise SnapshotIntegrityError(f"required JSON unparseable: {p}: {e}") from e
    if not isinstance(d, dict):
        raise SnapshotIntegrityError(f"expected JSON object: {p}")
    return d


def _req(d: dict, key: str, ctx: str):
    if key not in d or d[key] is None:
        raise SnapshotIntegrityError(f"missing required field '{key}' in {ctx} (refuse default-zero fill)")
    return d[key]


def load_unified_1230_snapshot(
    *,
    frozen_stats_json: str | Path,
    ledger_sqlite: str | Path,
    dedupe_v2_summary_json: str | Path,
    dedupe_v21_summary_json: str | Path,
    caliber_stats_json: str | Path,
    sixdim_report_json: str | Path,
    sixdim_summary_json: str | Path | None = None,
) -> dict:
    fs_p = Path(frozen_stats_json)
    fs = _load_json_strict(fs_p)
    if "cutoff_utc" in fs and fs["cutoff_utc"] is not None:
        fs_cutoff = fs["cutoff_utc"]
    else:
        fs_cutoff = _req(fs.get("frozen") if isinstance(fs.get("frozen"), dict) else {}, "cutoff_utc", "frozen_stats cutoff")

    ded_v2 = _load_json_strict(Path(dedupe_v2_summary_json))
    ded_v21 = _load_json_strict(Path(dedupe_v21_summary_json))
    cal = _load_json_strict(Path(caliber_stats_json))
    six_gate = _load_json_strict(Path(sixdim_report_json))
    six_sum = _load_json_strict(Path(sixdim_summary_json)) if sixdim_summary_json else {}

    # Hard gate on six-dim candidate: must explicitly report all-zero hard gates if a hard gate report is provided
    gate_flag = six_gate.get("hard_gates_all_zero")
    if gate_flag is not True:
        # Accept V9-style structure where gate flags nested under hard_gates
        hg = six_gate.get("hard_gates") if isinstance(six_gate.get("hard_gates"), dict) else {}
        if hg:
            non_zero = {k: v for k, v in hg.items() if isinstance(v, (int, float)) and v != 0}
            if non_zero:
                raise SnapshotIntegrityError(f"six-dim hard gates non-zero violations: {list(non_zero.items())[:5]}")
        elif gate_flag is not None:
            raise SnapshotIntegrityError(f"six-dim hard_gates_all_zero is {gate_flag}, refuse to use in report")

    # Read ledger in ONE explicit read-only transaction (consistent SQLite snapshot)
    lp = Path(ledger_sqlite)
    if not lp.exists():
        raise SnapshotIntegrityError(f"ledger sqlite missing: {lp}")
    con = sqlite3.connect(f"file:{lp}?mode=ro", uri=True, timeout=30)
    try:
        con.isolation_level = None
        con.execute("BEGIN")
        con.execute("PRAGMA query_only=ON")
        tables = {r[0] for r in con.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
        for req_t in ("ledger_snapshots", "daily_summary", "source_interval_contrib"):
            if req_t not in tables:
                raise SnapshotIntegrityError(f"ledger table '{req_t}' missing in {lp}")
        latest_snap = con.execute("SELECT * FROM ledger_snapshots ORDER BY ts_epoch DESC LIMIT 1").fetchall()
        if not latest_snap:
            raise SnapshotIntegrityError("ledger_snapshots empty")
        cols_ls = [r[1] for r in con.execute("PRAGMA table_info(ledger_snapshots)").fetchall()]
        latest_row = dict(zip(cols_ls, latest_snap[0]))
        # interval consistency: sum of non-overlapping interval n_y2026 per source must equal sum of snapshot window n_y2026
        sum_snap_win = int(con.execute("SELECT COALESCE(SUM(new_y2026_first_saved_window),0) FROM ledger_snapshots WHERE id <= ?", (latest_row["id"],)).fetchone()[0])
        sum_sic = int(con.execute("SELECT COALESCE(SUM(n_y2026),0) FROM source_interval_contrib WHERE ts_epoch <= ?", (latest_row["ts_epoch"],)).fetchone()[0])
        if sum_snap_win != sum_sic:
            raise SnapshotIntegrityError(f"interval source contribution sum {sum_sic} != snapshot window sum {sum_snap_win}")
        daily_rows = con.execute("SELECT * FROM daily_summary ORDER BY bj_date").fetchall()
        cols_ds = [r[1] for r in con.execute("PRAGMA table_info(daily_summary)").fetchall()]
        daily_list = [dict(zip(cols_ds, r)) for r in daily_rows]
        n_snapshots = int(con.execute("SELECT COUNT(*) FROM ledger_snapshots WHERE id <= ?", (latest_row["id"],)).fetchone()[0])
        first_snap_ts = con.execute("SELECT MIN(ts_iso) FROM ledger_snapshots WHERE id <= ?", (latest_row["id"],)).fetchone()[0]
        last_snap_ts = latest_row["ts_iso"]
        con.commit()
    except SnapshotIntegrityError:
        raise
    except Exception as e:
        raise SnapshotIntegrityError(f"ledger read failed: {e}") from e
    finally:
        con.close()

    return {
        "manifest_schema": "p10-unified-1230-data-layer-v1",
        "frozen_stats_sha256": _sha256(fs_p),
        "frozen_stats_cutoff_utc": fs_cutoff,
        "frozen_stats_keys_top": sorted(list(fs.keys()))[:30],
        "ledger": {
            "ledger_latest_ts_iso": latest_row["ts_iso"],
            "ledger_snapshot_window_new_y2026": int(latest_row["new_y2026_first_saved_window"]),
            "online_staging_y2026_stock_at_ledger_ts": int(latest_row["y2026_total"]),
            "online_staging_h2_2026_stock_at_ledger_ts": int(latest_row["h2_2026_total"]),
            "online_staging_q4_2026_stock_at_ledger_ts": int(latest_row["q4_2026_total"]),
            "online_y2026_cities_covered_all_adcode": int(latest_row["y2026_cities_count"]),
            "online_y2026_with_reply": int(latest_row["y2026_with_reply"]),
            "online_y2026_body_ge20": int(latest_row["y2026_body_ge20"]),
            "ledger_nonoverlapping_first_saved_y2026_total_since_tracking": sum_snap_win,
            "ledger_snapshot_count": n_snapshots,
            "ledger_first_snapshot_iso": first_snap_ts,
            "ledger_last_snapshot_iso": last_snap_ts,
            "daily_summary": daily_list,
        },
        "dedupe_v2": ded_v2,
        "dedupe_v21": ded_v21,
        "calibers": cal,
        "sixdim_hard_gate_report": six_gate,
        "sixdim_summary": six_sum,
    }


def assert_caliber_monthly_sums(monthly_by_year: dict, annual_by_year: dict, denominator_label: str) -> None:
    """monthly_by_year: {year_str: [m1..m12]}; annual_by_year: {year_str: int}. Same denominator required."""
    for y, ms in monthly_by_year.items():
        if y not in annual_by_year:
            raise SnapshotIntegrityError(f"missing annual for year {y} ({denominator_label})")
        if len(ms) != 12:
            raise SnapshotIntegrityError(f"expected 12 months for {y} ({denominator_label}), got {len(ms)}")
        if sum(int(x) for x in ms) != int(annual_by_year[y]):
            raise SnapshotIntegrityError(f"monthly sum {sum(ms)} != annual {annual_by_year[y]} for {y} ({denominator_label})")
