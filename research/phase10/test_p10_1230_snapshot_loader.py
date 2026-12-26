# -*- coding: utf-8 -*-
"""Tiny fixture tests for p10_1230_snapshot_loader (pure local temp files, <40 MB RAM)."""
import json
import sqlite3
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from p10_1230_snapshot_loader import (
    SnapshotIntegrityError, assert_caliber_monthly_sums, load_unified_1230_snapshot,
)


def _wj(p: Path, obj):
    p.write_text(json.dumps(obj, ensure_ascii=False), encoding="utf-8")


def _build_ledger(p: Path, mismatch=False):
    if p.exists():
        p.unlink()
    con = sqlite3.connect(str(p))
    con.execute("CREATE TABLE ledger_snapshots(id INTEGER PRIMARY KEY, ts_epoch REAL, ts_iso TEXT, y2026_total INTEGER, new_y2026_first_saved_window INTEGER, h2_2026_total INTEGER, q4_2026_total INTEGER, y2026_cities_count INTEGER, y2026_with_reply INTEGER, y2026_body_ge20 INTEGER)")
    con.execute("CREATE TABLE daily_summary(bj_date TEXT PRIMARY KEY)")
    con.execute("CREATE TABLE source_interval_contrib(ts_epoch REAL, n_y2026 INTEGER)")
    con.execute("INSERT INTO ledger_snapshots VALUES (1,100.0,'2026-12-29T15:00:00Z',9000,100,3000,1000,80,8500,8800)")
    con.execute("INSERT INTO source_interval_contrib VALUES (100.0,?)", (90 if mismatch else 100,))
    con.commit()
    con.close()


def test_loader_positive_and_missing_file_refuses_zero_fill():
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as td:
        d = Path(td)
        fs_p = d / "fs.json"
        _wj(fs_p, {"cutoff_utc": "2026-12-29T15:00:00Z", "pack": {}})
        lp = d / "l.sqlite"
        _build_ledger(lp)
        for name in ("v2.json", "v21.json", "cal.json", "six.json"):
            _wj(d / name, {"ok": True, "hard_gates_all_zero": True} if name == "six.json" else {"ok": True})
        res = load_unified_1230_snapshot(
            frozen_stats_json=fs_p, ledger_sqlite=lp,
            dedupe_v2_summary_json=d / "v2.json", dedupe_v21_summary_json=d / "v21.json",
            caliber_stats_json=d / "cal.json", sixdim_report_json=d / "six.json",
        )
        assert res["ledger"]["online_staging_y2026_stock_at_ledger_ts"] == 9000
        assert res["ledger"]["ledger_nonoverlapping_first_saved_y2026_total_since_tracking"] == 100

        # Missing file -> raises SnapshotIntegrityError (never returns 0 defaults)
        try:
            load_unified_1230_snapshot(
                frozen_stats_json=d / "MISSING.json", ledger_sqlite=lp,
                dedupe_v2_summary_json=d / "v2.json", dedupe_v21_summary_json=d / "v21.json",
                caliber_stats_json=d / "cal.json", sixdim_report_json=d / "six.json",
            )
            assert False, "expected SnapshotIntegrityError on missing frozen_stats"
        except SnapshotIntegrityError:
            pass

        # Source interval mismatch -> refuses
        _build_ledger(lp, mismatch=True)
        try:
            load_unified_1230_snapshot(
                frozen_stats_json=fs_p, ledger_sqlite=lp,
                dedupe_v2_summary_json=d / "v2.json", dedupe_v21_summary_json=d / "v21.json",
                caliber_stats_json=d / "cal.json", sixdim_report_json=d / "six.json",
            )
            assert False, "expected SnapshotIntegrityError on interval mismatch"
        except SnapshotIntegrityError:
            pass


def test_monthly_annual_same_denominator_gate():
    assert_caliber_monthly_sums({"2026": [100] * 11 + [123]}, {"2026": 1223}, "raw_identity")
    try:
        assert_caliber_monthly_sums({"2026": [100] * 12}, {"2026": 173219}, "mixed_denominator")
        assert False, "expected mismatch error"
    except SnapshotIntegrityError:
        pass


if __name__ == "__main__":
    test_loader_positive_and_missing_file_refuses_zero_fill()
    print("PASS test_loader_positive_and_missing_file_refuses_zero_fill")
    test_monthly_annual_same_denominator_gate()
    print("PASS test_monthly_annual_same_denominator_gate")
