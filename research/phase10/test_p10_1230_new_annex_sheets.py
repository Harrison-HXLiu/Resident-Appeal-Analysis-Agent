# -*- coding: utf-8 -*-
"""Local test of p10_1230_new_annex_sheets on REAL local summary/CSV samples (writes temp workbook, never deliverables/)."""
import tempfile
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent))
from p10_1230_new_annex_sheets import (
    build_anomaly_compare_sheet, build_anomaly_top_concentration_sheet,
    build_ledger_sheets, build_online_bridge_and_ds_ready_sheet, write_sheets_to_workbook,
    _load_json,
)


def main():
    base = Path(__file__).resolve().parent.parent
    anom_sum = _load_json(base / "data_ref" / "anomaly_screen_aligned" / "anomaly_screen_summary.json")
    bridge_sum = _load_json(base / "data_ref" / "online_cross_source_bridge" / "online_cross_source_bridge_summary.json")
    ds_man = _load_json(base / "outputs" / "post_round2_expansion_20261226" / "ds_consumption_prep_readiness_manifest.json")

    s1 = build_anomaly_compare_sheet(anom_sum, require_message_id_alignment=True)
    s2 = build_anomaly_top_concentration_sheet([
        ("原始统计资格289", base / "data_ref" / "anomaly_screen_aligned" / "city_year_flags_raw_elig_289.csv"),
        ("V2代表289对齐修正", base / "data_ref" / "anomaly_screen_aligned" / "city_year_flags_v2_rep_289.csv"),
    ], limit=150)
    l1, l2 = build_ledger_sheets(
        base / "data_ref" / "ledger_export_snapshot" / "daily_summary.csv",
        base / "data_ref" / "ledger_export_snapshot" / "ledger_snapshots_latest.csv",
    )
    s5 = build_online_bridge_and_ds_ready_sheet(bridge_sum, ds_man)

    sheets = [s1, s2, l1, l2, s5]
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as td:
        out_p = Path(td) / "test_1230_new_sheets.xlsx"
        meta = write_sheets_to_workbook(sheets, out_p)
        assert out_p.exists() and out_p.stat().st_size > 5000
        import openpyxl
        wb = openpyxl.load_workbook(str(out_p), read_only=True, data_only=True)
        assert len(wb.sheetnames) == 5, wb.sheetnames
        for sn in wb.sheetnames:
            ws = wb[sn]
            rows = list(ws.iter_rows(values_only=True))
            assert len(rows) >= 2, f"sheet {sn} empty"
            ncol = len(rows[0])
            for r in rows[1:]:
                assert len(r) == ncol
                for v in r:
                    assert not (isinstance(v, float) and v != v), f"NaN float cell in {sn}"
        # verify external API calls cell is integer 0 from real manifest (not default)
        ws_ds = wb[[s for s in wb.sheetnames if "标注就绪" in s][0]]
        vals = [row for row in ws_ds.iter_rows(values_only=True) if row[1] and "外部API调用次数" in str(row[1])]
        assert vals and vals[0][2] == 0, vals
        wb.close()
    print("ALL NEW ANNEX SHEET TESTS PASSED, meta =", meta)


if __name__ == "__main__":
    main()
