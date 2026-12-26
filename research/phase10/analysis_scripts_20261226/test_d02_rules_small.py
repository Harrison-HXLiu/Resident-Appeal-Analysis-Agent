"""Small-fixture end-to-end test for d02 high-confidence dedupe rules & parquet write path."""
import json
import os
import sys
import tempfile

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

HERE = os.path.dirname(os.path.abspath(__file__))
if HERE not in sys.path:
    sys.path.insert(0, HERE)

import d02_high_conf_dedupe_build as D  # noqa: E402


def build_fixture_rows():
    rows = []
    must_keep = set()
    expect_unc = set()

    def add(mid, cid, pm, lk, pd, nb, th, bl, rl, fid, scity=""):
        yr = int(pd[:4]) if pd else 0
        ym = pd[:7] if pd else ""
        rows.append({
            "rid_idx": len(rows), "message_id": mid, "city_id": cid, "scity": scity or ("杭州市" if cid == "330100" else "宁波市"),
            "pmid": pm, "lk": lk, "pd": pd, "nb": nb, "th": th, "rh": (rl and 12345) or 0, "bh40": nb,
            "blen": bl, "rlen": rl, "elig": True, "dup_ing": False, "in_289": cid != "UNKNOWN", "fid": fid,
            "l1": "c01", "l2": "c01s01", "ctype": "投诉", "ym": ym, "yr": yr,
        })

    # C1: 30 work orders each in 3 files -> 60 nonrep
    for i in range(30):
        for k, fid in enumerate((1, 2, 3)):
            add(f"c1_{i}_{k}", "330100", f"PM10{i:04d}", "", "2026-03-15", 500000 + i, 600000 + i, 90, 50, fid)
    # C2: 26-char template body shared by 1500 distinct titles, 2 copies in same file -> ZERO nonrep, all kept
    for i in range(1500):
        for k in (0, 1):
            m = f"c2_{i}_{k}"
            add(m, "330100", f"C2PM{i:06d}_{k}", "", "2026-02-10", 888888, 7000000 + i, 26, 20, 5)
            must_keep.add(m)
    # C3: same file 20 identical body+title+date, no id/link -> uncertain all kept
    for i in range(20):
        m = f"c3_{i}"
        add(m, "330100", "", "", "2026-04-10", 777777, 555, 80, 0, 7)
        must_keep.add(m)
        expect_unc.add(m)
    # C4: same pm+pd conflicting body -> all 4 protected
    for i, nbv in enumerate((111111, 222222, 111111, 222222)):
        m = f"c4_{i}"
        add(m, "330200", "PM999999", "", "2026-05-01", nbv, 123000 + i, 70, 10, 1 + i % 2)
        must_keep.add(m)
        expect_unc.add(m)
    # C5: same link consistent across 3 files -> A2 merge (2 nonrep)
    for i, fid in enumerate((10, 11, 12)):
        add(f"c5_{i}", "330200", "", "example.gov.cn/detail?id=ABC123", "2026-06-01", 333333, 444, 30, 0, fid)
    # C6: same link dates 30d apart -> uncertain keep both
    for i, pds in enumerate(("2026-01-05", "2026-02-04")):
        m = f"c6_{i}"
        add(m, "330200", "", "example.gov.cn/detail?id=CONFLICT99", pds, 444444, 445, 25, 0, 11 + i)
        must_keep.add(m)
        expect_unc.add(m)
    # C7: cross-file copy no id/link, unique body+title+date -> A3 merge (2 nonrep)
    for i, fid in enumerate((21, 22, 23)):
        add(f"c7_{i}", "330200", "", "", "2026-07-20", 555555, 777, 60, 0, fid)
    # C8: same body cross-file but 2 distinct non-empty pm -> uncertain both kept
    for i, pmv in enumerate(("PM_A_DISTINCT", "PM_B_DISTINCT")):
        m = f"c8_{i}"
        add(m, "330200", pmv, "", "2026-08-01", 666666, 888, 60, 0, 31 + i)
        must_keep.add(m)
        expect_unc.add(m)
    # C9: hot title (>2000 rows with th=999999) pairs across 2 files -> guarded uncertain, all kept
    for i in range(2100):
        m = f"c9_{i}"
        add(m, "330200", "", "", "2026-09-01", 10000000 + i // 2, 999999, 55, 0, 1 + (i % 2))
        must_keep.add(m)
        expect_unc.add(m)
    # C10: 500 unique singletons
    for i in range(500):
        add(f"c10_{i}", "330100", f"UNIQPM{i:06d}", "", f"2025-{(i % 12) + 1:02d}-15", 20000000 + i, 30000000 + i, 70, 0, 50 + (i % 3))

    return rows, must_keep, expect_unc


def run_fixture_test():
    rows, must_keep, expect_unc = build_fixture_rows()
    n_expected = len(rows)
    with tempfile.TemporaryDirectory(prefix="d02_test_") as td:
        feat_dir = os.path.join(td, "feat")
        os.makedirs(feat_dir)
        cols = {k: [r[k] for r in rows] for k in D.FEAT_COLS}
        half = n_expected // 2
        for bi, (s, e) in enumerate(((0, half), (half, n_expected))):
            pq.write_table(pa.Table.from_pydict({k: v[s:e] for k, v in cols.items()}), os.path.join(feat_dir, f"part_b{bi:03d}.parquet"))
        db_p = os.path.join(td, "work.sqlite")
        con = D.open_work_db(db_p)
        try:
            n_loaded = D.load_features(con, feat_dir)
            assert n_loaded == n_expected
            D.build_clusters(con)
            for sql, tag in (
                ("SELECT rid, pm, pd, cid FROM feat INDEXED BY ix_pm_pd_cid WHERE pm != '' AND pd != '' ORDER BY pm, pd, cid", "a1"),
                ("SELECT rid, lk FROM feat INDEXED BY ix_lk WHERE lk != '' ORDER BY lk", "a2"),
                ("SELECT rid, nb, cid, pd, th FROM feat INDEXED BY ix_a3 WHERE nb != 0 AND bl >= 50 AND pd != '' AND th != 0 ORDER BY nb, cid, pd, th", "a3"),
            ):
                plan = " ".join(str(r[3]) for r in con.execute("EXPLAIN QUERY PLAN " + sql).fetchall())
                assert "TEMP B-TREE" not in plan, f"{tag} streaming query would temp-sort: {plan}"

            bh_arr = np.array(cols["bh40"], dtype=np.int64)
            _, gcode = np.unique(bh_arr, return_inverse=True)
            gcode_npy = os.path.join(td, "gcode.npy")
            np.save(gcode_npy, gcode.astype(np.int32))
            mc_p = os.path.join(td, "mc.parquet")
            pq.write_table(pa.Table.from_pydict({"message_id": cols["message_id"]}), mc_p)
            o289 = os.path.join(td, "o289.json")
            with open(o289, "w", encoding="utf-8") as f:
                json.dump([
                    {"reporting_city_id": "330100", "reporting_city_name": "杭州市", "reporting_province": "浙江省"},
                    {"reporting_city_id": "330200", "reporting_city_name": "宁波市", "reporting_province": "浙江省"},
                ], f, ensure_ascii=False)
            out_dir = os.path.join(td, "out")
            summary = D.write_outputs(con, out_dir, feat_dir, mc_p, gcode_npy, o289, None)
        finally:
            con.close()

        assert summary["invariants"]["total_rows"] == n_expected
        assert summary["invariants"]["nonrep_excluded"] == 64, f"expected exactly 64 nonrep rows (60 C1 + 2 C5 + 2 C7), got {summary['invariants']['nonrep_excluded']} by rule {summary['nonrep_excluded_by_rule_combo']}"

        t_all = pq.read_table(os.path.join(out_dir, "v2_all_records_flags.parquet")).to_pandas()
        t_rep = pq.read_table(os.path.join(out_dir, "v2_representatives.parquet")).to_pandas()
        t_map = pq.read_table(os.path.join(out_dir, "v2_duplicate_mapping.parquet")).to_pandas()
        t_unc = pq.read_table(os.path.join(out_dir, "v2_uncertain_records.parquet")).to_pandas()

        assert len(t_all) == n_expected and len(t_rep) + len(t_map) == n_expected
        rep_mids = set(t_rep["message_id"])
        assert must_keep.issubset(rep_mids), f"{len(must_keep - rep_mids)} must-keep rows were removed!"
        assert set(t_unc["message_id"]) == expect_unc, f"uncertain row set mismatch: diff1={len(set(t_unc['message_id'])-expect_unc)} diff2={len(expect_unc-set(t_unc['message_id']))}"
        m_u = t_all[t_all["uncertain_codes"] != ""]
        assert len(m_u) == len(t_unc) and (m_u["is_rep"]).all(), "every uncertain-coded row must be kept is_rep=True"

        # C1 each work order 3 rows -> 1 kept, and all 3 mapping rows map to one of the 3 original mids of same group
        c1_map = t_map[t_map["dup_message_id"].str.startswith("c1_")]
        assert len(c1_map) == 60
        assert c1_map["rule_code"].str.contains("A1").all()
        c5_map = t_map[t_map["dup_message_id"].str.startswith("c5_")]
        assert len(c5_map) == 2 and c5_map["rule_code"].str.contains("A2").all()
        c7_map = t_map[t_map["dup_message_id"].str.startswith("c7_")]
        assert len(c7_map) == 2 and c7_map["rule_code"].str.contains("A3").all()

        # C2 zero nonrep, C3/C9 zero nonrep
        assert len(t_map[t_map["dup_message_id"].str.startswith("c2_")]) == 0
        assert len(t_map[t_map["dup_message_id"].str.startswith("c3_")]) == 0
        assert len(t_map[t_map["dup_message_id"].str.startswith("c9_")]) == 0

        # s03 reconciliation negative gate: wrong summary json -> AssertionError raised
        bad_sum_p = os.path.join(td, "dedupe_global_summary.json")
        # compute true values from a successful run's summary
        true_s03 = summary["s03_audit"]
        with open(bad_sum_p, "w", encoding="utf-8") as f:
            json.dump({
                "total_distinct_gcode_groups_incl_unk_and_non289": true_s03["s03_gcode_total_distinct_groups"] + 1,
                "rows_in_cross_city_groups": true_s03["s03_rows_in_cross_city_groups"],
                "rows_in_cross_year_groups": true_s03["s03_rows_in_cross_year_groups"],
            }, f)
        con2 = D.open_work_db(os.path.join(td, "work2.sqlite"))
        raised = False
        try:
            D.load_features(con2, feat_dir)
            D.build_clusters(con2)
            try:
                D.write_outputs(con2, os.path.join(td, "out_bad"), feat_dir, mc_p, gcode_npy, o289, None)
            except AssertionError:
                raised = True
        finally:
            con2.close()
        assert raised, "reconciliation assertion failed to fire on wrong s03 summary numbers!"

        print("TEST_D02_ALL_ASSERTIONS_PASSED", json.dumps({
            "total_rows": n_expected,
            "nonrep": summary["invariants"]["nonrep_excluded"],
            "rep": summary["invariants"]["representatives"],
            "uncertain_rows": summary["uncertain_distinct_rows_kept"],
            "s03_multi_title_rows": summary["s03_audit"]["rows_in_bh_groups_with_multiple_distinct_titles"],
        }, ensure_ascii=False))


if __name__ == "__main__":
    run_fixture_test()
