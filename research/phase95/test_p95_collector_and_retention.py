# -*- coding: utf-8 -*-
"""Offline tests for main collector PDF/rotation guards, cross-device backup refusal, and unconsumed retention (zero network)."""
import json
import sys
import tempfile
import shutil
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

import p95_collector_pure as C
import p94_unified_dataset as U
import p93_backup_service as B


def test_pdf_integrity_pure():
    good = b"%PDF-1.7\n" + b"1 0 obj\n<<>>\nendobj\n" * 80 + b"trailer\n<<>>\n%%EOF\n"
    ok, why = C.pdf_integrity_check(good, False)
    assert ok, (ok, why)
    ok1, w1 = C.pdf_integrity_check(good, True)
    assert not ok1 and w1 == "download_truncated_flag_set"
    bad_eof = b"%PDF-1.7\n" + b"x" * 3000  # no %%EOF
    ok2, w2 = C.pdf_integrity_check(bad_eof, False)
    assert not ok2 and "eof" in w2
    # EOF far before last 8KB (trailing garbage after cut) rejected
    bad_eof2 = b"%PDF-1.7\n%%EOF\n" + b"junk" * 4000
    ok3, _ = C.pdf_integrity_check(bad_eof2, False)
    assert not ok3
    ok4, _ = C.pdf_integrity_check(b"%PDF-1.4 short", False)
    assert not ok4
    print("PDF integrity positive & negative tests PASSED")


def test_weighted_rotation_and_starvation_guard():
    top3 = [145, 144, 143]
    # 400 turns count frequencies
    last_p = {}
    counts = {145: 0, 144: 0, 143: 0}
    for t in range(1, 401):
        idx, forced = C.choose_band_index(top3, t, last_p, max_starve_steps=6)
        b = top3[idx]
        counts[b] += 1
        last_p[b] = t
    assert abs(counts[145] / 400.0 - 0.5) <= 0.05, counts
    assert counts[144] > 0 and counts[143] > 0
    # Starvation guard negative: band 143 not picked for long -> immediately forced
    lp = {145: 500, 144: 500, 143: 10}
    idx_f, forced_f = C.choose_band_index(top3, 505, lp, max_starve_steps=6)
    assert forced_f is True and top3[idx_f] == 143, (idx_f, forced_f, top3[idx_f])
    # Non-standard bands fallback works
    idx_o, _ = C.choose_band_index([150, 140], 3, {}, max_starve_steps=6)
    assert idx_o in (0, 1)
    print(f"Weighted rotation counts {counts} & starvation guard PASSED")


def test_cross_device_backup_refuses_same_device():
    tmp = Path(tempfile.mkdtemp(prefix="p95_xdev_test_"))
    try:
        src_db = tmp / "src.sqlite"
        import sqlite3
        con = sqlite3.connect(str(src_db))
        con.execute("CREATE TABLE t1 (a INTEGER)")
        con.executemany("INSERT INTO t1 VALUES (?)", [(i,) for i in range(10)])
        con.commit()
        con.close()
        cross_dir = tmp / "cross_same_dev"
        manifest = {"at_utc": "2026-12-23T00:00:00Z", "table_counts": {"t1": 10}}
        res = B._sync_cross_device_copy(src_db, manifest, cross_dir)
        assert res["cross_device_verified"] is False and "same_device" in res["reason"], res
        assert not (cross_dir / "latest_cross_device_verified.sqlite").exists(), "must not write cross copy when same st_dev"
    finally:
        shutil.rmtree(tmp, ignore_errors=True)
    print("Cross-device backup same-device refusal negative test PASSED")


def test_unconsumed_batches_never_pruned_and_ledger_lossless():
    tmp = Path(tempfile.mkdtemp(prefix="p95_reten_test_"))
    try:
        cand_root = tmp / "candidate_asset"
        bdir = cand_root / "incremental_batches"
        bdir.mkdir(parents=True)
        # Create 510 unconsumed files and 530 consumed files
        consumed_names = []
        for i in range(510):
            (bdir / f"canonical_new_uncon_{i:04d}.parquet").write_bytes(b"fake_parquet_bytes")
        for i in range(530):
            fn = f"canonical_new_cons_{i:04d}.parquet"
            (bdir / fn).write_bytes(b"fake_parquet_bytes")
            consumed_names.append(fn)
        # Mark all 530 consumed files as consumed (with monotonic timestamps)
        U.mark_increment_batches_consumed(cand_root, consumed_names, consumer_id="phase10_batch_reader_01")
        pruned = U.prune_consumed_batches_only(bdir, cand_root, keep_consumed=500)
        assert pruned == 30, f"expected exactly 30 oldest consumed pruned, got {pruned}"
        uncon_left = U.get_unconsumed_batch_files(cand_root)
        assert len(uncon_left) == 510, f"ALL 510 unconsumed must remain, got {len(uncon_left)}"
        for i in range(510):
            assert (bdir / f"canonical_new_uncon_{i:04d}.parquet").is_file(), "unconsumed file wrongly deleted!"

        # Ledger lossless rotation test: append 250 entries with max_active_lines=100, chunk=50 -> total lines across archives+active == 250
        for i in range(250):
            U.append_ledger_lossless(cand_root, {"seq": i, "kind": "NEW_CANONICAL_ONLY"}, max_active_lines=100, rotate_chunk=50)
        arch_dir = cand_root / "ledger_archive"
        total_arch_lines = 0
        seq_seen = []
        for af in sorted(arch_dir.glob("*.jsonl")):
            for ln in af.read_text(encoding="utf-8").splitlines():
                total_arch_lines += 1
                seq_seen.append(json.loads(ln)["seq"])
        active_lines = (cand_root / "UNIFIED_INCREMENT_LEDGER.jsonl").read_text(encoding="utf-8").splitlines()
        for ln in active_lines:
            if ln.strip():
                seq_seen.append(json.loads(ln)["seq"])
        # Note: archive order by filename has hash suffix so order by seq check instead
        seq_sorted = sorted(seq_seen)
        assert total_arch_lines + len(active_lines) == 250, (total_arch_lines, len(active_lines))
        assert seq_sorted == list(range(250)), "ledger lost or duplicated sequence entries during archive rotation!"
    finally:
        shutil.rmtree(tmp, ignore_errors=True)
    print("Unconsumed batches retention & lossless ledger archive tests PASSED")


if __name__ == "__main__":
    test_pdf_integrity_pure()
    test_weighted_rotation_and_starvation_guard()
    test_cross_device_backup_refuses_same_device()
    test_unconsumed_batches_never_pruned_and_ledger_lossless()
    print("ALL P95 COLLECTOR/RETENTION/BACKUP TESTS PASSED (zero network)")
