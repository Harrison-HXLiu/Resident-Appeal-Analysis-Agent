# -*- coding: utf-8 -*-
"""Offline unit tests for Phase 10 writeback validator and snapshot batch builder (zero network, zero API)."""
import hashlib
import json
import sys
import tempfile
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

import p95_phase10_snapshot_builder as B  # noqa: E402
import phase10_writeback_validator as V  # noqa: E402
import phase10_batch_reader as BR  # noqa: E402

TAX_YAML = Path(r"E:\居民政治诉求分析AGENT\02_ACTIVE\phase94_work\deploy\_deploy_bundle_payload_v8_v8_jc_final\taxonomy_phase83_v02.yaml")


def test_taxonomy_and_cohorts():
    tax = B.parse_taxonomy_labels(TAX_YAML)
    assert len(tax["l1_ids"]) == 18 and tax["l2_active_count"] == 158
    assert tax["l2_to_l1"]["T161"] == "L08" and "T149" not in tax["l2_to_l1"]
    c1, l1 = B.classify_cohort_and_lineage({"dataset_origin": "online_public_message_p92"})
    assert c1 == "autocollected_new_canonical" and l1 == "online_autocollected_p92"
    c2, l2 = B.classify_cohort_and_lineage({"dataset_origin": "local_uningested_xlsx_pass3_headerless_structural_recovery"})
    assert c2 == "historical_unlabeled_canonical" and l2 == "pass3_date_recovery_increment"
    c3, l3 = B.classify_cohort_and_lineage({"dataset_origin": "historical_v2"})
    assert c3 == "historical_unlabeled_canonical" and l3 == "quality_v2_baseline_historical"
    print("Taxonomy 18/158 & three-way cohort lineage tests PASSED")


def test_writeback_validator_positive_and_negative():
    l2_map = {k: v for k, v in B.parse_taxonomy_labels(TAX_YAML)["l2_to_l1"].items()}
    rec = {
        "record_id": "rec_001", "input_content_hash": "a" * 64, "prompt_version": "p10_topic_v1", "model_name": "deepseek-chat",
        "taxonomy_version": "rads-taxonomy-v0.2-l2-confirmed", "primary_l1_id": "L01", "primary_l2_id": "T001",
        "secondary_l2": [], "nature": "咨询", "sentiment": "中性", "classification_status": "AI_LABELED_PENDING_QC",
        "labeled_at_utc": "2026-12-24T01:00:00Z",
    }
    ok, errs = V.validate_record(rec, l2_map, expected_record_id="rec_001", expected_input_content_hash="a" * 64)
    assert ok and errs == [], (ok, errs)
    # L2 null allowed when only L1 certain
    r_null = dict(rec, primary_l2_id=None)
    assert V.validate_record(r_null, l2_map)[0] is True
    # T161 under L08 valid; T161 under L01 invalid hierarchy
    r_t161_ok = dict(rec, primary_l1_id="L08", primary_l2_id="T161")
    assert V.validate_record(r_t161_ok, l2_map)[0] is True
    r_t161_bad = dict(rec, primary_l1_id="L01", primary_l2_id="T161")
    ok_b, eb = V.validate_record(r_t161_bad, l2_map)
    assert not ok_b and any("hierarchy_mismatch" in e for e in eb), eb
    # Forbidden / inactive IDs
    for bad_id in ("T149", "T022", "T028", "T999"):
        ok_x, ex = V.validate_record(dict(rec, primary_l2_id=bad_id), l2_map)
        assert not ok_x, f"forbidden {bad_id} accepted!"
    # Cannot write OK before QC acceptance
    ok_qc, eqc = V.validate_record(dict(rec, classification_status="OK"), l2_map)
    assert not ok_qc and any("AI_LABELED_PENDING_QC" in e for e in eqc)
    # Invalid nature value
    assert not V.validate_record(dict(rec, nature="投诉求助"), l2_map)[0]
    # Input hash mismatch rejected
    assert not V.validate_record(rec, l2_map, expected_input_content_hash="b" * 64)[0]
    # response_mode forbidden in default schema
    assert not V.validate_record(dict(rec, response_mode="政策解释"), l2_map)[0]
    print("Phase 10 writeback validator 11 positive/negative cases PASSED")


def test_batch_shards_row_group_exactness_and_exclusion():
    tmp = Path(tempfile.mkdtemp(prefix="p95_snap_unit_"))
    try:
        schema = pa.schema([
            ("record_id", pa.string()), ("message_id", pa.string()), ("external_id", pa.string()),
            ("post_date", pa.string()), ("province", pa.string()), ("city", pa.string()), ("reporting_city_id", pa.string()),
            ("title_masked", pa.string()), ("content_masked", pa.string()), ("dataset_origin", pa.string()),
        ])
        rows = []
        for i in range(230):
            dso = "online_public_message_p92" if i < 25 else "quality_v2"
            rows.append({
                "record_id": f"rec_{i:04d}", "message_id": f"m{i}", "external_id": f"e{i}", "post_date": "2026-12-01",
                "province": "甘肃省", "city": "陇南市", "reporting_city_id": "621200",
                "title_masked": f"脱敏标题{i}", "content_masked": f"这是一条长度足够的脱敏正文内容编号{i}", "dataset_origin": dso,
            })
        # Shuffle input order to prove deterministic sort (autocollected first then record_id)
        rows_in = list(reversed(rows))
        canon_p = tmp / "canon.parquet"
        pq.write_table(pa.Table.from_pylist(rows_in, schema=schema), str(canon_p))
        excl = {"rec_0030", "rec_0100"}
        entries, info = B.build_phase10_batch_shards(canon_p, tmp / "p10", batch_size=100, groups_per_shard=50, exclude_record_ids=excl)
        # 230 - 2 = 228 rows -> 3 logical batches (100, 100, 28)
        assert len(entries) == 3 and [e["row_count"] for e in entries] == [100, 100, 28], entries
        assert info["summary"]["total_rows"] == 228 and info["summary"]["excluded_input_rows_count"] == 2
        # Verify row-group exact reading & record_ids_sha256 for every entry
        for e in entries:
            t = pq.ParquetFile(str(tmp / "p10" / e["shard_rel_path"].replace("phase10_input/", ""))).read_row_group(e["row_group_index"]).to_pylist()
            assert len(t) == e["row_count"]
            assert t[0]["record_id"] == e["first_record_id"] and t[-1]["record_id"] == e["last_record_id"]
            sha = hashlib.sha256("\n".join(r["record_id"] for r in t).encode("utf-8")).hexdigest()
            assert sha == e["record_ids_sha256"]
            # No excluded IDs present
            assert all(r["record_id"] not in excl for r in t)
            # input_content_hash formula verified on every row
            for r in t:
                assert r["input_content_hash"] == B.compute_input_content_hash(r["title_masked"], r["content_masked"])
        # Auto prefix: rec_0000..rec_0024 (25 auto rows) must all be in batch 0 (first 25 rows of batch 0)
        b0 = pq.ParquetFile(str(tmp / "p10" / entries[0]["shard_rel_path"].replace("phase10_input/", ""))).read_row_group(0).to_pylist()
        auto_in_b0 = [r["record_id"] for r in b0 if r["phase10_cohort"] == "autocollected_new_canonical"]
        assert auto_in_b0 == sorted([f"rec_{i:04d}" for i in range(25)]), auto_in_b0[:5]
        assert info["summary"]["autocollected_prefix_batch_range"] == ["b_000000", "b_000000"]
        assert info["summary"]["historical_tail_batch_range"] == ["b_000001", "b_000002"]
        print("Phase 10 batch shard row-group exactness, sorting & exclusion tests PASSED")
    finally:
        import shutil
        shutil.rmtree(tmp, ignore_errors=True)


def test_batch_reader_resume_skip_and_tmp_ignored():
    tmp = Path(tempfile.mkdtemp(prefix="p95_reader_unit_"))
    try:
        p10 = tmp / "snap" / "phase10_input"
        p10.mkdir(parents=True)
        schema = pa.schema([
            ("record_id", pa.string()), ("message_id", pa.string()), ("external_id", pa.string()),
            ("post_date", pa.string()), ("province", pa.string()), ("city", pa.string()), ("reporting_city_id", pa.string()),
            ("title_masked", pa.string()), ("content_masked", pa.string()), ("input_content_hash", pa.string()),
            ("phase10_cohort", pa.string()), ("increment_lineage", pa.string()),
        ])
        rows = []
        for i in range(5):
            t, c = f"标题{i}", f"正文内容编号{i}长度足够"
            rows.append({
                "record_id": f"r{i}", "message_id": f"m{i}", "external_id": f"e{i}", "post_date": "2026-12-01",
                "province": "河南省", "city": "安阳市", "reporting_city_id": "410500",
                "title_masked": t, "content_masked": c, "input_content_hash": B.compute_input_content_hash(t, c),
                "phase10_cohort": "autocollected_new_canonical" if i < 2 else "historical_unlabeled_canonical",
                "increment_lineage": "online_autocollected_p92" if i < 2 else "quality_v2_baseline_historical",
            })
        import pyarrow as pa2
        # Write one shard with two row groups of 2 and 3 rows via ParquetWriter
        w = pq.ParquetWriter(str(p10 / "shards_test.parquet"), schema)
        w.write_table(pa2.Table.from_pylist(rows[:2], schema=schema), row_group_size=2)
        w.write_table(pa2.Table.from_pylist(rows[2:], schema=schema), row_group_size=3)
        w.close()
        # Move into expected shards/ path
        (p10 / "shards").mkdir()
        (p10 / "shards" / "shard_00000.parquet").write_bytes((p10 / "shards_test.parquet").read_bytes())
        (p10 / "shards_test.parquet").unlink()
        entries = [
            {"batch_id": "b_000000", "shard_rel_path": "phase10_input/shards/shard_00000.parquet", "row_group_index": 0, "global_row_offset": 0, "row_count": 2, "record_ids_sha256": "", "first_record_id": "r0", "last_record_id": "r1", "cohort_counts": {}},
            {"batch_id": "b_000001", "shard_rel_path": "phase10_input/shards/shard_00000.parquet", "row_group_index": 1, "global_row_offset": 2, "row_count": 3, "record_ids_sha256": "", "first_record_id": "r2", "last_record_id": "r4", "cohort_counts": {}},
        ]
        (p10 / "batch_index.jsonl").write_text("\n".join(json.dumps(e) for e in entries) + "\n", encoding="utf-8")
        snap = tmp / "snap"
        rt = tmp / "rt"
        (rt / "writeback").mkdir(parents=True)
        # Write a completed record r1 AND a partial .tmp record r2 (must NOT be skipped!)
        rec1 = {"record_id": "r1", "input_content_hash": rows[1]["input_content_hash"], "prompt_version": "pv1", "model_name": "m"}
        (rt / "writeback" / "wb_b_000000.jsonl").write_text(json.dumps(rec1, ensure_ascii=False) + "\n", encoding="utf-8")
        (rt / "writeback" / "wb_b_000001.jsonl.tmp").write_text(json.dumps({"record_id": "r2", "input_content_hash": rows[2]["input_content_hash"], "prompt_version": "pv1", "model_name": "m"}), encoding="utf-8")

        got = list(BR.iter_pending_batches(snap, rt, "pv1", "m"))
        # b_000000 only r0 remains; b_000001 r2..r4 all remain (r2 in .tmp must NOT be treated as done)
        assert [e["batch_id"] for e, _ in got] == ["b_000000", "b_000001"], [e["batch_id"] for e, _ in got]
        assert [r["record_id"] for r in got[0][1]] == ["r0"]
        assert [r["record_id"] for r in got[1][1]] == ["r2", "r3", "r4"]

        # Cohort filter only auto: r0 only pending auto (r1 already done)
        got_auto = list(BR.iter_pending_batches(snap, rt, "pv1", "m", only_cohort="autocollected_new_canonical"))
        assert len(got_auto) == 1 and [r["record_id"] for r in got_auto[0][1]] == ["r0"]
        # Different model_name should NOT skip r1 (idempotency includes model_name)
        got_other_model = list(BR.iter_pending_batches(snap, rt, "pv1", "other_model"))
        assert [r["record_id"] for r in got_other_model[0][1]] == ["r0", "r1"]
        print("Phase 10 offline resume reader (done skip, .tmp ignored, cohort & model idempotency) tests PASSED")
    finally:
        import shutil
        shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    test_taxonomy_and_cohorts()
    test_writeback_validator_positive_and_negative()
    test_batch_shards_row_group_exactness_and_exclusion()
    test_batch_reader_resume_skip_and_tmp_ignored()
    print("ALL P95 PHASE 10 SNAPSHOT & CONTRACT OFFLINE TESTS PASSED (zero network, zero API)")
