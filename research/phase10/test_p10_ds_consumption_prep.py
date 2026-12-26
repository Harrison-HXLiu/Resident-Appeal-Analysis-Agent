# -*- coding: utf-8 -*-
"""Pure-offline unit tests for p10_ds_consumption_prep.py (ZERO network / ZERO paid API / ZERO training).

All writeback/retry/quarantine/prep outputs go into pytest tmp_path directories. Immutable snapshot
is read-only (taxonomy json + reference .py files + one 100-row parquet row group read-only).
"""
from __future__ import annotations

import ast
import importlib.util
import json
import os
import sqlite3
import sys
from pathlib import Path

import pytest

MOD_PATH = Path(__file__).resolve().parent / "p10_ds_consumption_prep.py"
SNAP = Path("/root/autodl-tmp/p93_persistent/phase9_final_snapshot_20261223T181727Z")

spec = importlib.util.spec_from_file_location("p10_ds_consumption_prep", str(MOD_PATH))
M = importlib.util.module_from_spec(spec)
spec.loader.exec_module(M)

PV = "p10_test_prompt_v1"
MN = "deepseek-chat"
MSLUG = "deepseek-chat"
CLEAN_TITLE = "公共设施日常维护事项咨询"
CLEAN_BODY = "公共设施日常维护测试正文内容，希望协助核查处理。"

V2_COLUMNS = [
    "schema_version", "record_id", "message_id", "identity_key", "identity_key_type",
    "content_date_hash", "content_hash", "norm_body_hash", "source_channel", "source_group",
    "source_id", "platform_id", "msg_source_key", "external_id", "source_url", "source_file_locator",
    "source_family", "title_masked", "content_masked", "reply_masked", "title", "content", "reply",
    "department_masked", "reply_unit", "has_reply", "reply_enrichment_pending", "post_date",
    "reply_date", "first_reply_date", "response_efficiency_days", "response_efficiency_status",
    "province", "city", "reporting_city_id", "mapping_status", "valid_for_city", "ctype_raw",
    "classification_status", "label_source", "statistics_eligible", "dataset_origin", "in_historical",
    "is_canonical_in_unified", "text_values_are_masked", "masked_text_rule_version", "synthetic",
    "topic_l1", "topic_l2", "nature", "sentiment", "response_mode", "nature_label_status",
    "sentiment_label_status", "response_mode_label_status", "batch_id", "imported_at",
    "body_low_info_after_redaction",
]

BINDING = M.build_taxonomy_binding(SNAP)


def make_row(i: int, **over) -> dict:
    tm = CLEAN_TITLE
    cm = CLEAN_BODY
    r = {
        "record_id": f"rec_test_{i:05d}",
        "message_id": f"msg_test_{i:05d}",
        "external_id": f"ext_{i:05d}",
        "post_date": "2026-12-01",
        "province": "江苏省",
        "city": "南京市",
        "reporting_city_id": "320100",
        "title_masked": tm,
        "content_masked": cm,
        "input_content_hash": M.content_sha256(tm, cm),
        "phase10_cohort": "autocollected_new_canonical",
        "increment_lineage": "online_autocollected_p92",
    }
    r.update(over)
    if "input_content_hash" not in over:
        r["input_content_hash"] = M.content_sha256(r["title_masked"], r["content_masked"])
    return r


def valid_labels(l1: str = "L01", l2: str | None = "T001", nature: str = "投诉", sent: str = "负面") -> dict:
    return {
        "primary_l1_id": l1,
        "primary_l2_id": l2,
        "secondary_l2": [],
        "nature": nature,
        "sentiment": sent,
    }


def make_raw(row: dict, labels: dict | None = None, **extra) -> dict:
    d = {
        "record_id": row["record_id"],
        "input_content_hash": row["input_content_hash"],
        "raw_response": json.dumps(labels or valid_labels(), ensure_ascii=False),
    }
    d.update(extra)
    return d


def assert_retry_item_schema(it: dict) -> None:
    req = ["batch_id", "record_id", "input_content_hash", "attempt_no", "error_class", "next_retry_after_epoch"]
    for k in req:
        assert k in it, f"missing retry required key {k}"
    assert isinstance(it["batch_id"], str)
    assert isinstance(it["record_id"], str)
    assert isinstance(it["input_content_hash"], str) and len(it["input_content_hash"]) == 64
    assert isinstance(it["attempt_no"], int) and not isinstance(it["attempt_no"], bool)
    assert 1 <= it["attempt_no"] <= 3
    assert it["error_class"] in {
        "NETWORK_OR_HTTP_ERROR", "RATE_LIMIT_OR_BUDGET_HOLD", "JSON_PARSE_ERROR",
        "SCHEMA_OR_TAXONOMY_INVALID", "OTHER",
    }
    assert isinstance(it["next_retry_after_epoch"], (int, float)) and not isinstance(it["next_retry_after_epoch"], bool)
    if "last_error_code" in it:
        assert it["last_error_code"] is None or isinstance(it["last_error_code"], (str, int))
    if "updated_at_utc" in it:
        assert isinstance(it["updated_at_utc"], str)


def build_fake_snapshot(tmp_path: Path, rows: list[dict]) -> tuple[Path, str]:
    import pyarrow as pa
    import pyarrow.parquet as pq

    fake = tmp_path / "fake_snapshot"
    shard_dir = fake / "phase10_input" / "shards"
    shard_dir.mkdir(parents=True)
    schema = pa.schema([(c, pa.string()) for c in M.CONTRACT_COLUMNS])
    tbl = pa.Table.from_pylist([M.project_contract_row(r) for r in rows], schema=schema)
    rel = "phase10_input/shards/shard_test.parquet"
    pq.write_table(tbl, str(fake / rel), row_group_size=len(rows))
    bid = M.derive_batch_id([r["record_id"] for r in rows], PV)
    entry = {
        "batch_id": bid,
        "shard_rel_path": rel,
        "row_group_index": 0,
        "global_row_offset": 0,
        "row_count": len(rows),
        "record_ids_sha256": M.sha256_bytes("\n".join(sorted(r["record_id"] for r in rows)).encode()),
        "first_record_id": min(r["record_id"] for r in rows),
        "last_record_id": max(r["record_id"] for r in rows),
        "cohort_counts": {"autocollected_new_canonical": len(rows)},
    }
    (fake / "phase10_input" / "batch_index.jsonl").write_text(json.dumps(entry) + "\n", encoding="utf-8")
    return fake, bid


def pending_for_batch(fake_snap: Path, ws: Path, bid: str) -> list[dict]:
    reader = M.load_reference_batch_reader(SNAP)
    out = []
    for entry, rem in reader.iter_pending_batches(fake_snap, ws, PV, MN):
        if entry["batch_id"] == bid:
            out.extend(rem)
    return out


# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------
def test_ast_zero_forbidden_network_llm_imports_and_no_subprocess():
    src = MOD_PATH.read_text(encoding="utf-8")
    tree = ast.parse(src)
    forbidden_modules = {"requests", "httpx", "openai", "aiohttp", "urllib", "http"}
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for a in node.names:
                root = a.name.split(".")[0]
                assert root not in forbidden_modules, f"forbidden import {a.name}"
                assert a.name not in ("urllib.request", "http.client")
        elif isinstance(node, ast.ImportFrom):
            mod = (node.module or "").split(".")[0]
            assert mod not in forbidden_modules, f"forbidden from-import {node.module}"
        elif isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute):
            assert node.func.attr not in ("system", "popen", "run", "call", "Popen", "check_call", "check_output"), (
                f"subprocess/os shell call forbidden in offline module: {node.func.attr}"
            )
            # ensure p94_unified_dataset --mark-consumed CLI never invoked
    assert "subprocess" not in src
    assert "p94_unified_dataset import" not in src and "import p94_unified_dataset" not in src


def test_taxonomy_binding_18_158_and_sha256():
    b = M.build_taxonomy_binding(SNAP)
    assert b["taxonomy_version"] == "rads-taxonomy-v0.2-l2-confirmed"
    assert b["taxonomy_sha256"] == M.TAXONOMY_ACTIVE_LABELS_SHA256
    assert len(b["l1_ids"]) == 18 and b["l1_ids"][0] == "L01" and b["l1_ids"][-1] == "L18"
    assert len(b["l2_active_ids"]) == 158
    assert len(b["l2_to_l1"]) == 158 and set(b["l2_to_l1"]) == set(b["l2_active_ids"])
    assert all(v in b["l1_names"] for v in b["l2_to_l1"].values())
    assert not ({"T022", "T028", "T149"} & set(b["l2_active_ids"]))
    assert b["l2_to_l1"]["T161"] == "L08"
    assert "T161" in b["prompt_label_mapping"] and b["l2_names"]["T161"] in b["prompt_label_mapping"]
    assert M.build_taxonomy_binding(SNAP) is b  # cached in memory


def test_taxonomy_binding_tampered_sha_rejected(tmp_path: Path):
    fake_in = tmp_path / "phase10_input"
    fake_in.mkdir()
    raw = (SNAP / "phase10_input" / "taxonomy_active_labels.json").read_bytes()
    (fake_in / "taxonomy_active_labels.json").write_bytes(raw + b" ")
    with pytest.raises(ValueError, match="sha256 mismatch"):
        M.build_taxonomy_binding(tmp_path)


def test_reference_validator_compatibility_and_forbidden_ids():
    vmod = M.load_reference_validator(SNAP)
    l2map = vmod.load_l2_to_l1_map(str(SNAP / "phase10_input" / "taxonomy_active_labels.json"))
    assert l2map == BINDING["l2_to_l1"]
    base = {
        "record_id": "rec_x", "input_content_hash": "a" * 64, "prompt_version": PV,
        "model_name": MN, "taxonomy_version": M.TAXONOMY_VERSION,
        "primary_l1_id": "L01", "primary_l2_id": "T001", "secondary_l2": [],
        "nature": "投诉", "sentiment": "负面", "classification_status": "AI_LABELED_PENDING_QC",
        "labeled_at_utc": "2026-12-26T00:00:00Z",
    }
    ok, errs = vmod.validate_record(base, l2map, expected_record_id="rec_x", expected_input_content_hash="a" * 64)
    assert ok, errs
    l1_only = {**base, "primary_l2_id": None}
    assert vmod.validate_record(l1_only, l2map)[0] is True
    for bad_id in ("T022", "T028", "T149"):
        bad = {**base, "primary_l2_id": bad_id}
        ok, errs = vmod.validate_record(bad, l2map)
        assert not ok and any(bad_id in e for e in errs)
    cross_parent = {**base, "primary_l1_id": "L01", "primary_l2_id": "T014"}
    assert vmod.validate_record(cross_parent, l2map)[0] is False
    assert vmod.validate_record({**base, "classification_status": "OK"}, l2map)[0] is False
    assert vmod.validate_record({**base, "response_mode": ["政策解释"]}, l2map)[0] is False
    # Cross-parent secondary_l2 is ALLOWED by reference validator (do not diverge)
    sec_cross = {**base, "secondary_l2": [{"l2_id": "T014", "score": 0.5}]}
    assert vmod.validate_record(sec_cross, l2map)[0] is True


def test_forbidden_l2_rejected_end_to_end_in_consume(tmp_path: Path):
    rows = [make_row(1), make_row(2), make_row(3)]
    raws = [make_raw(rows[0], valid_labels(l2="T022")), make_raw(rows[1], valid_labels(l2="T028")),
            make_raw(rows[2], valid_labels(l2="T149"))]
    res = M.consume_model_response_batch(tmp_path / "ws", rows, raws, PV, MN, BINDING, snapshot_root=SNAP)
    assert res["wb_lines_added"] == 0 and res["retry_items_scheduled"] == 3
    rfiles = list((tmp_path / "ws" / "retry_pending").glob("*.json"))
    all_items = [it for f in rfiles for it in json.loads(f.read_text(encoding="utf-8"))]
    assert len(all_items) == 3 and all(it["error_class"] == "SCHEMA_OR_TAXONOMY_INVALID" for it in all_items)


def test_prompt_traps_only_title_body_and_truncation():
    row = make_row(
        1,
        title_masked="标题中的民生事项咨询",
        content_masked="正文开头详细情况说明。" + ("长" * 5000),
        reply_masked="REPLY_SECRET_TRAP",
        department_masked="DEPT_SECRET_TRAP",
        source_url="https://secret.example.com/track?x=1",
        detail_url="https://secret.example.com/detail/1",
        post_date="2031-11-22",
    )
    pr = M.build_label_prompt(row, BINDING, PV)
    assert pr["prompt_version"] == PV and pr["truncated"] is True
    msgs = pr["messages"]
    assert [m["role"] for m in msgs] == ["system", "user"]
    all_text = json.dumps(msgs, ensure_ascii=False)
    for trap in ("REPLY_SECRET_TRAP", "DEPT_SECRET_TRAP", "https://secret.example.com", "2031-11-22"):
        assert trap not in all_text
    assert "标题中的民生事项咨询" in msgs[1]["content"]
    assert "正文开头详细情况说明。" in msgs[1]["content"]
    assert "[TRUNCATED_FOR_LENGTH]" in msgs[1]["content"]
    assert "AI_LABELED_PENDING_QC" in msgs[0]["content"]
    assert "T022" in msgs[0]["content"] and "T149" in msgs[0]["content"]
    short_pr = M.build_label_prompt(make_row(2), BINDING, PV)
    assert short_pr["truncated"] is False


def test_privacy_precheck_all_rules_no_raw_leak_in_audit(tmp_path: Path):
    rows = [
        make_row(1, record_id="rec_clean"),
        make_row(2, content_masked="请联系手机13912345678咨询"),
        make_row(3, content_masked="身份证号110101199003077777登记有误"),
        make_row(4, title_masked="邮箱test@example.com收不到回复"),
        make_row(5, content_masked="座机号码010-12345678无人接听"),
        make_row(6, record_id="rec_hold_in_list"),
        make_row(7, input_content_hash="0" * 64),
    ]
    hold_ids = {"rec_hold_in_list"}
    ok, held = M.privacy_precheck_rows(rows, hold_ids)
    assert [r["record_id"] for r in ok] == ["rec_clean"]
    assert len(held) == 6
    held_by_rid = {h["record_id"]: h for h in held}
    codes = lambda rid: set(held_by_rid[rid]["privacy_rule_codes"])
    assert "MOBILE_PHONE" in codes("rec_test_00002")
    assert "ID_CARD" in codes("rec_test_00003")
    assert "EMAIL" in codes("rec_test_00004")
    assert "LANDLINE_PHONE" in codes("rec_test_00005")
    assert "PRIVACY_HOLD_RECORD_ID" in codes("rec_hold_in_list")
    assert "INPUT_HASH_MISMATCH" in codes("rec_test_00007")
    assert held_by_rid["rec_test_00007"]["reason"] == "INPUT_HASH_MISMATCH"
    expected_keys = {"record_id", "input_content_hash", "privacy_rule_codes", "reason", "scanner_backend"}
    for h in held:
        assert set(h.keys()) == expected_keys
        assert isinstance(h["privacy_rule_codes"], list) and all(isinstance(c, str) for c in h["privacy_rule_codes"])
        assert "title_masked" not in h and "content_masked" not in h
        assert h["scanner_backend"] == M.privacy_scanner_backend()
    audit_file = tmp_path / "privacy_audit.jsonl"
    audit_file.write_text("".join(json.dumps(h, ensure_ascii=False) + "\n" for h in held), encoding="utf-8")
    txt = audit_file.read_text(encoding="utf-8")
    for raw_secret in ("13912345678", "110101199003077777", "test@example.com", "010-12345678", "12345678"):
        assert raw_secret not in txt


def test_load_privacy_hold_ids_from_dict_and_list(tmp_path: Path):
    assert isinstance(M.load_privacy_hold_ids(SNAP), set)
    d = tmp_path / "phase10_input"
    d.mkdir()
    (d / "PRIVACY_HOLD_RECORD_IDS.json").write_text(json.dumps({"count": 2, "record_ids": ["r1", "r2"]}), encoding="utf-8")
    assert M.load_privacy_hold_ids(tmp_path) == {"r1", "r2"}
    (d / "PRIVACY_HOLD_RECORD_IDS.json").write_text(json.dumps(["r3"]), encoding="utf-8")
    assert M.load_privacy_hold_ids(tmp_path) == {"r3"}


def test_prepare_pseudo_batches_deterministic_and_idempotent(tmp_path: Path):
    import random
    rows = [make_row(i, phase10_cohort="historical_unlabeled_canonical") for i in range(100, 110)]
    rows += [make_row(i, phase10_cohort="autocollected_new_canonical") for i in range(0, 15)]
    shuffled = list(rows)
    random.Random(7).shuffle(shuffled)
    prep = tmp_path / "prep"
    r1 = M.prepare_pseudo_batches(shuffled, prep, batch_size=10, prompt_version=PV)
    assert r1["batch_count"] == 3 and r1["newly_written"] == 3 and r1["skipped_existing"] == 0
    # Verify sort order and exact 12 columns
    prev_key = (-1, "")
    all_ids = []
    for entry in r1["batches"]:
        fpath = prep / entry["file_name"]
        lines = fpath.read_text(encoding="utf-8").splitlines()
        assert len(lines) == entry["row_count"]
        assert M.sha256_file(fpath) == entry["file_sha256"]
        assert Path(str(fpath) + ".sha256").read_text(encoding="ascii").strip() == entry["file_sha256"]
        recs = [json.loads(ln) for ln in lines]
        for rec in recs:
            assert tuple(rec.keys()) == M.CONTRACT_COLUMNS
            key = (M._cohort_rank(rec), rec["record_id"])
            assert key >= prev_key
            prev_key = key
            all_ids.append(rec["record_id"])
    assert len(all_ids) == len(set(all_ids)) == 25

    before_bytes = {e["file_name"]: (prep / e["file_name"]).read_bytes() for e in r1["batches"]}
    before_mtime = {e["file_name"]: (prep / e["file_name"]).stat().st_mtime_ns for e in r1["batches"]}
    idx_before = (prep / "prep_batch_index.jsonl").read_bytes()

    shuffled2 = list(rows)
    random.Random(99).shuffle(shuffled2)
    r2 = M.prepare_pseudo_batches(shuffled2, prep, batch_size=10, prompt_version=PV)
    assert r2["newly_written"] == 0 and r2["skipped_existing"] == 3
    assert [b["batch_id"] for b in r1["batches"]] == [b["batch_id"] for b in r2["batches"]]
    for name in before_bytes:
        assert (prep / name).read_bytes() == before_bytes[name]
        assert (prep / name).stat().st_mtime_ns == before_mtime[name]
    assert (prep / "prep_batch_index.jsonl").read_bytes() == idx_before


def test_consume_10_mixed_routing_retry_quarantine_and_reference_reader(tmp_path: Path):
    rows = [make_row(i) for i in range(10)]
    fake_snap, bid = build_fake_snapshot(tmp_path, rows)
    ws = tmp_path / "runtime_ws"
    assert len(pending_for_batch(fake_snap, ws, bid)) == 10

    l2_of_other_parent = next(t for t in BINDING["l2_active_ids"] if BINDING["l2_to_l1"][t] == "L02")
    raws = []
    for i in range(6):
        if i == 1:
            lbl = valid_labels(l1="L01", l2=None, nature="咨询", sent="中性")  # primary_l2 null allowed
        else:
            lbl = valid_labels(l1="L01", l2="T001")
        # Model tries to inject forbidden status / response_mode -> wrapper must strip and force AI_LABELED_PENDING_QC
        lbl_bad_extra = {**lbl, "classification_status": "OK", "response_mode": ["政策解释"]}
        raws.append(make_raw(rows[i], lbl_bad_extra))
    raws.append(make_raw(rows[6], valid_labels(l1="L01", l2=l2_of_other_parent)))  # parent mismatch
    raws.append(make_raw(rows[7], valid_labels(l1="L01", l2="T149")))  # forbidden T149
    secret_sentinel = "RAW_MALFORMED_SECRET_SHOULD_NOT_PERSIST"
    raws.append(make_raw(rows[8], raw_response='{"broken": "RAW_MALFORMED_SECRET_SHOULD_NOT_PERSIST", oops'))
    raws.append(make_raw(rows[9], raw_response='{"unterminated": "RAW_MALFORMED_SECRET_SHOULD_NOT_PERSIST'))

    r1 = M.consume_model_response_batch(ws, rows, raws, PV, MN, BINDING, batch_id=bid, now_epoch=1_000_000.0)
    assert r1["wb_lines_added"] == 6 and r1["retry_items_scheduled"] == 4 and r1["quarantined_count"] == 0

    wb_file = ws / "writeback" / f"wb_{bid}__{PV}__{MSLUG}.jsonl"
    assert wb_file.is_file()
    wb_lines = wb_file.read_text(encoding="utf-8").splitlines()
    assert len(wb_lines) == 6
    wb_recs = [json.loads(ln) for ln in wb_lines]
    for rec in wb_recs:
        assert rec["classification_status"] == "AI_LABELED_PENDING_QC"
        assert "response_mode" not in rec and set(rec.keys()) <= M.WRITEBACK_SCHEMA_PROPERTIES
    assert {r["record_id"] for r in wb_recs} == {r["record_id"] for r in rows[:6]}
    wb_l2null = [r for r in wb_recs if r["record_id"] == rows[1]["record_id"]][0]
    assert wb_l2null["primary_l2_id"] is None
    sc = Path(str(wb_file) + ".sha256").read_text(encoding="ascii").strip()
    assert sc == M.sha256_file(wb_file)

    retry_files = list((ws / "retry_pending").glob("*.json"))
    assert len(retry_files) == 1 and retry_files[0].name == f"{bid}__attempt1.json"
    ritems = json.loads(retry_files[0].read_text(encoding="utf-8"))
    assert len(ritems) == 4
    for it in ritems:
        assert_retry_item_schema(it)
        assert it["attempt_no"] == 1 and it["batch_id"] == bid
    assert sum(1 for it in ritems if it["error_class"] == "JSON_PARSE_ERROR") == 2
    assert sum(1 for it in ritems if it["error_class"] == "SCHEMA_OR_TAXONOMY_INVALID") == 2
    assert secret_sentinel not in retry_files[0].read_text(encoding="utf-8")

    # Reference iter_pending_batches skips the 6 written records and returns remaining 4
    rem_after_1 = pending_for_batch(fake_snap, ws, bid)
    assert {r["record_id"] for r in rem_after_1} == {r["record_id"] for r in rows[6:]}

    # Second attempt (attempt_no=2) fails -> quarantine all 4 with ONLY 5 allowed metadata keys
    raws2 = []
    for item in ritems:
        brow = next(r for r in rows if r["record_id"] == item["record_id"])
        orig = next(x for x in raws if x["record_id"] == brow["record_id"])
        raws2.append({**orig, "attempt_no": 2})
    r2 = M.consume_model_response_batch(ws, rows, raws2, PV, MN, BINDING, batch_id=bid, now_epoch=1_000_400.0)
    assert r2["quarantined_count"] == 4 and r2["wb_lines_added"] == 0

    qfile = ws / "quarantine_schema_fail" / f"{bid}_failed.jsonl"
    q_lines = qfile.read_text(encoding="utf-8").splitlines()
    assert len(q_lines) == 4
    qtxt = qfile.read_text(encoding="utf-8")
    assert secret_sentinel not in qtxt
    expected_qkeys = {"record_id", "error_code", "failed_response_sha256", "attempt_no", "updated_at_utc"}
    for ql in q_lines:
        qo = json.loads(ql)
        assert set(qo.keys()) == expected_qkeys
        assert qo["attempt_no"] == 2 and isinstance(qo["attempt_no"], int)
        assert len(qo["failed_response_sha256"]) == 64 and qo["error_code"] in ("JSON_PARSE_ERROR", "SCHEMA_OR_TAXONOMY_INVALID")

    # No stale retry_pending left for quarantined records (moved to retry_resolved)
    remaining_pending_files = [f for f in (ws / "retry_pending").glob("*.json")]
    assert remaining_pending_files == []
    assert (ws / "retry_resolved" / f"{bid}__attempt1.json").is_file()

    # Eligibility: 6 in wb + 4 explicitly quarantined -> eligible True, quarantined_count 2 of them not needed
    elig, missing, qcount = M.check_increment_batch_consumption_eligible(rows, ws, PV, MN)
    assert elig is True and missing == 0 and qcount == 4
    # Note reference iter_pending_batches only indexes wb_ files (documented behavior check)
    assert len(pending_for_batch(fake_snap, ws, bid)) == 4


def test_consume_twice_idempotent_iter_pending_zero_and_first_write_wins(tmp_path: Path):
    rows = [make_row(100 + i) for i in range(10)]
    fake_snap, bid = build_fake_snapshot(tmp_path, rows)
    ws = tmp_path / "ws_idem"
    raws = [make_raw(r, valid_labels("L01", "T001")) for r in rows]
    r1 = M.consume_model_response_batch(ws, rows, raws, PV, MN, BINDING, batch_id=bid)
    assert r1["wb_lines_added"] == 10
    assert pending_for_batch(fake_snap, ws, bid) == []

    wb_file = ws / "writeback" / f"wb_{bid}__{PV}__{MSLUG}.jsonl"
    b1 = wb_file.read_bytes()
    lines1 = wb_file.read_text(encoding="utf-8").splitlines()
    r2 = M.consume_model_response_batch(ws, rows, raws, PV, MN, BINDING, batch_id=bid)
    b2 = wb_file.read_bytes()
    assert b1 == b2 and len(lines1) == 10 and len(b2.decode("utf-8").splitlines()) == 10
    assert r2["wb_lines_added"] == 0 and r2["wb_files_written"] == 0 and r2["duplicate_key_ignored"] == 10
    assert pending_for_batch(fake_snap, ws, bid) == []  # reference iter_pending_batches yields 0 pending for batch

    # Conflict rerun (different labels same idempotency key) -> first_write_wins, bytes unchanged
    raws_conflict = [make_raw(r, valid_labels("L02", "T014", nature="建议", sent="中性")) for r in rows]
    r3 = M.consume_model_response_batch(ws, rows, raws_conflict, PV, MN, BINDING, batch_id=bid)
    assert r3["wb_lines_added"] == 0 and wb_file.read_bytes() == b1
    assert r3["conflict_key_kept_first"] == 10 and r3["duplicate_key_ignored"] == 10

    # Cross-file duplicate keys (different batch_id filename) never duplicate global wb entries
    other_bid = "pb_otherbatch0001"
    r4 = M.consume_model_response_batch(ws, rows, raws, PV, MN, BINDING, batch_id=other_bid)
    total_wb_lines = sum(len(p.read_text(encoding="utf-8").splitlines()) for p in (ws / "writeback").glob("wb_*.jsonl"))
    assert r4["wb_lines_added"] == 0 and total_wb_lines == 10
    assert pending_for_batch(fake_snap, ws, bid) == []

    # SQLite writeback_index consistent with wb files
    import sqlite3 as _s
    con = _s.connect(str(ws / "writeback_index.sqlite"))
    keys_db = {r[0] for r in con.execute("SELECT idempotency_key FROM writeback_index").fetchall()}
    con.close()
    keys_files = {M.idempotency_key(r["record_id"], r["input_content_hash"], r["prompt_version"], r["model_name"]) for r in [json.loads(l) for l in wb_file.read_text(encoding="utf-8").splitlines()]}
    assert keys_db == keys_files and len(keys_db) == 10


def test_network_retry_backoff_and_budget_hold_paths(tmp_path: Path):
    rows = [make_row(200 + i) for i in range(4)]
    ws = tmp_path / "ws_net"
    raws1 = [make_raw(r, attempt_no=1) for r in rows[:2]]
    n1 = M.consume_model_response_batch(ws, rows, raws1, PV, MN, BINDING, transport_error_class="NETWORK_OR_HTTP_ERROR", now_epoch=50_000.0)
    assert n1["retry_items_scheduled"] == 2 and n1["wb_lines_added"] == 0
    f1 = json.loads((ws / "retry_pending" / f"{M.derive_batch_id([r['record_id'] for r in rows], PV)}__attempt1.json").read_text(encoding="utf-8"))
    for it in f1:
        assert_retry_item_schema(it)
        assert it["error_class"] == "NETWORK_OR_HTTP_ERROR" and it["next_retry_after_epoch"] == 50_060.0

    # attempt 2 -> 300s backoff, attempt 3 -> 900s backoff (explicit attempt_no)
    raws23 = [make_raw(rows[0], attempt_no=2), make_raw(rows[1], attempt_no=3)]
    n2 = M.consume_model_response_batch(ws, rows, raws23, PV, MN, BINDING, transport_error_class="NETWORK_OR_HTTP_ERROR", now_epoch=50_000.0)
    assert n2["retry_items_scheduled"] == 2
    f2 = json.loads((ws / "retry_pending" / f"{M.derive_batch_id([r['record_id'] for r in rows], PV)}__attempt2.json").read_text(encoding="utf-8"))
    assert f2[0]["next_retry_after_epoch"] - 50_000.0 == 300
    f3 = json.loads((ws / "retry_pending" / f"{M.derive_batch_id([r['record_id'] for r in rows], PV)}__attempt3.json").read_text(encoding="utf-8"))
    assert f3[0]["next_retry_after_epoch"] - 50_000.0 == 900
    # attempt 4 exceeds max network attempts (3) -> quarantine
    n4 = M.consume_model_response_batch(ws, rows, [make_raw(rows[2], attempt_no=4)], PV, MN, BINDING, transport_error_class="NETWORK_OR_HTTP_ERROR", now_epoch=60_000.0)
    assert n4["quarantined_count"] == 1

    # Budget / rate limit hold -> batch BUDGET_HOLD, requires_budget_confirmation=True, not auto retried
    ws_b = tmp_path / "ws_budget"
    b = M.consume_model_response_batch(
        ws_b, rows, [make_raw(r) for r in rows], PV, MN, BINDING,
        transport_error_class="RATE_LIMIT_OR_BUDGET_HOLD", now_epoch=100_000.0,
    )
    assert b["batch_state"] == "BUDGET_HOLD" and b["requires_budget_confirmation"] is True
    assert b["wb_lines_added"] == 0 and b["retry_items_scheduled"] == 4
    assert list((ws_b / "writeback").glob("wb_*.jsonl")) == []
    rp_files = list((ws_b / "retry_pending").glob("*.json"))
    assert len(rp_files) == 1
    for it in json.loads(rp_files[0].read_text(encoding="utf-8")):
        assert_retry_item_schema(it)
        assert it["error_class"] == "RATE_LIMIT_OR_BUDGET_HOLD"
        assert it["requires_budget_confirmation"] is True
        assert it["next_retry_after_epoch"] > 100_000.0


def test_input_hash_mismatch_and_unknown_record_never_written(tmp_path: Path):
    row = make_row(300)
    ws = tmp_path / "ws_integrity"
    wrong_hash = {**make_raw(row), "input_content_hash": "f" * 64}
    unknown = {**make_raw(row), "record_id": "rec_unknown_999"}
    r = M.consume_model_response_batch(ws, [row], [wrong_hash, unknown], PV, MN, BINDING)
    assert r["wb_lines_added"] == 0 and r["retry_items_scheduled"] == 0 and r["quarantined_count"] == 0
    reasons = {x["reason"] for x in r["input_integrity_rejected"]}
    assert reasons == {"INPUT_CONTENT_HASH_MISMATCH", "UNKNOWN_RECORD_ID"}
    assert list((ws / "writeback").glob("*.jsonl")) == []


def test_retry_success_resolves_to_retry_resolved(tmp_path: Path):
    row = make_row(350)
    ws = tmp_path / "ws_res"
    r1 = M.consume_model_response_batch(ws, [row], [make_raw(row, raw_response="{bad json")], PV, MN, BINDING)
    assert r1["retry_items_scheduled"] == 1
    bid = M.derive_batch_id([row["record_id"]], PV)
    assert (ws / "retry_pending" / f"{bid}__attempt1.json").is_file()
    r2 = M.consume_model_response_batch(ws, [row], [make_raw(row, valid_labels(), attempt_no=2)], PV, MN, BINDING)
    assert r2["wb_lines_added"] == 1 and r2["resolved_retry_count"] == 1
    assert not (ws / "retry_pending" / f"{bid}__attempt1.json").exists()
    assert (ws / "retry_resolved" / f"{bid}__attempt1.json").is_file()


def _make_msg_db(db_path: Path) -> sqlite3.Connection:
    con = sqlite3.connect(str(db_path))
    con.execute(
        """CREATE TABLE msg_records (
            record_id TEXT PRIMARY KEY, msg_source_key TEXT, identity_key TEXT, identity_key_type TEXT,
            external_id TEXT, content_date_hash TEXT, norm_body_hash TEXT, post_date TEXT,
            detail_url TEXT, source_url TEXT, city_name TEXT, province TEXT, city_id TEXT,
            has_reply INTEGER DEFAULT 0, detail_enriched INTEGER DEFAULT 0,
            in_historical INTEGER DEFAULT 0, in_clean_candidates INTEGER DEFAULT 1,
            candidate_tier TEXT DEFAULT 'LIST_BODY_VERIFIED', masked_json TEXT NOT NULL,
            first_saved_at TEXT, updated_at TEXT
        )"""
    )
    return con


def insert_msg(
    con: sqlite3.Connection, rid: str, first_saved_at: str, post_date: str = "2026-12-01",
    in_clean: int = 1, in_hist: int = 0, tm: str = CLEAN_TITLE, cm: str = CLEAN_BODY,
) -> None:
    mj = {
        "record_id": rid, "message_id": "msg_" + rid, "external_id": "ext_" + rid,
        "title_masked": tm, "content_masked": cm, "title": tm, "content": cm,
        "reply_masked": "REPLY_NEVER_IN_CONTRACT", "department_masked": "某部门",
        "post_date": post_date,
    }
    con.execute(
        "INSERT OR REPLACE INTO msg_records(record_id, external_id, post_date, province, city_name, city_id, "
        "in_historical, in_clean_candidates, masked_json, first_saved_at, updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?)",
        (rid, "ext_" + rid, post_date, "江苏省", "南京市", "320100", in_hist, in_clean,
         json.dumps(mj, ensure_ascii=False), first_saved_at, first_saved_at),
    )
    con.commit()


def read_all_incr_record_ids(prep: Path) -> list[str]:
    rids: list[str] = []
    for p in sorted(prep.glob("incr_*.jsonl")):
        for ln in p.read_text(encoding="utf-8").splitlines():
            if ln.strip():
                rids.append(json.loads(ln)["record_id"])
    return rids


def test_watermark_tie_collision_10_then_0_then_5_and_immutability(tmp_path: Path):
    dbp = tmp_path / "crawl.sqlite"
    con = _make_msg_db(dbp)
    ts = "2026-12-20T10:00:00Z"
    for i in range(10):
        insert_msg(con, f"rec_tie_{i:03d}", ts)
    con.close()
    db_sha_before = M.sha256_file(dbp)
    state_p = tmp_path / "state.json"
    prep = tmp_path / "prep"
    kw = dict(batch_size=4, today_bj="2026-12-26", snapshot_root=None, privacy_hold_ids_set=set())

    r1 = M.package_new_online_candidates_once(dbp, state_p, prep, **kw)
    assert M.sha256_file(dbp) == db_sha_before
    assert r1["newly_packaged"] == 10 and r1["batches_created"] == 3
    rids1 = read_all_incr_record_ids(prep)
    assert len(rids1) == len(set(rids1)) == 10
    orig_files = {p.name: (p.read_bytes(), M.sha256_file(p)) for p in prep.glob("incr_*.jsonl")}
    idx1 = (prep / "incremental_batch_index.jsonl").read_bytes()

    r2 = M.package_new_online_candidates_once(dbp, state_p, prep, **kw)
    assert r2["newly_packaged"] == 0 and r2["examined_new_rows"] == 0
    assert (prep / "incremental_batch_index.jsonl").read_bytes() == idx1
    for name, (b, h) in orig_files.items():
        assert (prep / name).read_bytes() == b and M.sha256_file(prep / name) == h

    # Add 5 more: 3 share the EXACT boundary timestamp, 2 later timestamps
    con = sqlite3.connect(str(dbp))
    for i in range(3):
        insert_msg(con, f"rec_late_same_ts_{i}", ts)
    insert_msg(con, "rec_later_1", "2026-12-20T10:00:01Z")
    insert_msg(con, "rec_later_2", "2026-12-20T10:00:02Z")
    con.close()
    db_sha_after_test_insert = M.sha256_file(dbp)

    r3 = M.package_new_online_candidates_once(dbp, state_p, prep, **kw)
    assert r3["newly_packaged"] == 5
    all_rids = read_all_incr_record_ids(prep)
    assert len(all_rids) == len(set(all_rids)) == 15
    for name in orig_files:
        assert (prep / name).read_bytes() == orig_files[name][0]  # old emitted files immutable
    # SQLite source DB byte-identical across read-only packaging (mode=ro + query_only)
    assert M.sha256_file(dbp) == db_sha_after_test_insert
    st = json.loads(state_p.read_text(encoding="utf-8"))
    assert st["last_watermark_iso"] == "2026-12-20T10:00:02Z"


def test_watermark_max_rows_cut_inside_tie_group_no_loss(tmp_path: Path):
    dbp = tmp_path / "crawl_cut.sqlite"
    con = _make_msg_db(dbp)
    ts = "2026-12-21T08:00:00Z"
    for i in range(25):
        insert_msg(con, f"rec_cut_{i:03d}", ts)
    con.close()
    state_p = tmp_path / "state_cut.json"
    prep = tmp_path / "prep_cut"
    counts = []
    for _ in range(4):
        r = M.package_new_online_candidates_once(
            dbp, state_p, prep, batch_size=10, today_bj="2026-12-26",
            max_rows=10, snapshot_root=None, privacy_hold_ids_set=set(),
        )
        counts.append(r["newly_packaged"])
    assert counts == [10, 10, 5, 0], counts
    rids = read_all_incr_record_ids(prep)
    assert len(rids) == len(set(rids)) == 25


def test_package_privacy_and_date_gates_audit_clean(tmp_path: Path):
    dbp = tmp_path / "crawl_gate.sqlite"
    con = _make_msg_db(dbp)
    base_ts = "2026-12-22T00:00:00Z"
    insert_msg(con, "rec_ok", base_ts)
    insert_msg(con, "rec_future", base_ts, post_date="2999-01-01")
    insert_msg(con, "rec_bad_date", base_ts, post_date="not-a-date")
    insert_msg(con, "rec_hist", base_ts, in_hist=1)
    insert_msg(con, "rec_dirty", base_ts, in_clean=0)
    insert_msg(con, "rec_empty", base_ts, tm="", cm="")
    insert_msg(con, "rec_phone", base_ts, cm="联系我13912345678谢谢")
    insert_msg(con, "rec_holdlist", base_ts)
    con.close()
    prep = tmp_path / "prep_gate"
    r = M.package_new_online_candidates_once(
        dbp, tmp_path / "st.json", prep, batch_size=100, today_bj="2026-12-26",
        snapshot_root=None, privacy_hold_ids_set={"rec_holdlist"},
    )
    assert r["newly_packaged"] == 1
    assert r["date_rejected"] == 2
    assert r["gate_rejected"] == 3
    assert r["privacy_held_count"] == 2
    assert read_all_incr_record_ids(prep) == ["rec_ok"]
    audit_txt = (prep / "privacy_hold_audit.jsonl").read_text(encoding="utf-8")
    assert "13912345678" not in audit_txt
    for ln in audit_txt.splitlines():
        obj = json.loads(ln)
        assert "content_masked" not in obj and "title_masked" not in obj and "privacy_rule_codes" in obj


def test_map_online_msg_record_fields_and_gates():
    r = {
        "record_id": "rec_map_1", "external_id": "ext_col", "post_date": "2026-10-28",
        "city_name": "恩施土家族苗族自治州", "province": "湖北省", "city_id": "422800",
        "first_saved_at": "2026-12-26T05:25:38Z", "in_clean_candidates": 1, "in_historical": 0,
        "masked_json": json.dumps({
            "title_masked": "真正脱敏标题", "title": "旧标题", "content_masked": "真正脱敏正文",
            "content": "旧正文", "reply_masked": "回复内容", "department_masked": "部门",
            "message_id": "msg_from_mj", "post_date": "2026-10-28",
        }, ensure_ascii=False),
    }
    m = M.map_online_msg_record_to_contract_row(r, today_bj="2026-12-26")
    assert tuple(m.keys()) == M.CONTRACT_COLUMNS
    assert m["title_masked"] == "真正脱敏标题" and m["content_masked"] == "真正脱敏正文"
    assert m["post_date"] == "2026-10-28" and m["city"] == "恩施土家族苗族自治州"
    assert m["reporting_city_id"] == "422800" and m["external_id"] == "ext_col"
    assert m["message_id"] == "msg_from_mj"
    assert m["input_content_hash"] == M.content_sha256(m["title_masked"], m["content_masked"])
    assert m["phase10_cohort"] == "autocollected_new_canonical" and m["increment_lineage"] == "online_autocollected_p92"

    with pytest.raises(M.ContractRowRejected) as e1:
        M.map_online_msg_record_to_contract_row({**r, "in_historical": 1}, today_bj="2026-12-26")
    assert e1.value.code == "GATE_NOT_CLEAN_CANDIDATE"
    with pytest.raises(M.ContractRowRejected) as e2:
        M.map_online_msg_record_to_contract_row({**r, "post_date": "2027-01-01"}, today_bj="2026-12-26")
    assert e2.value.code == "DATE_FUTURE"
    # Never substitute first_saved_at for missing post_date (table + masked_json both absent)
    mj_no_pd = dict(json.loads(r["masked_json"]))
    mj_no_pd.pop("post_date", None)
    with pytest.raises(M.ContractRowRejected) as e3:
        M.map_online_msg_record_to_contract_row(
            {**r, "post_date": None, "masked_json": json.dumps(mj_no_pd, ensure_ascii=False)},
            today_bj="2026-12-26",
        )
    assert e3.value.code == "DATE_INVALID"


def test_map_candidate_asset_v2_and_canonical_new_filtering(tmp_path: Path):
    import pyarrow as pa
    import pyarrow.parquet as pq

    cand = tmp_path / "candidate_asset"
    bdir = cand / "incremental_batches"
    bdir.mkdir(parents=True)
    (cand / "state").mkdir()

    def v2_row(rid: str, in_hist: str = "0", origin: str = "online_public_message_autodl_live") -> dict:
        d = {c: None for c in V2_COLUMNS}
        d.update({
            "record_id": rid, "message_id": "m_" + rid, "external_id": "e_" + rid,
            "post_date": "2026-12-10", "province": "江苏省", "city": "苏州市", "reporting_city_id": "320500",
            "title_masked": "小区停车管理问题", "content_masked": "小区停车位紧张，希望规范停车管理。",
            "title": "小区停车管理问题", "content": "小区停车位紧张，希望规范停车管理。",
            "reply_masked": "部门回复不应进映射提示", "imported_at": "2026-12-26T00:00:00Z",
            "dataset_origin": origin, "in_historical": in_hist, "classification_status": "PENDING_ANNOTATION",
        })
        return d

    schema = pa.schema([(c, (pa.bool_() if c == "in_historical" else pa.string())) for c in V2_COLUMNS])
    row1 = {**v2_row("rec_c1"), "in_historical": False}
    row2 = {**v2_row("rec_c2"), "in_historical": True}
    row3 = {**v2_row("rec_c3"), "in_historical": False}
    pq.write_table(pa.Table.from_pylist([row1, row2], schema=schema), str(bdir / "canonical_new_A.parquet"))
    pq.write_table(pa.Table.from_pylist([row3], schema=schema), str(bdir / "canonical_new_B.parquet"))
    pq.write_table(pa.Table.from_pylist([{**v2_row("rec_reply1"), "in_historical": False}], schema=schema), str(bdir / "reply_update_C.parquet"))

    cst = cand / "state" / "consumed_increment_batches.json"
    cst.write_text(json.dumps({"consumed": {"canonical_new_B.parquet": {"consumer_id": "x", "consumed_at_utc": "2026-12-25T00:00:00Z"}}, "consumers": {}}), encoding="utf-8")
    cst_sha = M.sha256_file(cst)

    files = M.get_unconsumed_canonical_new_files(cand)
    assert files == ["canonical_new_A.parquet"]  # excludes reply_update and consumed canonical_new_B
    out = M.read_candidate_asset_canonical_new_batch(cand, "canonical_new_A.parquet", today_bj="2026-12-26")
    assert out["source_rows"] == 2 and len(out["rows"]) == 1 and out["gate_rejected"] == 1
    row = out["rows"][0]
    assert tuple(row.keys()) == M.CONTRACT_COLUMNS
    assert row["post_date"] == "2026-12-10" and row["input_content_hash"] == M.content_sha256(row["title_masked"], row["content_masked"])
    assert row["phase10_cohort"] == "autocollected_new_canonical" and row["increment_lineage"] == "online_autocollected_p92"
    with pytest.raises(ValueError):
        M.read_candidate_asset_canonical_new_batch(cand, "reply_update_C.parquet")
    assert M.sha256_file(cst) == cst_sha  # reading never mutates consumption state


def test_consumption_eligibility_and_mark_consumed_guards(tmp_path: Path):
    rows = [make_row(400 + i) for i in range(5)]
    ws = tmp_path / "ws_elig"
    fake_cand = tmp_path / "fake_cand"
    (fake_cand / "incremental_batches").mkdir(parents=True)

    assert M.check_increment_batch_consumption_eligible(rows, ws, PV, MN) == (False, 5, 0)
    # 3 valid writeback, 2 quarantined immediately at attempt_no=2
    raws_valid = [make_raw(r) for r in rows[:3]]
    M.consume_model_response_batch(ws, rows, raws_valid, PV, MN, BINDING, batch_id="b_part")
    assert M.check_increment_batch_consumption_eligible(rows, ws, PV, MN) == (False, 2, 0)

    q_raws = [{**make_raw(r, valid_labels(l2="T149")), "attempt_no": 2} for r in rows[3:]]
    M.consume_model_response_batch(ws, rows, q_raws, PV, MN, BINDING, batch_id="b_part")
    assert M.check_increment_batch_consumption_eligible(rows, ws, PV, MN) == (True, 0, 2)

    # Missing 1 unprocessed record (rows[1]) -> eligible False even with 2 quarantined
    partial = [make_row(499)] + rows[3:]
    assert M.check_increment_batch_consumption_eligible(partial, ws, PV, MN) == (False, 1, 2)
    # Subset rows[:4] has 3 wb + 1 quarantined -> fully accounted -> eligible True
    assert M.check_increment_batch_consumption_eligible(rows[:4], ws, PV, MN) == (True, 0, 1)

    mapping_all = {"canonical_new_part.parquet": rows}
    d1 = M.mark_candidate_asset_batch_consumed(mapping_all, ws, PV, MN, cand_root=fake_cand)
    assert d1["executed"] is False and d1["all_eligible"] is True and d1["files"]["canonical_new_part.parquet"]["has_quarantined"] is True

    # Default execute=False on ineligible -> no state file written
    ineligible_mapping = {"canonical_new_inc.parquet": partial}
    d0 = M.mark_candidate_asset_batch_consumed(ineligible_mapping, ws, PV, MN, cand_root=fake_cand)
    assert d0["executed"] is False and d0["all_eligible"] is False
    assert not (fake_cand / "state" / "consumed_increment_batches.json").exists()

    # execute=True on ineligible refuses (PermissionError)
    with pytest.raises(PermissionError):
        M.mark_candidate_asset_batch_consumed(ineligible_mapping, ws, PV, MN, cand_root=fake_cand, execute=True)

    # execute=True on real candidate_asset refuses by default even when eligible
    real_cand_cstate = M.REAL_CAND_ROOT / "state" / "consumed_increment_batches.json"
    existed_before = real_cand_cstate.exists()
    sha_before = M.sha256_file(real_cand_cstate) if existed_before else None
    with pytest.raises(PermissionError, match="real candidate_asset"):
        M.mark_candidate_asset_batch_consumed(
            {"canonical_new_fake.parquet": rows}, ws, PV, MN, execute=True, cand_root=M.REAL_CAND_ROOT
        )
    assert real_cand_cstate.exists() == existed_before
    if existed_before:
        assert M.sha256_file(real_cand_cstate) == sha_before

    # execute=True on fake cand_root when eligible writes exact p94 consumption state schema
    ex = M.mark_candidate_asset_batch_consumed(
        {"canonical_new_ok.parquet": rows}, ws, PV, MN, cand_root=fake_cand, execute=True,
    )
    assert ex["executed"] is True
    st = json.loads((fake_cand / "state" / "consumed_increment_batches.json").read_text(encoding="utf-8"))
    assert "canonical_new_ok.parquet" in st["consumed"]
    assert st["consumed"]["canonical_new_ok.parquet"]["consumer_id"] == "phase10_label_consumer_v1"


def test_estimate_dryrun_budget_offline_only(tmp_path: Path):
    cfg = M.default_placeholder_price_cfg()
    assert cfg["official_price_verified"] is False and "PLACEHOLDER_UNVERIFIED" in cfg["price_label"]
    p = tmp_path / "price_cfg.json"
    p.write_text(json.dumps(cfg, ensure_ascii=False), encoding="utf-8")
    est = M.estimate_dryrun_budget([make_row(i) for i in range(50)], p)
    assert est["estimate_only"] is True and est["external_api_calls_made"] == 0 and est["spent_yuan"] == 0.0
    assert est["official_price_verified"] is False and est["price_label"] == "PLACEHOLDER_UNVERIFIED"
    assert est["estimated_input_tokens"] > 0 and est["estimated_output_tokens"] == 50 * 180
    assert est["estimated_cost_yuan"]["high"] >= est["estimated_cost_yuan"]["low"] >= 0.0
    with pytest.raises(ValueError):
        M.estimate_dryrun_budget([], {**cfg, "official_price_verified": True})


def test_cli_self_test_prepare_dryrun_execute_and_offline_writeback(tmp_path: Path, capsys):
    assert M.main(["--dry-run-self-test", "--snapshot-root", str(SNAP)]) == 0
    out = json.loads(capsys.readouterr().out)
    assert out["self_test"] == "PASS" and out["external_api_calls_made"] == 0

    dbp = tmp_path / "cli_crawl.sqlite"
    con = _make_msg_db(dbp)
    insert_msg(con, "rec_cli_1", "2026-12-23T00:00:00Z")
    con.close()
    prep_target = tmp_path / "cli_prep_target"
    state_target = tmp_path / "cli_state.json"
    rc = M.main([
        "--prepare-incremental-once", "--db-path", str(dbp), "--prep-root", str(prep_target),
        "--state-json", str(state_target), "--max-rows", "10", "--snapshot-root", str(SNAP),
    ])
    assert rc == 0
    capsys.readouterr()
    assert not prep_target.exists() and not state_target.exists()  # default dry-run zero persistent writes

    rc2 = M.main([
        "--prepare-incremental-once", "--execute", "--db-path", str(dbp), "--prep-root", str(prep_target),
        "--state-json", str(state_target), "--max-rows", "10", "--snapshot-root", str(SNAP),
    ])
    assert rc2 == 0
    assert len(list(prep_target.glob("incr_*.jsonl"))) == 1
    capsys.readouterr()

    # --validate-and-writeback offline with parameterized workspace
    rows = [make_row(600), make_row(601)]
    bi = tmp_path / "batch_items.jsonl"
    bi.write_text("".join(json.dumps(r, ensure_ascii=False) + "\n" for r in rows), encoding="utf-8")
    rj = tmp_path / "responses.json"
    rj.write_text(json.dumps([make_raw(r) for r in rows], ensure_ascii=False), encoding="utf-8")
    ws = tmp_path / "cli_ws"
    rc3 = M.main([
        "--validate-and-writeback", "--workspace-root", str(ws), "--responses-json", str(rj),
        "--batch-items-jsonl", str(bi), "--prompt-version", PV, "--model-name", MN,
    ])
    assert rc3 == 0
    out3 = json.loads(capsys.readouterr().out)
    assert out3["wb_lines_added"] == 2 and out3["external_api_calls_made"] == 0


def test_attempt_tracker_state_auto_increment_without_explicit_attempt_no(tmp_path: Path):
    row = make_row(700)
    ws = tmp_path / "ws_tracker"
    r1 = M.consume_model_response_batch(ws, [row], [make_raw(row, valid_labels(l2="T149"))], PV, MN, BINDING)
    assert r1["retry_items_scheduled"] == 1 and r1["quarantined_count"] == 0
    ritems = [it for f in (ws / "retry_pending").glob("*.json") for it in json.loads(f.read_text(encoding="utf-8"))]
    assert len(ritems) == 1 and ritems[0]["attempt_no"] == 1
    # Omit attempt_no on second failure -> SQLite attempt_tracker resolves next attempt = 2 -> quarantine
    r2 = M.consume_model_response_batch(ws, [row], [make_raw(row, valid_labels(l2="T149"))], PV, MN, BINDING)
    assert r2["quarantined_count"] == 1 and r2["retry_items_scheduled"] == 0


def test_real_snapshot_single_row_group_100_rows_readonly():
    import pyarrow.parquet as pq

    before_sha = M.sha256_file(SNAP / "phase10_input" / "taxonomy_active_labels.json")
    pf = pq.ParquetFile(str(SNAP / "phase10_input" / "shards" / "shard_00000.parquet"))
    tbl = pf.read_row_group(0)
    assert tbl.num_rows == 100
    assert set(M.CONTRACT_COLUMNS).issubset(set(tbl.schema.names))
    rows = tbl.to_pylist()
    holds = M.load_privacy_hold_ids(SNAP)
    ok, held = M.privacy_precheck_rows(rows, holds)
    assert len(ok) + len(held) == 100
    pr = M.build_label_prompt(rows[0], BINDING, PV)
    assert rows[0]["title_masked"][:8] in pr["messages"][1]["content"] or not rows[0]["title_masked"]
    assert M.sha256_file(SNAP / "phase10_input" / "taxonomy_active_labels.json") == before_sha == M.TAXONOMY_ACTIVE_LABELS_SHA256
