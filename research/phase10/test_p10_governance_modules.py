# -*- coding: utf-8 -*-
"""Offline unit tests for Phase 10 governance modules (ZERO network I/O).

Covers:
- DeepSeek paid-call approval gate, outbound payload whitelist, validator integration, prompt schema
- People Daily independent three-view invariants and authorized drop manifest checks
"""
import sys
from pathlib import Path

import pandas as pd

HERE = Path(__file__).resolve().parent
if str(HERE) not in sys.path:
    sys.path.insert(0, str(HERE))

import p10_deepseek_dryrun_orchestrator as D  # noqa: E402
import p10_people_three_views as P  # noqa: E402


def test_deepseek_gates_and_validator():
    # Approval gates (negative)
    for kwargs in (
        dict(dry_run=False),
        dict(dry_run=False, budget_cap_cny=0, model_name="deepseek-chat"),
        dict(dry_run=False, budget_cap_cny=100, model_name="not-deepseek", unit_price_input_cny_per_mtok=2, unit_price_output_cny_per_mtok=8,
             max_unit_price_input_cny_per_mtok=4, max_unit_price_output_cny_per_mtok=16, data_transfer_approved=True),
        dict(dry_run=False, budget_cap_cny=100, model_name="deepseek-chat", unit_price_input_cny_per_mtok=5, unit_price_output_cny_per_mtok=8,
             max_unit_price_input_cny_per_mtok=4, max_unit_price_output_cny_per_mtok=16, data_transfer_approved=True),
        dict(dry_run=False, budget_cap_cny=100, model_name="deepseek-chat", unit_price_input_cny_per_mtok=2, unit_price_output_cny_per_mtok=8,
             max_unit_price_input_cny_per_mtok=4, max_unit_price_output_cny_per_mtok=16, data_transfer_approved=False),
    ):
        try:
            D.assert_paid_call_authorized(**kwargs)
            raise AssertionError(f"expected PermissionError for {kwargs}")
        except PermissionError:
            pass

    # Approval gate positive (still no HTTP client in module)
    ok = D.assert_paid_call_authorized(
        dry_run=False, budget_cap_cny=100, model_name="deepseek-chat",
        unit_price_input_cny_per_mtok=2, unit_price_output_cny_per_mtok=8,
        max_unit_price_input_cny_per_mtok=4, max_unit_price_output_cny_per_mtok=16, data_transfer_approved=True,
    )
    assert ok["network_permitted"] is False and ok["paid_api_calls_executed"] == 0
    assert D.assert_paid_call_authorized(dry_run=True)["mode"] == "DRY_RUN_MOCK_ONLY"

    # Payload whitelist positive and negative
    import json
    tax = json.loads(D.TAX_JSON.read_text(encoding="utf-8"))
    msgs = D.build_outbound_messages("标题", "正文", tax)
    assert D.audit_outbound_messages(msgs)["pass"] is True
    assert "score" in msgs[0]["content"] and "response_mode" in msgs[0]["content"]
    bad = [{"role": "user", "content": json.dumps({"record_id": "r", "title_masked": "t", "content_masked": "c", "reply_masked": "x"})}]
    assert D.audit_outbound_messages(bad)["pass"] is False

    # Validator contract via orchestrator parse function
    l2_to_l1 = D.WB.load_l2_to_l1_map(str(D.TAX_JSON))
    rec = {
        "record_id": "r1", "input_content_hash": "c" * 64, "primary_l1_id": "L01", "primary_l2_id": "T001",
        "secondary_l2": [{"l2_id": "T014", "score": 0.6}], "nature": "咨询", "sentiment": "中性",
    }
    ok_p, out_p, errs_p = D.parse_and_validate_output(json.dumps(rec, ensure_ascii=False), "pv1", "deepseek-chat", l2_to_l1, "r1", "c" * 64, "2026-12-26T00:00:00Z")
    assert ok_p, errs_p
    assert out_p["classification_status"] == "AI_LABELED_PENDING_QC" and out_p["is_human_gold"] is False
    # response_mode injection in raw output is stripped by orchestrator whitelist -> passes cleanly without response_mode
    rec2 = dict(rec, response_mode="电话")
    ok2, out2, _ = D.parse_and_validate_output(json.dumps(rec2, ensure_ascii=False), "pv1", "deepseek-chat", l2_to_l1, "r1", "c" * 64, "2026-12-26T00:00:00Z")
    assert ok2 and "response_mode" not in out2
    # forbidden merged T149 must be rejected by real validator
    bad3 = dict(rec, primary_l2_id="T149")
    ok3, _, _ = D.parse_and_validate_output(json.dumps(bad3, ensure_ascii=False), "pv1", "deepseek-chat", l2_to_l1, "r1", "c" * 64, "2026-12-26T00:00:00Z")
    assert not ok3
    print("test_deepseek_gates_and_validator PASSED")


def test_people_views_and_manifest():
    cols = ["record_id", "platform_id", "source_group", "source_family", "norm_body_hash", "content_date_hash",
            "title_masked", "content_masked", "reply_masked", "reply_date", "post_date", "reporting_city_id", "synthetic"]

    def row(rid, prov, nbh, syn=False):
        return {
            "record_id": rid, "platform_id": prov, "source_group": prov, "source_family": prov,
            "norm_body_hash": nbh, "content_date_hash": nbh + "_d", "title_masked": "t", "content_masked": "正文内容十个字以上长度测试",
            "reply_masked": "", "reply_date": None, "post_date": "2026-12-01", "reporting_city_id": "110000", "synthetic": syn,
        }

    people = pd.DataFrame([
        row("P1", P.PEOPLE_PLATFORM_ID, "hashX" * 4),
        row("P2", P.PEOPLE_PLATFORM_ID, "hashZ" * 4),
    ])
    local = pd.DataFrame([
        row("L1", "local_gov_src", "hashX" * 4),
        row("L3", "local_dup_src", "hashX" * 4),
    ])
    pv, lv, jv, br, m = P.build_three_views(people, local, formal_mode=False)
    assert len(pv) == 2 and len(lv) == 2 and len(jv) == 2 and len(br) == 2
    assert set(jv["record_id"]) == {"L1", "P2"}, jv["record_id"].tolist()
    assert m["people_unique_increment_beyond_local_pool"] == 1

    # negative: synthetic row in formal_mode=True
    bad_people = pd.concat([people, pd.DataFrame([row("SYN", P.PEOPLE_PLATFORM_ID, "hashQ"*4, syn=True)])], ignore_index=True)
    try:
        P.build_three_views(bad_people, local, formal_mode=True)
        raise AssertionError("expected SyntheticDataForbiddenInFormalView")
    except ValueError as e:
        assert "SyntheticDataForbiddenInFormalView" in str(e)

    # manifest validation
    import hashlib
    sha = hashlib.sha256(b"abc").hexdigest()
    ok_m, _ = P.validate_authorized_drop_manifest({
        "source_platform": "people_leader_board", "authorization_ref": "AUTH-1", "file_name": "a.parquet",
        "file_sha256": sha, "row_count": 2, "schema_version": "v1", "is_authorized_delivery": True,
    }, sha)
    assert ok_m
    bad_m, errs = P.validate_authorized_drop_manifest({
        "source_platform": "people_leader_board", "file_name": "a.parquet",
        "file_sha256": "0" * 64, "row_count": 2, "schema_version": "v1", "is_authorized_delivery": True,
    }, sha)
    assert not bad_m and any("authorization_ref" in e for e in errs) and any("sha256" in e for e in errs)
    print("test_people_views_and_manifest PASSED")


if __name__ == "__main__":
    test_deepseek_gates_and_validator()
    test_people_views_and_manifest()
    print("ALL P10 GOVERNANCE OFFLINE TESTS PASSED")
