# -*- coding: utf-8 -*-
"""Unit tests (pytest functions + direct script runner) for strict 72h verifier positive and negative cases."""
import copy
import time

from p10_orch_72h_strict_verifier import evaluate_strict, parse_iso_ep

ANC = "2026-12-26T08:36:00Z"
END = "2026-12-29T08:36:00Z"


def _base_fixture():
    doc = {
        "audit_utc": "2026-12-29T08:36:05Z", "label": "NEW_16WORKER_CONCURRENCY_72H",
        "anchor_utc": ANC, "matures_at_utc": END, "matured": True,
        "metric_status": "MATURED_FULL_72H_NEW_CONCURRENCY_WINDOW",
        "online_clean_nonhist_now_by_post_date": {"total": 46250, "y2026": 21100, "h2": 10800, "q4": 4550, "dec": 1290},
        "window_first_saved_cohort_by_post_date": {
            "gross_first_saved__h2_jul_sep": 60, "gross_first_saved__q4_oct_nov": 20, "gross_first_saved__dec": 20,
            "still_clean_nonhist__h2_jul_sep": 50, "now_hist_dup__h2_jul_sep": 10,
            "still_clean_nonhist__q4_oct_nov": 20, "still_clean_nonhist__dec": 15, "now_quality_quarantine__dec": 5,
        },
        "window_first_saved_total_all_post_dates": 100,
        "http_audit_window": {"total_requests": 12345, "status_counts": {"200": 12000}},
        "supervisor_running_services_count": 26, "fresh_collector_heartbeats_lt120s": 16,
        "pass": True,
    }
    conc = {"live_worker_processes": 16, "p10_shard_count_16_processes": 16, "fresh_heartbeat_files_lt120s": 16, "live_supervisor_running_services": 26}
    led = {
        "base_snapshot_utc": "2026-12-26T08:26:00Z", "end_snapshot_utc": "2026-12-29T08:31:00Z",
        "base_offset_from_anchor_s": -600.0, "end_gap_from_window_end_s": 300.0, "covered_span_hours": 72.083,
        "step_count": 288, "non_overlapping": True, "sum_step_net_y2026_delta": 500, "endpoint_net_y2026_delta": 500,
        "telescoping_equal": True, "steps_internal_net_delta_consistent": True,
    }
    return doc, conc, led, parse_iso_ep(END) + 10


def _run(doc, conc, led, now_ep):
    return evaluate_strict(doc, concurrency_obs=conc, ledger_obs=led, file_sha="a" * 64, file_size=2048, now_epoch=now_ep)


def test_positive_complete_72h_passes_both():
    d, c, l, n = _base_fixture()
    r = _run(d, c, l, n)
    assert r["observation_window_matured"] is True and r["metrics_acceptance_pass"] is True and r["overall_verification_pass"] is True


def test_negative_non_dict_or_missing_file():
    for bad in (None, [], {}):
        r = evaluate_strict(bad, concurrency_obs={}, ledger_obs={}, file_sha=None)
        assert r["overall_verification_pass"] is False


def test_negative_missing_anchor_and_wrong_window_times():
    d, c, l, n = _base_fixture()
    d1 = copy.deepcopy(d); d1.pop("anchor_utc")
    assert _run(d1, c, l, n)["observation_window_matured"] is False
    d2 = copy.deepcopy(d); d2["matures_at_utc"] = "2026-12-29T08:46:00Z"  # 72h10m duration mismatch
    r2 = _run(d2, c, l, n)
    assert r2["observation_window_matured"] is False and "window_duration_not_exact_configured_hours" in r2["window_integrity_errors"]
    d3 = copy.deepcopy(d); d3["matures_at_utc"] = "2026-12-29T07:36:00Z"  # premature window end vs expected
    assert _run(d3, c, l, n)["observation_window_matured"] is False


def test_negative_audit_before_window_end_or_time_before_end():
    d, c, l, n = _base_fixture()
    d1 = copy.deepcopy(d); d1["audit_utc"] = "2026-12-29T08:30:00Z"
    r1 = _run(d1, c, l, n)
    assert r1["observation_window_matured"] is False and "audit_utc_missing_or_generated_before_window_end" in r1["window_integrity_errors"]
    assert _run(d, c, l, parse_iso_ep(END) - 10)["observation_window_matured"] is False


def test_negative_generic_pass_field_never_overrides_flags():
    d, c, l, n = _base_fixture()
    d["matured"] = False
    d["metric_status"] = "NOT_YET_MATURED"
    d["pass"] = True
    r = _run(d, c, l, n)
    assert r["observation_window_matured"] is False and r["overall_verification_pass"] is False


def test_negative_wrong_concurrency_label_and_live_workers():
    d, c, l, n = _base_fixture()
    d1 = copy.deepcopy(d); d1["label"] = "OLD_SINGLE_PROCESS_72H"
    assert _run(d1, c, l, n)["observation_window_matured"] is False
    c1 = copy.deepcopy(c); c1["p10_shard_count_16_processes"] = 8
    assert _run(d, c1, l, n)["observation_window_matured"] is False
    c2 = copy.deepcopy(c); c2["live_worker_processes"] = 12
    assert _run(d, c2, l, n)["observation_window_matured"] is False


def test_negative_nonoverlap_ledger_incomplete_or_unbalanced():
    d, c, l, n = _base_fixture()
    l1 = copy.deepcopy(l); l1["end_gap_from_window_end_s"] = 2400.0  # last ledger snapshot 40m before window end
    assert _run(d, c, l1, n)["observation_window_matured"] is False
    l2 = copy.deepcopy(l); l2["base_offset_from_anchor_s"] = -4000.0
    assert _run(d, c, l2, n)["observation_window_matured"] is False
    l3 = copy.deepcopy(l); l3["telescoping_equal"] = False
    assert _run(d, c, l3, n)["observation_window_matured"] is False
    l4 = copy.deepcopy(l); l4["non_overlapping"] = False
    assert _run(d, c, l4, n)["observation_window_matured"] is False


def test_metric_acceptance_separate_from_window_maturity():
    d, c, l, n = _base_fixture()
    # Corrupt cohort conservation: window still complete in time, metrics fail
    d["window_first_saved_cohort_by_post_date"]["now_hist_dup__h2_jul_sep"] = 11
    r = _run(d, c, l, n)
    assert r["observation_window_matured"] is True and r["metrics_acceptance_pass"] is False and r["overall_verification_pass"] is False
    d2, c2, l2, n2 = _base_fixture()
    d2["online_clean_nonhist_now_by_post_date"]["h2"] = 30000  # h2 > y2026 impossible
    r2 = _run(d2, c2, l2, n2)
    assert r2["observation_window_matured"] is True and r2["metrics_acceptance_pass"] is False
    d3, c3, l3, n3 = _base_fixture()
    l3["steps_internal_net_delta_consistent"] = False
    r3 = _run(d3, c3, l3, n3)
    assert r3["observation_window_matured"] is True and r3["metrics_acceptance_pass"] is False


def test_negative_missing_http_audit_or_bad_file_sha():
    d, c, l, n = _base_fixture()
    d1 = copy.deepcopy(d); d1.pop("http_audit_window")
    assert _run(d1, c, l, n)["observation_window_matured"] is False
    r = evaluate_strict(d, concurrency_obs=c, ledger_obs=l, file_sha=None, now_epoch=n)
    assert r["observation_window_matured"] is False


if __name__ == "__main__":
    fns = [v for k, v in sorted(globals().items()) if k.startswith("test_") and callable(v)]
    passed = 0
    for f in fns:
        f()
        passed += 1
        print("PASS", f.__name__)
    print(f"ALL_72H_VERIFIER_UNIT_TESTS_PASS {passed}/{len(fns)}")
