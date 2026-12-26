# -*- coding: utf-8 -*-
"""Offline tests for hardened DS privacy scanner init, fail-closed uncached fallback and dispatch gate."""
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
if str(HERE) not in sys.path:
    sys.path.insert(0, str(HERE))

import p10_ds_consumption_prep as DS  # noqa: E402


def test_strong_scanner_active_and_detects_phone():
    DS._SCANNER_CACHE = None
    b, fn = DS._init_privacy_scanner()
    assert b == "phase2_privacy.scan_text+regex", b
    assert fn is not None
    assert fn("13800138000"), "strong scanner must detect test phone"


def test_fallback_is_uncached_and_fails_closed_hold(monkeypatch):
    # Simulate broken import: patch sys.modules/loader by making _scan self-check fail via monkeypatching national_agent.phase2.privacy.scan_text
    import national_agent.phase2.privacy as P
    DS._SCANNER_CACHE = None
    orig = P.scan_text
    try:
        def bad_scan(t):
            return []
        monkeypatch.setattr(P, "scan_text", bad_scan)
        # Also force `from national_agent.phase2.privacy import scan_text` to see monkeypatched attr: it reads module attr dynamically, ok
        b, fn = DS._init_privacy_scanner()
        assert b == "phase2_privacy_unavailable_fail_closed_hold_uncached", b
        assert DS._SCANNER_CACHE is None  # never cached
        # Rows sent through privacy_precheck_rows with broken scanner must ALL be held, never ok
        ok, held = DS.privacy_precheck_rows([{"record_id": "rx1", "title_masked": "普通标题", "content_masked": "普通市民留言内容，不含手机号"} for _ in range(1)], set())
        assert len(ok) == 0 and len(held) == 1 and "SCANNER_FALLBACK_REGEX_ONLY" in held[0]["privacy_rule_codes"], (ok, held)
    finally:
        monkeypatch.setattr(P, "scan_text", orig)
        DS._SCANNER_CACHE = None
    # After restore strong scanner comes back
    assert DS.privacy_scanner_backend() == "phase2_privacy.scan_text+regex"


def test_filter_rows_for_dispatch_and_extra_hold_file(tmp_path):
    extra_ids = tmp_path / "prep"
    extra_ids.mkdir()
    DS.write_json_atomic(extra_ids / "privacy_hold_extra_record_ids.json", {"record_ids": ["keep_out_me"]})
    assert DS.load_extra_privacy_hold_ids(extra_ids) == {"keep_out_me"}

    rows = [
        {"record_id": "ok_clean_1", "title_masked": "小区路灯维修咨询", "content_masked": "小区门口路灯夜间不亮希望检修处理"},
        {"record_id": "hold_extra_1", "title_masked": "测试", "content_masked": "正常文本无敏感词"},
        {"record_id": "keep_out_me", "title_masked": "补充名单", "content_masked": "补充扣留名单里的记录"},
        {"record_id": "phone_fresh_1", "title_masked": "来电反映", "content_masked": "市民联系电话13800138000请回电"},
    ]
    res = DS.filter_rows_for_dispatch(rows, snapshot_root=None, prep_root=extra_ids)
    assert res["scanner_backend"] == "phase2_privacy.scan_text+regex"
    ok_ids = {r["record_id"] for r in res["ok_rows"]}
    assert ok_ids == {"ok_clean_1", "hold_extra_1"}, ok_ids
    assert set(res["held_record_ids"]) == {"keep_out_me", "phone_fresh_1"}, res["held_record_ids"]

    # Hard refusal when strong scanner not active
    DS._SCANNER_CACHE = ("builtin_regex", None)
    try:
        import pytest
        with pytest.raises(RuntimeError):
            DS.filter_rows_for_dispatch(rows, snapshot_root=None, prep_root=extra_ids)
    finally:
        DS._SCANNER_CACHE = None
