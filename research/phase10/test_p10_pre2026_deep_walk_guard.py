# -*- coding: utf-8 -*-
import p92_message_collector as M


def _its(dates):
    return [{"title": "t", "post_date": d} for d in dates]


def test_full_pre2026_deep_page_stops_even_without_flag():
    assert M.should_stop_past_2026({}, "https://x.gov.cn/list", _its(["2021-03-01"] * 10), False, 5) is True


def test_page1_or_2_all_pre2026_conservative_without_explicit_flag():
    assert M.should_stop_past_2026({}, "https://x.gov.cn/list", _its(["2021-03-01"] * 10), False, 1) is False
    assert M.should_stop_past_2026({}, "https://x.gov.cn/list", _its(["2021-03-01"] * 10), False, 2) is False
    assert M.should_stop_past_2026({"stop_at_pre2026_page": True}, "https://x.gov.cn/list", _its(["2021-03-01"] * 10), False, 1) is True


def test_ascending_and_mixed_or_2026_pages_never_stop():
    assert M.should_stop_past_2026({"ascending_frontier": True}, "https://x.gov.cn/list", _its(["2021-03-01"] * 10), False, 5) is False
    assert M.should_stop_past_2026({}, "https://x.gov.cn/list", _its(["2021-03-01"] * 5 + ["2026-08-01"] * 5), False, 5) is False
    assert M.should_stop_past_2026({}, "https://x.gov.cn/list", _its(["2026-12-01"] * 10), False, 5) is False
