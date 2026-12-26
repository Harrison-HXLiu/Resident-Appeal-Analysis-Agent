# -*- coding: utf-8 -*-
"""Offline tests for 12月 > Q4 > H2 > H1 detail date rank and list promotion value evaluation. Zero network."""
import json
import time

import p94_scheduler_core as S


def _row(pd):
    return ("u", "s", "1", "r", json.dumps({"fallback": {"post_date": pd}}))


def test_row_date_rank_dec_q4_h2_h1_order_and_explicit_2026_semantics():
    r_dec, r_q4, r_h2, r_h1, r_unk = [_row(d) for d in ("2026-12-26", "2026-10-15", "2026-08-01", "2026-03-10", None)]
    ranks = [S._row_date_rank(r) for r in (r_dec, r_q4, r_h2, r_h1, r_unk)]
    assert ranks == [4, 3, 2, 1, 0]
    assert all(S._row_date_rank(r) >= 1 for r in (r_dec, r_q4, r_h2, r_h1))
    assert S._row_date_rank(r_unk) < 1
    ordered = sorted([r_h1, r_unk, r_q4, r_dec, r_h2], key=lambda r: (-S._row_date_rank(r), str(r[2]), r[0]))
    assert ordered == [r_dec, r_q4, r_h2, r_h1, r_unk]


def test_list_priority_dec_beats_q4_beats_h2_beats_h1_only():
    cfg = {}
    p_dec = S._list_priority_from_signals("json_mapped", cfg, False, (10, 0, 10, 6, 3), 0, 0, 0, "PAGINATING")
    p_q4 = S._list_priority_from_signals("json_mapped", cfg, False, (12, 0, 12, 5, 0), 0, 0, 0, "PAGINATING")
    p_h2 = S._list_priority_from_signals("json_mapped", cfg, False, (10, 0, 6, 0, 0), 0, 0, 0, "PAGINATING")
    p_h1_only = S._list_priority_from_signals("json_mapped", cfg, False, (40, 0, 0, 0, 0), 4, 20, 0, "PAGINATING")
    assert p_dec == 724.8 and p_q4 == 724.5 and p_h2 == 723.5 and p_h1_only == 721.5
    assert p_dec > p_q4 > 724.0 > p_h2 > 722.0 > p_h1_only > 715.0
    assert p_dec < S.BAND_REPLY_PRIORITY


def test_list_priority_keeps_paused_pre2026_guard_and_detail_discovery_tiers():
    cfg = {}
    assert S._list_priority_from_signals("json_mapped", cfg, True, (50, 0, 50, 50, 50), 0, 0, 0, "PAGINATING") == 0.0
    assert S._list_priority_from_signals("json_mapped", cfg, False, (3, 50, 0, 0, 0), 4, 10, 0, "PAGINATING") == 0.0
    assert S._list_priority_from_signals("html_static_list", cfg, False, (0, 0, 0, 0, 0), 3, 0, 12, "PAGINATING") == 721.0
    assert S._list_priority_from_signals("html_static_list", cfg, False, (0, 0, 0, 0, 0), 3, 0, 2, "PAGINATING") == 0.0
