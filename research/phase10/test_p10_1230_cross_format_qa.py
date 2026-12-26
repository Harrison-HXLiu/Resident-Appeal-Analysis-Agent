# -*- coding: utf-8 -*-
"""Unit tests for cross-format QA numeric boundary and legacy-erratum regex matching."""
import re

import p10_1230_cross_format_qa as Q


def test_numeric_boundary_matching():
    assert not Q._looks_partial_number("106", "六维全齐106城")
    assert Q._looks_partial_number("106", "样本106,200行和1060城")
    assert Q._looks_partial_number("106", "共1106城")
    assert not Q._looks_partial_number("2,667,222", "代表2,667,222条")
    assert Q._looks_partial_number("2,667,222", "代表12,667,222条")


def test_legacy_denom_regex_exact_token():
    assert Q.LEGACY_2026_DENOM_RE.search("V2分母为87,252行")
    assert Q.LEGACY_2026_DENOM_RE.search("分母87252")
    assert not Q.LEGACY_2026_DENOM_RE.search("编号187,252或287252")
    assert "27.18%" in "旧三亚27.18%不可引用"
