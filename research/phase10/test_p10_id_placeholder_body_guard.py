# -*- coding: utf-8 -*-
"""Offline tests: identifier placeholders must never pass as appeal body text in ingest_items."""
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
if str(HERE) not in sys.path:
    sys.path.insert(0, str(HERE))

import p92_message_collector as M  # noqa: E402


def test_is_placeholder_id_body():
    assert M.is_placeholder_id_body("7cbbaa43e07c75a35d92656fdf502b4d", "7cbbaa43e07c75a35d92656fdf502b4d") is True
    assert M.is_placeholder_id_body("3cc9bf694faf4e75ad52f20fe2f8f5d6") is True
    assert M.is_placeholder_id_body("042610161751317451501") is True
    assert M.is_placeholder_id_body("尊敬的领导您好，小区门口路灯坏了三个月无人维修，请尽快处理。", "20260001") is False
    assert M.is_placeholder_id_body("1234") is False
    assert M.is_placeholder_id_body("", "") is False
