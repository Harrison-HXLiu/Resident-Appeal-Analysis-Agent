# -*- coding: utf-8 -*-
import json
import sqlite3
from pathlib import Path

import pytest

import p10_ds_consumption_prep as DS


def _mk_db(p: Path):
    con = sqlite3.connect(p)
    con.execute("CREATE TABLE msg_records (record_id TEXT PRIMARY KEY, in_clean_candidates INTEGER, in_historical INTEGER)")
    con.executemany(
        "INSERT INTO msg_records VALUES (?,?,?)",
        [("R_CLEAN", 1, 0), ("R_QUAR", 0, 0), ("R_HIST", 0, 1), ("R_INH1", 1, 1)],
    )
    con.commit()
    con.close()


def test_parent_dir_privacy_hold_file_resolved_from_batches(tmp_path):
    (tmp_path / "privacy_hold_extra_record_ids.json").write_text(json.dumps({"record_ids": ["P1"]}), encoding="utf-8")
    (tmp_path / "batches").mkdir()
    got = DS.load_extra_privacy_hold_ids(tmp_path / "batches")
    assert got == {"P1"}


def test_quality_hold_file_both_levels_and_live_db_gate(tmp_path, monkeypatch):
    monkeypatch.setattr(DS, "privacy_scanner_backend", lambda: "phase2_privacy.scan_text+regex")
    monkeypatch.setattr(DS, "privacy_precheck_rows", lambda rows, hold_set: (
        [r for r in rows if str(r["record_id"]) not in hold_set],
        [r for r in rows if str(r["record_id"]) in hold_set],
    ))
    (tmp_path / "quality_hold_record_ids.json").write_text(json.dumps({"record_ids": ["R_QFILE"]}), encoding="utf-8")
    b = tmp_path / "batches"
    b.mkdir()
    dbp = tmp_path / "crawl.sqlite"
    _mk_db(dbp)
    rows = [{"record_id": x, "title_masked": "t", "content_masked": "c"} for x in ("R_CLEAN", "R_QUAR", "R_HIST", "R_QFILE")]
    res = DS.filter_rows_for_dispatch(rows, snapshot_root=None, prep_root=b, db_path=dbp)
    assert [r["record_id"] for r in res["ok_rows"]] == ["R_CLEAN"]
    assert set(res["held_record_ids"]) == {"R_QUAR", "R_HIST", "R_QFILE"}


def test_package_new_online_includes_quality_hold_file(tmp_path, monkeypatch):
    src = (Path(DS.__file__).read_text(encoding="utf-8"))
    assert "load_extra_quality_hold_ids(prep)" in src
