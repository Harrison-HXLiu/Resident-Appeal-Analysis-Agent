# -*- coding: utf-8 -*-
"""Pure offline regression tests for Phase 10 academic view mapping, wave guards and staging patches (0 network)."""
from pathlib import Path
import importlib.util

HERE = Path(__file__).resolve().parent


def load_mod(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


def test_city_mapping_never_forces_non_muni_county_to_capital():
    m = load_mod("acad_views", HERE / "p10_build_academic_58col_views.py")
    exact_map, short_map, muni_ids = {}, {}, {}
    # minimal lookup fixture matching structure
    exact_map = {("浙江", "杭州"): "330100", ("浙江", "杭州市"): "330100", ("北京", "北京市"): "110000"}
    short_map = {("浙江", "杭州"): "330100", ("北京", "北京"): "110000"}
    muni_ids = {"北京": ("110000", "北京市", "北京市")}
    cid, st, ok = m.map_city("浙江", "杭州市", exact_map, short_map, muni_ids)
    assert (cid, ok) == ("330100", True)
    # Non-municipality county in Zhejiang must NOT map to Hangzhou
    cid2, st2, ok2 = m.map_city("浙江省", "某未知县", exact_map, short_map, muni_ids)
    assert cid2 is None and ok2 is False
    # Municipality district maps to its own municipality with distinct status
    cid3, st3, ok3 = m.map_city("北京市", "朝阳区", exact_map, short_map, muni_ids)
    assert cid3 == "110000" and st3 == "MATCHED_289_MUNICIPALITY_DISTRICT_ASSUMED" and ok3


def test_merge_replace_handles_overlapping_spans():
    m = load_mod("acad_views2", HERE / "p10_build_academic_58col_views.py")
    out = m.merge_replace("abcdef", [(1, 3), (2, 5)])
    assert out == "a[已脱敏]f"
    assert "bcde" not in out


def test_engine_and_builder_guards_present():
    eng = (HERE / "p10_continuous_wave_engine.py").read_text(encoding="utf-8")
    bld = (HERE / "p10_wave_release_builder.py").read_text(encoding="utf-8")
    assert "MAX_LIFE_S = 7 * 24 * 3600" in eng
    assert "TIMEOUT_SMALLBATCH_MIN = 30" in eng
    assert "WAVE_RELEASE_DONE.json" in eng
    assert 'm_wave_published") or 0) <= 0' in eng
    assert "ldf.filter(pl.col('pid').is_in(pdf['pid'].to_list()))" in bld


def test_publisher_baseline_guard_detects_colleague_change():
    pub = load_mod("pub_guard", HERE / "p10_continuous_waves_tencent_publisher.py")
    st = {"expected_data_mount_src": "/releases/pkg_prev"}
    good = {
        "web_id": pub.EXPECTED_WEB_ID, "backend_id": pub.EXPECTED_BACKEND_ID,
        "web_index_sha256": pub.EXPECTED_WEB_INDEX_SHA256, "data_mount_src": "/releases/pkg_prev",
    }
    assert pub.baseline_mismatches(st, good) == {}
    changed_web = dict(good, web_id="deadbeef" * 8)
    assert "web_id_changed" in pub.baseline_mismatches(st, changed_web)
    changed_mount = dict(good, data_mount_src="/releases/other_pkg")
    assert "data_mount_src_changed" in pub.baseline_mismatches(st, changed_mount)
    assert pub.MAX_LIFE_S == 7 * 24 * 3600
