from __future__ import annotations

import sys
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

REPO = Path(__file__).resolve().parents[1]
if str(REPO) not in sys.path:
    sys.path.insert(0, str(REPO))

from collection.phase9.dedupe_views import build_views, classify_people_rows, load_people_snapshot_dirs


def _people(tid, mid, body_hash_cd, content="脱敏正文内容测试样本"):
    return {
        "schema_version": "s", "source_id": "people_cn_leader_board", "platform_id": "liuyan.people.com.cn",
        "external_id": tid, "source_url": f"https://liuyan.people.com.cn/threads/content?tid={tid}",
        "board_fid": 100, "province": "山东省", "city": "潍坊市", "reporting_city_id": "370700",
        "post_date": "2025-05-01", "post_time": "2025-05-01 10:00", "quarter_effective": "2025-Q2",
        "content": content, "title": "测试标题", "reply": "已办理", "content_masked": content, "title_masked": "测试标题", "reply_masked": "已办理",
        "text_values_are_masked": True, "ctype_raw": "投诉/求助", "platform_domain_raw": "城建", "reply_count": 1,
        "message_id": mid, "record_id": "rec_" + mid, "identity_key": "ik_" + tid,
        "content_date_hash": body_hash_cd, "content_hash": "ch_" + body_hash_cd, "norm_body_hash": None,
        "response_efficiency_days": 3 if content else None, "response_efficiency_status": "OK" if content else "NO_RECORDED_REPLY_DATE",
        "reply_date": "2025-05-04" if content else None, "version_no": 1, "collected_at": "2026-12-22T00:00:00+00:00",
        "synthetic": False, "is_current": True, "valid_for_text_analysis": True, "valid_for_time": True, "valid_for_city": True,
        "valid_for_reply": True, "statistics_eligible": True, "quality_flags": [],
    }


def _write_hist_meta(path: Path, rows):
    schema = pa.schema([
        ("message_id", pa.string()), ("record_key", pa.string()), ("canonical_message_id", pa.string()),
        ("statistics_eligible", pa.bool_()), ("duplicate_status", pa.string()), ("reporting_city_id", pa.string()),
        ("reporting_city_name", pa.string()), ("reporting_province", pa.string()), ("post_date_effective", pa.string()),
        ("reply_date_effective", pa.string()), ("reply_interval_days", pa.int64()), ("label_l1_id", pa.string()),
        ("label_l2_id", pa.string()), ("label_v3_status", pa.string()), ("raw_category", pa.string()),
    ])
    norm = []
    for r in rows:
        norm.append({k: r.get(k) for k in schema.names})
    pq.write_table(pa.Table.from_pylist(norm, schema=schema), path)


def test_three_views_traceable_reconciliation(tmp_path):
    # 4 historical rows: 3 stats-eligible (2 labeled ok, 1 label null), 1 duplicate_ingestion non-eligible pointing to m1
    hrows = [
        {"message_id": "m1", "record_key": "hk1", "canonical_message_id": "m1", "statistics_eligible": True, "duplicate_status": "primary_current",
         "reporting_city_id": "370200", "reporting_city_name": "青岛市", "reporting_province": "山东省", "post_date_effective": "2025-01-10",
         "reply_date_effective": "2025-01-15", "reply_interval_days": 5, "label_l1_id": "L01", "label_l2_id": "T002", "label_v3_status": "ok", "raw_category": "投诉"},
        {"message_id": "m2", "record_key": "hk2", "canonical_message_id": "m2", "statistics_eligible": True, "duplicate_status": "primary_current",
         "reporting_city_id": "370200", "reporting_city_name": "青岛市", "reporting_province": "山东省", "post_date_effective": "2025-02-10",
         "reply_date_effective": None, "reply_interval_days": None, "label_l1_id": None, "label_l2_id": None, "label_v3_status": "not_in_pool", "raw_category": "UNKNOWN"},
        {"message_id": "m1_dup", "record_key": "hk1d", "canonical_message_id": "m1", "statistics_eligible": False, "duplicate_status": "duplicate_ingestion",
         "reporting_city_id": "370200", "reporting_city_name": "青岛市", "reporting_province": "山东省", "post_date_effective": "2025-01-10",
         "reply_date_effective": None, "reply_interval_days": None, "label_l1_id": "L01", "label_l2_id": "T002", "label_v3_status": "ok", "raw_category": "投诉"},
    ]
    hp = tmp_path / "hist.parquet"
    _write_hist_meta(hp, hrows)

    # People rows: p1 unique new; p2 internal People exact content_date duplicate of p1; p3 cross-system identity match to historical m1
    p1 = _people("1001", "pm1", "cd1")
    p2 = _people("1002", "pm2", "cd1")  # same content_date_hash -> internal People duplicate
    p3 = _people("1003", "pm3", "cd_other")
    p3["identity_key"] = "hk1"  # matches historical record_key -> cross-system identity duplicate of m1

    out = tmp_path / "views_out"
    r = build_views(people_rows=[p1, p2, p3], out_dir=out, historical_meta_parquet=hp)
    assert r["summary"]["reconciliation_pass"] is True
    assert r["summary"]["historical_rows"] == 3
    assert r["summary"]["new_people_rows"] == 3
    # unified canonical = 2 historical eligible (m1,m2) + 1 unique new People (pm1) = 3
    assert r["summary"]["unified_canonical_rows"] == 3
    assert r["summary"]["people_unique_new_vs_historical"] == 1
    assert r["summary"]["people_duplicate_rows_not_canonical"] == 2
    assert r["summary"]["bridge_rows"] == 6

    # Check referential integrity of duplicate pointers against unified canonical message IDs
    u_dir = out / "views" / "view_unified"
    u_mids = set()
    for p in u_dir.glob("*.parquet"):
        u_mids.update(pq.read_table(p, columns=["message_id" if "message_id" in pq.read_schema(p).names else "canonical_message_id"]).column(0).to_pylist())
    br = pq.read_table(out / "views" / "unified_membership_bridge.parquet").to_pylist()
    noncanon_people = [b for b in br if b["dataset_origin"] == "new_people_cn" and not b["is_canonical_in_unified"]]
    assert len(noncanon_people) == 2
    for b in noncanon_people:
        assert b["canonical_message_id"] in u_mids
    # new people all pending annotation & no labels
    pv = pq.read_table(out / "views" / "view_new_people.parquet").to_pylist()
    assert all(x["classification_status"] == "PENDING_ANNOTATION" and x["topic_l2_id"] is None and x["nature"] is None for x in pv)


def test_negative_unmasked_and_synthetic_rejected(tmp_path):
    bad = _people("1", "m1", "c1")
    bad["text_values_are_masked"] = False
    with pytest.raises(ValueError):
        build_views(people_rows=[bad], out_dir=tmp_path / "b1")
    syn = _people("2", "m2", "c2")
    syn["synthetic"] = True
    with pytest.raises(ValueError):
        build_views(people_rows=[syn], out_dir=tmp_path / "b2")
