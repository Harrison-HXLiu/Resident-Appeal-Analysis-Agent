# -*- coding: utf-8 -*-
"""Offline online-candidate cross-source dedupe bridge (compatible with Phase 9.5 9-column bridge schema).

Read-only on crawl_state.sqlite (mode=ro). Never mutates msg_records. Writes bridge parquet + summary JSON atomically.
Bridge rows map each non-primary duplicate_record_id to a final canonical_record_id (canonical never appears as duplicate).
"""
import collections
import datetime as dt
import hashlib
import json
import os
import re
import sqlite3
import unicodedata
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

BRIDGE_SCHEMA = pa.schema([
    ("duplicate_record_id", pa.string()),
    ("canonical_record_id", pa.string()),
    ("dedupe_reason", pa.string()),
    ("source_channel", pa.string()),
    ("source_id", pa.string()),
    ("city", pa.string()),
    ("post_date", pa.string()),
    ("content_date_hash", pa.string()),
    ("norm_body_hash", pa.string()),
])


def _norm_text(s: str) -> str:
    s = unicodedata.normalize("NFKC", s or "")
    s = re.sub(r"\s+", "", s)
    s = re.sub(r"[，。！？、；：,.!?;:\"'“”‘’（）()【】\[\]《》<>—\-·~…]", "", s)
    return s


def _sha(s: str) -> str:
    return hashlib.sha256(s.encode("utf-8")).hexdigest()


def _parse_date(s: str):
    try:
        return dt.date.fromisoformat(str(s or "")[:10])
    except Exception:
        return None


def build_bridge(db_path: str, out_dir: str) -> dict:
    out_p = Path(out_dir)
    out_p.mkdir(parents=True, exist_ok=True)
    con = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True, timeout=30)
    con.execute("PRAGMA query_only=ON")
    cols = ["record_id", "msg_source_key", "external_id", "post_date", "city_id", "city_name",
            "has_reply", "content_date_hash", "norm_body_hash", "masked_json"]
    rows = con.execute(
        f"SELECT {', '.join(cols)} FROM msg_records WHERE in_clean_candidates=1 AND in_historical=0"
    ).fetchall()
    con.close()

    items = []
    for rid, sk, ext_id, pd_s, cid, cn, hr, cdh, nbh, mj_s in rows:
        try:
            mj = json.loads(mj_s or "{}")
        except Exception:
            mj = {}
        body_raw = str(mj.get("content_masked") or mj.get("content") or "")
        title_raw = str(mj.get("title_masked") or mj.get("title") or "")
        body_n = _norm_text(body_raw)
        title_n = _norm_text(title_raw)
        body_hash = _sha(body_n) if body_n else (nbh or "")
        title_hash = _sha(title_n) if title_n else ""
        ext_clean = str(ext_id or mj.get("external_id") or "").strip()
        formal_order = ext_clean if (len(ext_clean) >= 6 and re.search(r"[A-Za-z-]", ext_clean)) else ""
        d_obj = _parse_date(pd_s)
        items.append({
            "rid": rid, "sk": sk or "", "src": (mj.get("source_id") or sk or ""), "ext": ext_clean, "formal_order": formal_order,
            "pd": str(pd_s or "")[:10], "d": d_obj, "cid": str(cid or cn or ""), "cn": cn or "",
            "hr": int(hr or 0), "bl": len(body_n), "tl": len(title_n),
            "bh": body_hash, "th": title_hash, "cdh": cdh or "", "nbh": nbh or "",
        })

    by_city_body = collections.defaultdict(list)
    cross_city_bh = collections.defaultdict(set)
    for it in items:
        if it["bh"] and it["bl"] >= 30:
            by_city_body[(it["cid"], it["bh"])].append(it)
            cross_city_bh[it["bh"]].add(it["cid"])

    cross_city_identical_body_groups = sum(1 for bh, cs in cross_city_bh.items() if len(cs) > 1)
    cross_city_rows_involved = sum(len([x for x in items if x["bh"] == bh]) for bh, cs in cross_city_bh.items() if len(cs) > 1)

    parent = {it["rid"]: it["rid"] for it in items}

    def find(x):
        while parent[x] != x:
            parent[x] = parent[parent[x]]
            x = parent[x]
        return x

    def union(a, b):
        ra, rb = find(a), find(b)
        if ra != rb:
            parent[max(ra, rb)] = min(ra, rb)

    def pair_ok(a, b):
        if a["d"] is None or b["d"] is None:
            return False
        if abs((a["d"] - b["d"]).days) > 3:
            return False
        # Never merge two different formal work-order IDs (cross-namespace official order IDs)
        if a["formal_order"] and b["formal_order"] and a["formal_order"] != b["formal_order"]:
            return False
        # Different sources with same body: require title agreement when both have non-trivial titles, or same order id
        if a["sk"] != b["sk"]:
            if a["th"] and b["th"] and a["th"] != b["th"] and not (a["ext"] and a["ext"] == b["ext"]):
                return False
        return True

    for (cid, bh), grp in by_city_body.items():
        if len(grp) < 2:
            continue
        grp_s = sorted(grp, key=lambda x: (x["pd"], x["rid"]))
        for i in range(len(grp_s)):
            for j in range(i + 1, len(grp_s)):
                # quick date prune sorted by date string
                if grp_s[j]["pd"] and grp_s[i]["pd"] and grp_s[j]["pd"] > grp_s[i]["pd"]:
                    dd = (_parse_date(grp_s[j]["pd"]) - _parse_date(grp_s[i]["pd"])).days if (_parse_date(grp_s[j]["pd"]) and _parse_date(grp_s[i]["pd"])) else 99
                    if dd > 3:
                        break
                if pair_ok(grp_s[i], grp_s[j]):
                    union(grp_s[i]["rid"], grp_s[j]["rid"])

    groups = collections.defaultdict(list)
    for it in items:
        groups[find(it["rid"])].append(it)

    bridge_rows = []
    reason_cnt = collections.Counter()
    n_multi_groups = 0
    n_cross_source_groups = 0
    dup_2026 = 0

    for root, members in groups.items():
        if len(members) == 1:
            continue
        # choose canonical with best completeness: has_reply first, longer body, longer title, earlier date, then record_id
        members_sorted = sorted(members, key=lambda x: (-x["hr"], -x["bl"], -x["tl"], x["pd"] or "9999", x["rid"]))
        canon = members_sorted[0]
        n_multi_groups += 1
        if len({m["sk"] for m in members}) > 1:
            n_cross_source_groups += 1
        for m in members:
            if m["rid"] == canon["rid"]:
                continue
            cross_s = 1 if m["sk"] != canon["sk"] else 0
            reason = "online_same_city_body_sha256_date_le3d_title_or_order_match_cross_source" if cross_s else "online_same_source_multilink_body_duplicate"
            reason_cnt[reason] += 1
            if m["pd"].startswith("2026"):
                dup_2026 += 1
            bridge_rows.append((
                m["rid"], canon["rid"], reason, m["sk"], str(m["src"]), m["cn"], m["pd"], m["cdh"], m["bh"],
            ))

    # Hard invariants: 1:1 duplicate mapping, no chains/cycles, canonical never a duplicate, conservation
    dup_ids = {r[0] for r in bridge_rows}
    can_ids = {r[1] for r in bridge_rows}
    assert len(dup_ids) == len(bridge_rows), "duplicate_record_id not unique in bridge"
    assert not (dup_ids & can_ids), "canonical_record_id also appears as duplicate (chain/cycle)"
    valid_rids = {it["rid"] for it in items}
    assert can_ids.issubset(valid_rids) and dup_ids.issubset(valid_rids)
    n_clean = len(items)
    n_label_primaries = n_clean - len(bridge_rows)

    tbl = pa.Table.from_pylist(
        [dict(zip([f.name for f in BRIDGE_SCHEMA], r)) for r in bridge_rows], schema=BRIDGE_SCHEMA
    )
    final_p = out_p / "cross_source_dedupe_bridge_latest.parquet"
    tmp_p = out_p / ("cross_source_dedupe_bridge_latest.parquet.part")
    pq.write_table(tbl, str(tmp_p), compression="snappy")
    os.replace(str(tmp_p), str(final_p))

    y26_n = sum(1 for it in items if it["pd"] >= "2026-01-01")
    summary = {
        "built_at_utc": dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "online_clean_nonhist_total": n_clean,
        "online_2026_clean_total": y26_n,
        "cross_source_or_multilink_duplicate_rows_in_bridge": len(bridge_rows),
        "duplicate_rows_with_post_date_2026": dup_2026,
        "multi_row_groups": n_multi_groups,
        "cross_source_duplicate_groups": n_cross_source_groups,
        "online_distinct_label_primary_targets_after_bridge": n_label_primaries,
        "cross_city_identical_body_groups_NOT_merged": cross_city_identical_body_groups,
        "cross_city_identical_body_rows_NOT_merged": cross_city_rows_involved,
        "reason_counts": dict(reason_cnt),
        "schema_columns": [f.name for f in BRIDGE_SCHEMA],
        "conservation_assertion": f"{n_clean} - {len(bridge_rows)} = {n_label_primaries} OK",
        "bridge_parquet_path_remote": str(final_p),
    }
    tmp_s = out_p / "online_cross_source_bridge_summary.json.tmp"
    tmp_s.write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
    os.replace(str(tmp_s), str(out_p / "online_cross_source_bridge_summary.json"))
    return summary


if __name__ == "__main__":
    import sys
    db_p = sys.argv[1] if len(sys.argv) > 1 else "/ssd/rads_phase91/online_crawl/crawl_state.sqlite"
    out_d = sys.argv[2] if len(sys.argv) > 2 else "/root/autodl-tmp/p93_persistent/phase10_runtime/p10_online_cross_source_bridge"
    print("JSON_BEGIN" + json.dumps(build_bridge(db_p, out_d), ensure_ascii=False) + "JSON_END")
