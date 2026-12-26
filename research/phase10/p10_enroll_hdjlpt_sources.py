"""Enroll verified hdjlpt public inline list sources into the live collector (same schema & task keys as native).

Requires prior live probe evidence for each source (errcode=0, body & reply inline, 2026 dates).
Never modifies frontend, warehouse, or any protected service. Uses native MessageExtension.enqueue_msg_task
and native build_list_task_spec so task_sig, req_url, body_form and queue_city rows match native pagination.
"""
import argparse
import json
import math
import sqlite3
import time
import types
from pathlib import Path

import p92_message_collector as M

DB = "/ssd/rads_phase91/online_crawl/crawl_state.sqlite"
CITY_META_P = "/ssd/rads_phase91/deep_code/city289_meta.json"


def load_city_meta() -> dict:
    m = json.loads(Path(CITY_META_P).read_text(encoding="utf-8"))
    if isinstance(m, dict):
        return m
    out = {}
    for r in m:
        if isinstance(r, dict) and r.get("city_id"):
            out[str(r["city_id"])] = r
    return out


def enroll_one(con, city_meta: dict, s: dict, probe_evidence: dict) -> dict:
    sk = s["source_key"]
    warm_url = s["warm_url"]
    origin = warm_url.split("/hdjlpt/")[0]
    ps = int(s.get("page_size") or 10)
    limit_s = str(ps)
    city_id = str(s["city_id"])
    city_name = s["city_name"]
    province = s["province"]
    cfg = {
        "family": "sz_hdjlpt",
        "method": "POST",
        "page_size": ps,
        "list_url": f"{origin}/hdjlpt/letter/pubList",
        "body_template": {
            "offset": "{OFFSET}",
            "limit": limit_s,
            "site_id": str(s["site_id"]),
            "time_from": "1767196800",
            "time_to": "1798732799",
        },
        "csrf_bootstrap_url": warm_url,
        "referer": warm_url,
        "city_name": city_name,
        "province": province,
        "city_id": city_id,
        "priority_new_msg": True,
        "post_date_caliber": "MESSAGE_DATE_FIELD",
        "origin_kind": "p10_hdjlpt_verified_dec26",
        "skip_details": False,
        "channel_scope": s.get("channel_scope") or "CITY_PUBLIC",
    }
    if s.get("district_name"):
        cfg["district_name"] = s["district_name"]
    if s.get("district_adcode"):
        cfg["district_adcode"] = s["district_adcode"]

    now = time.time()
    now_iso = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(now))
    total_hint = probe_evidence.get("total")
    tp = int(math.ceil(int(total_hint) / ps)) if total_hint else int(s.get("max_pages") or 30)

    cfg_row = con.execute("SELECT status FROM msg_source_cfg WHERE source_key=?", (sk,)).fetchone()
    if cfg_row:
        con.execute("UPDATE msg_source_cfg SET config_json=?, total_pages_hint=?, updated_at=? WHERE source_key=?",
                    (json.dumps(cfg, ensure_ascii=False), tp, now_iso, sk))
        created = False
    else:
        con.execute(
            "INSERT INTO msg_source_cfg(source_key, family, city_name, province, city_id, config_json, status, pages_done, total_pages_hint, updated_at, last_note) "
            "VALUES (?,?,?,?,?,?, 'PAGINATING', 0, ?, ?, ?)",
            (sk, "sz_hdjlpt", city_name, province, city_id, json.dumps(cfg, ensure_ascii=False), tp, now_iso, "P10 live-verified public hdjlpt inline list enrolled 2026-12-26"),
        )
        created = True

    con.execute(
        "INSERT OR REPLACE INTO p95_source_candidates("
        "source_key, name, province, city_name, family, origin_kind, config_json, status, first_enqueued_epoch, "
        "clean_rows, rows_with_reply, rows_with_reply_date, triplet_rows, pii_quar_count, hist_dup_count, "
        "detail_probe_enqueued, detail_probe_completed, evaluation_note, enrolled_epoch"
        ") VALUES (?,?,?,?,?,?,?, 'VERIFIED_ENROLLED', ?, ?, ?, ?, ?, 0, 0, 0, 0, ?, ?)",
        (
            sk, s.get("name") or f"{city_name}公开留言列表", province, city_name, "sz_hdjlpt",
            "p10_tls_and_api_verified", json.dumps(cfg, ensure_ascii=False), now,
            int(probe_evidence.get("with_body") or 0), int(probe_evidence.get("with_reply") or 0),
            int(probe_evidence.get("with_reply") or 0), int(probe_evidence.get("with_reply") or 0),
            f"P10 2026-12-26 read-only live verification: errcode={probe_evidence.get('errcode')} total={total_hint} "
            f"sample_n={probe_evidence.get('items_returned')} with_body={probe_evidence.get('with_body')} with_reply={probe_evidence.get('with_reply')} "
            f"max_date={probe_evidence.get('max_date')} scope={cfg['channel_scope']}; enrolled page_size={ps}",
            now,
        ),
    )
    con.commit()

    max_pre_pages = int(s.get("pre_enqueue_max_pages") or min(tp, 100))
    fake_self = types.SimpleNamespace(con=con, city_meta=city_meta)
    enq = 0
    for p in range(1, max_pre_pages + 1):
        spec = M.build_list_task_spec(cfg, p)
        mex = {
            "page": p,
            "cycle_tag": "p10_init_20261226",
            "extra_headers": spec.get("extra_headers"),
            "p94_cat": "new_msg",
        }
        ok = M.MessageExtension.enqueue_msg_task(fake_self, sk, "msg_list", spec, p, 720.0, mex, city_id, cycle_tag="p10_init_20261226")
        if ok:
            enq += 1
    return {"source_key": sk, "created_cfg": created, "total_hint": total_hint, "total_pages_est": tp, "enqueued_pages_now": enq}


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--spec", required=True, help="Path to JSON list of {source_key, name, city_name, province, city_id, site_id, warm_url, district_name, district_adcode, channel_scope}")
    ap.add_argument("--probe-json", default="/ssd/rads_phase91/online_crawl/p10_dec26_readonly_probe.json")
    ap.add_argument("--probe-map", default="", help="Optional JSON mapping source_key -> warm_url substring match in discovery results")
    a = ap.parse_args()
    specs = json.loads(Path(a.spec).read_text(encoding="utf-8"))
    evid_by_warm = {}
    for p in (a.probe_json, "/ssd/rads_phase91/online_crawl/p10_gd_hdjlpt_discovery.json"):
        if Path(p).exists():
            d = json.loads(Path(p).read_text(encoding="utf-8"))
            for h in d.get("hdjlpt", []):
                if h.get("verdict") == "PUBLIC_JSON_OK_INLINE_BODY":
                    evid_by_warm[h["warm_url"]] = h
            for h in d.get("hdjlpt_ok", []):
                if h.get("verdict") == "PUBLIC_JSON_OK_INLINE_BODY":
                    evid_by_warm[h["warm_url"]] = h

    con = sqlite3.connect(DB, timeout=60)
    con.execute("PRAGMA busy_timeout=60000")
    cm = load_city_meta()
    out = []
    for s in specs:
        ev = evid_by_warm.get(s["warm_url"])
        if not ev:
            out.append({"source_key": s["source_key"], "enrolled": False, "reason": "no_live_public_probe_evidence_for_warm_url"})
            continue
        r = enroll_one(con, cm, s, ev)
        r["enrolled"] = True
        out.append(r)
    con.close()
    print(json.dumps(out, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
