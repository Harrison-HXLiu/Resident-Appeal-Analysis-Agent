"""Enroll Wave-3 verified public Shantou 12345 and Yunfu selected-message sources (native config + enqueue, no direct network).

Uses native M.build_list_task_spec and M.MessageExtension.enqueue_msg_task so task_sig/queue_city/city_id columns match native tasks.
All source candidates are PENDING_ANNOTATION and statistics_eligible=False via native ingest pipeline.
"""
import argparse
import json
import sqlite3
import time
import types
from pathlib import Path

import p92_message_collector as M
from test_p10_wave3_pii_raw_sanitize_and_new_src_parsers import shantou_cfg, yunfu_cfg

DB = "/ssd/rads_phase91/online_crawl/crawl_state.sqlite"
CITY_META_P = Path("/ssd/rads_phase91/deep_code/city289_meta.json")


def load_city_meta() -> dict:
    m = json.loads(CITY_META_P.read_text(encoding="utf-8"))
    if isinstance(m, dict):
        return m
    return {str(r["city_id"]): r for r in m if isinstance(r, dict) and r.get("city_id")}


def verify_city_identity(city_meta: dict, city_id: str, city_name: str) -> None:
    rec = city_meta.get(str(city_id))
    if isinstance(rec, dict):
        nm = rec.get("city_name") or rec.get("name")
        assert nm == city_name, f"city_id {city_id} name mismatch in city289_meta: {nm} != {city_name}"
    else:
        raise AssertionError(f"city_id {city_id} missing from city289_meta")


def enroll_source(con: sqlite3.Connection, city_meta: dict, cfg: dict, meta: dict, dry_run: bool = False) -> dict:
    sk = cfg["source_key"]
    cid = str(cfg["city_id"])
    cn = cfg["city_name"]
    verify_city_identity(city_meta, cid, cn)

    cfg_out = dict(cfg)
    cfg_out.update({
        "source_key": sk,
        "name": meta["display_name"],
        "origin_kind": "p10_wave3_verified_public_dec26",
        "candidate_p95_source_key": sk,
        "skip_details": False,
        "priority_new_msg": True,
        "channel_scope": "CITY_PUBLIC_12345_SELECTED_PUBLIC" if sk == "p10_st12345_public" else "CITY_PUBLIC_SELECTED_LETTER",
        "statistics_eligible": False,
        "annotation_status": "PENDING_ANNOTATION",
        "total_pages_hint_cfg": meta["total_pages_hint"],
    })
    cfg_out.pop("total_pages_hint_cfg", None)

    spec_preview = M.build_list_task_spec(cfg_out, 1)
    res = {
        "source_key": sk,
        "city_id": cid,
        "city_name": cn,
        "page1_req_url": spec_preview["req_url"],
        "page1_method": spec_preview["method"],
        "dry_run": dry_run,
    }
    if dry_run:
        return res

    now = time.time()
    now_iso = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(now))
    tp = int(meta["total_pages_hint"])

    existing = con.execute("SELECT status FROM msg_source_cfg WHERE source_key=?", (sk,)).fetchone()
    if existing:
        con.execute(
            "UPDATE msg_source_cfg SET family=?, city_name=?, province=?, city_id=?, config_json=?, status='PAGINATING', total_pages_hint=?, updated_at=? WHERE source_key=?",
            (cfg_out["family"], cn, cfg_out["province"], cid, json.dumps(cfg_out, ensure_ascii=False), tp, now_iso, sk),
        )
        created = False
    else:
        con.execute(
            "INSERT INTO msg_source_cfg(source_key, family, city_name, province, city_id, config_json, status, pages_done, total_pages_hint, updated_at, last_note) "
            "VALUES (?,?,?,?,?,?, 'PAGINATING', 0, ?, ?, ?)",
            (sk, cfg_out["family"], cn, cfg_out["province"], cid, json.dumps(cfg_out, ensure_ascii=False), tp, now_iso, meta["note_short"][:180]),
        )
        created = True

    cols_psc = {r[1] for r in con.execute("PRAGMA table_info(p95_source_candidates)").fetchall()}
    psc_row = {
        "source_key": sk,
        "name": meta["display_name"],
        "province": cfg_out["province"],
        "city_name": cn,
        "family": cfg_out["family"],
        "origin_kind": "p10_wave3_public_list_api_verified",
        "config_json": json.dumps(cfg_out, ensure_ascii=False),
        "status": "VERIFIED_ENROLLED",
        "first_enqueued_epoch": now,
        "enrolled_epoch": now,
        "evaluation_note": meta["eval_note"][:300],
    }
    if "city_id" in cols_psc:
        psc_row["city_id"] = cid
    use_cols = [k for k in psc_row if k in cols_psc]
    ph = ",".join("?" * len(use_cols))
    con.execute(
        f"INSERT OR REPLACE INTO p95_source_candidates({','.join(use_cols)}) VALUES ({ph})",
        [psc_row[k] for k in use_cols],
    )
    con.commit()

    fake_self = types.SimpleNamespace(con=con, city_meta=city_meta)
    enq_pages = 0
    for p in range(1, tp + 1):
        spec = M.build_list_task_spec(cfg_out, p)
        mex = {"page": p, "cycle_tag": "p10_wave3_init_20261226", "extra_headers": spec.get("extra_headers"), "p94_cat": "new_msg"}
        ok = M.MessageExtension.enqueue_msg_task(fake_self, sk, "msg_list", spec, p, 724.0, mex, cid, cycle_tag="p10_wave3_init_20261226")
        if ok:
            enq_pages += 1
    con.commit()
    res.update({"created_cfg": created, "enqueued_pages": enq_pages, "total_pages_hint": tp})
    return res


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", action="store_true")
    a = ap.parse_args()

    st_cfg = dict(shantou_cfg(), source_key="p10_st12345_public")
    yf_cfg = dict(yunfu_cfg(), source_key="p10_yf_xyxd_selected")

    metas = [
        (st_cfg, {
            "display_name": "汕头市12345热线公开诉求选登（官方公开列表接口）",
            "total_pages_hint": 1,
            "note_short": "P10 Wave3 官方公开列表接口 total=12(2026窗口)，原生 JSON POST 列表+POST 详情，写盘前递归剔除电话姓名等键",
            "eval_note": "Verified via official appealList.js (/webApi/public/order/list code=0 2026 total=12) and orderProgress.js detail (content/replyContent non-empty; PII keys stripped in memory before raw write). Official open portal, robots 404.",
        }),
        (yf_cfg, {
            "display_name": "云浮市门户留言选登（云浮12345精选公开页）",
            "total_pages_hint": 2,
            "note_short": "P10 Wave3 官方留言选登静态列表共2页，详情含12345答复正文；写盘前清空 id=name 昵称元素，post_date 取详情留言日期",
            "eval_note": "Verified official hub https://www.yunfu.gov.cn/hdjl/xyxd/index.html (HTTP 200, robots 404) pagination index_2.html last page; detail DOM id=time=留言日期(submit), id=content, id=reply-content, nickname id=name stripped before raw write.",
        }),
    ]

    cm = load_city_meta()
    if a.dry_run:
        for cfg, _meta in metas:
            verify_city_identity(cm, str(cfg["city_id"]), cfg["city_name"])
        out = [{"source_key": c["source_key"], "city_id": c["city_id"], "city_name": c["city_name"], "spec_p1": M.build_list_task_spec(c, 1), "spec_p2": M.build_list_task_spec(c, 2)} for c, _ in metas]
        print(json.dumps(out, ensure_ascii=False, indent=2))
        return

    con = sqlite3.connect(DB, timeout=60)
    con.execute("PRAGMA busy_timeout=60000")
    out = []
    for cfg, meta in metas:
        out.append(enroll_source(con, cm, cfg, meta, dry_run=False))
    con.close()
    print(json.dumps(out, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
