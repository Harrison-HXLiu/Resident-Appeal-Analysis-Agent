import json, os, sys, time, sqlite3
from pathlib import Path
import urllib.parse

sys.path.insert(0, "/ssd/rads_phase91/deep_code")
import p92_message_collector as M

WORK = Path("/ssd/rads_phase91/online_crawl")
BK_DIR = WORK / "config_backups"
BK_DIR.mkdir(parents=True, exist_ok=True)
DB = str(WORK / "crawl_state.sqlite")

IGI_DROP = ["USERNAME", "EMAIL", "PHONE", "TEL", "MOBILE", "IDCARD", "SEX", "EMAILADDRESS", "PHONENUMBER", "MOBILEPHONE", "CONTACTPHONE"]
TARGET_SK = [
    "igi_34b9601311", "igi_338117c06e", "igi_4483fd98e7", "igi_2378cd4b77",
    "igi_10def717ad", "igi_f9d58664b9", "igi_c1c0e16ba5",
]

con = sqlite3.connect(DB, timeout=60)
con.execute("PRAGMA busy_timeout=60000")
cur = con.cursor()

now_iso = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
bk_all = {}
results = []

cm = json.loads(Path("/ssd/rads_phase91/deep_code/city289_meta.json").read_text(encoding="utf-8"))
fake_self = type("FakeSelf", (), {})()
fake_self.con = con
fake_self.city_meta = cm if isinstance(cm, dict) else {str(r["city_id"]): r for r in cm if isinstance(r, dict) and r.get("city_id")}

# precheck all 7 configs and offline equivalence BEFORE writing anything
prepared = []
for sk in TARGET_SK:
    r = cur.execute("SELECT config_json, status, city_id, city_name FROM msg_source_cfg WHERE source_key=?", (sk,)).fetchone()
    assert r, f"missing {sk}"
    cj_old_s, st_old, cid, cname = r
    cj = json.loads(cj_old_s)
    bk_all[sk] = cj_old_s
    # Offline sanitize equivalence on latest cached raw JSON of this source
    eq_ok = False
    for rp, ru in cur.execute("SELECT raw_path, req_url FROM queue WHERE msg_source_key=? AND kind='msg_list' AND raw_path IS NOT NULL AND raw_path!='' ORDER BY COALESCE(fetched_at,'') DESC LIMIT 8", (sk,)).fetchall():
        if not os.path.exists(rp):
            continue
        raw_b = open(rp, "rb").read()
        if not raw_b.lstrip().startswith(b"{"):
            continue
        san_b, ok_s = M.strip_json_keys_recursive_bytes(raw_b, IGI_DROP, True)
        if not ok_s:
            continue
        po = M.parse_family_list("igi", raw_b, ru, "application/json", cj, 1)
        ps = M.parse_family_list("igi", san_b, ru, "application/json", cj, 1)
        assert po.get("outcome") == ps.get("outcome") and len(po.get("items") or []) == len(ps.get("items") or []), f"sanitize parse mismatch {sk}"
        eq_ok = True
        break
    assert eq_ok, f"offline sanitize equivalence not verified for {sk}"

    bt = dict(cj.get("body_template") or {})
    bt["contentReturn"] = 1
    # Set submitTime_desc only on existing key style or add orderBy if order/orderBy absent and host supports orderBy (IGI standard)
    if "orderBy" in bt or "orderBy" in urllib.parse.urlparse(cj.get("list_url") or "").query:
        bt.pop("orderby", None)
        bt["orderBy"] = "submitTime_desc"
    elif "orderby" in bt:
        bt["orderby"] = "submitTime_desc"
    elif "order" not in bt:
        # leave default sort (already verified monotonic submitTime desc on cached pages) — stop_at_pre2026_page handles stop
        pass
    cj["body_template"] = bt
    lu = cj.get("list_url") or ""
    if "contentReturn=0" in lu:
        cj["list_url"] = lu.replace("contentReturn=0", "contentReturn=1")
    cj["priority_new_msg"] = True
    cj["raw_drop_keys_recursive"] = IGI_DROP
    cj["raw_drop_required"] = True
    cj["stop_at_pre2026_page"] = True
    cj.pop("pre2026_stop_at_page", None)
    cj["post_date_caliber"] = cj.get("post_date_caliber") or "SUBMIT_TIME_SUBMITTIME_FIELD"
    cj["p10_cr1_gap_catchup_at"] = now_iso
    spec1 = M.build_list_task_spec(cj, 1)
    qparams = urllib.parse.parse_qs(urllib.parse.urlparse(spec1["req_url"]).query)
    assert qparams.get("contentReturn") == ["1"], f"bad contentReturn in built req_url: {spec1['req_url']}"
    if "orderBy" in bt:
        assert qparams.get("orderBy") == ["submitTime_desc"], f"bad orderBy in built req_url: {qparams.get('orderBy')}"
    prepared.append((sk, cj_old_s, json.dumps(cj, ensure_ascii=False), cid, cname, spec1))

bk_file = BK_DIR / ("igi_cr1_gap7_before_" + time.strftime("%Y%m%dT%H%M%SZ", time.gmtime()) + ".json")
bk_file.write_text(json.dumps(bk_all, ensure_ascii=False, indent=2), encoding="utf-8")

for sk, cj_old_s, cj_new_s, cid, cname, spec1 in prepared:
    cur.execute(
        "UPDATE queue SET status='SUPERSEDED_BY_CONTENT_RETURN_1', note='replaced_by_cr1_gap_catchup_20261226', fetched_at=? WHERE msg_source_key=? AND kind='msg_list' AND status='PENDING'",
        (now_iso, sk),
    )
    cur.execute(
        "UPDATE msg_source_cfg SET config_json=?, status='PAGINATING', last_note=? WHERE source_key=?",
        (cj_new_s, "p10 cr1 2026-gap inline catchup 2026-12-26 (contentReturn=1 + PII raw strip)", sk),
    )
    mex = {"page": 1, "cycle_tag": "p10_cr1_gap7_20261226", "extra_headers": spec1.get("extra_headers"), "p94_cat": "new_msg"}
    ok_e = M.MessageExtension.enqueue_msg_task(fake_self, sk, "msg_list", spec1, 1, 724.0, mex, cid, cycle_tag="p10_cr1_gap7_20261226")
    results.append({"sk": sk, "ok_enq_p1": bool(ok_e), "req_url_tail": spec1["req_url"][-70:]})

con.commit()
con.close()
print("CR1_GAP7_DONE", json.dumps({"backup_file": str(bk_file), "results": results}, ensure_ascii=False))
