"""Register Guangdong hdjlpt pubList inline list candidates via native SX.register_candidate on AutoDL.

Candidate source_ids follow verified official site_id convention (3-digit area code without leading 0 + '001');
SX native policy precheck (policy_url_allowed), duplicate check (find_duplicate_source), and native probe quality
gates (errcode==0, body+date clean rows) verify every candidate before enrollment. Zero direct HTTP in this script.
"""
import json
import sqlite3
import sys
import time
from pathlib import Path

sys.path.insert(0, "/ssd/rads_phase91/deep_code")
import p92_message_collector as M
import p95_source_expansion as SX


def main():
    cm = json.loads(Path("/ssd/rads_phase91/deep_code/city289_meta.json").read_text(encoding="utf-8"))
    meta_by_cid = cm if isinstance(cm, dict) else {str(r["city_id"]): r for r in cm}
    city289_set = set(str(k) for k in cm.keys()) if isinstance(cm, dict) else {str(r["city_id"]) for r in cm}

    dbp = "/ssd/rads_phase91/online_crawl/crawl_state.sqlite"
    con = sqlite3.connect(dbp, timeout=60)
    con.execute("PRAGMA busy_timeout=60000")

    cands = [
        ("p10_cand_hdjlpt_dg", "441900", "769001", "www.dg.gov.cn", "https"),
        ("p10_cand_hdjlpt_hz", "441300", "752001", "www.huizhou.gov.cn", "https"),
        ("p10_cand_hdjlpt_hy", "441600", "762001", "www.heyuan.gov.cn", "http"),
        ("p10_cand_hdjlpt_st", "440500", "754001", "www.shantou.gov.cn", "https"),
    ]
    out = []
    for sk, cid, sid, host, scheme in cands:
        assert cid in city289_set, f"{cid} not in city289_set"
        mrow = meta_by_cid.get(cid) or {}
        cname = mrow.get("city_name") or mrow.get("name") or cid
        pub_page = f"{scheme}://{host}/hdjlpt/published?via=pc"
        spec = {
            "source_key": sk, "name": cname + "互动平台pubList内联候选", "origin_kind": "p10_hdjlpt_area_code_rule_probe_dec26",
            "family": "sz_hdjlpt", "method": "POST", "page_size": 10,
            "list_url": f"{scheme}://{host}/hdjlpt/letter/pubList",
            "body_template": {"offset": "{OFFSET}", "limit": "10", "site_id": sid, "time_from": "1767196800", "time_to": "1798732799"},
            "csrf_bootstrap_url": pub_page, "referer": pub_page,
            "city_name": cname, "province": "广东省", "city_id": cid,
            "priority_new_msg": True, "post_date_caliber": "MESSAGE_DATE_FIELD", "skip_details": False,
            "channel_scope": "CITY_PUBLIC",
        }
        k, st = SX.register_candidate(con, spec, city289_set, time.time(), M.build_list_task_spec)
        out.append({"sk": k, "status": st, "city": cname, "city_id": cid, "site_id": sid})
    con.close()
    print(json.dumps(out, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
