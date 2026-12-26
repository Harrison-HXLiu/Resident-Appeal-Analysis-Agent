"""Reusable official hdjlpt bootstrap -> real window._site_id extraction -> native SX pubList candidate pipeline.

Runs on AutoDL. Zero direct HTTP from script: official /hdjlpt/published HTML pages are fetched by native collector
queue (robots fail-closed, TLS verify=True, PII sanitize). Extracts window._site_id / window._site.id from official HTML,
cross-checks siteOff=false, and registers native sz_hdjlpt pubList candidates via SX.register_candidate (policy precheck,
duplicate check, native errcode==0 & clean body/date/reply quality gate). Never guesses site_id.
"""
import json, os, re, sqlite3, sys, time, urllib.parse
from pathlib import Path

sys.path.insert(0, "/ssd/rads_phase91/deep_code")
import p92_message_collector as M
import p95_source_expansion as SX

DBP = "/root/autodl-tmp/p93_persistent/ssd/rads_phase91/online_crawl/crawl_state.sqlite"


def main():
    # Read targets from JSON arg or stdin: list of [host, scheme, city_id_or_None, city_name_or_None]
    targets_path = sys.argv[1]
    targets = json.loads(Path(targets_path).read_text(encoding="utf-8"))
    cm = json.loads(Path("/ssd/rads_phase91/deep_code/city289_meta.json").read_text(encoding="utf-8"))
    city289_set = set(str(k) for k in cm.keys())

    con = sqlite3.connect(DBP, timeout=60)
    con.execute("PRAGMA busy_timeout=60000")
    tpl_cfg = json.loads(con.execute("SELECT config_json FROM msg_source_cfg WHERE source_key='p10_sz_publist_12345'").fetchone()[0])

    boot_urls = []
    for host, scheme, cid, cname in targets:
        bu = f"{scheme}://{host}/hdjlpt/published?via=pc"
        boot_urls.append((host, scheme, cid, cname, bu))
        okp, why = SX.policy_url_allowed(bu)
        if not okp:
            print("policy reject bootstrap:", host, why, flush=True)
            continue
        bh = con.execute("SELECT blocked_until_epoch FROM host_block WHERE host=? AND blocked_until_epoch > ?", (host, time.time())).fetchone()
        if bh:
            print("host_block active skip bootstrap:", host, flush=True)
            continue
        con.execute(
            "INSERT OR IGNORE INTO queue(url,kind,depth,priority,status,added_at,msg_source_key,req_url,msg_extra,method,body_is_json) VALUES (?,?,?,?,?,?,?,?,?,?,?)",
            (bu, "bulletin_article", 0, 715.5, "PENDING", time.time(), None, bu, json.dumps({"p10_hd_boot": True, "host": host}), "GET", 0),
        )
    con.commit()

    status_map = {}
    for _ in range(30):
        st_rows = con.execute(f"SELECT url, status, raw_path FROM queue WHERE url IN ({','.join('?'*len(boot_urls))})", tuple(x[4] for x in boot_urls)).fetchall()
        status_map = {u: (st, rp) for u, st, rp in st_rows}
        unfinished = [x[4] for x in boot_urls if status_map.get(x[4], ("PENDING", None))[0] in ("PENDING", "RUNNING")]
        if not unfinished and len(status_map) == len(boot_urls):
            break
        time.sleep(5.0)

    registered = []
    for host, scheme, cid, cname, bu in boot_urls:
        st_rp = status_map.get(bu)
        print("bootstrap status:", host, st_rp[0] if st_rp else None, flush=True)
        if not st_rp or st_rp[0] != "DONE_HTML" or not st_rp[1] or not os.path.exists(st_rp[1]):
            continue
        txt = M.decode_body(open(st_rp[1], "rb").read(), "text/html")
        compact_t = re.sub(r"\s+", "", txt)
        if '"siteOff":true' in compact_t or "window._site_id=0;" in compact_t:
            print("siteOff=true skip:", host, flush=True)
            continue
        # Cross-check page domain/meta host consistency: avoid off-domain parked pages
        site_dom_m = re.search(r'<meta name="SiteDomain" content="([^"]+)"', txt)
        if site_dom_m and host.split(".", 1)[-1] not in site_dom_m.group(1):
            print("SiteDomain mismatch skip:", host, site_dom_m.group(1), flush=True)
            continue
        cand_sids = []
        for pat in (r"window\._site_id\s*=\s*['\"](\d{3,8})", r"window\._site\s*=\s*\{\s*['\"]?id['\"]?\s*:\s*(\d{3,8})", r"[?&]site_id=(\d{3,8})"):
            for m in re.finditer(pat, txt, re.I):
                sid = m.group(1)
                if sid not in cand_sids:
                    cand_sids.append(sid)
        print(f"{host} extracted window._site_id: {cand_sids[:4]}", flush=True)
        if not cand_sids:
            continue
        bh2 = con.execute("SELECT blocked_until_epoch FROM host_block WHERE host=? AND blocked_until_epoch > ?", (host, time.time())).fetchone()
        if bh2:
            continue
        for sid in cand_sids[:1]:
            cfg = dict(tpl_cfg)
            bt = dict(tpl_cfg.get("body_template") or {})
            bt["site_id"] = sid
            cfg["body_template"] = bt
            pub = f"{scheme}://{host}/hdjlpt/published?via=pc"
            cfg.update({
                "list_url": f"{scheme}://{host}/hdjlpt/letter/pubList", "csrf_bootstrap_url": pub, "referer": pub,
                "family": "sz_hdjlpt", "method": "POST", "priority_new_msg": True, "post_date_caliber": "MESSAGE_DATE_FIELD",
                "city_name": cname, "city_id": cid, "province": "广东省",
                "origin_kind": "official_hdjlpt_window_site_id_verified_dec26",
                "source_key": "p10_hdsz_" + __import__("hashlib").sha1(f"{host}|{sid}".encode()).hexdigest()[:10],
                "skip_details": False,
            })
            try:
                k, st = SX.register_candidate(con, cfg, city289_set, time.time(), M.build_list_task_spec)
                registered.append({"sk": k, "status": st, "host": host, "site_id": sid})
                print("REGISTERED:", registered[-1], flush=True)
            except Exception as e:
                print("reg err", host, sid, e, flush=True)

    y26, h2 = con.execute("SELECT SUM(CASE WHEN substr(post_date,1,4)='2026' THEN 1 ELSE 0 END), SUM(CASE WHEN post_date>='2026-07-01' AND post_date<='2026-12-31' THEN 1 ELSE 0 END) FROM msg_records WHERE in_clean_candidates=1 AND in_historical=0").fetchone()
    con.close()
    print("BOOTSTRAP_PIPELINE_DONE", json.dumps({"registered": registered, "online_2026": y26, "online_h2": h2}, ensure_ascii=False), flush=True)


if __name__ == "__main__":
    main()
