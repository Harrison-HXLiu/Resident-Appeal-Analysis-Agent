"""Batch-register WebSearch-discovered list URLs via proven 433 worker builder + native SX.register_candidate.

Zero network in this script: SX.register_candidate only writes SQLite candidate + PENDING probe queue rows (priority 715).
Pre-filters host_block, prior SKIPPED_ROBOTS hosts, non-gov.cn domains, and caps per-host & total registrations per wave.
"""
import json, sqlite3, sys, time, urllib.parse
from pathlib import Path
from collections import Counter

sys.path.insert(0, "/ssd/rads_phase91/work_433_remediation")
sys.path.insert(0, "/ssd/rads_phase91/deep_code")
import p92_message_collector as M
import p10_433_remediation_worker as W

DBP = "/ssd/rads_phase91/online_crawl/crawl_state.sqlite"


def norm_city_fields(raw_city: str, prov_hint: str, cm: dict) -> dict:
    cn = (raw_city or "").strip().replace("上海市上海市", "上海市")
    bare = cn[:-1] if cn.endswith("市") else cn
    # 1. exact city_name match
    for cid, v in cm.items():
        if isinstance(v, dict) and v.get("city_name") == cn:
            return {"city_name": v["city_name"], "province": v.get("province") or prov_hint, "city_id": str(cid)}
    # 2. bare-name equality (株洲 vs 株洲市) with province check when available
    for cid, v in cm.items():
        if isinstance(v, dict):
            vc = v.get("city_name") or ""
            vb = vc[:-1] if vc.endswith("市") else vc
            if vb == bare and (not prov_hint or v.get("province") == prov_hint):
                return {"city_name": vc, "province": v.get("province") or prov_hint, "city_id": str(cid)}
    # 3. prefix match on first 2+ chars within same province (for autonomous prefectures abbreviated by model)
    if len(bare) >= 2:
        for cid, v in cm.items():
            if isinstance(v, dict):
                vc = v.get("city_name") or ""
                if vc.startswith(bare[:2]) and (not prov_hint or v.get("province") == prov_hint):
                    return {"city_name": vc, "province": v.get("province") or prov_hint, "city_id": str(cid)}
    return {"city_name": cn, "province": prov_hint, "city_id": ""}


def main():
    in_path = Path(sys.argv[1])
    wave_tag = sys.argv[2] if len(sys.argv) > 2 else "w1"
    max_reg = int(sys.argv[3]) if len(sys.argv) > 3 else 120
    items = json.loads(in_path.read_text(encoding="utf-8"))
    if isinstance(items, dict):
        items = items.get("endpoints") or items.get("items") or []

    cm = json.loads(Path("/ssd/rads_phase91/deep_code/city289_meta.json").read_text(encoding="utf-8"))
    con = sqlite3.connect(DBP, timeout=60)
    con.execute("PRAGMA busy_timeout=60000")

    hb_hosts = set(r[0].lower() for r in con.execute("SELECT host FROM host_block").fetchall())
    rob_hosts = set()
    for (u,) in con.execute("SELECT DISTINCT COALESCE(req_url,url) FROM queue WHERE status IN ('SKIPPED_ROBOTS','BLOCKED_HOST')"):
        h = (urllib.parse.urlparse(u or "").hostname or "").lower()
        if h:
            rob_hosts.add(h)
    hb, robots_map = W.get_active_block_and_robots(con)
    active_list_paths = set()

    # existing list urls (normalized path) to skip obvious exact repeats fast
    existing_urls = set()
    for (u,) in con.execute("SELECT list_url FROM queue WHERE list_url IS NOT NULL LIMIT 1") if "list_url" in [c[1] for c in con.execute("PRAGMA table_info(queue)")] else []:
        existing_urls.add(u)

    host_counts = Counter()
    stats = Counter()
    out_details = []
    for it in items:
        if stats["registered_ok"] >= max_reg:
            break
        import html as _html
        u = _html.unescape(str(it.get("url") or "").strip())
        if not u.startswith("http") or "people.com.cn" in u or "beijing.gov.cn" in u and "data." in u:
            stats["skip_domain_or_people"] += 1
            continue
        pu = urllib.parse.urlparse(u)
        if pu.path in ("", "/"):
            stats["skip_bare_root_homepage"] += 1
            continue
        h = (pu.hostname or "").lower()
        if not h.endswith(".gov.cn"):
            stats["skip_not_govcn"] += 1
            continue
        if h in hb_hosts or h in rob_hosts:
            stats["skip_host_blocked_or_robots"] += 1
            continue
        if host_counts[h] >= 2:
            stats["skip_host_wave_cap2"] += 1
            continue
        # skip obvious detail-only URLs (pid=... or post_12345.html news content)
        if re_detail(u):
            stats["skip_detail_like_url"] += 1
            continue

        path_l = pu.path.lower()
        looks_json = path_l.endswith(".json") or ".json?" in u.lower() or "/api/" in path_l or path_l.endswith((".do", ".action"))
        fmt = "json" if looks_json else "html"
        method = "POST" if it.get("method") == "POST" else "GET"
        cf = norm_city_fields(it.get("city") or it.get("city_name") or "", it.get("prov") or it.get("province") or "", cm)
        item_in = {
            "url": u, "format_hint": fmt, "method": method,
            "referer": u, "body_template": it.get("body_template") or {},
            "body_is_json": bool(it.get("body_is_json")),
        }
        # ep_ws shape expected by register_new_endpoint_candidate via ws drain
        q_parts, bt = [], {}
        for k, v in urllib.parse.parse_qsl(pu.query, keep_blank_values=True):
            if W.SKIP_PARAM_KEY_RE.search(k):
                continue
            if k.lower() in W.PAGE_KEY_NAMES and fmt == "html":
                q_parts.append((k, "{PAGE}"))
            else:
                bt[k] = "{PAGE}" if k.lower() in W.PAGE_KEY_NAMES else v
                q_parts.append((k, v))
        if fmt == "html":
            base_u = urllib.parse.urlunparse(pu._replace(query=urllib.parse.urlencode(q_parts), fragment=""))
            method_ws, bt_use = "GET", {}
        else:
            base_u = urllib.parse.urlunparse(pu._replace(query="", fragment="")) if method != "POST" else u
            method_ws, bt_use = method, (it.get("body_template") or bt)
        ep_ws = {
            "list_url": base_u, "method": method_ws, "body_template": bt_use,
            "body_is_json": bool(it.get("body_is_json")), "origin_page_url": u, "format_hint": fmt,
        }
        try:
            res = W.register_new_endpoint_candidate(con, ep_ws, cf, "", "websearch", hb, robots_map, active_list_paths)
        except Exception as e:
            stats["err"] += 1
            out_details.append({"url": u[:90], "err": f"{type(e).__name__}:{str(e)[:80]}"})
            continue
        if res.get("ok"):
            stats["registered_ok"] += 1
            host_counts[h] += 1
            out_details.append({"sk": res.get("new_sk"), "city": cf.get("city_name"), "host": h, "fmt": fmt, "url": base_u[:110]})
        else:
            stats[f"not_ok:{str(res.get('reason') or res.get('status'))[:28]}"] += 1

    y26 = con.execute("SELECT COUNT(*) FROM msg_records WHERE in_clean_candidates=1 AND in_historical=0 AND post_date>='2026-01-01'").fetchone()[0]
    cq = con.execute("SELECT COUNT(*) FROM p95_source_candidates WHERE status='CANDIDATE_QUEUED'").fetchone()[0]
    out = {"wave": wave_tag, "stats": dict(stats), "cand_queued_now": cq, "online_2026_now": y26, "sample_registered": out_details[:40]}
    print("WAVE_RESULT " + json.dumps(out, ensure_ascii=False))
    Path(f"/tmp/ws_reg_result_{wave_tag}.json").write_text(json.dumps(out, ensure_ascii=False, indent=1), encoding="utf-8")
    con.close()


def re_detail(u: str) -> bool:
    import re
    l = u.lower()
    if "/content/post_" in l or "detail?pid=" in l or "detail?id=" in l or "/detail/" in l:
        return True
    if re.search(r"[?&](id|pid)=\d{3,}", l) and not any(k in l for k in ("page", "list")):
        return True
    return False


if __name__ == "__main__":
    main()
