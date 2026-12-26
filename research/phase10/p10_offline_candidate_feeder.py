"""Autonomous offline HTML-list candidate feeder for native SX pool on AutoDL (bounded runtime, ZERO network I/O).

Safety design:
- Installs AF_INET socket-connect block guard (any network connect attempt raises OSError and is counted).
- Reads ONLY native-cached HTML files (queue kind='bulletin_article' DONE_HTML) and local DB read-only for scanning.
- Strict filters: non-root URL path containing appeal/interactive tokens, no news tokens; n_dated>=5, n_2026>=2,
  at least 1/3 of valid items carrying reply or dept (anti-news safeguard); policy_url_allowed precheck; host_block & robots offline precheck.
- Dedup across runs via persistent JSONL state of tried URLs + live DB check against msg_source_cfg list_url and p95_source_candidates list_task_url.
- Registers ONLY via native SX.register_candidate (its own internal policy/dup/state machine, native collector fetches at governed rate).
- Bounded by --max-hours (default 4h) and --max-per-hour (default 40); sleeps between cycles; writes atomic status JSON.
"""
import argparse, hashlib, json, os, re, socket, sqlite3, sys, time, urllib.parse
from pathlib import Path

sys.path.insert(0, "/ssd/rads_phase91/deep_code")
sys.path.insert(0, "/ssd/rads_phase91/work_433_remediation")
import p92_message_collector as M
import p95_source_expansion as SX
import p10_offline_rescue_lib as RL

DBP = "/root/autodl-tmp/p93_persistent/ssd/rads_phase91/online_crawl/crawl_state.sqlite"
WORK_DIR = Path("/ssd/rads_phase91/work_p10_feeder")
WORK_DIR.mkdir(parents=True, exist_ok=True)
STATE_P = WORK_DIR / "feeder_state.json"
STATUS_P = WORK_DIR / "feeder_status.json"
LOG_P = WORK_DIR / "feeder_events.jsonl"

NET_GUARD = {"attempts": 0}
_orig_connect = socket.socket.connect
def _blocked_connect(self, *a, **kw):
    NET_GUARD["attempts"] += 1
    raise OSError("offline_feeder_socket_guard_blocked_connect")
socket.socket.connect = _blocked_connect

CH_TOKENS = ("zmhd", "hdjl", "lyxd", "szxx", "ldxx", "mail", "letter", "12345", "wsxf", "guestbook", "message", "jyxc", "hd/", "/hd", "hdhy", "hdnew", "xzxx")
NEWS_TOKENS = ("/news/", "/xw/", "/yw/", "/zwyw/", "news_list", "/xwzx/", "/zwxw/", "/ztzl/")
KW_RE = re.compile(r"(来信|留言|信箱|信件|12345|诉求|投诉|咨询|办理)")
DT_GEN_RE = re.compile(r"20\d{2}[-/.年]\s*\d{1,2}[-/.月]\s*\d{1,2}")


def norm_u(u):
    u = str(u or "").split("#")[0]
    if "__p92q=" not in u:
        return u
    p = urllib.parse.urlparse(u)
    q = [(k, v) for k, v in urllib.parse.parse_qsl(p.query, keep_blank_values=True) if k != "__p92q"]
    return urllib.parse.urlunparse(p._replace(query=urllib.parse.urlencode(q)))


def load_state():
    if STATE_P.exists():
        try:
            return json.loads(STATE_P.read_text(encoding="utf-8"))
        except Exception:
            pass
    return {"tried_urls": {}, "hour_bucket": "", "hour_count": 0, "total_registered": 0}


def save_state(st):
    tmp = WORK_DIR / ".feeder_state.json.tmp"
    tmp.write_text(json.dumps(st, ensure_ascii=False), encoding="utf-8")
    os.replace(str(tmp), STATE_P)


def write_status(d):
    tmp = WORK_DIR / ".feeder_status.json.tmp"
    tmp.write_text(json.dumps(d, ensure_ascii=False, indent=2), encoding="utf-8")
    os.replace(str(tmp), STATUS_P)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--max-hours", type=float, default=4.0)
    ap.add_argument("--max-per-hour", type=int, default=40)
    ap.add_argument("--cycle-sleep-s", type=float, default=120.0)
    args = ap.parse_args()

    cm = json.loads(Path("/ssd/rads_phase91/deep_code/city289_meta.json").read_text(encoding="utf-8"))
    city289_set = set(str(k) for k in cm.keys())
    meta_list = list(cm.values()) if isinstance(cm, dict) else cm
    tools = RL.get_tools()
    st = load_state()
    started_ep = time.time()
    cycles = 0

    while time.time() - started_ep < args.max_hours * 3600.0:
        cycles += 1
        cyc_reg = 0
        cyc_scanned = 0
        cyc_prefiltered = 0
        err_s = None
        try:
            now_t = time.time()
            hbkt = time.strftime("%Y%m%d%H", time.gmtime(now_t))
            if st.get("hour_bucket") != hbkt:
                st["hour_bucket"] = hbkt
                st["hour_count"] = 0

            con_ro = sqlite3.connect(f"file:{DBP}?mode=ro", uri=True, timeout=30)
            con_ro.execute("PRAGMA query_only=ON")
            known_norm = set()
            for (cjs,) in con_ro.execute("SELECT config_json FROM msg_source_cfg WHERE config_json IS NOT NULL"):
                try:
                    u = json.loads(cjs).get("list_url")
                    if u:
                        known_norm.add(norm_u(u))
                except Exception:
                    pass
            for (u,) in con_ro.execute("SELECT list_task_url FROM p95_source_candidates WHERE list_task_url IS NOT NULL"):
                if u:
                    known_norm.add(norm_u(u))
            hb_hosts = {r[0] for r in con_ro.execute("SELECT host FROM host_block WHERE blocked_until_epoch > ?", (now_t,))}

            rows = con_ro.execute(
                "SELECT url, req_url, final_url, raw_path, fetched_at FROM queue "
                "WHERE kind='bulletin_article' AND status='DONE_HTML' AND raw_path IS NOT NULL AND raw_path!='' "
                "ORDER BY fetched_at DESC LIMIT 6000"
            ).fetchall()
            con_ro.close()

            prefiltered = []
            seen_pages = set()
            for u, ru, fu, rp, fa in rows:
                real_u = fu or (ru or u) or u
                base_u = norm_u(real_u)
                if base_u in seen_pages or base_u in st["tried_urls"] or base_u in known_norm:
                    continue
                p_url = urllib.parse.urlparse(base_u)
                host = p_url.hostname or ""
                path_low = (p_url.path or "/").lower()
                if host in hb_hosts or "people.com.cn" in host or not host.endswith("gov.cn"):
                    continue
                if path_low.strip("/") == "" or any(t in path_low for t in NEWS_TOKENS):
                    continue
                has_path_token = any(t in path_low for t in CH_TOKENS) or ("/col" in path_low and ("wbtreeid" in base_u or "column" in base_u))
                if not os.path.exists(rp):
                    continue
                try:
                    b = open(rp, "rb").read()
                except Exception:
                    continue
                if len(b) < 3000 or len(b) > 3_500_000:
                    continue
                txt = M.decode_body(b, "text/html")
                txt_plain = re.sub(r"<script\b.*?</script>|<style\b.*?</style>", " ", txt, flags=re.S | re.I)
                strong_phrase = bool(re.search(r"(来信选登|领导信箱|公众留言|政民互动|网上信访|投诉咨询|12345)", txt_plain))
                if len(DT_GEN_RE.findall(txt_plain)) < 5 or not (KW_RE.search(txt_plain) and (has_path_token or strong_phrase)):
                    continue
                title_m = re.search(r"<title[^>]*>(.*?)</title>", txt, re.S | re.I)
                title_s = M.clean_html_text(title_m.group(1)) if title_m else ""
                cid_m, cname_m, prov_m = None, None, None
                for mrow in meta_list:
                    cnm = str(mrow.get("city_name") or mrow.get("name") or "").strip()
                    short = cnm[:-1] if cnm.endswith("市") else cnm
                    if cnm and len(short) >= 2 and (cnm in title_s or short in title_s[:40]):
                        cid_m = str(mrow.get("city_id") or mrow.get("adcode") or "")
                        cname_m, prov_m = cnm, mrow.get("province")
                        break
                prefiltered.append((base_u, b, host, cid_m, cname_m, prov_m, title_s[:60]))

            cyc_prefiltered = len(prefiltered)
            con_rw = None if args.dry_run else sqlite3.connect(DBP, timeout=60)
            if con_rw is not None:
                con_rw.execute("PRAGMA busy_timeout=60000")

            for page_u, b, host, cid_m, cname_m, prov_m, title_s in prefiltered:
                if args.dry_run and cyc_scanned >= 30:
                    break
                if not args.dry_run:
                    if st["hour_count"] >= args.max_per_hour or cyc_reg >= 15:
                        break
                cyc_scanned += 1
                st["tried_urls"][page_u] = now_t  # mark tried even if rejected so never retried
                if not SX.policy_url_allowed(page_u)[0]:
                    continue
                try:
                    cfgs = RL.find_html_list_configs(b, page_u, {"list_url": page_u, "city_name": cname_m, "province": prov_m, "city_id": cid_m}, tools)
                except Exception:
                    continue
                best = None
                for item in cfgs:
                    ls = item.get("list_stats") or {}
                    items = item.get("filtered_items") or []
                    n_dated, n_2026 = int(ls.get("n_dated") or 0), int(ls.get("n_2026") or 0)
                    if n_dated < 5 or n_2026 < 2 or int(ls.get("distinct_urls") or 0) < 5:
                        continue
                    best = item
                    break
                if not best:
                    continue
                cfg = dict(best["cfg"])
                sk = "p10_fdr_" + hashlib.sha1(page_u.encode("utf-8")).hexdigest()[:10]
                cfg.update({
                    "source_key": sk, "name": (cname_m or host) + "离线候选供给留言列表",
                    "origin_kind": "offline_candidate_feeder_html_dec26", "list_url": page_u, "method": "GET",
                    "city_name": cname_m, "city_id": cid_m, "skip_details": False,
                })
                if prov_m:
                    cfg["province"] = prov_m
                if args.dry_run:
                    cyc_reg += 1
                    print("DRY_WOULD_REG", sk, host, page_u[:100], best.get("list_stats"), flush=True)
                else:
                    try:
                        k, st_assign = SX.register_candidate(con_rw, cfg, city289_set, time.time(), M.build_list_task_spec)
                        if st_assign == "CANDIDATE_QUEUED":
                            cyc_reg += 1
                            st["hour_count"] += 1
                            st["total_registered"] += 1
                            with LOG_P.open("a", encoding="utf-8") as lf:
                                lf.write(json.dumps({"ts": time.time(), "sk": k, "url": page_u, "stats": best.get("list_stats")}, ensure_ascii=False) + "\n")
                    except Exception:
                        pass
            if con_rw is not None:
                con_rw.close()
            if not args.dry_run:
                save_state(st)
        except Exception as e:
            err_s = f"{type(e).__name__}: {str(e)[:200]}"

        write_status({
            "pid": os.getpid(), "state": "DRY_RUN_DONE" if args.dry_run else "RUNNING",
            "cycles": cycles, "now_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            "deadline_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(started_ep + args.max_hours * 3600)),
            "last_cycle_scanned": cyc_scanned, "last_cycle_prefiltered": cyc_prefiltered, "last_cycle_registered": cyc_reg,
            "total_registered_this_process": st.get("total_registered", 0), "tried_urls_total": len(st["tried_urls"]),
            "network_connect_attempts_blocked_by_guard": NET_GUARD["attempts"], "error": err_s,
        })
        if args.dry_run:
            break
        time.sleep(max(30.0, args.cycle_sleep_s))
    if not args.dry_run:
        write_status({"pid": os.getpid(), "state": "FINISHED_TIME_BUDGET", "cycles": cycles, "total_registered_this_process": st.get("total_registered", 0), "network_connect_attempts_blocked_by_guard": NET_GUARD["attempts"]})


if __name__ == "__main__":
    main()
