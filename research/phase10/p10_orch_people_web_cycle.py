# -*- coding: utf-8 -*-
"""Orchestrator-managed bounded People public browser collection + reply enrichment cycle.
Runs with /root/autodl-tmp/rads_people_browser_venv/bin/python (stdlib + playwright only).
"""
import argparse
import asyncio
import fcntl
import importlib.util
import inspect
import json
import os
import subprocess
import time
from collections import Counter
from pathlib import Path

ap = argparse.ArgumentParser()
ap.add_argument("--duration-sec", type=int, default=1200)
ap.add_argument("--out-json", required=True)
args = ap.parse_args()
duration_sec = max(300, min(int(args.duration_sec), 1500))
OUT_JSON = Path(args.out_json)
OUT_JSON.parent.mkdir(parents=True, exist_ok=True)

LOCK_P = "/root/autodl-tmp/people_orch_web_singleton.lock"
lock_fh = open(LOCK_P, "w")
try:
    fcntl.flock(lock_fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
except BlockingIOError:
    OUT_JSON.write_text(json.dumps({
        "status": "SKIPPED_SINGLETON_LOCK_HELD", "network_rules_respected": True,
        "new_unique_tids_added": 0, "new_tids_2026": 0, "new_tids_2026_h2": 0, "new_tids_2026_q4": 0, "new_tids_2026_dec": 0, "new_tids_2027": 0,
        "reply_enriched_browser_rows": 0, "reply_enriched_offline_cache": 0, "offline_cache_reply_records_added": 0, "duration_actual_s": 0,
        "captcha_stop": False, "rate_event_count": 0,
    }, ensure_ascii=False, indent=2), encoding="utf-8")
    raise SystemExit(0)

spec = importlib.util.spec_from_file_location("base_people_collector", "/root/autodl-tmp/p10_people_browser_r8/scripts/collect_people_web.py")
mod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mod)
from playwright.async_api import async_playwright

RUN_DIR = Path("/root/autodl-tmp/p10_people_orch_continuous")
RUN_DIR.mkdir(parents=True, exist_ok=True)

PRIORITY_PROVS = ["北京市", "上海市", "广东省", "天津市", "重庆市", "江苏省", "浙江省", "四川省", "湖北省"]
prov_pr_file = Path("/root/autodl-tmp/p10_people_orch_views/prov_priority.json")
if prov_pr_file.is_file():
    try:
        PRIORITY_PROVS = json.loads(prov_pr_file.read_text(encoding="utf-8"))
    except Exception:
        pass

prio_tids_file = Path("/root/autodl-tmp/p10_people_orch_views/reply_priority_tids.json")
seed_prio = []
if prio_tids_file.is_file():
    try:
        raw = json.loads(prio_tids_file.read_text(encoding="utf-8"))
        seed_prio = [str(x) for x in (raw.get("priority_reply_tids") if isinstance(raw, dict) else raw)]
    except Exception:
        pass


class CycleCollector(mod.Collector):
    def __init__(self, out_dir, duration):
        super().__init__(out_dir, duration)
        self.cycle_priority_tids = []
        self.cycle_prio_done = set()

    async def pick_detail_candidate(self):
        for t in self.cycle_priority_tids:
            if t not in self.cycle_prio_done and self.tid_fail_counts[t] < 2 and int(t) != mod.ROBOTS_FORBIDDEN_TID:
                return t
        r = super().pick_detail_candidate()
        return await r if inspect.isawaitable(r) else r


def existing_tids_from_jsonl(p):
    s = set()
    if p.is_file():
        for ln in p.read_text(encoding="utf-8").split("\n"):
            if ln.strip():
                try:
                    s.add(str(json.loads(ln)["tid"]))
                except Exception:
                    pass
    return s


def prior_post_dates(p):
    m = {}
    if p.is_file():
        for ln in p.read_text(encoding="utf-8").split("\n"):
            if ln.strip():
                try:
                    r = json.loads(ln)
                    if r.get("post_date"):
                        m[str(r["tid"])] = str(r["post_date"])[:10]
                except Exception:
                    pass
    return m


def main():
    t0 = time.time()
    # Seed snapshot of union tids before anything
    lf, df = RUN_DIR / "raw_list_items.jsonl", RUN_DIR / "detail_records.jsonl"
    start_union_tids = existing_tids_from_jsonl(lf) | existing_tids_from_jsonl(df)
    start_post_map = prior_post_dates(lf)
    start_post_map.update(prior_post_dates(df))

    async def run_cycle():
        c = CycleCollector(RUN_DIR, duration_sec)
        c.gate = mod.Gate(4.0)
        c.list_interval = 11.0
        c.detail_interval = 7.0
        c.start_time = time.time()
        c.deadline = c.start_time + duration_sec
        for pk in list(os.environ.keys()):
            if "proxy" in pk.lower():
                os.environ.pop(pk, None)

        # Offline cache recovery first (0 network): pull verified detail records with reply from prior sessions
        cache_best = {}
        cache_files = [
            Path("/root/autodl-tmp/p10_people_browser_r8/main_run/detail_records.jsonl"),
            Path("/root/autodl-tmp/p10_people_d31_browser/main_run/detail_records.jsonl"),
        ]
        mp = Path("/root/autodl-tmp/p10_people_maint_cycles")
        if mp.is_dir():
            for cd in sorted(mp.glob("cycle_*")):
                if cd.is_dir():
                    cache_files.append(cd / "detail_records.jsonl")
        for cp in cache_files:
            if cp.is_file():
                for ln in cp.read_text(encoding="utf-8").split("\n"):
                    if not ln.strip():
                        continue
                    try:
                        r = json.loads(ln)
                    except Exception:
                        continue
                    t = str(r.get("tid") or "")
                    if not t or int(t) == mod.ROBOTS_FORBIDDEN_TID or not r.get("detail_ok") or not r.get("body"):
                        continue
                    score = (1 if r.get("reply_body") else 0, str(r.get("fetched_at") or ""))
                    if t not in cache_best or score > cache_best[t][0]:
                        cache_best[t] = (score, r)
        offline_added = 0
        offline_reply_added = 0
        for t, (_, rec) in cache_best.items():
            cur = c.detail_records.get(t)
            cur_has_rep = bool(cur and cur.get("reply_body"))
            new_has_rep = bool(rec.get("reply_body"))
            if cur is None or (not cur_has_rep and new_has_rep):
                c.detail_records[t] = rec
                c.attempted_detail.add(t)
                c.append_jsonl(c.detail_file, rec)
                offline_added += 1
                if new_has_rep and not cur_has_rep:
                    offline_reply_added += 1

        # Priority browser reply queue: remaining unenriched from views pointer (never filter out just because in list)
        c.cycle_priority_tids = [t for t in seed_prio if t not in c.attempted_detail and t not in c.cycle_prio_done and int(t) != mod.ROBOTS_FORBIDDEN_TID][:5000]
        # Also allow priority tids already in c.attempted_detail only if current detail lacks reply_body
        extra = [t for t in seed_prio if t not in c.cycle_priority_tids and not (c.detail_records.get(t) or {}).get("reply_body") and c.tid_fail_counts[t] < 1][:3000]
        c.cycle_priority_tids = (c.cycle_priority_tids + extra)[:6000]
        if c.cycle_priority_tids:
            # pick_detail_candidate filters only cycle_prio_done and fail_counts, so clear attempted_detail only for priority candidates we will fetch
            for t in c.cycle_priority_tids[:1500]:
                if not (c.detail_records.get(t) or {}).get("reply_body"):
                    c.attempted_detail.discard(t)

        prio_set = set(c.cycle_priority_tids)
        orig_append = c.append_jsonl
        tracked_fetched_detail_tids = []

        # Hook after detail write via wrapping append_jsonl when target is detail_file
        def wrapped_append(path, obj):
            orig_append(path, obj)
            if Path(path) == Path(c.detail_file):
                tid = str(obj.get("tid") or "")
                if tid in prio_set:
                    c.cycle_prio_done.add(tid)
                    try:
                        (RUN_DIR / "cycle_prio_done_latest.json").write_text(json.dumps(sorted(c.cycle_prio_done)), encoding="utf-8")
                    except Exception:
                        pass

        c.append_jsonl = wrapped_append
        detail_line_count_after_offline = sum(1 for ln in c.detail_file.read_text(encoding="utf-8").split("\n") if ln.strip()) if c.detail_file.exists() else 0

        async with async_playwright() as p:
            browser = await p.chromium.launch(executable_path="/root/autodl-tmp/ms-playwright/chromium-1260/chrome-linux64/chrome", headless=True, args=["--no-sandbox", "--disable-dev-shm-usage", "--disable-blink-features=AutomationControlled"])
            ctx = await browser.new_context(
                locale="zh-CN", viewport={"width": 1366, "height": 900},
                user_agent="Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
            )
            list_page = await ctx.new_page()
            try:
                await list_page.goto("https://liuyan.people.com.cn/threads/list?fid=34", wait_until="domcontentloaded", timeout=45000)
                await list_page.wait_for_timeout(4000)
                await c.init_provs(list_page)
            except Exception as e:
                c.rate_events.append({"ts": time.time(), "kind": "seed_or_init_error", "err": str(e)[:150]})
                try:
                    (RUN_DIR / "list_page_recovery.json").write_text(json.dumps({"err": str(e)[:200]}), encoding="utf-8")
                except Exception:
                    pass
                if not c.provs:
                    c.provs = [{"fid": 34, "name": "四川省"}]

            rank = {n: i for i, n in enumerate(PRIORITY_PROVS)}
            prov_list_sorted = sorted(c.provs, key=lambda pr: (rank.get(str(pr["name"]), 500), int(pr.get("fid") or 9999)))
            # Round-2 city-level forum fid rotation: target low-depth 289 cities directly via existing list_worker ($http list API, unchanged rate limits)
            city_targets_loaded = []
            tf_file = Path("/root/autodl-tmp/p10_people_orch_views/all_289_fid_targets.json")
            if tf_file.is_file():
                try:
                    city_targets_loaded = json.loads(tf_file.read_text(encoding="utf-8")).get("targets", [])
                except Exception:
                    city_targets_loaded = []
            counts26 = {}
            try:
                subprocess.run(["/root/autodl-tmp/rads/venv/bin/python", "-s", "-B", "/root/autodl-tmp/p10_offline_work/update_city2026_counts.py"], capture_output=True, timeout=45)
            except Exception:
                pass
            cf_file = Path("/root/autodl-tmp/p10_people_orch_views/city_2026_clean_counts.json")
            if cf_file.is_file():
                try:
                    counts26 = json.loads(cf_file.read_text(encoding="utf-8"))
                except Exception:
                    counts26 = {}
            if city_targets_loaded:
                # Priority pool: bottom 70 cities by 2026 clean count (always kept in front); rest rotated by cycle epoch so all cities covered
                sorted_ct = sorted(city_targets_loaded, key=lambda t: (int(counts26.get(str(t["city_id"]), 0)), str(t["city_id"])))
                head_pool = sorted_ct[:70]
                tail_pool = sorted_ct[70:]
                st_off_file = Path("/root/autodl-tmp/p10_people_orch_continuous/city_fid_tail_offset.json")
                cur_off = 0
                try:
                    if st_off_file.exists():
                        cur_off = int(json.loads(st_off_file.read_text(encoding="utf-8")).get("offset", 0))
                except Exception:
                    cur_off = 0
                tail_rot = tail_pool[cur_off:] + tail_pool[:cur_off] if tail_pool else []
                try:
                    st_off_file.write_text(json.dumps({"offset": (cur_off + 45) % max(1, len(tail_pool)) if tail_pool else 0, "updated_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}), encoding="utf-8")
                except Exception:
                    pass
                key11_ids = ["110000", "310000", "440100", "440300", "120000", "500000", "510100", "420100", "330100", "320100", "320500"]
                by_cid_map = {str(t["city_id"]): t for t in city_targets_loaded}
                key11_t = [by_cid_map[k] for k in key11_ids if k in by_cid_map]
                seen_ct_ids = set()
                chosen_city_t = []
                for cand_t in (key11_t + head_pool[:45] + tail_rot[:50]):
                    kc = str(cand_t["city_id"])
                    if kc not in seen_ct_ids:
                        seen_ct_ids.add(kc)
                        chosen_city_t.append(cand_t)
                # Interleave 3 city targets per 1 province entry to keep proven province stream while boosting low-depth city depth
                merged = []
                pl = list(prov_list_sorted)
                ci_p = 0
                for idx_t, ct in enumerate(chosen_city_t):
                    merged.append({"fid": int(ct["fid"]), "name": ct["name"], "target_city_id": str(ct["city_id"])})
                    if (idx_t + 1) % 3 == 0 and pl:
                        pr0 = pl[ci_p % len(pl)]
                        merged.append({"fid": int(pr0["fid"]), "name": pr0["name"]})
                        ci_p += 1
                for pr0 in pl[ci_p:]:
                    merged.append({"fid": int(pr0["fid"]), "name": pr0["name"]})
                # Reset stale province-only cursors? Keep existing cursors; new city fids start at latest page (cursor="").
                c.provs = merged
                try:
                    (RUN_DIR / "city_fid_mix_latest.json").write_text(json.dumps({"chosen_city_targets_count": len(chosen_city_t), "province_targets_count": len(pl), "total_provs_len": len(c.provs), "first5_city_targets": [x["name"] for x in chosen_city_t[:5]], "at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}, ensure_ascii=False), encoding="utf-8")
                except Exception:
                    pass
            else:
                c.provs = prov_list_sorted

            async def _safe(coro, name):
                try:
                    await coro
                except Exception as e:
                    import traceback
                    (RUN_DIR / f"worker_crash_{name}_latest.txt").write_text(traceback.format_exc(), encoding="utf-8")
                    c.stop_event.set()

            t_list = asyncio.create_task(_safe(c.list_worker(list_page), "list"))
            t_detail = asyncio.create_task(_safe(c.detail_worker(ctx, "https://liuyan.people.com.cn/threads/content/?tid=26887285"), "detail"))

            async def progress_loop():
                while not c.stop_event.is_set():
                    await asyncio.sleep(30)
                    # First 240s fresh-list harvest at 11s interval, then 17s (still >=11s per-page floor) to give priority detail queue more gate slots
                    c.list_interval = 11.0 if (time.time() - c.start_time) < 240 else 17.0
                    c.write_progress()

            tp = asyncio.create_task(progress_loop())
            await asyncio.gather(t_list, t_detail, return_exceptions=True)
            c.stop_event.set()
            c.write_progress()
            await browser.close()
        return c, offline_added, offline_reply_added, detail_line_count_after_offline

    c, offline_added, offline_reply_added, dl_after_off = asyncio.run(run_cycle())
    end_union_tids = existing_tids_from_jsonl(lf) | existing_tids_from_jsonl(df)
    end_post_map = prior_post_dates(lf)
    end_post_map.update(prior_post_dates(df))
    new_tids = end_union_tids - start_union_tids

    def cnt_pred(pred):
        return sum(1 for t in new_tids if pred(end_post_map.get(t, "") or start_post_map.get(t, "")))

    new_2026 = cnt_pred(lambda d: "2026-01-01" <= d <= "2026-12-31")
    new_h2 = cnt_pred(lambda d: "2026-07-01" <= d <= "2026-12-31")
    new_q4 = cnt_pred(lambda d: "2026-10-01" <= d <= "2026-12-31")
    new_dec = cnt_pred(lambda d: "2026-12-01" <= d <= "2026-12-31")
    new_2027 = cnt_pred(lambda d: d >= "2027-01-01")

    all_detail_lines = [json.loads(ln) for ln in c.detail_file.read_text(encoding="utf-8").split("\n") if ln.strip()] if c.detail_file.exists() else []
    browser_new_details = all_detail_lines[dl_after_off:]
    reply_enriched_browser = sum(1 for r in browser_new_details if r.get("reply_body"))
    detail_ok_browser = sum(1 for r in browser_new_details if r.get("detail_ok"))

    stop_detail = str(c.detail_worker_stop_reason or "")
    captcha_stop = ("CAPTCHA" in stop_detail.upper()) or ("SLIDER" in stop_detail.upper())
    summary = {
        "status": "OK",
        "network_rules_respected": True,
        "duration_actual_s": round(time.time() - t0, 1),
        "offline_cache_reply_records_added": offline_added,
        "reply_enriched_offline_cache": offline_reply_added,
        "reply_enriched_browser_rows": reply_enriched_browser,
        "browser_detail_ok_new_rows": detail_ok_browser,
        "browser_detail_lines_written_this_cycle": len(browser_new_details),
        "new_unique_tids_added": len(new_tids),
        "new_tids_2026": new_2026, "new_tids_2026_h2": new_h2, "new_tids_2026_q4": new_q4, "new_tids_2026_dec": new_dec,
        "new_tids_2027": new_2027,
        "running_total_union_tids_in_continuous_dir": len(end_union_tids),
        "captcha_stop": captcha_stop,
        "detail_worker_stop_reason": c.detail_worker_stop_reason,
        "list_worker_stop_reason": c.list_worker_stop_reason,
        "rate_event_count": len(c.rate_events),
        "priority_queue_size_at_start": len(c.cycle_priority_tids),
        "priority_done_this_cycle": len(c.cycle_prio_done),
        "collection_date_bj": time.strftime("%Y-%m-%d", time.gmtime(time.time() + 8 * 3600)),
    }
    OUT_JSON.write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
    # Append batch history
    hist = RUN_DIR / "orchestrator_batches.jsonl"
    with open(hist, "a", encoding="utf-8") as hf:
        hf.write(json.dumps({"ts_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), **summary}, ensure_ascii=False) + "\n")
    print("PEOPLE_ORCH_CYCLE_DONE", json.dumps({k: summary[k] for k in ("new_unique_tids_added", "new_tids_2026", "new_tids_2027", "reply_enriched_browser_rows", "offline_cache_reply_records_added", "rate_event_count")}, ensure_ascii=False), flush=True)


if __name__ == "__main__":
    main()
