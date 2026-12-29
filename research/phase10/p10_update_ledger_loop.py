# -*- coding: utf-8 -*-
"""Windowless local periodic ledger updater (every 30 min, --once supported).

Hardened:
- Single-instance Windows named mutex for loop mode.
- Remote query failure NEVER overwrites last valid ledger JSON/MD (writes ledger_loop_health.json only).
- Explicit per-source query timestamps (AutoDL SQL window, PG query time, 8082 query time, pool/bucket snapshot times).
- Cross-publish-window consistency: Tencent PG increment vs 8082 stat and AutoDL chain last_live_stat_rows vs 8082;
  mismatch triggers an automatic re-query before reporting and flags whether values came from a re-verified second read.
"""
from __future__ import annotations

import base64
import ctypes
import json
import os
import shlex
import subprocess
import time
import traceback
from pathlib import Path

ROOT = Path(r"E:\居民政治诉求分析AGENT\02_ACTIVE\phase10_2026_research")
OUT_DIR = ROOT / "outputs" / "持续强化台账"
OUT_DIR.mkdir(parents=True, exist_ok=True)
J_P = OUT_DIR / "P10_持续强化汇总台账_latest.json"
M_P = OUT_DIR / "P10_持续强化汇总台账_latest.md"
HEALTH_P = OUT_DIR / "ledger_loop_health.json"
ERR_P = OUT_DIR / "ledger_loop_errors.log"
AUTODL = str(Path.home() / ".rads_ctl" / "autodlssh.sh")
TC = str(Path.home() / ".rads_ctl" / "tencentssh.sh")
NO_WIN = getattr(subprocess, "CREATE_NO_WINDOW", 0x08000000)


def atomic_write_json(p: Path, obj):
    tmp = p.with_suffix(p.suffix + ".tmp")
    tmp.write_text(json.dumps(obj, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
    os.replace(tmp, p)


def run_remote(script, remote_cmd, timeout=120):
    p = subprocess.run(["bash", script, remote_cmd], input=b"", capture_output=True, timeout=timeout, creationflags=NO_WIN)
    return p.returncode, p.stdout.decode("utf-8", "replace"), p.stderr.decode("utf-8", "replace")


def record_health(status_str, extra=None):
    prev = {}
    if HEALTH_P.exists():
        try:
            prev = json.loads(HEALTH_P.read_text(encoding="utf-8"))
        except Exception:
            prev = {}
    obj = dict(prev)
    obj.update({"last_attempt_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "last_attempt_status": status_str, **(extra or {})})
    atomic_write_json(HEALTH_P, obj)


def query_autodl():
    auto_py = r'''
import json, subprocess, sqlite3, time
from pathlib import Path
q_start = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
subprocess.run(["/root/autodl-tmp/rads/venv/bin/python", "-s", "/root/autodl-tmp/p10_offline_work/s65_buckets_refined.py"], capture_output=True, timeout=60)
def lj(p, d=None):
    try: return json.loads(Path(p).read_text(encoding="utf-8"))
    except Exception: return d
w = Path("/root/autodl-tmp/p10_offline_work/p10_waves")
off289 = {str(x) for x in __import__("pyarrow.parquet", fromlist=["read_table"]).read_table("/root/autodl-tmp/rads/outputs/phase83/taxonomy_update/full_build_attr_v2/package/statistics/city.parquet", columns=["reporting_city_id"]).to_pandas()["reporting_city_id"]}
con = sqlite3.connect("file:/ssd/rads_phase91/online_crawl/crawl_state.sqlite?mode=ro", uri=True, timeout=60)
today = time.strftime("%Y-%m-%d", time.gmtime(time.time() + 8*3600))
rows = con.execute("SELECT city_id, post_date FROM msg_records WHERE in_clean_candidates=1 AND in_historical=0 AND post_date>='2026-01-01' AND post_date<=?", (today,)).fetchall()
pend_list = con.execute("SELECT COUNT(*) FROM queue WHERE status='PENDING' AND kind='msg_list'").fetchone()[0]
con.close()
cids = {str(r[0]) for r in rows if r[0] is not None}
orch_status = lj("/root/autodl-tmp/p10_offline_work/p10_orchestrator/orchestrator_status.json", {})
c = {
  "auto_query_started_at_utc": q_start,
  "queried_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
  "today_bj": today,
  "native_pending_msg_list_count": pend_list,
  "live_staging_clean_nonhist_2026_incl_already_published_rows": {
    "y2026_total": len(rows),
    "h2": sum(1 for _, p in rows if p >= "2026-07-01"),
    "q4": sum(1 for _, p in rows if p >= "2026-10-01"),
    "dec": sum(1 for _, p in rows if p >= "2026-12-01"),
    "distinct_official_289_cities": len(cids & off289),
  },
  "refined_mutually_exclusive_buckets_fresh": lj("/root/autodl-tmp/p10_offline_work/s65_audit/REFINED_BUCKETS.json"),
  "engine_status": lj(w/"engine_status.json"),
  "pool_status": lj(w/"pool_status.json"),
  "chain": lj(w/"chain_state.json"),
  "orchestrator_status": orch_status,
}
print("AD_JSON" + json.dumps(c, ensure_ascii=False))
'''
    rc1, out1, err1 = run_remote(AUTODL, f"/root/autodl-tmp/rads/venv/bin/python -s -c {shlex.quote(auto_py)}", timeout=150)
    if rc1 != 0 or "AD_JSON" not in out1:
        raise RuntimeError(f"AutoDL query failed rc={rc1}: {err1[-400:]} {out1[-300:]}")
    ad = json.loads(out1.split("AD_JSON", 1)[1].strip().splitlines()[0])
    if not (ad.get("live_staging_clean_nonhist_2026_incl_already_published_rows") or {}).get("y2026_total"):
        raise RuntimeError("AutoDL returned incomplete clean pool snapshot")
    return ad


def query_tencent():
    tc_py = r'''
import json, urllib.request, subprocess, base64, time

def pg_rel_counts():
    sql = "SELECT release_id, COUNT(*) FROM p10_incr.research_identity WHERE release_id LIKE 'p10-incr%' GROUP BY release_id ORDER BY release_id"
    b64 = base64.b64encode(sql.encode()).decode()
    r = subprocess.run(["python3", "/home/ubuntu/rads/p10_deploy/pg_scalar_stdin.py", b64], capture_output=True, text=True, timeout=60)
    if r.returncode != 0:
        raise RuntimeError("pg_scalar failed: " + r.stderr[:200])
    by_rel = {}
    for ln in r.stdout.strip().splitlines():
        if "|" in ln:
            k, v = ln.rsplit("|", 1); by_rel[k.strip()] = int(v)
    return by_rel

def live_stat():
    n = json.loads(urllib.request.urlopen("http://127.0.0.1:8082/api/v1/statistics/national", timeout=15).read().decode())
    return n["data"]["overview"]["current_identity_rows"]

by_rel1 = pg_rel_counts()
pg_queried_utc = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
live1 = live_stat()
live_queried_utc = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
inc1 = sum(by_rel1.values())
reverified = False
reverify_note = "not_needed_first_pair_consistent"
by_rel, live, inc = by_rel1, live1, inc1
if int(live1) != (4558403 + int(inc1)):
    reverified = True
    time.sleep(12)
    by_rel = pg_rel_counts()
    live = live_stat()
    inc = sum(by_rel.values())
    pg_queried_utc2 = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    reverify_note = f"initial_live={live1}_initial_inc={inc1}_crossed_publish_window; requeried_pg_at={pg_queried_utc2}"

ids = {}
for name in ("ra-app-web", "ra-app-backend", "ra-app-data"):
    rr = subprocess.run(["sudo", "-n", "docker", "inspect", "--format", "{{.Id}}", name], capture_output=True, text=True)
    ids[name] = rr.stdout.strip()[:12]
print("TC_JSON" + json.dumps({
    "by_release_id": by_rel, "published_increment_rows_total": inc,
    "live_current_identity_rows": live, "containers": ids,
    "tencent_pg_queried_at_utc": pg_queried_utc, "tencent_8082_queried_at_utc": live_queried_utc,
    "cross_window_reverified_by_second_query": reverified, "cross_window_reverify_note": reverify_note,
}, ensure_ascii=False))
'''
    rc2, out2, err2 = run_remote(TC, f"python3 -c {shlex.quote(tc_py)}", timeout=120)
    if rc2 != 0 or "TC_JSON" not in out2:
        raise RuntimeError(f"Tencent query failed rc={rc2}: {err2[-400:]} {out2[-300:]}")
    tc = json.loads(out2.split("TC_JSON", 1)[1].strip().splitlines()[0])
    if tc.get("published_increment_rows_total") is None or tc.get("live_current_identity_rows") is None:
        raise RuntimeError("Tencent returned null PG or 8082 counts")
    return tc


def collect_once():
    # Failures below raise BEFORE any ledger write, so last good ledger files remain byte-identical.
    ad = query_autodl()
    tc = query_tencent()

    ch = ad.get("chain") or {}
    pool = ad.get("pool_status") or {}
    live_st = ad["live_staging_clean_nonhist_2026_incl_already_published_rows"]
    chain_last_stat = ch.get("last_live_stat_rows")
    pub_inc = tc["published_increment_rows_total"]
    pack_rows = tc["live_current_identity_rows"]
    base_ok = (pack_rows == (4558403 + pub_inc))

    cross_autodl_tc_match = (chain_last_stat is None or int(chain_last_stat) == int(pack_rows))
    cross_recheck_note = "not_needed_chain_matches_8082"
    if not cross_autodl_tc_match:
        # Publish may be in-flight between AutoDL and Tencent queries; re-read chain once after 8s
        time.sleep(8)
        rc_c, out_c, _ = run_remote(AUTODL, "cat /root/autodl-tmp/p10_offline_work/p10_waves/chain_state.json", timeout=40)
        if rc_c == 0:
            ch2 = json.loads(out_c)
            chain_last_stat2 = ch2.get("last_live_stat_rows")
            cross_autodl_tc_match = (chain_last_stat2 is not None and int(chain_last_stat2) == int(pack_rows))
            cross_recheck_note = f"initial_chain_stat={chain_last_stat}_recheck_chain_stat={chain_last_stat2}_8082_stat={pack_rows}"
            chain = ch2
            ch = ch2
            chain_last_stat = chain_last_stat2

    pub_st_p = ROOT / "_workspaces" / "p10_waves_local" / "publisher_status.json"
    pub_st = json.loads(pub_st_p.read_text(encoding="utf-8")) if pub_st_p.exists() else {}
    tasks_p = OUT_DIR / "P10_持久任务清单.json"
    tasks = json.loads(tasks_p.read_text(encoding="utf-8")) if tasks_p.exists() else {}
    rb = ad.get("refined_mutually_exclusive_buckets_fresh") or {}
    es = ad.get("engine_status") or {}
    orch = ad.get("orchestrator_status") or {}

    cross_window_ok = bool(base_ok and cross_autodl_tc_match)
    ledger = {
        "updated_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "source_query_timestamps": {
            "autodl_sql_query_window_utc": [ad.get("auto_query_started_at_utc"), ad.get("queried_at_utc")],
            "tencent_pg_queried_at_utc": tc.get("tencent_pg_queried_at_utc"),
            "tencent_8082_queried_at_utc": tc.get("tencent_8082_queried_at_utc"),
            "engine_pool_snapshot_utc": pool.get("at_utc"),
            "engine_status_ts_utc": es.get("ts_utc"),
            "refined_buckets_snapshot_utc": rb.get("snapshot_utc"),
            "local_publisher_heartbeat_utc": pub_st.get("ts_utc"),
            "orchestrator_heartbeat_utc": orch.get("heartbeat_utc"),
        },
        "cross_publish_window_checks": {
            "pg_increment_plus_base_equals_8082": base_ok,
            "chain_last_live_stat_equals_8082_after_recheck": cross_autodl_tc_match,
            "cross_window_consistency_ok": cross_window_ok,
            "tencent_reverified_by_second_query": tc.get("cross_window_reverified_by_second_query"),
            "tencent_reverify_note": tc.get("cross_window_reverify_note"),
            "autodl_tc_recheck_note": cross_recheck_note,
        },
        "auto_data_queried_at_utc": ad.get("queried_at_utc"),
        "native_pending_msg_list_count": ad.get("native_pending_msg_list_count"),
        "caliber_definitions": {
            "tencent_published_2026_increment_rows": "腾讯云隔离增量克隆表 p10_incr.research_identity 中 release_id LIKE 'p10-incr%' 的真实上线增量行数（实时PG对账）",
            "tencent_package_stat_rows": "线上8082 current_identity_rows 发布包统计可用总行数（应等于基线4,558,403 + 累计上线增量）",
            "live_staging_pool_clean_nonhist_2026": "AutoDL在线暂存库 msg_records 中 in_clean_candidates=1 且 in_historical=0 且 post_date在2026内的行数（包含仍在暂存库里的已上线批次行，不等于未上线余量，也不同于腾讯上线行）",
            "fresh_unpublished_mature_pool": "pool_status.fresh_ds_ok_official_289_unselected 未入波且通过全部门禁的成熟新鲜候选数",
        },
        "tencent_published_2026_increment_rows": pub_inc,
        "tencent_published_by_release_id": tc.get("by_release_id"),
        "tencent_package_stat_rows_current_identity_rows": pack_rows,
        "tencent_baseline_4558403_plus_increment_check": base_ok,
        "tencent_containers": tc.get("containers"),
        "live_staging_pool_clean_nonhist_2026": live_st,
        "fresh_unpublished_mature_pool_count": pool.get("fresh_ds_ok_official_289_unselected"),
        "fresh_unpublished_pool_snapshot_utc": pool.get("at_utc"),
        "refined_mutually_exclusive_buckets_now": rb,
        "multi_wave": {
            "engine_status": es,
            "published_wave_ids_on_chain": [w.get("wave_id") if isinstance(w, dict) else w for w in (ch.get("tencent_published_waves") or [])],
            "pending_publish_queue_depth": len(ch.get("pending_tencent_queue") or []),
            "next_wave_id": ch.get("next_wave_id"),
            "chain_last_live_stat_rows": ch.get("last_live_stat_rows"),
            "local_publisher_status": pub_st,
        },
        "autonomous_orchestrator_summary": {
            "heartbeat_utc": orch.get("heartbeat_utc"), "mode": orch.get("mode"), "cycle_count": orch.get("cycle_count"),
            "counts_by_state": orch.get("counts_by_state"), "running_tasks": orch.get("running_tasks"),
            "recent_completed": (orch.get("recent_completed") or [])[:8],
            "metrics_last": orch.get("metrics_last"),
        },
        "persistent_task_checklist": tasks,
    }

    md = [
        "# Phase 10 持续强化汇总台账（30分钟自动更新，各源时点与跨窗口核验已分列）",
        "",
        f"台账生成 UTC：{ledger['updated_at_utc']} ｜ 跨窗口一致性核验通过：`{cross_window_ok}`",
        f"分源查询时点：`{json.dumps(ledger['source_query_timestamps'], ensure_ascii=False)}`",
        "",
        "## 一、四个严格区分的口径（不可混写）",
        f"- **腾讯云累计真实上线 2026 增量（PG `release_id` 对账）**：**{pub_inc}** 行（各批：`{json.dumps(ledger.get('tencent_published_by_release_id'), ensure_ascii=False)}`）",
        f"- **线上发布包统计可用总行 `current_identity_rows`**：**{pack_rows}**（基线 4,558,403 + 上线增量精确相等 = `{base_ok}`；跨窗口二次重查：`{tc.get('cross_window_reverified_by_second_query')}`）",
        f"- **在线暂存池清洁非历史 2026（含仍留在暂存库中的已上线行）**：**{live_st.get('y2026_total')}**（H2={live_st.get('h2')}，Q4={live_st.get('q4')}，12月={live_st.get('dec')}；覆盖官方 289 城市 **{live_st.get('distinct_official_289_cities')}** 个）",
        f"- **未入波新鲜成熟候选余量（引擎池口径）**：**{ledger.get('fresh_unpublished_mature_pool_count')}**（池快照 UTC `{ledger.get('fresh_unpublished_pool_snapshot_utc')}`）",
        "",
        "## 二、总控进程与自动执行摘要",
        f"- 总控心跳 UTC `{orch.get('heartbeat_utc')}`，模式 `{orch.get('mode')}`，已完成调度周期 `{orch.get('cycle_count')}`，任务状态分布：`{json.dumps(orch.get('counts_by_state') or {}, ensure_ascii=False)}`",
        f"- 正在执行：`{json.dumps(orch.get('running_tasks') or [], ensure_ascii=False)}`",
        "",
        "## 三、服务与队列运行状态",
        f"- 腾讯云容器：`{json.dumps(ledger.get('tencent_containers'), ensure_ascii=False)}`（Web/后端未动）",
        f"- 本地发布守护：`{pub_st.get('state')}`，心跳 UTC `{pub_st.get('ts_utc')}`；原生列表 PENDING 任务 `{ad.get('native_pending_msg_list_count')}`",
        f"- 多波引擎状态：`{es.get('state')}`；链确认波次 `{ledger['multi_wave']['published_wave_ids_on_chain']}`；待发布队列 {ledger['multi_wave']['pending_publish_queue_depth']}；下一波号 {ledger['multi_wave']['next_wave_id']}",
        f"- 最新互斥分账：`{json.dumps(rb.get('buckets'), ensure_ascii=False)}`（桶9粗去重 `{rb.get('bucket9_distinct_fresh_norm_bodies_after_dedupe')}`；桶9为粗口径未过引擎全门禁，与上方引擎余量分开定义）",
    ]

    # Commit both files only after full successful computation
    atomic_write_json(J_P, ledger)
    tmp_m = M_P.with_suffix(".md.tmp")
    tmp_m.write_text("\n".join(md) + "\n", encoding="utf-8")
    os.replace(tmp_m, M_P)
    record_health("LAST_ATTEMPT_SUCCEEDED_LEDGER_UPDATED", {"last_good_ledger_written_at_utc": ledger["updated_at_utc"], "cross_window_ok": cross_window_ok})


if __name__ == "__main__":
    import sys
    if "--once" in sys.argv:
        try:
            collect_once()
            print("LEDGER_ONCE_UPDATED_OK")
        except Exception as e:
            record_health("LAST_ATTEMPT_FAILED_LAST_GOOD_LEDGER_PRESERVED", {"error": f"{type(e).__name__}: {str(e)[:400]}"})
            with open(ERR_P, "a", encoding="utf-8") as f:
                f.write("\n" + time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()) + "\n" + traceback.format_exc())
            print("LEDGER_ONCE_FAILED_PRESERVED_PREVIOUS")
            sys.exit(1)
    else:
        mh = ctypes.windll.kernel32.CreateMutexW(None, False, "Local\\RADS_P10_LedgerLoop_Mutex_v2")
        if ctypes.windll.kernel32.GetLastError() == 183:
            print("LEDGER_LOOP_MUTEX_ALREADY_HELD")
            sys.exit(0)
        while True:
            try:
                collect_once()
            except Exception as e:
                record_health("LAST_ATTEMPT_FAILED_LAST_GOOD_LEDGER_PRESERVED", {"error": f"{type(e).__name__}: {str(e)[:400]}"})
                with open(ERR_P, "a", encoding="utf-8") as f:
                    f.write("\n" + time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()) + "\n" + traceback.format_exc())
            time.sleep(30 * 60)
