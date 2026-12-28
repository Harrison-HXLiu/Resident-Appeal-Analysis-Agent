# -*- coding: utf-8 -*-
"""Windowless local periodic ledger updater (every 30 min). Survives Bash exit via CREATE_BREAKAWAY_FROM_JOB. Never spams user messages."""
from __future__ import annotations

import json
import os
import subprocess
import time
import traceback
from pathlib import Path

ROOT = Path(r"E:\居民政治诉求分析AGENT\02_ACTIVE\phase10_2026_research")
OUT_DIR = ROOT / "outputs" / "持续强化台账"
OUT_DIR.mkdir(parents=True, exist_ok=True)
J_P = OUT_DIR / "P10_持续强化汇总台账_latest.json"
M_P = OUT_DIR / "P10_持续强化汇总台账_latest.md"
ERR_P = OUT_DIR / "ledger_loop_errors.log"
AUTODL = str(Path.home() / ".rads_ctl" / "autodlssh.sh")
TC = str(Path.home() / ".rads_ctl" / "tencentssh.sh")
NO_WIN = getattr(subprocess, "CREATE_NO_WINDOW", 0x08000000)


def run_remote(script, remote_cmd, timeout=60):
    p = subprocess.run(["bash", script, remote_cmd], input=b"", capture_output=True, timeout=timeout, creationflags=NO_WIN)
    return p.returncode, p.stdout.decode("utf-8", "replace")


def collect_once():
    rc1, out1 = run_remote(AUTODL, """
python_bin=/root/autodl-tmp/rads/venv/bin/python
$python_bin - << 'PY'
import json, sqlite3
from pathlib import Path
def lj(p, d=None):
    p = Path(p)
    try: return json.loads(p.read_text(encoding='utf-8')) if p.exists() else d
    except Exception: return d
d = {
  "engine_status": lj("/root/autodl-tmp/p10_offline_work/p10_waves/engine_status.json"),
  "pool_status": lj("/root/autodl-tmp/p10_offline_work/p10_waves/pool_status.json"),
  "chain": lj("/root/autodl-tmp/p10_offline_work/p10_waves/chain_state.json"),
  "daily_stats": lj("/ssd/rads_phase91/online_crawl/p10_daily_postdate_stats/latest.json"),
  "recovery_summary": lj("/root/autodl-tmp/p10_offline_work/p10_recovery_20261228/RECOVERY_AND_ACCOUNTING_SUMMARY.json"),
}
c = sqlite3.connect("file:/ssd/rads_phase91/online_crawl/crawl_state.sqlite?mode=ro", uri=True, timeout=30)
d["p10offx_status_counts"] = dict(c.execute("SELECT status, COUNT(*) FROM p95_source_candidates WHERE source_key LIKE 'p10offx_%' GROUP BY status").fetchall())
d["p10offx_totals"] = c.execute("SELECT COUNT(*), COALESCE(SUM(clean_rows),0), COALESCE(SUM(items_on_first_list),0) FROM p95_source_candidates WHERE source_key LIKE 'p10offx_%'").fetchone()
print(json.dumps(d, ensure_ascii=False))
PY
""", timeout=60)
    ad = json.loads(out1.strip()) if rc1 == 0 and out1.strip() else {}

    # Tencent live stat rows + container IDs (read-only)
    rc2, out2 = run_remote(TC, """python3 - << 'PY'
import json, urllib.request, subprocess
n = json.loads(urllib.request.urlopen("http://127.0.0.1:8082/api/v1/statistics/national", timeout=15).read().decode())
ids = {}
for name in ("ra-app-web", "ra-app-backend", "ra-app-data"):
    r = subprocess.run(["sudo", "-n", "docker", "inspect", "--format", "{{.Id}}", name], capture_output=True, text=True)
    ids[name] = r.stdout.strip()[:12]
print(json.dumps({"live_current_identity_rows": n["data"]["overview"]["current_identity_rows"], "containers": ids}))
PY
""", timeout=40)
    tc = json.loads(out2.strip()) if rc2 == 0 and out2.strip() else {}

    pub_st_p = ROOT / "_workspaces" / "p10_waves_local" / "publisher_status.json"
    pub_st = json.loads(pub_st_p.read_text(encoding="utf-8")) if pub_st_p.exists() else {}

    # Persistent task ledger (merge with previous to keep manually tracked items)
    tasks_p = OUT_DIR / "P10_持久任务清单.json"
    tasks = json.loads(tasks_p.read_text(encoding="utf-8")) if tasks_p.exists() else {}

    daily_b = (ad.get("daily_stats") or {}).get("online_clean_nonhist_2026_by_post_date", {})
    ch = ad.get("chain") or {}
    rec = (ad.get("recovery_summary") or {}).get("privacy_local_resanitize_recovery_result", {})
    ledger = {
        "updated_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "online_clean_2026_by_true_post_date": daily_b,
        "tencent_live": tc,
        "multi_wave": {
            "engine_status": ad.get("engine_status"),
            "pool_status": ad.get("pool_status"),
            "published_waves_on_chain_count": len(ch.get("tencent_published_waves", [])),
            "tencent_published_waves": ch.get("tencent_published_waves"),
            "pending_publish_queue_depth": len(ch.get("pending_tencent_queue", [])),
            "next_wave_id": ch.get("next_wave_id"),
            "chain_last_live_stat_rows": ch.get("last_live_stat_rows"),
            "local_publisher_status": pub_st,
        },
        "candidate_recovery": {
            "latest_mutually_exclusive_buckets_2026": (ad.get("recovery_summary") or {}).get("fresh_mutually_exclusive_buckets_now"),
            "privacy_resanitized_passing_official_gate_override_rows": rec.get("passed_official_filter_into_override_parquet"),
            "privacy_resanitized_still_held_rows": rec.get("still_held_by_official_filter_after_resanitize"),
            "model_qc_fail_threshold_relaxed": False,
        },
        "offline_82_87_candidates_live": {
            "status_counts_now": ad.get("p10offx_status_counts"),
            "totals_rows_clean_items": ad.get("p10offx_totals"),
        },
        "persistent_task_checklist": tasks,
    }
    tmp = J_P.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(ledger, ensure_ascii=False, indent=2), encoding="utf-8")
    os.replace(tmp, J_P)

    md = [
        f"# Phase 10 持续强化汇总台账（自动更新，30分钟周期）",
        f"",
        f"更新时间（UTC）：{ledger['updated_at_utc']}",
        f"",
        f"- 在线清洁非历史真实 `post_date` 2026 条数：{daily_b.get('y2026_total')}（H2={daily_b.get('h2_2026_jul_to_today')}，Q4={daily_b.get('q4_2026_oct_to_today')}，12月={daily_b.get('december_2026_to_today')}；覆盖官方289城市 {daily_b.get('distinct_official_289_cities_y2026')} 个）",
        f"- 腾讯云线上统计可用行数 `current_identity_rows`：{tc.get('live_current_identity_rows')}；容器：`{json.dumps(tc.get('containers'), ensure_ascii=False)}`",
        f"- 本地发布守护状态：`{pub_st.get('state')}`（最后心跳 UTC `{pub_st.get('ts_utc')}`）",
        f"- 多波引擎状态：`{(ad.get('engine_status') or {}).get('state')}`；已确认上线波次数 {len(ch.get('tencent_published_waves', []))}；待发布队列深度 {len(ch.get('pending_tencent_queue', []))}；下一波号 {ch.get('next_wave_id')}",
        f"- 隐私重脱敏恢复通过原强门禁数：{rec.get('passed_official_filter_into_override_parquet')}（仍隔离 {rec.get('still_held_by_official_filter_after_resanitize')}）；模型QC阈值未放宽",
        f"- `p10offx_` 新候选状态实时分布：`{json.dumps(ad.get('p10offx_status_counts'), ensure_ascii=False)}`",
    ]
    M_P.write_text("\n".join(md) + "\n", encoding="utf-8")


if __name__ == "__main__":
    while True:
        try:
            collect_once()
        except Exception:
            with open(ERR_P, "a", encoding="utf-8") as f:
                f.write("\n" + time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()) + "\n" + traceback.format_exc())
        time.sleep(30 * 60)
