# -*- coding: utf-8 -*-
"""Compute frozen single-transaction online clean non-hist 2026 concentration, composition & sensitivity.

Writes:
- data_ref/online_2026_representativeness_latest.json (mirrored read-only into staging for report 1 & report 2)
- outputs/持续强化台账/新增样本集中度与代表性敏感性分析_<date>.json
"""
from __future__ import annotations

import base64
import json
import subprocess
import time
from pathlib import Path

NO_WIN = getattr(subprocess, "CREATE_NO_WINDOW", 0x08000000)

REMOTE_CODE = r'''
import sqlite3, json, time, collections
from pathlib import Path
import pyarrow.parquet as pq
import pandas as pd

off289 = {str(x) for x in pq.read_table("/root/autodl-tmp/rads/outputs/phase83/taxonomy_update/full_build_attr_v2/package/statistics/city.parquet", columns=["reporting_city_id"]).to_pandas()["reporting_city_id"]}
tax = json.loads(Path("/root/autodl-tmp/p93_persistent/phase9_final_snapshot_20261223T181727Z/phase10_input/taxonomy_active_labels.json").read_text(encoding="utf-8"))
l1_names = tax["l1_names"]

con = sqlite3.connect("file:/ssd/rads_phase91/online_crawl/crawl_state.sqlite?mode=ro", uri=True, timeout=60)
con.execute("PRAGMA query_only=ON")
con.execute("BEGIN")
q_start = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
rows = con.execute("SELECT city_id, city_name, post_date, msg_source_key, has_reply FROM msg_records WHERE in_clean_candidates=1 AND in_historical=0 AND post_date>='2026-01-01' AND post_date<='2026-12-29'").fetchall()
con.commit()

total_all = len(rows)
in289_rows = [r for r in rows if str(r[0]) in off289]
out289_rows = [r for r in rows if str(r[0]) not in off289]
n_in289 = len(in289_rows)
n_out289 = len(out289_rows)
city_cnt = collections.Counter(str(r[0]) for r in in289_rows)
city_names = {str(r[0]): (r[1] or str(r[0])) for r in in289_rows}
ranked = sorted(city_cnt.items(), key=lambda kv: (-kv[1], kv[0]))

def top_k(k):
    s = sum(v for _, v in ranked[:k])
    return {"cities": [{"city_id": c, "city_name": city_names.get(c, c), "rows": n} for c, n in ranked[:k]],
            "sum_rows": s, "share_of_in289_pct": round(100.0*s/max(1, n_in289), 2), "share_of_all_pool_pct": round(100.0*s/max(1, total_all), 2)}

src_cnt = collections.Counter(str(r[3]) for r in in289_rows)
src_top10 = []
for s, n in src_cnt.most_common(10):
    sub_c = collections.Counter(str(r[0]) for r in in289_rows if str(r[3]) == s)
    mc = sub_c.most_common(1)[0][0]
    src_top10.append({"source_key": s, "rows": n, "share_of_in289_pct": round(100.0*n/max(1, n_in289), 2), "main_city_id": mc, "main_city_name": city_names.get(mc, mc)})

src_cr5 = round(100.0 * sum(n for _, n in src_cnt.most_common(5)) / max(1, n_in289), 2)
src_hhi = round(sum((n/max(1, n_in289))**2 for n in src_cnt.values()), 4)

# Top source pair concentration on in-289 pool
top2_src_share = round(100.0 * sum(n for _, n in src_cnt.most_common(2)) / max(1, n_in289), 2)

# Labeled published increments leave-out sensitivity
ch = json.loads(Path("/root/autodl-tmp/p10_offline_work/p10_waves/chain_state.json").read_text())
pub_rows = []
for w in ch.get("tencent_published_waves", []):
    df = pd.read_parquet(w["published_rows_parquet"], columns=["city_id", "l1_id"])
    pub_rows.extend([(str(r["city_id"]), str(r["l1_id"])) for _, r in df.iterrows()])
pub_cities_cnt = collections.Counter(c for c, _ in pub_rows)
pub_top_cities = [c for c, _ in pub_cities_cnt.most_common(10)]

def l1_shares(rows_in, excl):
    sub = [l1 for c, l1 in rows_in if c not in excl]
    c = collections.Counter(sub)
    tot = max(1, len(sub))
    return len(sub), {k: round(100.0*v/tot, 2) for k, v in c.items()}

base_n, base_l1 = l1_shares(pub_rows, set())
sens_l1 = []
for label, ex in [("剔除上线增量中Top1城市", set(pub_top_cities[:1])), ("剔除上线增量中Top2城市", set(pub_top_cities[:2])), ("剔除上线增量中Top5城市", set(pub_top_cities[:5]))]:
    n_sub, l1_sub = l1_shares(pub_rows, ex)
    all_k = sorted(set(base_l1) | set(l1_sub))
    max_d = max(abs(l1_sub.get(k, 0.0) - base_l1.get(k, 0.0)) for k in all_k) if all_k else 0.0
    rb = {k: i+1 for i, (k, v) in enumerate(sorted(base_l1.items(), key=lambda kv: (-kv[1], kv[0])))}
    rs = {k: i+1 for i, (k, v) in enumerate(sorted(l1_sub.items(), key=lambda kv: (-kv[1], kv[0])))}
    mrs = max(abs(rb.get(k, 99) - rs.get(k, 99)) for k in all_k)
    td = sorted(((k, l1_names.get(k, k), round(l1_sub.get(k, 0.0) - base_l1.get(k, 0.0), 2)) for k in all_k), key=lambda x: -abs(x[2]))[:3]
    sens_l1.append({"scenario": label, "remaining_rows": n_sub, "max_l1_share_abs_change_pp": round(max_d, 2), "max_l1_rank_shift": mrs, "top3_changed_l1_with_names_and_pp_delta": td})

# 9-row reconciliation (from clean trace file if present else compute count)
vals = sorted([city_cnt.get(c, 0) for c in off289])
n289 = len(vals)
s_all = sum(vals)
cum = sum((i + 1) * v for i, v in enumerate(vals))
gini_289 = round((2 * cum) / (n289 * max(1, s_all)) - (n289 + 1) / n289, 4) if s_all > 0 else 0.0

out = {
    "snapshot_query_started_at_utc": q_start,
    "snapshot_transaction_consistent_read": True,
    "l1_names": l1_names,
    "pool_total_clean_2026_all_cities": total_all,
    "pool_in_official_289_rows": n_in289,
    "pool_outside_official_289_rows": n_out289,
    "cities_covered_in_official_289": len(city_cnt),
    "cities_zero_in_official_289": 289 - len(city_cnt),
    "official_289_city_coverage_rate_pct": round(100.0 * len(city_cnt) / 289.0, 2),
    "gini_of_289_city_online_2026_including_zeros": gini_289,
    "top1": top_k(1), "top2": top_k(2), "top5": top_k(5), "top10": top_k(10),
    "monthly_distribution_in_official_289": {m: sum(1 for r in in289_rows if str(r[2])[:7] == m) for m in sorted({str(r[2])[:7] for r in in289_rows})},
    "in289_source_composition": {"distinct_sources": len(src_cnt), "top10_sources": src_top10, "top5_source_cr5_pct": src_cr5, "top2_source_share_pct": top2_src_share, "source_hhi": src_hhi},
    "in289_reply_body_rate_pct": round(100.0 * sum(1 for r in in289_rows if int(r[4] or 0) == 1) / max(1, n_in289), 2),
    "published_labeled_sensitivity_leave_out_top_cities": {
        "basis": "链上全部已上线批次发布parquet（带l1_id模型标签，AI标签非人工金标），按发布记录city_id剔除头部城市重算L1占比",
        "baseline_published_rows_labeled": base_n, "scenarios": sens_l1,
    },
}
print("CONC_OUT_B64 " + __import__("base64").b64encode(json.dumps(out, ensure_ascii=False).encode("utf-8")).decode())
'''


def build_snapshot(work_root: str | Path) -> dict:
    root = Path(work_root)
    ssh = str(Path.home() / ".rads_ctl" / "autodlssh.sh")
    r = subprocess.run(["bash", ssh, "/root/autodl-tmp/rads/venv/bin/python -s -"], input=REMOTE_CODE.encode("utf-8"),
                       capture_output=True, timeout=120, creationflags=NO_WIN)
    lines = [l for l in r.stdout.decode("utf-8").splitlines() if l.startswith("CONC_OUT_B64 ")]
    if not lines:
        raise RuntimeError(f"online 2026 concentration query failed: {r.stderr.decode('utf-8', 'replace')[-300:]}")
    d = json.loads(base64.b64decode(lines[0][len("CONC_OUT_B64 "):]).decode("utf-8"))
    (root / "data_ref" / "online_2026_representativeness_latest.json").write_text(json.dumps(d, indent=2, ensure_ascii=False), encoding="utf-8")
    out_p = root / "outputs" / "持续强化台账" / f"新增样本集中度与代表性敏感性分析_{d['snapshot_query_started_at_utc'][:10].replace('-', '')}.json"
    out_p.write_text(json.dumps(d, indent=2, ensure_ascii=False), encoding="utf-8")
    return d


if __name__ == "__main__":
    res = build_snapshot(Path(r"E:\居民政治诉求分析AGENT\02_ACTIVE\phase10_2026_research"))
    print("ONLINE_2026_REPR_BUILT", json.dumps({"utc": res["snapshot_query_started_at_utc"], "total": res["pool_total_clean_2026_all_cities"], "in289": res["pool_in_official_289_rows"], "out289": res["pool_outside_official_289_rows"], "cities": res["cities_covered_in_official_289"], "top2_share_in289": res["top2"]["share_of_in289_pct"]}, ensure_ascii=False))
