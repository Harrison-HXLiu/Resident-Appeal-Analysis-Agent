"""Offline re-extraction of Phase 9.0 saved HTML files using exact harvest_state.sqlite URL/task mapping (ZERO NETWORK)."""
from __future__ import annotations

import json
import os
import re
import sqlite3
import time
from collections import Counter, defaultdict
from pathlib import Path

os.nice(15)
import sys
sys.path.insert(0, "/ssd/rads_phase91/deep_code")

import deep_saved_extract_lab as D

OUT_DIR = Path("/ssd/rads_phase91/online_crawl/p92_offline_reextract")
OUT_DIR.mkdir(parents=True, exist_ok=True)


def main():
    t0 = time.time()
    city_meta = json.loads(Path("/ssd/rads_phase91/deep_code/city289_meta.json").read_text(encoding="utf-8"))
    hcon = sqlite3.connect("file:/ssd/rads_phase90/official_stats/harvest_state.sqlite?mode=ro", uri=True)
    hcon.row_factory = sqlite3.Row

    # exact task mapping by raw_path basename and also export all candidates rows from Phase 9.0
    task_by_raw = {}
    for r in hcon.execute("SELECT task_id, url, city_id, city_name, title, status, raw_path FROM tasks WHERE raw_path IS NOT NULL"):
        p = Path(r["raw_path"])
        task_by_raw[f"{p.parent.name}_{p.name}"] = dict(r)
        task_by_raw[p.name] = dict(r)

    cands_rows = [dict(r) for r in hcon.execute("SELECT * FROM candidates")]
    (OUT_DIR / "phase90_sqlite_candidates_export.json").write_text(json.dumps(cands_rows, ensure_ascii=False), encoding="utf-8")
    print(f"Phase 9.0 candidates table exported rows: {len(cands_rows)}", flush=True)

    alias_owner = defaultdict(list)
    for cid, cm in city_meta.items():
        for al in D.city_aliases(cm["city_name"]):
            pair = (cid, cm["city_name"], cm.get("province") or "")
            if pair not in alias_owner[al]:
                alias_owner[al].append(pair)
    alias_owner = {k: v for k, v in alias_owner.items() if len(v) == 1}

    keep_metrics = {"registered_pop_wan", "permanent_pop_wan", "gdp_per_capita_yuan", "urban_income_yuan",
                    "first_industry_value_yi", "second_industry_value_yi", "third_industry_value_yi", "gdp_yi",
                    "first_industry_share", "second_industry_share", "third_industry_share"}

    raw_dir = Path("/ssd/rads_phase90/official_stats/raw")
    html_files = sorted(p for p in raw_dir.glob("*.html") if not p.name.endswith(".url.txt"))
    all_cands = []
    metric_cnt = Counter()
    n_hit_files = 0

    for fp in html_files:
        info = task_by_raw.get(fp.name) or task_by_raw.get(f"{fp.parent.name}_{fp.name}")
        url = info["url"] if info else ""
        if not url or not url.startswith("http"):
            # try .url.txt sidecar
            for sc in (Path(str(fp) + ".url.txt"), fp.with_suffix(".url.txt")):
                if sc.exists():
                    url = sc.read_text(encoding="utf-8").strip()
                    break
        if not url.startswith("http"):
            continue
        raw = fp.read_bytes()
        try:
            doc = D.parse_html_doc(raw)
            txt = D.ntext(doc.text_content()[:300000])
        except Exception:
            continue

        target_cids = set()
        if info and info.get("city_id") and str(info["city_id"]).zfill(6) in city_meta:
            target_cids.add(str(info["city_id"]).zfill(6))
        for cid, cm in city_meta.items():
            if cm["city_name"] in txt[:60000] and cid not in target_cids:
                target_cids.add(cid)
        if not target_cids:
            continue

        ym = re.search(r"(20(?:1[89]|2[0-6]))\s*年", txt[:1200])
        ty = int(ym.group(1)) if ym else None
        now_iso = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())

        file_cands = []
        for cid in sorted(target_cids)[:40]:
            cm = city_meta[cid]
            item = {**cm, "task_id": "p92_p90html_" + fp.stem[-8:] + "_" + cid, "url": url,
                    "title": (info.get("title") or "") if info else "", "source_org_hint": cm["city_name"] + "统计局"}
            try:
                rc, _, _ = D.extract_from_html_bytes(raw, item, now_iso, alias_owner, allow_province_table_only=True)
                for r in rc:
                    if r.get("metric") in keep_metrics and r.get("city_id") == cid:
                        file_cands.append(r)
            except Exception:
                pass
        ded = {}
        for r in file_cands:
            r["source_url"] = url
            k = (r["city_id"], r["metric"], int(r["reference_year"]), round(float(r["value"]), 4))
            if k not in ded or r.get("score", 50) > ded[k].get("score", 50):
                ded[k] = r
        fl = list(ded.values())
        if fl:
            n_hit_files += 1
            all_cands.extend(fl)
            for r in fl:
                metric_cnt[r["metric"]] += 1

    out_p = OUT_DIR / "phase90_saved_html_candidates.jsonl"
    with out_p.open("w", encoding="utf-8") as f:
        for r in all_cands:
            f.write(json.dumps(r, ensure_ascii=False) + "\n")
    summary = {
        "status": "COMPLETED", "elapsed_s": round(time.time() - t0, 1), "html_files": len(html_files),
        "files_with_candidates": n_hit_files, "candidates_rows": len(all_cands), "by_metric": dict(metric_cnt),
        "phase90_sqlite_candidates_rows": len(cands_rows),
        "out_jsonl": str(out_p),
    }
    (OUT_DIR / "phase90_reextract_summary.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
    print("SUMMARY:", json.dumps(summary, ensure_ascii=False), flush=True)


if __name__ == "__main__":
    main()
