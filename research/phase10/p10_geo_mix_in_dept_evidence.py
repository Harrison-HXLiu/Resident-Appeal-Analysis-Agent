# -*- coding: utf-8 -*-
"""City mix-in evidence table & flow matrix per 共享文档 L93–115 (OFFLINE, non-destructive).

Evidence hierarchy per task & 共享文档:
- Body/title mentioning another city ("学习上海经验") is NEVER used as misassignment evidence.
- Strong misassignment candidate ("回复单位明确属他市证据"): the REPLY DEPARTMENT field (dept_norm / department)
  contains EXACTLY ONE distinct 289 canonical city name (e.g. 宁波市...局), that name != assigned canonical city_name,
  and does NOT contain the assigned city name itself. Provincial departments without a city full-name match are NOT flagged.
- City-name 5-class summary per 共享文档 L105–109 with conservative label rule:
  - 明确属于本市: dept has own city name and no other city name (or dept empty & original city in 289 canonical assigned)
  - 确认异地证据候选(回复单位他市): exactly 1 other city full name in dept, own city absent
  - 涉及多个城市(部门多城市名): dept mentions >=2 city full names -> NOT force-assigned
  - 无法判断(无有效部门城市词): dept empty or only province-level dept names -> not counted as confirmed misassignment
- Platform-source granularity matrix: how many distinct canonical cities share one source_file_id (provincial bulk source effect).
"""
import collections
import json
import os
from pathlib import Path

import pyarrow.parquet as pq

IN_ROOT = Path(os.environ.get("P10_OFFLINE_IN", "/root/autodl-tmp/p10_offline_work/input"))
OUT_DIR = Path(os.environ.get("P10_GEO_MIX_OUT", "/root/autodl-tmp/p10_anomaly_work/out_geo_mix"))


def main():
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    pf = pq.ParquetFile(str(IN_ROOT / "master_compact.parquet"))
    cols = ["city_id", "city_name", "in_289", "elig", "year", "department", "dept_norm", "source_file_id", "platform_key"]

    city_names_set = set()
    for batch in pf.iter_batches(batch_size=300000, columns=["city_name"]):
        city_names_set.update(str(x) for x in batch.column("city_name").to_pylist() if x)
    # Canonical 289 names are those with non-empty city_name in master (all 289 canonical names)
    canon_names = sorted([n for n in city_names_set if n and n != "UNKNOWN" and len(n) >= 2], key=len, reverse=True)

    # To make substring matching fast and deterministic avoid overlapping names where shorter name is substring of another city full name
    # (all end with 市/州/盟/地区 so overlap rare; still find all matched names and dedupe exact names)
    # Pre-compile a single regex alternation for speed
    import re
    pat = re.compile("|".join(re.escape(n) for n in canon_names))

    stats = collections.defaultdict(lambda: {
        "valid_rows": 0, "elig_rows": 0,
        "dept_own_only": 0, "dept_other_unique": 0, "dept_multi_cities": 0, "dept_no_city_name": 0,
        "main_mix_targets": collections.Counter(), "years_mix": set(), "involved_years": set(),
    })
    flow_matrix = collections.Counter()
    fid_cities = collections.defaultdict(set)
    fid_rows = collections.Counter()
    # Also per (city_id, canonical_name) mapping stable
    cid_to_cname = {}

    for batch in pf.iter_batches(batch_size=100000, columns=cols):
        cids = batch.column("city_id").to_pylist()
        cnms = batch.column("city_name").to_pylist()
        in289 = batch.column("in_289").to_pylist()
        eligs = batch.column("elig").to_pylist()
        yrs = batch.column("year").to_pylist()
        deps = batch.column("department").to_pylist()
        dnorms = batch.column("dept_norm").to_pylist()
        fids = batch.column("source_file_id").to_pylist()
        pks = batch.column("platform_key").to_pylist()

        for cid, cnm, in_c, el, y, dep, dn, fid, pk in zip(cids, cnms, in289, eligs, yrs, deps, dnorms, fids, pks):
            # Only analyze assigned 289 rows (canonical city_name present and in_289 true)
            cname = str(cnm) if cnm else ""
            if not in_c or not cname or cname == "UNKNOWN":
                continue
            cc = str(cid)
            cid_to_cname[cc] = cname
            fid_s = str(fid or "") or str(pk or "")
            pk_s = str(pk or "")
            fid_cities[pk_s].add(cc)
            fid_rows[pk_s] += 1

            st = stats[cc]
            st["valid_rows"] += 1
            if el:
                st["elig_rows"] += 1
            if y and int(y) > 0:
                st["involved_years"].add(int(y))

            dtxt = str(dn or dep or "").strip()
            if not dtxt:
                st["dept_no_city_name"] += 1
                continue
            # Find distinct canonical city names matched in department string
            matched = set(m.group(0) for m in pat.finditer(dtxt))
            own_in = cname in matched
            others = sorted(m for m in matched if m != cname)
            if own_in and not others:
                st["dept_own_only"] += 1
            elif (not own_in) and len(others) == 1:
                # unique other city full name in department and own city absent -> strong cross-city reply-dept signal
                st["dept_other_unique"] += 1
                target_nm = others[0]
                st["main_mix_targets"][target_nm] += 1
                flow_matrix[(cc, target_nm)] += 1
                if y and int(y) > 0:
                    st["years_mix"].add(int(y))
            elif len(matched) >= 2 or (own_in and others):
                st["dept_multi_cities"] += 1
            else:
                st["dept_no_city_name"] += 1

    # Build 城市数据混入情况表 (CSV + Parquet)
    import pyarrow as pa
    import csv

    mix_rows = []
    for cc, st in stats.items():
        cname = cid_to_cname.get(cc, cc)
        n_val = st["valid_rows"]
        n_sus = st["dept_other_unique"]
        top_t = st["main_mix_targets"].most_common(3)
        main_mix_str = "、".join(f"{nm}({cnt})" for nm, cnt in top_t) if top_t else "无明显单一他市回复单位集中信号"
        yrs_mix = sorted(st["years_mix"])
        yrs_span = f"{yrs_mix[0]}–{yrs_mix[-1]}" if yrs_mix else "—"
        mix_rows.append({
            "city_id": cc,
            "采集城市": cname,
            "有效留言量_289归属行数": n_val,
            "统计资格行数": st["elig_rows"],
            "部门自证本市行数": st["dept_own_only"],
            "确认异地证据候选_回复单位唯一他市行数": n_sus,
            "疑似异地数量_宽口径上限_回复单位他市行数": n_sus,
            "确认异地数量_严格同口径_待人工抽样核验": None,
            "异地占比_按确认证据候选占有效行比例": round(n_sus / n_val, 6) if n_val else 0.0,
            "异地占比_pct": round(n_sus / n_val * 100.0, 2) if n_val else 0.0,
            "主要混入城市_按回复单位指向top3": main_mix_str,
            "涉及年份": yrs_span,
            "部门提及多个不同城市名行数": st["dept_multi_cities"],
            "部门无城市全称_省级或空部门行数": st["dept_no_city_name"],
        })
    mix_rows.sort(key=lambda r: -r["确认异地证据候选_回复单位唯一他市行数"])

    cols_mix = list(mix_rows[0].keys())
    with open(OUT_DIR / "城市数据混入情况表_289.csv", "w", encoding="utf-8-sig", newline="") as f:
        w = csv.DictWriter(f, fieldnames=cols_mix)
        w.writeheader()
        for r in mix_rows:
            w.writerow(r)
    pq.write_table(pa.Table.from_pylist(mix_rows), str(OUT_DIR / "城市数据混入情况表_289.parquet"))

    # Flow matrix (source city -> reply dept indicated city)
    flow_rows = []
    for (sc, tnm), cnt in flow_matrix.most_common():
        flow_rows.append({"采集城市代码": sc, "采集城市": cid_to_cname.get(sc, sc), "回复单位指向城市": tnm, "回复单位他市证据行数": cnt})
    with open(OUT_DIR / "城市混入流向矩阵_top来源指向对.csv", "w", encoding="utf-8-sig", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(flow_rows[0].keys()))
        w.writeheader()
        for r in flow_rows[:1000]:
            w.writerow(r)

    # Provincial / multi-city platform source concentration: sources mapped to >=10 canonical 289 cities
    multi_srcs = []
    for fid, cs in fid_cities.items():
        if len(cs) >= 10:
            multi_srcs.append((len(cs), fid, fid_rows[fid]))
    multi_srcs.sort(reverse=True)

    # Hangzhou deep slice + cross-check total
    hz = next((r for r in mix_rows if r["采集城市"] == "杭州市"), None)
    cz = next((r for r in mix_rows if r["采集城市"] == "潮州市"), None)
    summary = {
        "method": "reply_department_unique_other_city_fullname_regex; title/body city mentions NOT used; 共享文档 L105–115 aligned",
        "canonical_cities_analyzed": len(mix_rows),
        "dept_evidence_rule_note": "回复单位字段含且仅含1个非采集城市的289规范全称、且不含采集城市全称 -> 强异地证据候选；疑似异地宽口径本表与该强证据同列展示，严格确认异地须人工抽样核验，不直接改写assigned_city_id",
        "total_confirmed_candidate_rows_all_289": sum(r["确认异地证据候选_回复单位唯一他市行数"] for r in mix_rows),
        "top10_cities_by_reply_dept_other_city_rows": [(r["采集城市"], r["确认异地证据候选_回复单位唯一他市行数"], r["异地占比_pct"], r["主要混入城市_按回复单位指向top3"]) for r in mix_rows[:10]],
        "hangzhou_row": hz,
        "chaozhou_row": cz,
        "provincial_or_multicity_source_files_count_ge10_cities": len(multi_srcs),
        "top10_multicity_source_files": [(fid, nc, nr) for nc, fid, nr in multi_srcs[:10]],
        "files_written": ["城市数据混入情况表_289.csv", "城市数据混入情况表_289.parquet", "城市混入流向矩阵_top来源指向对.csv"],
    }
    (OUT_DIR / "geo_mix_in_dept_summary.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
    print("JSON_BEGIN" + json.dumps(summary, ensure_ascii=False) + "JSON_END")


if __name__ == "__main__":
    main()
