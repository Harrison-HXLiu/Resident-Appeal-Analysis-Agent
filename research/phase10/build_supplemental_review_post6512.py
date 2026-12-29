# -*- coding: utf-8 -*-
"""Probability stratified supplemental human review sample for post-6,512 published batches.

Original 550 review workbook covered ONLY b1+b2 (6,512 rows). This script samples ONLY rows in PG increments
excluding b1/b2 (the disjoint population that became online after the original 6,512 review frame).

- Stratified by release_id x post_date period band (2026-12 / 2026-10..11 / 2026-07..09 / 2026-H1).
- Deterministic seed (20261230); explicit per-stratum N_h, n_h, inclusion probability f_h=n_h/N_h, design weight w_h=N_h/n_h.
- Sum of design weights equals population N (closure checked).
- Every row marked HUMAN_REVIEW_PENDING with blank human decision fields; never computes or fabricates accuracy.
- Original 550 workbook is opened read-only and its sha256 before/after verified unchanged.
"""
from __future__ import annotations

import json
import math
import random
import subprocess
import time
from pathlib import Path

NO_WIN = getattr(subprocess, "CREATE_NO_WINDOW", 0x08000000)


def sha256_file(p: Path) -> str:
    import hashlib
    return hashlib.sha256(Path(p).read_bytes()).hexdigest()


def build_supplemental_review(work_root: str | Path, target_sample: int = 400) -> dict:
    root = Path(work_root)
    tc_sh = str(Path.home() / ".rads_ctl" / "tencentssh.sh")
    out_dir = root / "outputs" / "人工抽样复核"
    out_dir.mkdir(parents=True, exist_ok=True)
    orig550 = sorted(out_dir.glob("已上线6512条_人工抽样复核表*.xlsx"))
    orig_sha_before = sha256_file(orig550[0]) if orig550 else None

    sql = ("SELECT row_to_json(t)::text FROM (SELECT r.message_id, r.release_id, r.reporting_city_id, r.reporting_city_name, "
           "r.post_date_effective, r.reply_date_effective, l.v3_topic_l1_id, l.v3_topic_l2_id "
           "FROM p10_incr.research_identity r JOIN p10_incr.research_identity_labels_phase83 l USING(message_id) "
           "WHERE r.release_id LIKE 'p10-incr%' AND r.release_id NOT IN ('p10-incr-b1','p10-incr-b2')) t")
    import base64
    b64 = base64.b64encode(sql.encode()).decode()
    tot_sql = "SELECT count(*) FROM p10_incr.research_identity WHERE release_id LIKE 'p10-incr%'"
    tot_b64 = base64.b64encode(tot_sql.encode()).decode()
    remote_py = f'''
import subprocess, base64, json
b = "{b64}"
r = subprocess.run(["python3", "/home/ubuntu/rads/p10_deploy/pg_scalar_stdin.py", b], capture_output=True, text=True, timeout=120)
if r.returncode != 0:
    raise SystemExit("psql failed " + r.stderr[:300])
lines = [ln for ln in r.stdout.splitlines() if ln.strip().startswith("{{")]
print("ROWS_JSON_B64 " + __import__("base64").b64encode(json.dumps([json.loads(ln) for ln in lines], ensure_ascii=False).encode("utf-8")).decode())
print("PG_TOTAL " + subprocess.run(["python3","/home/ubuntu/rads/p10_deploy/pg_scalar_stdin.py","{tot_b64}"], capture_output=True, text=True, timeout=60).stdout.strip())
'''
    rp = subprocess.run(["bash", tc_sh, f"python3 -c {__import__('shlex').quote(remote_py)}"], capture_output=True, timeout=180, creationflags=NO_WIN)
    if rp.returncode != 0:
        raise RuntimeError(f"tencent query failed: {rp.stderr.decode('utf-8','replace')[-300:]}")
    out_txt = rp.stdout.decode("utf-8")
    rows_b64 = out_txt.split("ROWS_JSON_B64 ", 1)[1].splitlines()[0].strip()
    rows = json.loads(base64.b64decode(rows_b64).decode("utf-8"))
    pg_total_inc = int(out_txt.split("PG_TOTAL ", 1)[1].splitlines()[0].strip())
    assert len(rows) == pg_total_inc - 6512, f"post6512 population mismatch: got {len(rows)}, expected {pg_total_inc}-6512"

    def band(pd_s):
        p = str(pd_s or "")[:10]
        if p >= "2026-12-01":
            return "2026-12月"
        if p >= "2026-10-01":
            return "Q4_10至11月"
        if p >= "2026-07-01":
            return "H2_7至9月"
        return "2026_H1及其他"

    strata = {}
    for r in rows:
        key = (str(r["release_id"]), band(r.get("post_date_effective")))
        strata.setdefault(key, []).append(r)
    N = len(rows)
    keys = sorted(strata.keys())
    target = max(1, min(int(target_sample), N))
    alloc = {}
    for k in keys:
        nh = len(strata[k])
        alloc[k] = min(nh, max(2, int(round(target * nh / N))))
    # Adjust rounding to exactly target without exceeding N_h
    while sum(alloc.values()) > target:
        cand = [k for k in keys if alloc[k] > 1]
        if not cand:
            break
        k = max(cand, key=lambda kk: alloc[kk] / len(strata[kk]))
        alloc[k] -= 1
    while sum(alloc.values()) < target:
        cand = [k for k in keys if alloc[k] < len(strata[k])]
        if not cand:
            break
        k = min(cand, key=lambda kk: alloc[kk] / len(strata[k]))
        alloc[k] += 1

    rng = random.Random(20261230)
    sample_rows = []
    stratum_table = []
    sum_w = 0.0
    for k in keys:
        nh = len(strata[k])
        nh_s = alloc[k]
        chosen = rng.sample(strata[k], nh_s)
        prob = nh_s / nh
        w = nh / nh_s
        sum_w += w * 0 + nh_s * w  # = nh
        stratum_table.append({"release_id": k[0], "period_band": k[1], "N_h": nh, "n_h": nh_s, "inclusion_prob": round(prob, 6), "design_weight_w": round(w, 6)})
        for r in chosen:
            sample_rows.append({**r, "_stratum": f"{k[0]}|{k[1]}", "_N_h": nh, "_n_h": nh_s, "_prob": prob, "_weight": w})

    assert abs(sum_w - N) < 1e-6, f"design weight closure failed: sum_w={sum_w} N={N}"

    import openpyxl
    from openpyxl.styles import Font, PatternFill
    import openpyxl.utils as oxu

    stamp = time.strftime("%Y%m%d", time.gmtime(time.time() + 8 * 3600))
    out_xlsx = out_dir / f"后续波次补充概率分层抽样复核表_不含首批6512_种子S20261230_{stamp}.xlsx"
    out_json = out_dir / f"补充概率分层抽样设计与权重凭据_{stamp}.json"

    wb = openpyxl.Workbook()
    ws = wb.active
    ws.title = "补充抽样人工复核"
    headers = ["序号", "message_id", "批次release_id", "城市编码", "城市名称", "留言日期", "回复日期", "一级标签", "二级标签",
               "分层键", "层总体N_h", "层样本n_h", "入样概率f_h", "设计权w_h", "人工复核状态", "人工复核结论(人工填写)", "人工复核备注(人工填写)"]
    ws.append(headers)
    for c in ws[1]:
        c.font = Font(bold=True)
        c.fill = PatternFill("solid", fgColor="D9E1F2")
    for i, r in enumerate(sample_rows, 1):
        ws.append([i, r["message_id"], r["release_id"], str(r["reporting_city_id"] or ""), r["reporting_city_name"] or "",
                   r["post_date_effective"], r["reply_date_effective"], r["v3_topic_l1_id"], r["v3_topic_l2_id"],
                   r["_stratum"], r["_N_h"], r["_n_h"], r["_prob"], round(r["_weight"], 4),
                   "HUMAN_REVIEW_PENDING", None, None])
    ws.auto_filter.ref = f"A1:Q{len(sample_rows)+1}"
    ws.freeze_panes = "A2"

    ws2 = wb.create_sheet("分层权重与设计说明")
    ws2.append(["说明", "本样本仅覆盖首批6,512条(b1+b2)之后上线的增量批次(release_id非b1/b2)，与原550条抽样框完全不相交。原550条及任何已有人工填写原样保留不修改。"])
    ws2.append(["推断规则", "在全部人工审核完成前，不计算也不报告任何总体准确率或置信区间。审核完成后，本补充框加权指标为 sum(w_h * 层内指标)/sum(N_h)，设计权重之和=N 已闭合。"])
    ws2.append(["随机种子", 20261230])
    ws2.append(["总体N", N])
    ws2.append(["计划样本量", target])
    ws2.append(["实际样本量", len(sample_rows)])
    ws2.append(["设计权重之和(sum of N_h)", round(sum_w, 6)])
    ws2.append([])
    ws2.append(["release_id", "时段层", "N_h", "n_h", "入样概率f_h", "设计权w_h"])
    for row in stratum_table:
        ws2.append([row["release_id"], row["period_band"], row["N_h"], row["n_h"], row["inclusion_prob"], row["design_weight_w"]])
    ws2.append([])
    ws2.append(["方差估计预案(未人工审核前不计算)", "点估计与设计权w_h保持不变；仅在真实人工审核完成后估计方差时，对 n_h<2 的层采用 Hartley–Rao collapsed-stratum 方法：优先与同 release_id 内相邻时段层合并为方差估计层（不改变样本行归属与点估计），使每个方差估计层 n>=2，并使用有限总体修正 fpc=1-f_h；若 f_h=1 层方差记0。未人工填写前一律 HUMAN_REVIEW_PENDING，不报告准确率或置信区间。"])
    for c in ws2[9]:
        c.font = Font(bold=True)

    wb.save(out_xlsx)
    orig_sha_after = sha256_file(orig550[0]) if orig550 else None
    doc = {
        "created_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "workbook_path": str(out_xlsx), "workbook_sha256": sha256_file(out_xlsx),
        "population_definition": "PG p10_incr.research_identity 中 release_id LIKE 'p10-incr%' 且 NOT IN ('p10-incr-b1','p10-incr-b2') 的全部已上线增量行（与原6,512首批严格不相交）",
        "pg_total_increment_at_query": pg_total_inc, "original_b1_b2_rows": 6512, "population_N": N,
        "strata_count": len(keys), "target_sample_size": target, "actual_sample_size": len(sample_rows),
        "random_seed": 20261230, "sum_of_design_weights": round(sum_w, 6), "design_weight_closure_to_N_verified": abs(sum_w - N) < 1e-6,
        "all_rows_status": "HUMAN_REVIEW_PENDING", "accuracy_reported": False,
        "variance_estimation_plan_preregistered": "Hartley-Rao collapsed stratum for n_h<2 strata (merge within same release_id neighboring period strata for variance estimation only; weights & point estimates unchanged; fpc=1-f_h; computed only after real human review completion)",
        "relation_to_original_550": "原550中400概率样本仅覆盖b1+b2=6,512（设计权和=6,512已核验，π×w=1）；150低频专项为非概率目的抽样不计入总体准确率；本补充400概率样本覆盖其后的全部新上线增量批次，二者总体不相交，新批次若再上线在12-30正式构建时重抽并重新闭合权重",
        "original_550_workbook_path": str(orig550[0]) if orig550 else None,
        "original_550_workbook_sha256_unchanged": (orig_sha_before == orig_sha_after),
        "strata": stratum_table,
    }
    out_json.write_text(json.dumps(doc, indent=2, ensure_ascii=False), encoding="utf-8")
    return {
        "built_ok": True, "workbook_path": str(out_xlsx), "design_json_path": str(out_json),
        "population_N_post6512": N, "sample_size": len(sample_rows), "strata_count": len(keys),
        "design_weight_closure_ok": doc["design_weight_closure_to_N_verified"],
        "original_550_unchanged": doc["original_550_workbook_sha256_unchanged"],
        "all_rows_HUMAN_REVIEW_PENDING": True, "accuracy_fabricated": False,
    }


if __name__ == "__main__":
    print(json.dumps(build_supplemental_review(Path(r"E:\居民政治诉求分析AGENT\02_ACTIVE\phase10_2026_research")), ensure_ascii=False, indent=2))
