#!/usr/bin/env python3
"""Phase 8.2 (server-side) — targeted retrieval for the 3 error-prone classes flagged by the Phase 8.1 overbroad review
(T146 社区养老服务 47.5% in-scope, T063 医院服务 75.0%, T143 婚姻登记 82.5%).
Excludes freeze pids and all previously seen/annotated candidate text hashes; output 250 candidates/class for blind annotation."""
from __future__ import annotations

import argparse
import hashlib
import json
import re
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc

PATTERNS = {
    "T146": r"养老院|敬老院|日间照料|老年助餐|长者饭堂|社区养老|居家养老|养老服务|高龄津贴|高龄补贴|空巢老人|独居老人|老年人|助餐|老年大学|养老床位|失能老人|养老机构|托老",
    "T063": r"医院|住院|陪护|病床|床位|挂号|就诊|门诊|急诊|出院|医院服务|医生态度|护士|住院部|检查结果|转院|就医|看病|诊疗|卫生院|医疗费用|病房",
    "T143": r"婚姻登记|结婚登记|离婚登记|离婚证|结婚证|领证|民政局婚姻|婚登|婚姻档案|登记档案|补领结婚证|补领离婚证|撤销婚姻|预约离婚|冷静期|婚前检查",
}


def th(t):
    return hashlib.sha1(re.sub(r"\s+", "", str(t or "")).encode("utf-8")).hexdigest()


def h12(s):
    return hashlib.sha1(("p82tg:" + str(s)).encode()).hexdigest()[:16]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--pool-dir", default="/root/autodl-tmp/rads/datasets/phase82/national_pool_v1")
    ap.add_argument("--freeze-pids", default="/root/autodl-tmp/rads/datasets/phase82/exclude_pids_freeze.txt")
    ap.add_argument("--seen-inputs", nargs="*", default=[
        "/root/autodl-tmp/rads/datasets/phase82/freeze_eval_input_v1.parquet",
        "/root/autodl-tmp/rads/datasets/phase82/missing26_candidates_input_v1.parquet",
        "/root/autodl-tmp/rads/datasets/phase82/secondary_candidates_input_v1.parquet",
        "/root/autodl-tmp/rads/datasets/phase82/round2_underfilled_input_v1.parquet",
        "/root/autodl-tmp/rads/datasets/phase81/v2_expand_train_v1.parquet"])
    ap.add_argument("--per-class", type=int, default=250)
    ap.add_argument("--out", default="/root/autodl-tmp/rads/datasets/phase82/targeted_3class_input_v1.parquet")
    args = ap.parse_args()
    excl_pids = set(Path(args.freeze_pids).read_text(encoding="utf-8").split()) if Path(args.freeze_pids).exists() else set()
    seen_th = set()
    for f in args.seen_inputs:
        if Path(f).exists():
            d = pd.read_parquet(f, columns=["text"])
            seen_th |= {th(t) for t in d["text"].astype(str)}
    print("seen text hashes:", len(seen_th), "excluded pids:", len(excl_pids), flush=True)
    pats = {k: re.compile(v) for k, v in PATTERNS.items()}
    picked = {k: [] for k in PATTERNS}
    seen_pid = set()
    for i, f in enumerate(sorted(Path(args.pool_dir).glob("pool_chunk_*.parquet"))):
        d = pd.read_parquet(f, columns=["pid", "city", "platform_key", "message_date", "text"])
        d = d[~d["pid"].isin(excl_pids)]
        d = d[[th(t) not in seen_th for t in d["text"].astype(str)]]
        if not len(d):
            continue
        arr = pa.array(d["text"].astype(str).tolist())
        for cid, pat in pats.items():
            m = pc.fill_null(pc.match_substring_regex(arr, pat.pattern), False).to_numpy(zero_copy_only=False)
            if m.any():
                sub = d[m]
                for pid, city, plat, md, text in zip(sub["pid"], sub["city"], sub["platform_key"], sub["message_date"], sub["text"]):
                    if pid in seen_pid:
                        continue
                    picked[cid].append({"pid": pid, "city": city, "platform_key": plat, "message_date": md, "text": str(text), "h": h12(pid)})
        print(f"chunk {i}: " + " ".join(f"{k}={len(v)}" for k, v in picked.items()), flush=True)
    rows = []
    stats = {}
    used = set()
    j = 0
    remaining = set(PATTERNS)
    sorted_lists = {k: sorted(v, key=lambda x: x["h"])[: args.per_class * 2] for k, v in picked.items()}
    ptr = {k: 0 for k in sorted_lists}
    while remaining:
        for cid in list(remaining):
            lst = sorted_lists[cid]
            got = 0
            while ptr[cid] < len(lst) and got < args.per_class:
                r = lst[ptr[cid]]; ptr[cid] += 1
                if r["pid"] in used:
                    continue
                used.add(r["pid"]); got += 1; j += 1
                rows.append({"sample_id": f"G{j:04d}", "target_l2": cid, "city": r["city"], "platform_key": r["platform_key"], "message_date": r["message_date"], "text": r["text"]})
            stats[cid] = got
            if ptr[cid] >= len(lst) or got >= args.per_class:
                remaining.discard(cid)
    out = pd.DataFrame(rows)
    out.to_parquet(args.out, index=False)
    print(json.dumps({"total": int(len(out)), "per_class": stats}, ensure_ascii=False))


if __name__ == "__main__":
    main()
