#!/usr/bin/env python3
"""Phase 8.2 (server-side) — round-3 targeted retrieval for v3 dev error classes (holdout533 diagnostics only).
Targets: T151 通用证照, T027 市政设施维护, T038 道路通行, T149 通用政务规则解释, T001 商品房交易, T021 占道经营,
T086 职称评审, T046 义务教育课后服务, T005 产权办理, T025 乱堆乱放, T127 文体设施, T090 平台用工与灵活就业.
Excludes freeze-eval, holdout533 dev, and all previously seen training/candidate text hashes; 250 candidates/class."""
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
    "T151": r"许可证|证照|资质证书|资格证书|执业证|登记证|备案证|经营许可|办学许可|卫生许可|食品经营许可|道路运输许可|许可办理|证照办理|办证|证书办理|特种作业证|健康证|排污许可|施工许可",
    "T027": r"路灯|井盖|路面破损|道路破损|人行道|护栏|路沿石|标线|排水管网|雨水篦子|市政设施|地砖|盲道|隔离栏|道路维护|路面塌陷|路牌|路灯不亮|井盖破损|路面坑洼",
    "T038": r"拥堵|堵车|道路通行|通行难|断头路|单行|限行|掉头|路口通行|交通拥堵|堵点|通行不畅|乱停车堵路|占道堵路",
    "T149": r"办事指南|办事流程|需要什么材料|办理材料|办理条件|办事规则|一次性告知|一次告知|政务大厅|材料清单|办事难|窗口要求|办理时限|跑多次|证明事项",
    "T001": r"延期交房|逾期交房|退房|定金|认购|网签|购房合同|交房|商品房|售楼|开发商|延期交付|烂尾|交房延期|购房款|退定金",
    "T021": r"占道经营|流动摊贩|摆摊|摊贩|店外经营|占道摆摊|马路市场|夜市摊|流动商贩|占道设摊|路边摊|占道卖",
    "T086": r"职称评审|职称评定|评职称|职称申报|职称考试|职称证书|职称|高级职称|中级职称|职称评审条件",
    "T046": r"双减|课后服务|课后托管|义务教育|中小学|补课|校外培训|作业负担|择校|课后延时|延时服务|培训机构|教辅",
    "T005": r"房产证|不动产权证|产权证|产权登记|不动产登记|办房产证|确权|房产证办理|不动产权证书|产权办理|过户",
    "T025": r"乱堆乱放|乱堆|乱放|楼道堆物|乱扔|垃圾乱堆|堆放杂物|门前堆物|杂物堆放|楼道杂物|乱堆放|堆物",
    "T127": r"体育设施|健身器材|篮球场|文化广场|图书馆|体育馆|运动场|健身广场|文体设施|公共文化设施|健身设施|文化活动室|全民健身|球场",
    "T090": r"外卖骑手|骑手|外卖员|网约车|网约车司机|快递员|快递小哥|平台用工|平台经济|灵活就业|新就业形态|众包|接单|派单|算法派单|骑手社保|骑手工伤|送餐员",
}


def th(t):
    return hashlib.sha1(re.sub(r"\s+", "", str(t or "")).encode("utf-8")).hexdigest()


def h12(s):
    return hashlib.sha1(("p82r3:" + str(s)).encode()).hexdigest()[:16]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--pool-dir", default="/root/autodl-tmp/rads/datasets/phase82/national_pool_v1")
    ap.add_argument("--freeze-pids", default="/root/autodl-tmp/rads/datasets/phase82/exclude_pids_freeze.txt")
    ap.add_argument("--seen-inputs", nargs="*", default=[
        "/root/autodl-tmp/rads/datasets/phase82/freeze_eval_input_v1.parquet",
        "/root/autodl-tmp/rads/datasets/phase82/holdout533_ai_ref_eval_v1.parquet",
        "/root/autodl-tmp/rads/datasets/phase82/missing26_candidates_input_v1.parquet",
        "/root/autodl-tmp/rads/datasets/phase82/secondary_candidates_input_v1.parquet",
        "/root/autodl-tmp/rads/datasets/phase82/round2_underfilled_input_v1.parquet",
        "/root/autodl-tmp/rads/datasets/phase82/targeted_3class_input_v1.parquet",
        "/root/autodl-tmp/rads/datasets/phase81/v2_expand_train_v1.parquet",
        "/root/autodl-tmp/rads/datasets/phase82/v3_train_v1.parquet",
        "/root/autodl-tmp/rads/datasets/phase82/v4_train_v1.parquet"])
    ap.add_argument("--per-class", type=int, default=250)
    ap.add_argument("--out", default="/root/autodl-tmp/rads/datasets/phase82/round3_errorclass_input_v1.parquet")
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
                rows.append({"sample_id": f"K{j:04d}", "target_l2": cid, "city": r["city"], "platform_key": r["platform_key"], "message_date": r["message_date"], "text": r["text"]})
            stats[cid] = got
            if ptr[cid] >= len(lst) or got >= args.per_class:
                remaining.discard(cid)
    out = pd.DataFrame(rows)
    out.to_parquet(args.out, index=False)
    print(json.dumps({"total": int(len(out)), "per_class": stats}, ensure_ascii=False))


if __name__ == "__main__":
    main()
