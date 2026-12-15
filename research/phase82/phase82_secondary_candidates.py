#!/usr/bin/env python3
"""Phase 8.2 (server-side) — build secondary-label enrichment candidates from the sanitized national pool.
Strata: multi_topic_candidate (multi-issue cue + >=2 L1 domain keyword groups) and hard_negative (contrast/strong-complaint cues but exactly 1 domain group).
Output is an already-sanitized input file for phase82_annotate_blind.py --mode freeze (or secondary-specific annotation)."""
from __future__ import annotations

import argparse
import hashlib
import json
import re
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc

L1_DOMAIN_KW = {
    "L01": r"住房|物业|小区|房屋|交房|电梯|房产|楼盘|业主|保障房|公积金|产权",
    "L02": r"道路|桥梁|规划|城建|市政工程|拆迁|棚改|旧改|施工|建设",
    "L03": r"城管|市容|占道|违建|垃圾|环卫|乱堆|摆摊|井盖|路灯",
    "L04": r"供水|供电|燃气|停水|停电|供暖|自来水|水电|排水|污水",
    "L05": r"公交|地铁|停车|交通|拥堵|信号灯|驾照|车辆|出租车|网约车",
    "L06": r"学校|教师|学生|幼儿园|小学|中学|教育|入学|学区|校园|补课",
    "L07": r"医院|医生|医疗|就医|挂号|卫生院|药品",
    "L08": r"社保|医保|养老|低保|救助|残疾|优抚|退休|抚恤|五保",
    "L09": r"工资|欠薪|劳动合同|就业|招聘|工伤|劳动仲裁|事业单位|职业技能|社保缴费",
    "L10": r"噪音|噪声|污染|异味|油烟|扬尘|环境|环保|臭气|排污",
    "L11": r"安全|消防|治安|诈骗|赌博|报警|事故|隐患|应急",
    "L12": r"消费|退款|商家|虚假宣传|价格|收费|市场|营业执照|合同",
    "L13": r"银行|贷款|保险|金融|理财|证券|基金|征信",
    "L14": r"旅游|景区|文化|体育|图书馆|文物|广电|网吧|游戏",
    "L15": r"农村|农业|土地|宅基地|村|农户|农机|渔业|畜牧|征地",
    "L16": r"民政|婚姻|收养|殡葬|社区|宗教|儿童",
    "L17": r"政务|办事|窗口|审批|户籍|身份证|证照|信息公开|12345|热线",
}
MULTI_CUE = r"另外|此外|同时|还有|以及|并且|其次|再就是|而且|加上|不仅如此"
HARD_NEG_CUE = r"一直未解决|多次反映|没人管|无人处理|推诿|不作为|投诉无门|迟迟不|反复反映"


def h12(s):
    return hashlib.sha1(("p82s:" + str(s)).encode()).hexdigest()[:16]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--pool-dir", default="/root/autodl-tmp/rads/datasets/phase82/national_pool_v1")
    ap.add_argument("--exclude-pids", default="/root/autodl-tmp/rads/datasets/phase82/exclude_pids_freeze.txt")
    ap.add_argument("--out", default="/root/autodl-tmp/rads/datasets/phase82/secondary_candidates_input_v1.parquet")
    ap.add_argument("--n-multi", type=int, default=1200)
    ap.add_argument("--n-hard", type=int, default=600)
    args = ap.parse_args()
    excl = set(Path(args.exclude_pids).read_text(encoding="utf-8").split()) if Path(args.exclude_pids).exists() else set()
    dom = {k: re.compile(v) for k, v in L1_DOMAIN_KW.items()}
    multi, hard = [], []
    files = sorted(Path(args.pool_dir).glob("pool_chunk_*.parquet"))
    for i, f in enumerate(files):
        d = pd.read_parquet(f, columns=["pid", "city", "platform_key", "message_date", "text"])
        if excl:
            d = d[~d["pid"].isin(excl)]
        if not len(d):
            continue
        d = d[~d["pid"].isin({x["pid"] for x in multi} | {x["pid"] for x in hard})] if multi or hard else d
        arr = pa.array(d["text"].astype(str).tolist())
        m_multi = pc.fill_null(pc.match_substring_regex(arr, MULTI_CUE), False).to_numpy(zero_copy_only=False)
        m_hard = pc.fill_null(pc.match_substring_regex(arr, HARD_NEG_CUE), False).to_numpy(zero_copy_only=False)
        sel = d[m_multi | m_hard]
        if not len(sel):
            continue
        flags = m_multi[m_multi | m_hard]
        for pid, city, plat, md, text, is_cue in zip(sel["pid"], sel["city"], sel["platform_key"], sel["message_date"], sel["text"], flags):
            hits = sum(1 for p in dom.values() if p.search(str(text)))
            rec = {"pid": pid, "city": city, "platform_key": plat, "message_date": md, "text": str(text), "h": h12(pid)}
            if is_cue and hits >= 2:
                multi.append(rec)
            elif m_hard.any() and hits == 1 and rec["pid"] not in {x["pid"] for x in hard}:
                hard.append(rec)
        print(f"chunk {i}: multi_so_far={len(multi)} hard_so_far={len(hard)}", flush=True)
    multi = sorted(multi, key=lambda x: x["h"])[:args.n_multi]
    hard = sorted(hard, key=lambda x: x["h"])[:args.n_hard]
    rows = []
    for j, r in enumerate(multi):
        rows.append({"sample_id": f"S{j+1:04d}", "stratum": "multi_topic_candidate", "city": r["city"], "platform_key": r["platform_key"], "message_date": r["message_date"], "text": r["text"]})
    for j, r in enumerate(hard):
        rows.append({"sample_id": f"H{j+1:04d}", "stratum": "hard_negative", "city": r["city"], "platform_key": r["platform_key"], "message_date": r["message_date"], "text": r["text"]})
    out = pd.DataFrame(rows)
    out.to_parquet(args.out, index=False)
    print(json.dumps({"multi": int(len(multi)), "hard": int(len(hard)), "total": int(len(out))}, ensure_ascii=False))


if __name__ == "__main__":
    main()
