# -*- coding: utf-8 -*-
"""Gate 5: freeze a new independent 200-row test set from unused national pool.

150 simple-random probability rows + 50 targeted hard rows. Excludes the
6,250 teacher rows and all 13,070 Gate 4 candidates. Writes selection metadata
only (no text).
"""
import hashlib
import json
import os
import random
import re
from collections import Counter

import polars as pl
import yaml

import sys as _sys
import pathlib as _pl

for _p in _pl.Path(__file__).resolve().parents:
    if (_p / "legacy_paths.py").exists():
        _sys.path.insert(0, str(_p))
        break

from legacy_paths import project_root  # noqa: E402

ROOT = str(project_root())
WD = os.path.join(ROOT, "02_ACTIVE", "phase41_semantic_quality")
POOL = os.path.join(ROOT, "_phase4_semantic_delivery", "taxonomy", "topic_research_sample.parquet")
TEACHER_MAP = os.path.join(WD, "annotation_v2", "private", "sample_map.parquet")
CAND_SEL = os.path.join(WD, "gate4", "candidates_selected.parquet")
OUTDIR = os.path.join(WD, "gate5")
SEED = "phase41-gate5-20261205"
N_PROB = 150
N_HARD = 50

L1_KW = {
    "c01": ["住房", "物业", "房产", "交房", "业主", "维修基金"],
    "c02": ["规划", "拆迁", "征收", "违建", "建设", "施工"],
    "c03": ["城管", "摊贩", "占道", "垃圾", "环卫", "井盖"],
    "c04": ["供水", "供电", "燃气", "供暖", "公交卡", "水电"],
    "c05": ["交通", "公交", "停车", "道路", "出租车", "信号灯"],
    "c06": ["学校", "教育", "老师", "入学", "补课", "学区"],
    "c07": ["医院", "医疗", "医保", "医生", "挂号", "药品"],
    "c08": ["社保", "养老", "低保", "医保报销", "救助", "残疾"],
    "c09": ["劳动", "工资", "欠薪", "工伤", "就业", "职称"],
    "c10": ["污染", "噪音", "扬尘", "污水", "异味", "油烟"],
    "c11": ["治安", "诈骗", "消防", "安全", "报警", "打架"],
    "c12": ["消费", "商家", "退款", "预付", "价格", "营业执照"],
    "c13": ["保险", "银行", "贷款", "理财", "集资", "信用卡"],
    "c14": ["旅游", "文化", "体育", "公园", "演出", "景区"],
    "c15": ["农村", "村民", "宅基地", "承包地", "惠农", "农业"],
    "c16": ["婚姻", "殡葬", "户籍", "养老院", "孤儿", "社区"],
    "c17": ["政务", "办事", "窗口", "审批", "不作为", "12345"],
    "c18": ["其他", "综合", "求助", "咨询"],
}
RARE_L2_KW = ["交通信号", "产品质量", "人才引进", "价格与收费监管", "企业经营", "公园",
              "医院服务", "扬尘", "文化活动", "校园安全", "校外培训", "殡葬服务",
              "毕业生档案", "消费补贴", "职称评审", "药品安全", "营业执照",
              "乱堆乱放", "保险纠纷", "停车难", "充电设施", "劳动争议", "医患纠纷",
              "垃圾清运", "大型演出", "婚姻登记", "宅基地纠纷", "安全生产", "客运班线",
              "就医", "挂号", "征收拆迁", "惠农补贴", "招商", "招聘考试", "教师师德",
              "残疾人", "民间借贷", "消费投诉", "维修基金", "职业技能培训", "职业资格",
              "诈骗", "非法集资", "预付式消费", "食品药品安全", "餐饮油烟"]


def norm(t):
    return re.sub(r"[\s\W_]+", "", t or "")


def main():
    pool = pl.read_parquet(POOL).with_columns(
        (pl.col("title_masked").fill_null("") + " " + pl.col("content_masked").fill_null(""))
        .str.strip_chars().alias("text"))
    teacher = set(pl.read_parquet(TEACHER_MAP).select("message_id").to_series().to_list())
    cand = set(pl.read_parquet(CAND_SEL).select("message_id").to_series().to_list())
    seen = set()
    frame = []
    for r in pool.to_dicts():
        mid, t = r["message_id"], r["text"]
        if mid in teacher or mid in cand or len(t) < 20:
            continue
        h = hashlib.sha1(norm(t).encode("utf-8")).hexdigest()
        if h in seen:
            continue
        seen.add(h)
        frame.append(r)
    print(json.dumps({"frame": len(frame), "teacher": len(teacher), "candidates": len(cand)},
                     ensure_ascii=False))

    rng = random.Random(SEED)
    prob = rng.sample(frame, N_PROB)
    p = N_PROB / len(frame)
    used = {r["message_id"] for r in prob}

    def is_long(r):
        return len(r["text"]) >= 1500

    def l1_hits(r):
        t = r["text"]
        return sum(1 for ws in L1_KW.values() if any(w in t for w in ws))

    def rare_hit(r):
        return any(w in r["text"] for w in RARE_L2_KW)

    remaining = [r for r in frame if r["message_id"] not in used]
    hard = []
    hard_spec = [
        ("long", [r for r in remaining if is_long(r)], 15),
        ("multi_topic", [r for r in remaining if l1_hits(r) >= 3], 15),
        ("missing_l1", [r for r in remaining if any(w in r["text"] for w in
                                                   L1_KW["c07"] + L1_KW["c12"] + L1_KW["c15"] + L1_KW["c16"])], 10),
        ("low_frequency", [r for r in remaining if rare_hit(r)], 10),
    ]
    for reason, pool_r, k in hard_spec:
        cands = [r for r in pool_r if r["message_id"] not in used]
        rng.shuffle(cands)
        for r in cands[:k]:
            used.add(r["message_id"])
            hard.append((r, reason))
    if len(hard) < N_HARD:
        for r in remaining:
            if len(hard) >= N_HARD:
                break
            if r["message_id"] in used:
                continue
            used.add(r["message_id"])
            hard.append((r, "fill_long" if is_long(r) else "fill"))

    rows = []
    for r in prob:
        rows.append({"message_id": r["message_id"], "sample_type": "probability",
                     "hard_reason": "", "stratum": r["city_code"],
                     "weight": round(1 / p, 6), "chars": len(r["text"]),
                     "city_code": r["city_code"], "quarter": r["quarter"]})
    for r, reason in hard:
        rows.append({"message_id": r["message_id"], "sample_type": "hard",
                     "hard_reason": reason, "stratum": r["city_code"],
                     "weight": None, "chars": len(r["text"]),
                     "city_code": r["city_code"], "quarter": r["quarter"]})
    out = pl.DataFrame(rows)
    os.makedirs(OUTDIR, exist_ok=True)
    out.write_parquet(os.path.join(OUTDIR, "test_selection.parquet"))
    sel_hash = hashlib.sha256(out.write_csv(None).encode("utf-8")).hexdigest()
    manifest = {
        "gate": "Gate 5", "seed": SEED, "frozen_at": "2026-12-05",
        "frame_rows": len(frame), "excluded_teacher": len(teacher),
        "excluded_candidates": len(cand),
        "probability_rows": N_PROB, "hard_rows": len(hard),
        "probability_inclusion": round(p, 8),
        "design_note": "research pool is a 300-permille city-capped sample; "
                       "probability rows use simple random sampling within the frozen frame",
        "hard_reasons": dict(Counter(reason for _, reason in hard)),
        "city_distinct": len({r["city_code"] for r in rows}),
        "selection_sha256": sel_hash,
        "text_written": False,
    }
    json.dump(manifest, open(os.path.join(OUTDIR, "GATE5_SAMPLING_MANIFEST.json"), "w",
                             encoding="utf-8"), ensure_ascii=False, indent=1)
    print(json.dumps(manifest, ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
