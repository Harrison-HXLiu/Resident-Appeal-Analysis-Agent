#!/usr/bin/env python3
"""Phase 8.2 (server-side) — round-2 expanded retrieval for the 17 underfilled missing-26 L2 classes.
Reads sanitized national pool chunks; excludes freeze-eval pids, already-annotated candidate text hashes and v2 train texts.
Outputs /root/autodl-tmp/rads/datasets/phase82/round2_underfilled_input_v1.parquet for blind missing26 annotation."""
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
    "T090": r"外卖骑手|骑手|外卖员|外卖小哥|网约车|网约车司机|滴滴司机|滴滴|快递员|快递小哥|平台用工|平台经济|灵活就业|新就业形态|众包|接单|派单|算法派单|骑手社保|骑手工伤|送餐员",
    "T125": r"股票|证券|股市|基金|上市公司|证监会|内幕交易|退市|私募|公募|券商|证券公司|证券账户|股票账户|打新|期货",
    "T055": r"高校|大学|学院|研究生|本科|独立学院|转设|院系|高校管理|大学城|大学校区|高校教师|高校学生|大学教师|学院管理|职业学院",
    "T101": r"节能减排|能耗|碳排放|双碳|低碳|限电|能耗双控|绿色低碳|节能降耗|节能改造|污染减排|碳达峰|碳中和|用电指标|节能",
    "T109": r"防汛|抗旱|气象|暴雨预警|人工增雨|防洪|地质灾害|气象预报|防灾|减灾|内涝|台风|地震|雨情|水情|预警信息|防涝|山洪",
    "T091": r"机关事业单位|事业编|事业编制|公务员|绩效工资|津补贴|津贴补贴|教师工资|事业单位待遇|车补|乡镇补贴|事业人员|考核奖|文明奖|事业单位人员|机关工勤",
    "T133": r"网络游戏|网游|游戏防沉迷|网络文学|出版物|盗版|直播打赏|低俗|网络文化|游戏充值|未成年人游戏|电子游戏|网吧|扫黄打非|非法出版物|网络直播",
    "T148": r"宗教|寺庙|教堂|清真寺|宗教场所|教职人员|烧香|佛事|宗教活动|道观|阿訇|基督教|佛教|天主教|伊斯兰教|宗教事务|僧人|道士|宗教政策",
    "T131": r"广播电视|电视台|广播|频道|有线电视|广电|电视节目|广播电台|机顶盒|卫星电视|电视信号|地方台|电视广告|广播电视局",
    "T056": r"助学金|助学贷款|奖学金|困难补助|学费减免|学生资助|资助金|贫困生|助学|国家助学金|生源地助学贷款|励志奖学金|贫困学生|困难学生",
    "T142": r"农机|农业机械|拖拉机|收割机|农机补贴|农机购置|农机具|旋耕机|播种机|农机作业|农机安全|农机监理|农机合作社|农机化",
    "T058": r"学校食堂|宿舍管理|学生宿舍|校园开放|进校|校门|校园管理|学校后勤|住校|学校住宿|食堂饭菜|宿舍停电|学校门禁|校园安保|校园封闭|学校宿舍|食堂卫生|学生食堂",
    "T157": r"违纪|腐败|贪污|受贿|吃拿卡要|公车私用|乱作为|纪委|纪检|以权谋私|作风问题|八项规定|违规吃喝|形式主义|官僚主义|慢作为|不作为|干部作风|优亲厚友|推诿扯皮",
    "T139": r"村务公开|村委会|村换届|村选举|集体资产|村集体|村账|村务|村干部|村民代表|村民小组|村监会|村两委|村级财务|农村集体|村主任|村支书",
    "T147": r"收养|领养|孤儿|困境儿童|儿童福利|事实无人抚养|弃婴|孤儿院|儿童福利院|领养证|收养登记|寄养|留守儿童",
    "T140": r"禁渔|捕捞|垂钓|电鱼|水产养殖|渔业|渔政|渔民|非法捕捞|鱼塘|网箱养殖|休渔|渔港|渔船|水产|炸鱼|毒鱼",
    "T141": r"畜禽|畜牧|养殖场|动物防疫|检疫|屠宰|生猪|非洲猪瘟|兽医|畜禽养殖|牛羊养殖|养猪场|养鸡场|动物检疫|猪肉检疫|病死猪|养殖药|养殖污染|兽药",
}


def th(t):
    return hashlib.sha1(re.sub(r"\s+", "", str(t or "")).encode("utf-8")).hexdigest()


def h12(s):
    return hashlib.sha1(("p82r2:" + str(s)).encode()).hexdigest()[:16]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--pool-dir", default="/root/autodl-tmp/rads/datasets/phase82/national_pool_v1")
    ap.add_argument("--freeze-pids", default="/root/autodl-tmp/rads/datasets/phase82/exclude_pids_freeze.txt")
    ap.add_argument("--seen-inputs", nargs="*", default=[
        "/root/autodl-tmp/rads/datasets/phase82/freeze_eval_input_v1.parquet",
        "/root/autodl-tmp/rads/datasets/phase82/missing26_candidates_input_v1.parquet",
        "/root/autodl-tmp/rads/datasets/phase82/secondary_candidates_input_v1.parquet",
        "/root/autodl-tmp/rads/datasets/phase81/v2_expand_train_v1.parquet"])
    ap.add_argument("--per-class", type=int, default=220)
    ap.add_argument("--out", default="/root/autodl-tmp/rads/datasets/phase82/round2_underfilled_input_v1.parquet")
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
        d["_new"] = [th(t) not in seen_th for t in d["text"].astype(str)]
        d = d[d["_new"]]
        if not len(d):
            continue
        arr = pa.array(d["text"].astype(str).tolist())
        any_hit = None
        for cid, pat in PATTERNS.items():
            m = pc.fill_null(pc.match_substring_regex(arr, pat), False).to_numpy(zero_copy_only=False)
            if m.any():
                sub = d[m]
                for pid, city, plat, md, text in zip(sub["pid"], sub["city"], sub["platform_key"], sub["message_date"], sub["text"]):
                    if pid in seen_pid:
                        continue
                    picked[cid].append({"pid": pid, "city": city, "platform_key": plat, "message_date": md, "text": str(text), "h": h12(pid)})
        print(f"chunk {i}: " + " ".join(f"{k}={len(v)}" for k, v in picked.items()), flush=True)
    rows = []
    stats = {}
    j = 0
    remaining = set(PATTERNS)
    # round-robin allocation by hash-sorted lists so one pid is used once
    sorted_lists = {k: sorted(v, key=lambda x: x["h"])[: args.per_class * 2] for k, v in picked.items()}
    ptr = {k: 0 for k in sorted_lists}
    used = set()
    while remaining:
        for cid in list(remaining):
            lst = sorted_lists[cid]
            got = 0
            while ptr[cid] < len(lst) and got < args.per_class:
                r = lst[ptr[cid]]; ptr[cid] += 1
                if r["pid"] in used:
                    continue
                used.add(r["pid"]); got += 1; j += 1
                rows.append({"sample_id": f"R{j:04d}", "target_l2": cid, "city": r["city"], "platform_key": r["platform_key"], "message_date": r["message_date"], "text": r["text"]})
            stats[cid] = got
            if ptr[cid] >= len(lst) or got >= args.per_class:
                remaining.discard(cid)
    out = pd.DataFrame(rows)
    out.to_parquet(args.out, index=False)
    print(json.dumps({"total": int(len(out)), "per_class": stats}, ensure_ascii=False))


if __name__ == "__main__":
    main()
