#!/usr/bin/env python3
"""Phase 8.2 — local warehouse reconciliation and Phase 8.2 candidate sampling.
Streams warehouse/enriched/messages to:
1) reproduce/lock the 4,582,548 -> 4,558,403 -> 1,992,550 reconciliation;
2) build the Phase 8.2 research pool and sample a frozen evaluation candidate set (random / long-tail / boundary / multi-topic),
   disjoint (by message_id and exact text hash) from all previously used Phase 8.1 datasets;
3) retrieve candidate messages for the 26 L2 classes lacking v2expand training support.
Raw text stays local; only redacted subsets are exported for AutoDL annotation in a later step."""
from __future__ import annotations

import collections
import glob
import hashlib
import json
import re
import sys
import time
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc

ACTIVE82 = Path(__file__).resolve().parents[3]
ROOT = ACTIVE82.parents[1]
ACTIVE81 = ROOT / "02_ACTIVE/phase81_cloud_research"
OUT_DATA = ACTIVE82 / "02_data"
OUT_CTRL = ACTIVE82 / "00_control"
SEED = "phase82-20261215"

MISSING26 = {
    "T011": r"购房补贴|车位补贴|装修补贴|房价|限购|限售|房贷利率|契税补贴|人才购房|住房政策|房价过高|房价下跌",
    "T012": r"烂尾|保交楼|停工|复工|资金监管|延期交付|逾期交房|开发商跑路|楼盘停工|停工楼盘",
    "T013": r"加装电梯|电梯加装|增设电梯|旧楼电梯|老楼装电梯|电梯安装",
    "T055": r"高校|大学|学院|研究生|本科|独立学院|转设|院系|高校管理|校园招聘",
    "T056": r"助学金|助学贷款|奖学金|困难补助|学费减免|学生资助|资助金",
    "T057": r"新建学校|学校新建|迁建|学校建设|学校更名|布局调整|新建校区|扩建学校|学校搬迁",
    "T058": r"学校食堂|宿舍管理|学生宿舍|校园开放|进校|校门|校园管理|学校后勤|住校|学校住宿",
    "T059": r"学区|划片|就近入学|入学规则|对口学校|学位划分|多校划片|学位片区",
    "T076": r"育儿补贴|生育补贴|独生子女|计划生育|计生|生育奖励|生育支持|奖励扶助|生二胎|三孩",
    "T090": r"外卖骑手|骑手|网约车司机|外卖员|快递员|外卖小哥|平台用工|灵活就业|派单|算法",
    "T091": r"机关事业单位|事业编|公务员|绩效工资|津补贴|教师工资|事业单位待遇|车补|乡镇补贴|事业人员",
    "T099": r"生态破坏|非法采矿|盗采|毁林|造林|绿化修复|水土保持|矿山修复|生态修复|非法采砂|毁坏林地",
    "T100": r"野生动物|捕猎|猎捕|野味|珍稀动物|候鸟|保护动物|贩卖野生动物|非法狩猎",
    "T101": r"节能减排|能耗|碳排放|双碳|低碳|环保改造|限电|能耗双控|绿色低碳|节能降耗",
    "T109": r"防汛|抗旱|气象|暴雨预警|人工增雨|防洪|地质灾害|气象预报|防灾|减灾",
    "T125": r"股票|证券|基金|上市公司|股市|内幕交易|退市|证监会|证券交易",
    "T131": r"广播电视|电视台|广播|频道|有线电视|广电|电视节目|广播电台",
    "T132": r"文物|文化遗产|非遗|古迹|古建筑|文物保护|历史建筑|非物质文化遗产",
    "T133": r"网络游戏|网游|游戏防沉迷|网络文学|出版物|盗版|直播打赏|低俗|网络文化",
    "T139": r"村务公开|村委会|村换届|村选举|集体资产|村集体|村账|村务|村干部",
    "T140": r"禁渔|捕捞|垂钓|电鱼|水产养殖|渔业|渔政|渔民|非法捕捞",
    "T141": r"畜禽|畜牧|养殖场|动物防疫|检疫|屠宰|生猪|非洲猪瘟|兽医|畜禽养殖",
    "T142": r"农机|农业机械|拖拉机|收割机|农机补贴|农机购置|农机具",
    "T147": r"收养|领养|孤儿|困境儿童|儿童福利|事实无人抚养|弃婴",
    "T148": r"宗教|寺庙|教堂|清真寺|宗教场所|教职人员|烧香|佛事|宗教活动",
    "T157": r"违纪|腐败|贪污|受贿|吃拿卡要|公车私用|乱作为|纪委|纪检|以权谋私|作风问题|八项规定",
}
LONGTAIL_RE = "|".join(r"(?:" + p + r")" for p in MISSING26.values())
BOUNDARY_RE = (r"(?:营业执照|许可证|证照|资质|审批).{0,25}(?:窗口|政务|办事|流程|材料|户口|户籍|身份证|落户)|"
               r"(?:户口|户籍|身份证|居住证|落户).{0,25}(?:入学|学区|社保|不动产|证照|办理)|"
               r"(?:路灯|井盖|护栏|路面|人行道|市政设施|道路).{0,25}(?:城管|市容|占道|摆摊|乱堆|环卫)|"
               r"(?:占道|摆摊|市容|乱堆).{0,25}(?:路灯|井盖|护栏|路面|人行道|道路)|"
               r"(?:职称|职业资格|证书).{0,25}(?:招聘|事业单位|教师|公务员|考试)|"
               r"(?:物业|小区|业主|电梯|交房).{0,25}(?:违建|城管|市容|占道)|"
               r"(?:学区|划片|入学).{0,25}(?:户籍|户口|居住证|房产|不动产)")
MULTI_CUE_RE = r"另外|此外|同时|还有|以及|并且|其次|再就是|而且|加上|不仅如此"
L1_DOMAIN_KW = {
    "L01": r"住房|物业|小区|房屋|交房|电梯|房产|楼盘|业主|保障房|公积金|产权",
    "L02": r"道路|桥梁|规划|城建|市政工程|拆迁|棚改|旧改|施工|建设",
    "L03": r"城管|市容|占道|违建|垃圾|环卫|乱堆|摆摊|井盖|路灯",
    "L04": r"供水|供电|燃气|停水|停电|供暖|自来水|水电|公交站台|排水|污水",
    "L05": r"公交|地铁|停车|交通|道路拥堵|信号灯|驾照|车辆|出租车|网约车",
    "L06": r"学校|教师|学生|幼儿园|小学|中学|教育|入学|学区|校园|补课",
    "L07": r"医院|医生|医保?|医疗|就医|挂号|卫生院|药品",
    "L08": r"社保|医保|养老|低保|救助|残疾|优抚|退休|抚恤|五保",
    "L09": r"工资|欠薪|劳动合同|就业|招聘|社保缴费|工伤|劳动仲裁|事业单位|职业技能",
    "L10": r"噪音|噪声|污染|异味|油烟|扬尘|环境|环保|臭气|排污",
    "L11": r"安全|消防|治安|诈骗|赌博|报警|事故|隐患|应急",
    "L12": r"消费|退款|商家|虚假宣传|价格|收费|市场|营业执照|合同",
    "L13": r"银行|贷款|保险|金融|理财|证券|基金|征信",
    "L14": r"旅游|景区|文化|体育|图书馆|文物|广电|网吧|游戏",
    "L15": r"农村|农业|土地|宅基地|村|农户|农机|渔业|畜牧|征地",
    "L16": r"民政|婚姻|收养|低保?|殡葬|社区|养老|宗教|儿童",
    "L17": r"政务|办事|窗口|审批|户籍|身份证|证照|信息公开|12345|热线",
    "L18": r"其他",
}


def h12(s: str) -> str:
    return hashlib.sha1((SEED + ":" + str(s)).encode("utf-8")).hexdigest()[:16]


def text_hash(t: str) -> str:
    norm = re.sub(r"\s+", "", str(t or ""))
    return hashlib.sha1(norm.encode("utf-8")).hexdigest()


def load_used_hashes():
    used_text, used_ids = set(), set()
    files = [
        ACTIVE81 / "04_datasets/empirical_sample_v1/empirical_sample_100k_v1.parquet",
        ACTIVE81 / "04_datasets/upload/teacher_v01_work.parquet",
        ACTIVE81 / "04_datasets/upload/teacher_v01_inherit_train.parquet",
        ACTIVE81 / "04_datasets/upload/v2_expand_train_v1.parquet",
        ACTIVE81 / "04_datasets/upload/teacher_v01_review_queue.parquet",
        ACTIVE81 / "04_datasets/upload/teacher_v01_secondary_focus_train.parquet",
        ACTIVE81 / "07_empirical/holdout585_input_v1.parquet",
        ACTIVE81 / "07_empirical/study2250_input_v1.parquet",
        ACTIVE81 / "05_attributes/attribute_candidate_sample_1200_v1.parquet",
    ]
    info = {}
    for f in files:
        if not f.exists():
            continue
        d = pd.read_parquet(f, columns=["text"])
        hs = {text_hash(t) for t in d["text"].astype(str)}
        used_text |= hs
        if "sample_id" in d.columns:
            used_ids |= set(d["sample_id"].astype(str))
        info[f.name] = len(d)
    return used_text, used_ids, info


def main():
    t0 = time.time()
    OUT_DATA.mkdir(parents=True, exist_ok=True)
    ann_map = pd.read_parquet(ROOT / "02_ACTIVE/phase72_teacher_multilabel/04_datasets/ALL_TEACHER_MAPPING.parquet")
    ann_ids = set(ann_map["message_id"].dropna().astype(str))
    test_map = pd.read_parquet(ROOT / "02_ACTIVE/phase72_teacher_multilabel/07_model_evaluation/INDEPENDENT_TEST_MAPPING.parquet")
    test_ids = set(test_map["message_id"].dropna().astype(str))
    used_text, used_ids, used_info = load_used_hashes()
    print("used datasets:", used_info, "text hashes:", len(used_text), flush=True)
    frames = []
    counters = collections.Counter()
    files = sorted(glob.glob(str(ROOT / "warehouse/enriched/messages/*.parquet")))
    cols = ["message_id", "record_city_name", "source_city_name", "platform_key", "message_date", "title", "body",
            "analytics_eligible", "is_current", "content_hash", "raw_category", "reply_date", "reply_body", "department", "identity_key"]
    for i, f in enumerate(files):
        d = pd.read_parquet(f, columns=cols)
        counters["total_rows"] += len(d)
        cur = d[d["is_current"] == True]
        counters["current_rows"] += len(cur)
        a = cur[cur["analytics_eligible"] == True]
        counters["analytics_current_rows"] += len(a)
        counters["current_distinct_identity"] += 0  # computed after concat below if needed
        city = a["record_city_name"].fillna(a["source_city_name"])
        a = a.assign(city=city)
        a = a[a["city"].notna()]
        a = a[~a["message_id"].astype(str).isin(ann_ids | test_ids)]
        text = (a["title"].fillna("") + " " + a["body"].fillna("")).str.strip()
        a = a.assign(text=text)
        a = a[(a["text"].str.len() >= 15) & (a["text"].str.len() <= 2000)]
        frames.append(a[["message_id", "city", "platform_key", "message_date", "reply_date", "reply_body", "raw_category",
                         "department", "content_hash", "identity_key", "text"]])
        if i % 100 == 0:
            print(f"read {i}/{len(files)} rows_kept_so_far={sum(len(x) for x in frames)} elapsed={time.time()-t0:.1f}s", flush=True)
    pool = pd.concat(frames, ignore_index=True)
    counters["after_id_and_len_filters"] = len(pool)
    counters["distinct_message_id_before_dedup"] = int(pool["message_id"].nunique())
    pool = pool.drop_duplicates("content_hash").drop_duplicates("message_id").reset_index(drop=True)
    counters["dedup_pool_rows"] = len(pool)
    counters["dedup_pool_cities"] = int(pool["city"].nunique())
    print("reconciliation counters:", dict(counters), flush=True)
    recon = {
        "generated_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
        "source": "local warehouse/enriched/messages (677 shards) + Phase 8.1 pool rules",
        "counters": dict(counters),
        "phase81_reference": {"current_message_index_rows": 4582548, "dedup_pool_rows_phase81": 1992550, "phase81_excluded_teacher_ids": len(ann_ids), "phase81_excluded_test_ids": len(test_ids)},
        "notes": ["Dedup pool reproduces the Phase 8.1 pool rule (is_current & analytics_eligible & city & not teacher/blind ids & text length 15-2000 & drop dup content_hash then message_id).",
                  "4,558,403 stat-usable rows to be reconciled from formal statistics manifests separately; dedup pool results must never be reported as full 4.58M processed."],
    }
    (OUT_CTRL / "RECONCILIATION_POOL_V1.json").write_text(json.dumps(recon, ensure_ascii=False, indent=2), encoding="utf-8")

    # mark text hashes of prior-used datasets to exclude from frozen eval
    pool_th = [text_hash(t) for t in pool["text"]]
    pool["th"] = pool_th
    pool["used_text"] = pool["th"].isin(used_text)
    pool["h"] = [h12(m) for m in pool["message_id"].astype(str)]
    base = pool[~pool["used_text"]].copy()
    print("pool excluding used text hashes:", len(base), "excluded:", int(pool["used_text"].sum()), flush=True)

    # ---- frozen eval candidates ----
    picks = []

    def take(df, n, stratum, exclude_ids):
        d = df[~df["message_id"].isin(exclude_ids)].sort_values("h").head(n).copy()
        d["stratum"] = stratum
        exclude_ids.update(set(d["message_id"].astype(str)))
        return d
    used_freeze_ids = set()
    rand = take(base, 400, "random", used_freeze_ids)
    picks.append(rand)
    # long-tail via pyarrow regex
    text_arr = pa.array(base["text"].tolist())
    print("matching long-tail...", flush=True)
    m_lt = pc.fill_null(pc.match_substring_regex(text_arr, LONGTAIL_RE), False).to_numpy(zero_copy_only=False)
    lt = take(base[m_lt], 300, "long_tail", used_freeze_ids)
    picks.append(lt)
    print("matching boundary...", flush=True)
    m_bd = pc.fill_null(pc.match_substring_regex(text_arr, BOUNDARY_RE), False).to_numpy(zero_copy_only=False)
    bd = take(base[m_bd], 250, "boundary", used_freeze_ids)
    picks.append(bd)
    print("matching multi-topic...", flush=True)
    m_mc = pc.fill_null(pc.match_substring_regex(text_arr, MULTI_CUE_RE), False).to_numpy(zero_copy_only=False)
    mc_cand = base[m_mc]
    dom_pats = {k: re.compile(v) for k, v in L1_DOMAIN_KW.items() if k != "L18"}
    mc_list, mc_n = [], 0
    for mid, txt in zip(mc_cand["message_id"].astype(str), mc_cand["text"].astype(str)):
        hits = sum(1 for p in dom_pats.values() if p.search(txt))
        if hits >= 2:
            mc_list.append((mid, hits))
    mc_ids = {m for m, _ in mc_list}
    mc = take(base[base["message_id"].astype(str).isin(mc_ids)], 250, "multi_topic", used_freeze_ids)
    picks.append(mc)
    ev = pd.concat(picks, ignore_index=True)
    print("freeze candidate counts:", ev["stratum"].value_counts().to_dict(), "total", len(ev), flush=True)

    # ---- missing-26 retrieval (exclude all freeze candidates) ----
    bg = base[~base["message_id"].isin(used_freeze_ids)].copy()
    print("base for missing-26 retrieval:", len(bg), flush=True)
    bg_text = pa.array(bg["text"].tolist())
    ret_frames = []
    info = {}
    for cid, pat in MISSING26.items():
        mask = pc.fill_null(pc.match_substring_regex(bg_text, pat), False).to_numpy(zero_copy_only=False)
        hits = bg[mask]
        info[cid] = int(len(hits))
        if len(hits):
            h = hits.sort_values("h").head(150).copy()
            h["target_l2"] = cid
            ret_frames.append(h)
        print(f"retrieve {cid}: hits={len(hits)} kept={min(len(hits),150)}", flush=True)
    ret = pd.concat(ret_frames, ignore_index=True) if ret_frames else pd.DataFrame()
    ret_cols = ["message_id", "city", "platform_key", "message_date", "text", "target_l2"]
    ev_cols = ["message_id", "city", "platform_key", "message_date", "text", "stratum"]
    ev[ev_cols].to_parquet(OUT_DATA / "freeze_eval_candidates_v1_local.parquet", index=False)
    ret[ret_cols].to_parquet(OUT_DATA / "missing26_candidates_v1_local.parquet", index=False)
    stats = {"freeze": ev["stratum"].value_counts().to_dict(), "freeze_n": int(len(ev)), "freeze_cities": int(ev["city"].nunique()),
             "missing26_hits": info, "missing26_kept_rows": int(len(ret)), "missing26_classes_with_hits": int(sum(1 for v in info.values() if v > 0)),
             "elapsed_s": round(time.time() - t0, 1)}
    (OUT_CTRL / "PHASE82_SAMPLING_STATS_V1.json").write_text(json.dumps(stats, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({k: stats[k] for k in ["freeze", "freeze_n", "missing26_kept_rows", "missing26_classes_with_hits", "elapsed_s"]}, ensure_ascii=False))


if __name__ == "__main__":
    main()
