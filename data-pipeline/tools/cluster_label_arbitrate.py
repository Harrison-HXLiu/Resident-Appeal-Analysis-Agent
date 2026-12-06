"""Gate 2: deterministic keyword-prior arbitration over Qwen cluster labels.

The local model names each cluster; where its L1 choice conflicts with a
strong keyword prior (>=2 hits, and >= qwen_hits + 2), the prior wins and
the override is recorded with the supporting term hits.  This keeps the
final cluster->L1 mapping reproducible and auditable: every decision is a
function of the stored terms, not of another model call.

Outputs (taxonomy/):
  cluster_labeling_final.jsonl  Qwen label + arbitration outcome per cluster
  cluster_l1_weights.json       size-weighted final L1 distribution
"""

from __future__ import annotations

import os

import json
from datetime import datetime, timezone
from pathlib import Path

OUT_DIR = ROOT / "_phase4_semantic_delivery" / "taxonomy"

PRIORS: dict[str, tuple[str, ...]] = {
    "c01_housing": ("物业", "开发商", "房屋", "业主", "房产", "商品房", "交房", "漏水", "电梯",
                    "产权", "拆迁", "安置", "公积金", "烂尾", "维修基金", "租金", "租房", "房贷",
                    "房产证", "过户", "住宅", "小区", "车位"),
    "c02_urban_planning_construction_renewal": ("规划", "建设", "施工", "改造", "道路建设",
                                                "城市更新", "工地", "围挡", "拆迁规划"),
    "c03_urban_management": ("城管", "占道", "违建", "摊贩", "环境卫生", "垃圾", "门头",
                             "渣土", "广告牌", "市容", "洒水"),
    "c04_public_utilities": ("供水", "供电", "停水", "停电", "燃气", "供暖", "自来水", "水电",
                             "供热", "暖气", "缴费"),
    "c05_transport": ("交通", "公交", "地铁", "出租车", "网约车", "停车", "车辆", "车牌",
                      "驾驶证", "红绿灯", "共享单车", "客运", "道路运输", "车管所"),
    "c06_education": ("学校", "入学", "教师", "学费", "招生", "助学金", "高考", "幼儿园",
                      "职业教育", "教育局", "学位"),
    "c07_healthcare": ("医院", "医疗", "医保", "就医", "医生", "挂号", "药品", "卫生院",
                       "报销", "卫健"),
    "c08_social_security_assistance": ("社保", "养老保险", "低保", "救助", "残疾", "五保",
                                       "失业保险", "社会保险", "养老金", "退休"),
    "c09_labor_employment_income": ("工资", "欠薪", "劳动", "工伤", "就业", "招聘", "劳动合同",
                                    "人事", "职称", "事业单位"),
    "c10_environmental_pollution": ("污染", "噪音", "扬尘", "污水", "异味", "油烟", "空气",
                                    "环保", "排放", "焚烧"),
    "c11_public_safety": ("治安", "消防", "诈骗", "火灾", "事故", "赌博", "毒品", "涉黑",
                          "报警", "派出所", "安全隐患", "安全生产", "疫情"),
    "c12_market_regulation_consumer": ("消费", "维权", "价格", "退款", "假冒", "预付卡",
                                       "12315", "食品药品", "商家", "退费"),
    "c13_finance": ("金融", "银行", "贷款", "理财", "非法集资", "信用卡", "保险理赔", "支付"),
    "c14_culture_sports_tourism": ("旅游", "景区", "文化", "体育", "图书馆", "演出", "门票",
                                   "文旅", "体育馆"),
    "c15_agriculture_rural": ("农业", "农村", "农民", "种地", "土地承包", "宅基地", "养殖",
                              "补贴", "乡村"),
    "c16_civil_affairs": ("婚姻", "离婚", "登记", "殡葬", "收养", "养老院", "社区", "居委会",
                          "民政", "低保申请"),
    "c17_government_services": ("政务", "窗口", "办事", "审批", "服务大厅", "一网通办",
                                "12345", "干部", "作风", "证照"),
    "c18_other_comprehensive": ("咨询", "建议", "感谢", "其他"),
}


def hits_for(terms: list[str], keywords: tuple[str, ...]) -> list[str]:
    found: list[str] = []
    for kw in keywords:
        if any(kw in term for term in terms):
            found.append(kw)
    return found


def main() -> int:
    labeled = [json.loads(line) for line in
               (OUT_DIR / "cluster_labeling.jsonl").read_text(encoding="utf-8").splitlines() if line.strip()]
    terms_by_cluster = {}
    for line in (OUT_DIR / "cluster_terms.jsonl").read_text(encoding="utf-8").splitlines():
        if line.strip():
            item = json.loads(line)
            terms_by_cluster[item["cluster"]] = item["terms"]

    final_rows = []
    weights: dict[str, float] = {}
    overrides = 0
    for row in labeled:
        terms = terms_by_cluster.get(row["cluster"], [])
        qwen_l1 = row["l1_id"]
        scored = {l1: hits_for(terms, kws) for l1, kws in PRIORS.items()}
        best_l1, best_hits = qwen_l1, scored.get(qwen_l1, [])
        for l1, hits in scored.items():
            if len(hits) > len(best_hits) or (len(hits) == len(best_hits) and l1 == qwen_l1):
                if len(hits) > len(best_hits):
                    best_l1, best_hits = l1, hits
        override = (
            best_l1 != qwen_l1
            and len(best_hits) >= 2
            and len(best_hits) >= len(scored.get(qwen_l1, [])) + 2
        )
        final_l1 = best_l1 if override else qwen_l1
        if override:
            overrides += 1
        weights[final_l1] = weights.get(final_l1, 0.0) + row["size"]
        final_rows.append({
            "cluster": row["cluster"],
            "size": row["size"],
            "qwen_l1_id": qwen_l1,
            "final_l1_id": final_l1,
            "l2_name": row["l2_name"],
            "arbitrated": override,
            "prior_hits": best_hits[:6] if override else [],
            "qwen_prior_hits": scored.get(qwen_l1, [])[:6],
        })

    with (OUT_DIR / "cluster_labeling_final.jsonl").open("w", encoding="utf-8") as handle:
        for row in final_rows:
            handle.write(json.dumps(row, ensure_ascii=False) + "\n")
    total = sum(weights.values()) or 1.0
    summary = {
        "arbitration_version": "cluster-label-arbitration-1.0.0",
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "clusters": len(final_rows),
        "overrides": overrides,
        "l1_weights": {k: round(v, 1) for k, v in sorted(weights.items(), key=lambda kv: -kv[1])},
        "l1_share": {k: round(v / total, 4) for k, v in sorted(weights.items(), key=lambda kv: -kv[1])},
    }
    (OUT_DIR / "cluster_l1_weights.json").write_text(
        json.dumps(summary, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps(summary, ensure_ascii=False, indent=1))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
