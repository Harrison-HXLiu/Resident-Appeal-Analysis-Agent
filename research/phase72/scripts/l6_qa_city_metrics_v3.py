"""QA for PROVINCIAL_CITY_METRICS_V3.csv — 与 l6_qa_city_metrics_v2.py 同规则，路径改为 V3。

额外增加：
  * raw_number 必须字面出现在 evidence_snippet 中（否则标记）；
  * 数值前 14 字若出现 增长/比上年/由上年 等，标记为可能的基期或增速陷阱；
  * 三次产业占比三项求和检查。
"""
import io
import re
import sys
from pathlib import Path

import pandas as pd

sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding="utf-8")

K = Path(__file__).resolve().parents[1]
V3 = K / "05_city_profiles/PROVINCIAL_CITY_METRICS_V3.csv"
OUT = K / "05_city_profiles/PROVINCIAL_CITY_METRICS_V3_QA.csv"

BOUNDS = {
    "gdp_yi": (50, 60000, "亿元"),
    "gdp_per_capita_yuan": (15000, 400000, "元"),
    "permanent_pop_wan": (15, 3500, "万人"),
    "urban_income_yuan": (15000, 130000, "元"),
    "rural_income_yuan": (6000, 80000, "元"),
    "all_income_yuan": (10000, 120000, "元"),
    "first_industry_share": (0, 60, "%"),
    "second_industry_share": (5, 90, "%"),
    "third_industry_share": (5, 95, "%"),
}

BASE_TRAP = re.compile(r"(由上年|比上年|上年同期|同比增长|增长|下降|提高|降低)")
d = pd.read_csv(V3)


def num_forms(x):
    out = set()
    try:
        f = float(x)
    except (TypeError, ValueError):
        return {str(x)} if pd.notna(x) else set()
    out.add(str(int(f)) if f == int(f) else str(f))
    out.add(f"{f:g}")
    out.add(f"{f:.1f}")
    out.add(f"{f:.2f}")
    return {s for s in out if s}


flags = []
for i, r in d.iterrows():
    reasons = []
    lo, hi, unit = BOUNDS.get(r["metric"], (None, None, None))
    v = r["value"]
    if lo is not None and pd.notna(v) and not (lo <= v <= hi):
        reasons.append(f"out_of_range[{lo},{hi}]")
    snip = str(r["evidence_snippet"] or "")
    forms = num_forms(r["raw_number"])
    idx = -1
    for f in forms:
        j = snip.find(f)
        if j >= 0 and (idx < 0 or j < idx):
            idx = j
    if idx < 0 and snip:
        reasons.append("raw_number_not_in_snippet")
    if idx > 0:
        before = snip[max(0, idx - 14):idx]
        if BASE_TRAP.search(before):
            reasons.append(f"possible_base_or_rate_trap(before='{before}')")
        if snip[idx - 1] in "。；;、":
            reasons.append("number_follows_sentence_break")
    if reasons:
        flags.append({"row": i, "province": r["province"], "city_name": r["city_name"],
                      "metric": r["metric"], "value": v, "raw_number": r["raw_number"],
                      "source_url": r["source_url"], "reasons": "; ".join(reasons),
                      "snippet_head": snip[:160]})

f = pd.DataFrame(flags)
f.to_csv(OUT, index=False, encoding="utf-8-sig")

print(f"rows={len(d)} flagged={len(f)} ({len(f)/max(1,len(d)):.1%})")
if len(f):
    print("\nflag reason counts:")
    print(f["reasons"].str.split("; ").explode().value_counts().to_string())
    print("\nsample flags:")
    print(f.head(20)[["city_name", "metric", "value", "reasons"]].to_string())

sh = d[d["metric"].isin(["first_industry_share", "second_industry_share", "third_industry_share"])]
piv = sh.pivot_table(index=["province", "city_name"], columns="metric", values="value")
if not piv.empty:
    piv["sum"] = piv.sum(axis=1)
    bad = piv[(piv["sum"] < 95) | (piv["sum"] > 105)]
    print(f"\nindustry-share triples={len(piv)} sum_out_of_[95,105]={len(bad)}")
    if len(bad):
        print(bad.head(10).to_string())
print("\nQA file:", OUT)
