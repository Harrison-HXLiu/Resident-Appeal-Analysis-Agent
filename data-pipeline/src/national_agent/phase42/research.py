"""Read-only facts from published city-quarter products. No mutation of fact packs."""
import calendar
import csv
import os
from functools import lru_cache
from pathlib import Path

import polars as pl
from fastapi import HTTPException

CITY = "reporting_city_id"
Q = "quarter_effective"
L1 = "v3_topic_l1_id"
L2 = "v3_topic_l2_id"


@lru_cache(maxsize=2)
def _profiles(path, mtime):
    with path.open(encoding="utf-8-sig", newline="") as f:
        rows = list(csv.DictReader(f))
    result = {}
    for row in rows:
        key = row.get(CITY, "")
        if not key or key in result:
            raise HTTPException(503, "城市属性表缺少唯一城市代码")
        result[key] = row
    return result


def profiles():
    candidates = []
    if os.getenv("RADS_CITY_PROFILE"):
        candidates.append(Path(os.environ["RADS_CITY_PROFILE"]))
    candidates.append(Path("/srv/rads/phase9/CITY_PROFILE_289_SIX_DIM_MASTER_V1.csv"))
    candidates.append(Path("/srv/rads/city_profile/CITY_PROFILE_289_SIX_DIM_MASTER_V1.csv"))
    candidates.append(Path(__file__).resolve().parents[4] / "research/phase72/city_profiles/CITY_PROFILE_289_WITH_METRICS_V4.csv")
    path = next((p for p in candidates if p.is_file()), candidates[0])
    return _profiles(path, path.stat().st_mtime_ns) if path.is_file() else {}


def attributes(row):
    def clean(v):
        if v is None:
            return ""
        s = str(v).strip()
        return "" if s.lower() in ("", "nan", "none", "null", "unknown") else s

    def year_of(k):
        y = clean(row.get(k + "_year"))
        return y.split(".")[0] if y else ""

    def value(k, unit):
        v, y = clean(row.get(k)), year_of(k)
        if not v:
            return ""
        try:
            fv = float(v)
            num = f"{int(round(fv)):,}" if abs(fv - round(fv)) < 1e-6 and fv >= 1000 else f"{fv:.2f}".rstrip("0").rstrip(".")
        except ValueError:
            num = v
        return f"{num}{unit}（{y}）" if y else f"{num}{unit}"

    def group(k):
        v = clean(row.get(k))
        return v if v and v != "UNKNOWN" else ""

    g4 = group("city_size_group_4")
    if g4:
        size_s = g4 + "（2022年城区规模代理口径）"
    else:
        g2022 = group("city_size_group_2022")
        size_s = (g2022 + "（2022 代理）") if g2022 else ""

    gdp_s = ""
    gdp_v, gdp_y = clean(row.get("gdp_per_capita_yuan")), clean(row.get("gdp_per_capita_year")).split(".")[0]
    if gdp_v:
        try:
            gdp_num = f"{float(gdp_v):,.0f}"
        except ValueError:
            gdp_num = gdp_v
        basis = clean(row.get("gdp_per_capita_basis"))
        basis_txt = "官方公布" if basis == "official_published" else ("同年官方值计算" if basis.startswith("derived") else "")
        tag = "·".join(x for x in (gdp_y, basis_txt) if x)
        gdp_s = f"{gdp_num}元/人（{tag}）" if tag else f"{gdp_num}元/人"

    inc_s = ""
    inc_v, inc_y = clean(row.get("urban_income_yuan")), year_of("urban_income_year")
    if inc_v:
        try:
            inc_num = f"{float(inc_v):,.0f}"
        except ValueError:
            inc_num = inc_v
        inc_s = f"{inc_num}元/人（{inc_y}·城镇）" if inc_y else f"{inc_num}元/人（城镇）"

    igroup = group("industry_structure_group")
    sec_v, ter_v = clean(row.get("second_industry_share")), clean(row.get("third_industry_share"))
    ind_y = clean(row.get("industry_share_year")).split(".")[0]
    if igroup:
        sh_bits = []
        for nm, sv in (("二产", sec_v), ("三产", ter_v)):
            if sv:
                try:
                    sh_bits.append(f"{nm}{float(sv):.1f}%")
                except ValueError:
                    pass
        detail = "·".join(sh_bits + ([ind_y + "年"] if ind_y else []))
        ind_s = f"{igroup}（{detail}）" if detail else igroup
    else:
        industry = "、".join(filter(None, [
            ("二产 " + v if (v := value("second_industry_share", "%")) else ""),
            ("三产 " + v if (v := value("third_industry_share", "%")) else ""),
        ]))
        ind_s = industry

    pgroup = group("population_structure_group")
    m_v = clean(row.get("population_m_pct"))
    m_y = clean(row.get("pop_struct_year")).split(".")[0] or clean(row.get("population_m_year")).split(".")[0]
    if pgroup and m_v:
        try:
            m_txt = f"{float(m_v):.2f}%"
        except ValueError:
            m_txt = m_v
        pop_s = f"{pgroup}（M {m_txt}{('·' + m_y + '年') if m_y else ''}）"
    elif pgroup:
        pop_s = pgroup
    else:
        pop_s = value("population_m_pct", "%") or value("population_m", "")

    return {
        "城市规模": size_s,
        "人均GDP": gdp_s,
        "城镇人均可支配收入": inc_s,
        "产业结构": ind_s,
        "人口结构": pop_s,
        "区域位置": group("region_official"),
        **({"资源型城市": "2013 名单"} if row.get("resource_city_2013") == "YES" else {}),
    }


def catalogue(store):
    tax = store.taxonomy
    return {"cities": {r[CITY]: r["reporting_city_name"] for r in store.city.to_dicts()},
            "l1": {k: tax.l1_name(k) for k in tax.l1_ids},
            "l2": {k: tax.l2_name(k) for k in tax.l2_ids}}


def facts(store, start, end, cities=(), topics=(), quarter=None):
    cat = catalogue(store)
    if (start > end or set(cities) - cat["cities"].keys()
            or set(topics) - (cat["l1"].keys() | cat["l2"].keys())):
        raise HTTPException(422, "统计范围或主题无效")
    cond = pl.col(Q).str.slice(0, 4).is_between(pl.lit(str(start)), pl.lit(str(end)))
    if cities:
        cond &= pl.col(CITY).is_in(list(cities))
    half = quarter == f"{end}-H1"
    if half:
        if cities or topics or start != end:
            raise HTTPException(422, "上半年总报告仅支持单年全国范围")
        cond &= pl.col(Q).is_in([f"{end}-Q1", f"{end}-Q2"])
    elif quarter:
        cond &= pl.col(Q) == quarter
    cq = store.cq.filter(cond)
    if not cq.height:
        raise HTTPException(404, "所选范围暂无有效日期记录")
    rows = store.cq_l2.filter(cond)
    if topics:
        rows = rows.filter(pl.col(L1).is_in(list(topics)) | pl.col(L2).is_in(list(topics)))
        if not rows.height:
            raise HTTPException(404, "所选范围暂无匹配主题")
    total = int(cq["topic_ok_rows"].sum())
    tax = store.taxonomy

    def ranking(frame, key, n, denominator):
        agg = frame.group_by(key).agg(pl.col("messages").sum()).sort(
            ["messages", key], descending=[True, False]).head(n)
        name = tax.l1_name if key == L1 else tax.l2_name
        return [{"id": k, "name": name(k) or k, "count": count,
                 "pct": round(100 * count / denominator, 2) if denominator else None}
                for k, count in agg.iter_rows()]

    def yearly(frame):
        return frame.with_columns(pl.col(Q).str.slice(0, 4).alias("year"))

    annual = yearly(cq).group_by("year").agg(
        pl.col("messages").sum(), pl.col("topic_ok_rows").sum(),
        pl.col(CITY).n_unique().alias("cities"), pl.col(Q).n_unique().alias("quarters")
    ).sort("year").to_dicts()
    by_year = yearly(rows)
    for item in annual:
        ys = by_year.filter(pl.col("year") == item["year"])
        item["matched"] = int(ys["messages"].sum())
        item["leading"] = ranking(ys, L1, 3, item["topic_ok_rows"])
    data = {"start": start, "end": end, "quarter": quarter, "cities": cq[CITY].n_unique(),
            "scope": [cat["cities"][c] for c in cities] or ["全部可归属城市"],
            "topics": [(cat["l1"] | cat["l2"])[k] for k in topics],
            "messages": int(cq["messages"].sum()), "classified": total,
            "matched": int(rows["messages"].sum()), "annual": annual,
            "l1": ranking(rows, L1, 10, total), "l2": ranking(rows, L2, 10, total),
            "reply_dates": int(cq["reply_date_present_rows"].sum()),
            "definition": "有效日期的可报告城市留言。占比分母为范围内全部已分类留言，主题按并集筛选。回复日期存在不等于办结。"}
    profile = profiles()
    if len(cities) == 1:
        city = cities[0]
        data["attributes"] = attributes(profile.get(city, {}))
        data["periods"] = sorted(cq[Q].to_list())
        data["days"] = int(cq["observed_days"].sum())
        history = store.cq.filter((pl.col(CITY) == city) & (pl.col(Q) <= f"{end}-Q4"))
        data["history"] = yearly(history).group_by("year").agg(
            pl.col("messages").sum(), pl.col(Q).n_unique().alias("quarters")).sort("year").to_dicts()
        if not quarter and start == end:
            all_cond = pl.col(Q).str.starts_with(str(start) + "-")
            national = store.cq_l2.filter(all_cond)
            denom = int(store.cq.filter(all_cond)["topic_ok_rows"].sum())
            ref = {v["id"]: v["pct"] for v in ranking(national, L2, 500, denom)}
            data["reference"] = {x["name"]: ref.get(x["id"]) for x in data["l2"]}
    else:
        groups = {}
        for field in ["region_official", "city_size_group_2022", "city_size_group_4", "resource_city_2013",
                      "economic_group", "income_group", "industry_structure_group", "population_structure_group"]:
            lookup = {k: v.get(field) for k, v in profile.items() if v.get(field) not in ("", None, "UNKNOWN")}
            for label in sorted(set(lookup.values())):
                ids = [k for k, v in lookup.items() if v == label]
                part = cq.filter(pl.col(CITY).is_in(ids))
                if not part.height:
                    continue
                subset = rows.filter(pl.col(CITY).is_in(ids))
                base = int(part["topic_ok_rows"].sum())
                groups.setdefault(field, {})[label] = dict(cities=part[CITY].n_unique(), classified=base,
                    matched=int(subset["messages"].sum()), leading=ranking(subset, L1, 3, base))
        data["groups"] = groups
    if not quarter and len(cities) == 1 and start == end and not topics and hasattr(store, "cfg"):
        annual_detail(store, data, cities[0], rows, start)
    if half:
        if cq[Q].n_unique() != 2 or not total:
            raise HTTPException(422, "上半年缺季度或缺少已分类记录")
        data["half_year"] = True
        for topic in data["l1"][:5]:
            topic["details"] = ranking(rows.filter(pl.col(L1) == topic["id"]), L2, 5, topic["count"])
        data["reply_date_share"] = {"pct": round(100 * data["reply_dates"] / data["messages"], 2)}
        data["history_h1"] = []
        for year in range(2017, end):
            mask = pl.col(Q).is_in([f"{year}-Q1", f"{year}-Q2"])
            past = store.cq.filter(mask)
            base = int(past["topic_ok_rows"].sum())
            if past[Q].n_unique() == 2 and base:
                data["history_h1"].append(dict(year=year, cities=past[CITY].n_unique(),
                    classified=base, leading=ranking(store.cq_l2.filter(mask), L1, 10, base)))
    if not quarter:
        add_trends(data, cq, rows, tax)
    return data


def annual_detail(store, data, city, rows, year):
    from .factpack import build_aggregate_issue_descriptions

    policy = store.cfg.section("policy")
    floor = int(policy["min_messages_descriptive"])
    data["floor"] = floor

    class AnnualIssues:
        def l2_ctype_rows(self, city_id, period, topic):
            joint = store.cq_l2_ctype
            return (joint.filter((pl.col(CITY) == city_id) & pl.col(Q).str.starts_with(period+"-")
                                 & (pl.col(L2) == topic))
                    .group_by("v3_predicted_type").agg(pl.col("messages").sum()).to_dicts())

    top = [dict(l2_id=t["id"], l2_name=t["name"], messages=t["count"], share_pct=t["pct"])
           for t in data["l2"] if t["pct"] is not None]
    cards = build_aggregate_issue_descriptions(AnnualIssues(), city, str(year), top, [],
                                               data["classified"], floor)
    data["voices"] = [{"topic": c["topic_name"], "text": c["text"]} for c in cards]
    data["changes"] = []
    previous = (pl.col(CITY) == city) & pl.col(Q).str.starts_with(str(year-1)+"-")
    prior = store.cq.filter(previous)
    before, now = int(prior["topic_ok_rows"].sum()), data["classified"]
    if len(data["periods"]) != 4 or prior[Q].n_unique() != 4 or min(before, now) < floor:
        data["comparison_note"] = "相邻两年未覆盖全部季度或分类量不足，暂不比较年度占比。"
        return

    def counts(frame):
        return dict(frame.group_by(L2).agg(pl.col("messages").sum()).iter_rows())

    a, b = counts(store.cq_l2.filter(previous)), counts(rows)
    if sum(a.values()) != before or sum(b.values()) != now:
        data["comparison_note"] = "二级议题统计不完整，暂不比较。"
        return
    days = int(prior["observed_days"].sum())
    thin = min(days/(365+calendar.isleap(year-1)), data["days"]/(365+calendar.isleap(year)))
    if thin < float(policy.get("min_observed_days_ratio", 0.6)):
        data["comparison_note"] = "观测天数较少，以下为探索性差异。"
    for key in sorted(a.keys() | b.keys()):
        old, new = a.get(key, 0)/before*100, b.get(key, 0)/now*100
        diff = round(new-old, 2)
        if not diff:
            continue
        parent = store.taxonomy.l2_parent(key)
        data["changes"].append(dict(l2_id=key, l2_name=store.taxonomy.l2_name(key),
            l1_id=parent, l1_name=store.taxonomy.l1_name(parent),
            previous_share_pct=round(old,2), current_share_pct=round(new,2),
            diff_pp=diff, direction="up" if diff>0 else "down"))
    data["changes"].sort(key=lambda x: -abs(x["diff_pp"]))
    data["changes"] = data["changes"][:int(store.cfg.section("report")["max_change_cards"])]


def add_trends(data, cq, rows, tax):
    """Track the same themes even when they leave the annual top three."""
    if len(data["annual"]) < 2:
        return
    span = data["end"]-data["start"]+1
    cities = cq.group_by(CITY).agg(pl.col(Q).str.slice(0,4).n_unique().alias("years"))
    stable = cities.filter(pl.col("years")==span)[CITY].to_list()
    data["continuous_cities"] = len(stable)
    topics = [x["id"] for x in data["l1"][:4]]
    for mask, field in [(pl.lit(True), "shares"), (pl.col(CITY).is_in(stable), "continuous_shares")]:
        year = pl.col(Q).str.slice(0,4).alias("year")
        totals = dict(cq.filter(mask).group_by(year).agg(pl.col("topic_ok_rows").sum()).iter_rows())
        values = {(y,k):n for y,k,n in rows.filter(mask).group_by(year,L1)
                  .agg(pl.col("messages").sum()).iter_rows()}
        for r in data["annual"]:
            y = r["year"]
            r[field] = {k: round(values.get((y,k),0)*100/totals[y],2) if totals.get(y) else None
                        for k in topics}
    for topic in data["l1"]:
        sub = (rows.filter(pl.col(L1)==topic["id"]).group_by(L2)
               .agg(pl.col("messages").sum()).sort(["messages", L2], descending=[True,False]).head(2))
        topic["subtopics"] = [{"name": tax.l2_name(k), "count": n} for k,n in sub.iter_rows()]


def type_counts(store, city, periods):
    """Predicted nature of appeals, grouped only for the requested city and periods."""
    selection = (pl.col(CITY) == city) & pl.col(Q).is_in(periods)
    joint = (store.cq_l2_ctype.filter(selection)
             .group_by(L2, "v3_predicted_type").agg(pl.col("messages").sum())
             .sort([L2, "v3_predicted_type"]))
    result = {}
    for topic, kind, count in joint.iter_rows():
        if kind in {"建议", "求助", "咨询", "投诉", "表扬", "举报", "其他"}:
            result.setdefault(topic, {})[kind] = count
    return result
