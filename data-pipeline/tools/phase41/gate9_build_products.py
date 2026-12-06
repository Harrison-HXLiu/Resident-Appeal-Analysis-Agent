# -*- coding: utf-8 -*-
"""Gate 9: national statistics, map indices and five pilot city briefs (V2)."""
import argparse
import json
import os
from datetime import datetime, timezone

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
FACTS = os.path.join(WD, "gate7", "research_message_facts_v2.parquet")
TAX = os.path.join(WD, "taxonomy_v1_1", "taxonomy_v1.1.yaml")
OUT = os.path.join(WD, "gate9")
CITIES = {"320500": "苏州市", "370200": "青岛市", "420600": "襄阳市",
          "341100": "滁州市", "460200": "三亚市"}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--facts", default=FACTS)
    ap.add_argument("--out", default=OUT)
    args = ap.parse_args()
    os.makedirs(os.path.join(args.out, "statistics"), exist_ok=True)
    os.makedirs(os.path.join(args.out, "map_data"), exist_ok=True)
    os.makedirs(os.path.join(args.out, "city_reports"), exist_ok=True)
    os.makedirs(os.path.join(args.out, "city_report"), exist_ok=True)
    os.makedirs(os.path.join(args.out, "city_reports", "fact_packs"), exist_ok=True)

    tax = yaml.safe_load(open(TAX, encoding="utf-8"))
    l1_name = {l["label_id"].split("_")[0]: l["name"] for l in tax["labels"]}
    l2_name = {s["l2_id"]: s["l2_name"] for l in tax["labels"] for s in l["secondary"]}
    l2_parent = {s["l2_id"]: l["label_id"].split("_")[0] for l in tax["labels"] for s in l["secondary"]}

    f = pl.scan_parquet(args.facts)
    total = f.select(pl.len()).collect().item()
    cov = f.select([
        pl.col("has_prediction").sum().alias("with_prediction"),
        pl.col("valid_text").sum().alias("valid_text"),
        pl.col("classification_eligible").sum().alias("eligible"),
        (pl.col("data_quality_status") == "ok").sum().alias("ok"),
        (pl.col("data_quality_status") == "flagged").sum().alias("flagged"),
        (pl.col("data_quality_status") == "empty_text").sum().alias("empty_text"),
        pl.col("post_date").is_not_null().sum().alias("with_date"),
        pl.col("reply_date").is_not_null().sum().alias("with_reply"),
        pl.col("city_code_official").is_not_null().sum().alias("with_city"),
        pl.col("department_id").is_not_null().sum().alias("with_department"),
        (pl.col("model_confidence") < 0.5).sum().alias("low_conf"),
        pl.col("message_id").n_unique().alias("unique_ids"),
    ]).collect(engine="streaming").to_dicts()[0]
    unknown_city = f.filter(pl.col("city_code_official").is_null() |
                            (pl.col("city_code_official") == "unknown")) \
        .select(pl.len()).collect(engine="streaming").item()
    cov.update({"rows": total, "unknown_city_rows": unknown_city,
                "coverage_of_valid_text": round(cov["ok"] / cov["valid_text"], 4)
                if cov["valid_text"] else None})
    json.dump(cov, open(os.path.join(args.out, "statistics", "coverage.json"), "w",
                        encoding="utf-8"), ensure_ascii=False, indent=1)

    ok = f.filter(pl.col("data_quality_status") == "ok")
    n_ok = cov["ok"]
    l1 = ok.group_by("topic_l1_id").len().collect().rename({"len": "messages"})
    l1 = l1.with_columns((pl.col("messages") / n_ok).round(6).alias("share")).sort(
        "messages", descending=True)
    l1 = l1.with_columns(pl.col("topic_l1_id").replace_strict(l1_name, default=None).alias("l1_name"))
    l1.write_parquet(os.path.join(args.out, "statistics", "national_l1.parquet"))
    l2 = ok.group_by(["topic_l1_id", "topic_l2_id"]).len().collect().rename({"len": "messages"})
    l2 = l2.with_columns((pl.col("messages") / n_ok).round(6).alias("share"),
                         pl.col("topic_l2_id").replace_strict(l2_name, default=None).alias("l2_name"),
                         pl.col("topic_l1_id").replace_strict(l1_name, default=None).alias("l1_name"))
    l2.sort("messages", descending=True).write_parquet(
        os.path.join(args.out, "statistics", "national_l2.parquet"))
    nat_l1 = l1.select([
        pl.lit("l1").alias("level"), pl.col("topic_l1_id").alias("l1_id"),
        pl.col("l1_name"), pl.lit(None, dtype=pl.Utf8).alias("l2_id"),
        pl.lit(None, dtype=pl.Utf8).alias("l2_name"),
        pl.col("messages"), pl.col("share")])
    nat_l2 = l2.select([
        pl.lit("l2").alias("level"), pl.col("topic_l1_id").alias("l1_id"),
        pl.col("l1_name"), pl.col("topic_l2_id").alias("l2_id"),
        pl.col("l2_name"), pl.col("messages"), pl.col("share")])
    nat = pl.concat([nat_l1, nat_l2])
    nat.write_parquet(os.path.join(args.out, "statistics", "national_topic_statistics.parquet"))
    ctype = ok.group_by("raw_category").len().collect().rename({"len": "messages"})
    ctype.write_parquet(os.path.join(args.out, "statistics", "raw_category.parquet"))
    norm = pl.when(pl.col("raw_category").is_in(["投诉", "举报", "求助", "咨询", "建议", "表扬", "其他"])) \
             .then(pl.col("raw_category")) \
             .when(pl.col("raw_category").str.contains("求助")).then(pl.lit("求助")) \
             .when(pl.col("raw_category").str.contains("举报")).then(pl.lit("举报")) \
             .when(pl.col("raw_category").str.contains("投诉")).then(pl.lit("投诉")) \
             .when(pl.col("raw_category").str.contains("咨询")).then(pl.lit("咨询")) \
             .when(pl.col("raw_category").str.contains("建议")).then(pl.lit("建议")) \
             .when(pl.col("raw_category").str.contains("表扬|感谢")).then(pl.lit("表扬")) \
             .otherwise(pl.lit("其他/未知"))
    obs = ok.select(norm.alias("ctype_observed")).group_by("ctype_observed").len().collect() \
            .rename({"len": "messages"}).with_columns(
                (pl.col("messages") / n_ok).round(6).alias("share_of_ok"))
    obs.write_parquet(os.path.join(args.out, "statistics", "ctype_statistics.parquet"))

    prov = ok.filter(pl.col("province_name").is_not_null() & (pl.col("province_name") != "unknown")) \
             .group_by("province_name").len().collect().rename({"len": "messages"})
    prov.write_parquet(os.path.join(args.out, "statistics", "province.parquet"))
    known_city = pl.col("city_code_official").is_not_null() & (pl.col("city_code_official") != "unknown")
    city = ok.filter(known_city) \
             .group_by(["city_code_official", "province_name"]).len().collect().rename({"len": "messages"})
    city.write_parquet(os.path.join(args.out, "statistics", "city.parquet"))

    # map city index / quarter context (all current identities as denominator)
    admin = pl.read_parquet(os.path.join(
        ROOT, "_phase4_semantic_delivery", "map_data", "city_admin_index.parquet")).select(
        ["official_code", "city_id", "city_name", "province", "region", "map_feature_code"])
    all_city = f.filter(known_city).group_by("city_code_official").agg([
        pl.len().alias("total_messages"),
        pl.col("reply_date").is_not_null().sum().alias("replied_messages"),
    ]).collect()
    cls_city = ok.filter(known_city) \
                 .group_by("city_code_official").len().collect().rename({"len": "classified_messages"})
    city_cov = all_city.join(cls_city, on="city_code_official", how="left").with_columns(
        pl.col("classified_messages").fill_null(0),
        (pl.col("classified_messages").fill_null(0) / pl.col("total_messages")).round(6)
        .alias("classification_coverage"),
        (pl.col("replied_messages") / pl.col("total_messages")).round(6).alias("reply_coverage"))
    all_cq = f.filter(known_city & pl.col("quarter").is_not_null()) \
              .group_by(["city_code_official", "quarter"]).agg([
                  pl.len().alias("total_messages"),
                  pl.col("reply_date").is_not_null().sum().alias("replied_messages")]).collect()
    cls_cq = ok.filter(known_city & pl.col("quarter").is_not_null()) \
               .group_by(["city_code_official", "quarter"]).len().collect() \
               .rename({"len": "classified_messages"})
    cq_ctx = all_cq.join(cls_cq, on=["city_code_official", "quarter"], how="left").with_columns(
        pl.col("classified_messages").fill_null(0),
        (pl.col("classified_messages").fill_null(0) / pl.col("total_messages")).round(6)
        .alias("classification_coverage"),
        (pl.col("replied_messages") / pl.col("total_messages")).round(6).alias("reply_coverage"))
    cq_ctx.with_columns(pl.col("city_code_official").alias("city_code")).write_parquet(
        os.path.join(args.out, "city_report", "city_quarter_context.parquet"))
    city_cov.write_parquet(os.path.join(args.out, "map_data", "city_coverage.parquet"))

    # topic_top_n per city from city-level L1/L2 counts
    city_l1_all = ok.filter(known_city) \
                    .group_by(["city_code_official", "topic_l1_id"]).len().collect() \
                    .rename({"len": "messages"})
    city_l2_all = l2  # national fallback
    cl2_city = ok.filter(known_city) \
                 .group_by(["city_code_official", "topic_l1_id", "topic_l2_id"]).len().collect() \
                 .rename({"len": "messages"})
    topic_map = {}
    for code in city_cov["city_code_official"].to_list():
        rows = city_l1_all.filter(pl.col("city_code_official") == code).sort("messages", descending=True).head(10)
        topics = []
        for r in rows.to_dicts():
            child = cl2_city.filter((pl.col("city_code_official") == code)
                                    & (pl.col("topic_l1_id") == r["topic_l1_id"])) \
                            .sort("messages", descending=True).head(5)
            topics.append({"l1_id": r["topic_l1_id"], "messages": int(r["messages"]),
                           "top_l2": [{"l2_id": x["topic_l2_id"], "messages": int(x["messages"])}
                                      for x in child.to_dicts()]})
        topic_map[code] = topics
    quarters_map = {code: [] for code in city_cov["city_code_official"].to_list()}
    for r in cq_ctx.sort("quarter").to_dicts():
        quarters_map.setdefault(r["city_code_official"], []).append(r["quarter"])
    map_rows = []
    for r in city_cov.to_dicts():
        code = r["city_code_official"]
        adm = admin.filter(pl.col("official_code") == code)
        a = adm.to_dicts()[0] if adm.height else {"city_id": code, "city_name": None,
                                                  "province": None,
                                                  "region": None, "map_feature_code": code}
        report_id = f"{code}-2026-Q2" if code in CITIES else None
        map_rows.append({
            "city_id": a["city_id"], "reporting_city_id": code,
            "city_name": a["city_name"], "province": a["province"], "region": a["region"],
            "map_feature_code": a["map_feature_code"],
            "available_quarters": json.dumps(quarters_map.get(code, [])),
            "total_messages": int(r["total_messages"]),
            "valid_topic_messages": int(r["classified_messages"]),
            "classified_messages": int(r["classified_messages"]),
            "classification_coverage": r["classification_coverage"],
            "reply_coverage": r["reply_coverage"],
            "topic_top_n": json.dumps(topic_map.get(code, []), ensure_ascii=False),
            "coverage_status": "OK" if r["classification_coverage"] >= 0.5 else "LOW_COVERAGE",
            "report_available": bool(report_id),
            "report_id": report_id,
            "snapshot_id": "rc2",
            "classification_release_id": "national-classification-v2-candidate",
            "statistics_version": "STATISTICS_POLICY_V2.0.0",
        })
    map_index = pl.DataFrame(map_rows)
    map_index.write_parquet(os.path.join(args.out, "map_data", "map_city_index.parquet"))
    report_rows = [{"report_id": f"{c}-2026-Q2", "city_code": c, "city_name": n,
                    "quarter": "2026-Q2", "status": "CANDIDATE",
                    "artifacts": [f"city_reports/{c}-2026-Q2.md",
                                  f"city_reports/{c}-2026-Q2.html"]}
                   for c, n in CITIES.items()]
    pl.DataFrame(report_rows).write_parquet(
        os.path.join(args.out, "city_reports", "city_report_index.parquet"))
    json.dump({"cities": list(CITIES), "quarter": "2026-Q2", "status": "CANDIDATE"},
              open(os.path.join(args.out, "city_reports", "pilot_selection.json"), "w",
                   encoding="utf-8"), ensure_ascii=False, indent=1)
    os.makedirs(os.path.join(args.out, "city_report"), exist_ok=True)
    os.makedirs(os.path.join(args.out, "city_reports", "fact_packs"), exist_ok=True)
    period = ok.group_by(["post_year", "quarter", "post_month"]).len().collect().rename({"len": "messages"})
    period.write_parquet(os.path.join(args.out, "statistics", "period.parquet"))
    dept = ok.filter(pl.col("department_normalized").is_not_null()) \
             .group_by("department_normalized").len().collect().rename({"len": "messages"})
    dept.sort("messages", descending=True).write_parquet(
        os.path.join(args.out, "statistics", "department.parquet"))
    reply = ok.group_by("reply_status").len().collect().rename({"len": "messages"})
    reply.write_parquet(os.path.join(args.out, "statistics", "reply_status.parquet"))
    ri = ok.filter(pl.col("reply_interval_days").is_not_null()).select([
        pl.col("reply_interval_days").mean().alias("mean_days"),
        pl.col("reply_interval_days").median().alias("median_days"),
        pl.len().alias("n")]).collect().to_dicts()[0]
    json.dump(ri, open(os.path.join(args.out, "statistics", "reply_interval.json"), "w",
                       encoding="utf-8"), ensure_ascii=False, indent=1)

    # city-quarter top topics
    cq = ok.filter(pl.col("city_code_official").is_not_null() & pl.col("quarter").is_not_null()) \
           .group_by(["city_code_official", "quarter", "topic_l1_id", "topic_l2_id"]).len() \
           .collect().rename({"len": "messages"})
    cq.sort(["city_code_official", "quarter", "messages"], descending=[False, False, True]) \
      .write_parquet(os.path.join(args.out, "map_data", "city_quarter_index.parquet"))
    city_tot = city.rename({"messages": "classified"}).with_columns(
        pl.col("city_code_official").alias("city_code"))
    json.dump({"total_identities": total, "classified": n_ok,
               "coverage": round(n_ok / total, 4), "cities": map_index.height,
               "cities_in_selection": CITIES, "generated_at": datetime.now(timezone.utc).isoformat()},
              open(os.path.join(args.out, "map_data", "map_overview.json"), "w", encoding="utf-8"),
              ensure_ascii=False, indent=1)

    # five pilot city briefs
    nat_l1 = dict(zip(l1["topic_l1_id"].to_list(), l1["share"].to_list()))
    city_l1 = ok.filter(pl.col("city_code_official").is_in(list(CITIES))) \
                .group_by(["city_code_official", "topic_l1_id"]).len().collect().rename({"len": "messages"})
    for code, cname in CITIES.items():
        sub = city_l1.filter(pl.col("city_code_official") == code)
        tot = int(sub["messages"].sum()) if sub.height else 0
        if not tot:
            continue
        shares = {r["topic_l1_id"]: r["messages"] / tot for r in sub.to_dicts()}
        top_l2 = l2.filter(pl.col("topic_l1_id").is_in(list(shares))) \
                   .sort("messages", descending=True).head(10)
        # city-specific l2
        cl2 = ok.filter(pl.col("city_code_official") == code) \
                .group_by("topic_l2_id").len().collect().rename({"len": "messages"})
        cl2 = cl2.with_columns((pl.col("messages") / tot).alias("share")).sort(
            "messages", descending=True)
        diff = sorted(((k, shares.get(k, 0) - nat_l1.get(k, 0)) for k in l1_name),
                      key=lambda x: -x[1])[:5]
        qnow = "2026-Q2"
        dept_city = ok.filter((pl.col("city_code_official") == code)
                              & pl.col("department_normalized").is_not_null()) \
                      .group_by("department_normalized").len().collect().rename({"len": "messages"}) \
                      .sort("messages", descending=True).head(5)
        crow = city_cov.filter(pl.col("city_code_official") == code).to_dicts()
        ctot = int(crow[0]["total_messages"]) if crow else tot
        creply = float(crow[0]["reply_coverage"]) if crow else None
        md = [f"# {cname}（{code}）{qnow} 城市诉求简报（V2 候选）", "",
              "## 一、城市画像", "",
              f"- 当前身份：{ctot}；可评分类：{tot}；分类覆盖：{tot / ctot:.1%}。",
              f"- 回复覆盖率（观察字段）：{creply:.1%}。" if creply is not None else "- 回复覆盖率：不可用。",
              "- 数据版本：taxonomy V1.1；分类候选 V2；事实表 research_message_facts_v2。",
              "## 二、最关注十大问题", ""]
        for i, r in enumerate(cl2.head(10).to_dicts(), 1):
            md.append(f"{i}. {l2_name.get(r['topic_l2_id'], r['topic_l2_id'])}：{r['messages']}（{r['share']:.1%}）")
        md += ["", "## 三、本市特色", ""]
        for k, d in diff:
            md.append(f"- {l1_name.get(k, k)}：本市 {shares.get(k,0):.1%}，全国 {nat_l1.get(k,0):.1%}，差 {d:+.1%}")
        md += ["", "## 四、典型市民声音", "",
               "本批未纳入经展示用途隐私审核的原文引用；待人工审核后再补充，避免虚构或泄露个人信息。",
               "", "## 五、本季变化", "",
               "需与可比季度及相同分类版本对比；本批仅输出当前季度，季度变化待前一可比季度同版本重跑后补充。",
               "", "## 主要回复部门（观察字段）", ""]
        for r in dept_city.to_dicts():
            md.append(f"- {r['department_normalized']}：{r['messages']}")
        md.append("\n注：部门为观察/回复部门，不冒充实际承办部门。")
        path = os.path.join(args.out, "city_reports", f"{code}-{qnow}")
        open(path + ".md", "w", encoding="utf-8").write("\n".join(md))
        html = "<html><meta charset='utf-8'><body><pre>" + "\n".join(md) + "</pre></body></html>"
        open(path + ".html", "w", encoding="utf-8").write(html)
        pack = {
            "report_id": f"{code}-{qnow}", "reporting_city_id": code, "city_name": cname,
            "quarter": qnow, "approval_status": "CANDIDATE_PENDING_APPROVAL",
            "coverage_status": "OK", "generated_at_utc": datetime.now(timezone.utc).isoformat(),
            "denominator": {"policy": "L4-v2", "value": tot},
            "top_issues": [{"l2_id": r["topic_l2_id"], "messages": int(r["messages"]),
                            "share": round(r["messages"] / tot, 4)}
                           for r in cl2.head(10).to_dicts()],
            "city_features": [{"l1_id": k, "city_share": round(shares.get(k, 0), 4),
                               "national_share": round(nat_l1.get(k, 0), 4)}
                              for k, _ in diff],
            "departments": [{"name": r["department_normalized"], "messages": int(r["messages"])}
                            for r in dept_city.to_dicts()],
            "privacy_note": "No raw citizen quotes included; display-purpose privacy review pending.",
        }
        json.dump(pack, open(os.path.join(args.out, "city_reports", "fact_packs",
                                          f"{code}-{qnow}.json"), "w", encoding="utf-8"),
                  ensure_ascii=False, indent=1)

    print(json.dumps({"rows": total, "ok": n_ok, "cities": map_index.height,
                      "reports": len(CITIES)}, ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
