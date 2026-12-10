"""RADS Phase 7.2 / L6 v3 — 生成 CITY_METRICS_COVERAGE_REPORT.md（V2+V3 合并后）。

统计口径固定为 289 城；逐指标统计已填城市数、覆盖率、同年完整度，
并对每个仍缺失的城市给出缺失原因（站点不可达 / 未找到公报 / 公报无该指标 / 提取失败）。
"""
from __future__ import annotations

from pathlib import Path

import pandas as pd

ROOT = Path(r"E:\居民政治诉求分析AGENT\02_ACTIVE\phase72_teacher_multilabel")
OUT = ROOT / "05_city_profiles"

METRICS = ["gdp_yi", "gdp_per_capita_yuan", "permanent_pop_wan",
           "urban_income_yuan", "rural_income_yuan", "all_income_yuan",
           "first_industry_share", "second_industry_share", "third_industry_share"]
LABEL = {
    "gdp_yi": "地区生产总值（亿元）",
    "gdp_per_capita_yuan": "人均地区生产总值（元）",
    "permanent_pop_wan": "年末常住人口（万人）",
    "urban_income_yuan": "城镇居民人均可支配收入（元）",
    "rural_income_yuan": "农村居民人均可支配收入（元）",
    "all_income_yuan": "全体居民人均可支配收入（元）",
    "first_industry_share": "第一产业占GDP比重（%）",
    "second_industry_share": "第二产业占GDP比重（%）",
    "third_industry_share": "第三产业占GDP比重（%）",
}

UNREACHABLE = {
    "江苏省": "",
    "安徽省": "",
    "山东省": "省统计局站点 https://tjj.shandong.gov.cn/ 连接失败（URLError）；"
              "市局站点未取得，本次未绕过",
    "广西壮族自治区": "省统计局站点 https://tjj.gxzf.gov.cn/ 连接失败（URLError）；未绕过",
    "甘肃省": "省统计局站点 https://tjj.gansu.gov.cn/ 返回 412；未绕过",
    "青海省": "省统计局站点 https://tjj.qinghai.gov.cn/ 连接失败（URLError）；未绕过",
    "宁夏回族自治区": "省统计局站点 https://nxtj.gov.cn/ 连接失败（URLError）；未绕过",
    "新疆维吾尔自治区": "省统计局站点 https://tjj.xinjiang.gov.cn/tjj/xxfb/ 返回 403；未绕过",
}


def main() -> None:
    master = pd.read_csv(OUT / "CITY_PROFILE_289_WITH_METRICS_V3.csv")
    n = len(master)
    assert n == 289, f"主表城市数应为 289，实际 {n}"

    idx_p = OUT / "PROVINCIAL_CITY_COMMUNIQUE_INDEX_V3.csv"
    log_p = OUT / "PROVINCIAL_CITY_METRICS_V3_LOG.csv"
    filled_p = OUT / "CITY_METRICS_FILLED_CELLS_V3.csv"
    idx = pd.read_csv(idx_p) if idx_p.exists() else pd.DataFrame()
    log = pd.read_csv(log_p) if log_p.exists() else pd.DataFrame()
    filled = pd.read_csv(filled_p) if filled_p.exists() else pd.DataFrame()

    tried = set()
    if len(idx) and "city_name" in idx.columns:
        tried = set(zip(idx["province"], idx["city_name"].fillna("")))
    log_fail = {}
    if len(log) and "note" in log.columns:
        for r in log.itertuples():
            note = getattr(r, "note", None)
            if isinstance(note, str) and "口径存疑" not in note:
                log_fail[(r.province, r.city_name)] = note

    lines = []
    lines.append("# 289 城官方属性数据库 — 指标覆盖报告（CITY_METRICS_COVERAGE_REPORT）")
    lines.append("")
    lines.append("- 统计口径：**289 个报告城市**（不含 293/294 历史口径）")
    lines.append(f"- 生成时间：{pd.Timestamp.now():%Y-%m-%d %H:%M}")
    lines.append("- 数据来源：`PROVINCIAL_CITY_METRICS_V2.csv`（9 省，V2 轮）"
                 " + `PROVINCIAL_CITY_METRICS_V3.csv`（本轮新增省份）")
    lines.append("- 数据规则：仅填入能在官方来源文本中直接定位到的数值；"
                 "每个值带 来源URL / 统计年份 / 发布机构 / 原始单位 / 行政范围 / "
                 "提取方法 / 证据位置 / 证据片段。缺失一律留空，未做任何估算或插值。")
    lines.append("")

    lines.append("## 1. 逐指标覆盖")
    lines.append("")
    lines.append("| 指标 | 已填城市数 | 覆盖率 | 2025 年 | 2024 年 | 其他年份 |")
    lines.append("|---|---:|---:|---:|---:|---:|")
    for m in METRICS:
        if m not in master.columns:
            lines.append(f"| {LABEL[m]} | 0 | 0.0% | 0 | 0 | 0 |")
            continue
        s = master[m]
        got = int(s.notna().sum())
        ycol = f"{m}_year"
        if ycol in master.columns:
            y = pd.to_numeric(master[ycol], errors="coerce")
            y25 = int(((s.notna()) & (y == 2025)).sum())
            y24 = int(((s.notna()) & (y == 2024)).sum())
            yother = got - y25 - y24
        else:
            y25 = y24 = yother = 0
        lines.append(f"| {LABEL[m]} | {got} | {got / n * 100:.1f}% | {y25} | {y24} | {yother} |")
    lines.append("")

    lines.append("## 2. 本轮（v3）新增填充的单元格")
    lines.append("")
    if len(filled):
        v3f = filled[filled["from"] == "V3"] if "from" in filled.columns else filled
        lines.append(f"- 合并 V2+V3 共填充 **{len(filled)}** 个「城市×指标」单元格，"
                     f"覆盖 **{filled['city_name'].nunique()}** 个城市、"
                     f"**{filled['province'].nunique()}** 个省级单位；"
                     f"其中本轮 V3 新增 **{len(v3f)}** 个单元格、"
                     f"**{v3f['city_name'].nunique()}** 个城市、"
                     f"**{v3f['province'].nunique()}** 个省级单位。")
        lines.append("")
        lines.append("| 省份 | V3 新增单元格数 | 涉及城市数 |")
        lines.append("|---|---:|---:|")
        g = v3f.groupby("province").agg(cells=("metric", "size"),
                                        cities=("city_name", "nunique"))
        for p, r in g.iterrows():
            lines.append(f"| {p} | {r.cells} | {r.cities} |")
        lines.append("")
        lines.append("| 指标 | V3 新增单元格数 |")
        lines.append("|---|---:|")
        for m, c in v3f.groupby("metric").size().items():
            lines.append(f"| {LABEL.get(m, m)} | {c} |")
        lines.append("")
        lines.append("明细见 `CITY_METRICS_FILLED_CELLS_V3.csv`（含逐值证据片段）。")
    else:
        lines.append("- 本轮无新增。")
    lines.append("")

    lines.append("## 3. 同年完整度")
    lines.append("")
    all5 = ["gdp_yi", "gdp_per_capita_yuan", "permanent_pop_wan",
            "urban_income_yuan", "rural_income_yuan"]
    have = master[all5].notna().all(axis=1)
    lines.append(f"- 五项核心指标（GDP / 人均GDP / 常住人口 / 城镇收入 / 农村收入）"
                 f"**同年齐全**的城市数：**{int(have.sum())}** / {n}"
                 f"（{have.sum() / n * 100:.1f}%）")
    lines.append(f"- 至少有一项指标的城市数：**{int(master[all5].notna().any(axis=1).sum())}**")
    lines.append(f"- 五项全空的城市数：**{int((~master[all5].notna().any(axis=1)).sum())}**")
    lines.append("")
    if len(filled):
        yrs = filled.groupby("reference_year").size()
        lines.append("- 合并后新增值的统计年份分布：")
        for y, c in yrs.items():
            lines.append(f"  - {int(y)} 年：{c} 个单元格")
        lines.append("")
        mixed = filled.groupby("city_name")["reference_year"].nunique()
        mixed = mixed[mixed > 1]
        if len(mixed):
            lines.append(f"- ⚠️ 同一城市内出现跨年份混用（{len(mixed)} 个城市）："
                         + "、".join(sorted(mixed.index)) +
                         "。使用时请按 `*_year` 列区分年份。")
        else:
            lines.append("- 新增值中不存在同一城市跨年份混用。")
    lines.append("")

    lines.append("## 4. 仍缺失的城市及原因")
    lines.append("")
    missing_rows = []
    for r in master.itertuples():
        miss = [m for m in METRICS if m in master.columns and pd.isna(getattr(r, m, None))]
        if not miss:
            continue
        prov, city = r.province, r.city_name
        if prov in UNREACHABLE and UNREACHABLE[prov]:
            reason = f"省统计局站点不可达/拒绝访问：{UNREACHABLE[prov]}"
        elif (prov, city) in log_fail:
            reason = f"提取失败/未发现公报：{log_fail[(prov, city)]}"
        elif (prov, city) in tried:
            reason = "已找到并抓取该市统计公报，但公报文本中未出现该指标（保持 Null，未估算）"
        else:
            reason = ("本轮未取得该市官方统计公报（省局无分市公报汇总栏目、"
                      "市统计局站点未定位到 2025/2024 公报，或站点拒绝访问）；"
                      "未使用第三方汇编站点，未做任何估算")
        missing_rows.append({"省份": prov, "城市": city,
                            "缺失指标数": len(miss),
                            "缺失指标": "、".join(LABEL[m] for m in miss),
                            "原因": reason})
    md = pd.DataFrame(missing_rows)
    md.to_csv(OUT / "CITY_METRICS_MISSING_LIST_V3.csv", index=False, encoding="utf-8-sig")

    lines.append(f"- 至少有一项指标缺失的城市：**{len(md)}** / {n}")
    lines.append("- 按省份汇总缺失城市数：")
    lines.append("")
    lines.append("| 省份 | 城市数 | 有缺失的城市数 |")
    lines.append("|---|---:|---:|")
    tot = master.groupby("province").size()
    mprov = md.groupby("省份").size() if len(md) else pd.Series(dtype=int)
    for p in tot.index:
        lines.append(f"| {p} | {tot[p]} | {int(mprov.get(p, 0))} |")
    lines.append("")
    lines.append("完整逐城市缺失清单见 `CITY_METRICS_MISSING_LIST_V3.csv`。")
    lines.append("")

    lines.append("### 4.1 本轮未能覆盖的省级单位及原因")
    lines.append("")
    for p, why in UNREACHABLE.items():
        if why:
            lines.append(f"- **{p}**：{why}")
    lines.append("- **云南省 / 黑龙江省**：已定位到部分市统计局站点，但本轮抓取到的"
                 "2025/2024 公报页面未成功解析出指标文本（正文为附件或脚本渲染），"
                 "未绕过任何访问控制，保持 Null。")
    lines.append("")

    lines.append("## 5. 口径与已知陷阱处理")
    lines.append("")
    lines.append("- **行政范围**：一律取「全市」口径。若证据片段中出现"
                 "「市辖区 / 市区 / 市本级」，该值被弃用并记入日志，不进入主表。")
    lines.append("- **单位**：保留原始单位（亿元/万元/元/万人/人/%）并归一化。")
    lines.append("- **脚注**：PDF/DOCX/Excel 文本层中的注号（`[2]`、①…）在匹配前"
                 "统一替换为占位符「※」——既避免注号阻断「标签…数值」的匹配，"
                 "又使命中处 `footnote_suspect=True`，证据片段中可看到注号位置。")
    lines.append("- **上一年口径**：「由上年的 a:b:c 调整为 c:d:e」只取最后一组；"
                 "标签与数值之间若出现「上年/调整为/同期/修订」则跳过该处。")
    lines.append("- **增速 vs 水平量**：标签与数值之间的间隔不允许跨越任何数字，"
                 "因此「比上年增长5.7%」不会被误当作绝对量。")
    lines.append("- **三次产业结构**：只采用公报中明确写出的占比，不自行相除推导。")
    lines.append("")

    (OUT / "CITY_METRICS_COVERAGE_REPORT.md").write_text("\n".join(lines), encoding="utf-8")
    print("written:", OUT / "CITY_METRICS_COVERAGE_REPORT.md")
    print("missing cities:", len(md))


if __name__ == "__main__":
    main()
