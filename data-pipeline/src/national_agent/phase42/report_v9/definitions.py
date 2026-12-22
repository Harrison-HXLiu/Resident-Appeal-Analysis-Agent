"""Six-dimension definitions, formulas, classification standards and NBS mapping.

Pure stdlib + report_v9.grouping only. Every cutpoint cited in text comes from the
concrete numeric ``cutpoints`` computed for the active master snapshot.
"""
from __future__ import annotations

from typing import Any

from .grouping import (
    ECONOMIC_GROUPS,
    INCOME_GROUPS,
    INDUSTRY_GROUPS,
    POPULATION_GROUPS,
    REGION_GROUPS,
    SIZE_GROUPS,
    TIE_RULE,
    QUANTILE_METHOD,
)

# 国家统计局四大经济区域划分（省级行政区）
NBS_REGION_PROVINCES: dict[str, list[str]] = {
    "东部": ["北京", "天津", "河北", "上海", "江苏", "浙江", "福建", "山东", "广东", "海南"],
    "中部": ["山西", "安徽", "江西", "河南", "湖北", "湖南"],
    "西部": ["内蒙古", "广西", "重庆", "四川", "贵州", "云南", "西藏", "陕西", "甘肃", "青海", "宁夏", "新疆"],
    "东北": ["辽宁", "吉林", "黑龙江"],
}

NBS_PROVINCE_TO_REGION: dict[str, str] = {
    prov: region for region, provs in NBS_REGION_PROVINCES.items() for prov in provs
}

DIMENSION_SPECS: list[dict[str, Any]] = [
    {
        "key": "city_size",
        "label": "城市规模",
        "column": "city_size_group_4",
        "year_column": "city_size_caliber",
        "metric_value_column": "city_size_pop_wan",
        "group_order": list(SIZE_GROUPS),
    },
    {
        "key": "economic",
        "label": "经济发展水平",
        "column": "economic_group",
        "year_column": "gdp_per_capita_year",
        "metric_value_column": "gdp_per_capita_yuan",
        "group_order": list(ECONOMIC_GROUPS),
    },
    {
        "key": "income",
        "label": "居民富裕程度",
        "column": "income_group",
        "year_column": "urban_income_year",
        "metric_value_column": "urban_income_yuan",
        "group_order": list(INCOME_GROUPS),
    },
    {
        "key": "industry",
        "label": "产业结构",
        "column": "industry_structure_group",
        "year_column": "industry_share_year",
        "metric_value_column": "second_industry_share",
        "group_order": list(INDUSTRY_GROUPS),
    },
    {
        "key": "population",
        "label": "人口结构",
        "column": "population_structure_group",
        "year_column": "pop_struct_year",
        "metric_value_column": "population_m_pct",
        "group_order": list(POPULATION_GROUPS),
    },
    {
        "key": "region",
        "label": "区域位置",
        "column": "region_official",
        "year_column": None,
        "metric_value_column": None,
        "group_order": list(REGION_GROUPS),
    },
]


def normalize_province_name(name: Any) -> str:
    s = str(name or "").strip()
    for suf in ("壮族自治区", "回族自治区", "维吾尔自治区", "自治区", "特别行政区", "省", "市"):
        if s.endswith(suf):
            return s[: -len(suf)]
    return s


def nbs_region_for_province(province: Any) -> str | None:
    return NBS_PROVINCE_TO_REGION.get(normalize_province_name(province))


def _fmt_cut(v: Any) -> str:
    if v is None:
        return "无有效切点"
    return f"{float(v):.2f}"


def build_definitions(cutpoints: dict[str, Any] | None = None) -> dict[str, dict[str, Any]]:
    """Return dimension definitions keyed by dimension key.

    ``cutpoints`` is ``rules_metadata['cutpoints']`` produced by grouping.py.
    """
    cp = cutpoints or {}
    eco_cp = cp.get("economic", {})
    inc_cp = cp.get("income", {})
    ind_cp = cp.get("industry", {})
    pop_cp = cp.get("population", {"lower_pct": -10.0, "upper_pct": 10.0})

    common_missing = (
        "样本范围与缺失规则：以统一城市属性底表中的有效非缺失属性为准，缺失或UNKNOWN城市一律不纳入该维度任何分组，"
        "不进行插补、不按省均值代填、不按全国排名强凑人数；各组城市数之和等于该维度有效样本城市数。"
    )
    common_causal = "描述性差异不作因果推断：分组差异反映平台收录留言在不同属性城市间的结构相关关系，不代表城市属性导致了诉求变化。"

    eco_text = (
        f"对具有非缺失人均GDP的有效城市，按数值升序计算线性插值三分位切点cut1={_fmt_cut(eco_cp.get('cut1'))}元/人、"
        f"cut2={_fmt_cut(eco_cp.get('cut2'))}元/人（有效排序城市数n={eco_cp.get('n_values', 0)}）。"
        f"人均GDP≤cut1为低经济发展水平，cut1<人均GDP≤cut2为中经济发展水平，人均GDP>cut2为高经济发展水平。{TIE_RULE}。"
        f"切点算法：{QUANTILE_METHOD}。"
    )
    inc_text = (
        f"对具有非缺失城镇居民人均可支配收入的城市，按数值升序计算线性插值三分位切点cut1={_fmt_cut(inc_cp.get('cut1'))}元、"
        f"cut2={_fmt_cut(inc_cp.get('cut2'))}元（有效排序城市数n={inc_cp.get('n_values', 0)}）。"
        f"指标≤cut1为低收入水平城市，cut1<指标≤cut2为中收入水平城市，指标>cut2为高收入水平城市。{TIE_RULE}。"
    )
    ind_mode = ind_cp.get("rules_mode", "p82_nonresource_q25_q75")
    if ind_mode == "tercile_second_share":
        ind_text = (
            f"第二产业占比三分位对照口径：切点cut1={_fmt_cut(ind_cp.get('cut1'))}%、cut2={_fmt_cut(ind_cp.get('cut2'))}%；"
            f"二产占比≤cut1为服务业主导型，cut1<二产占比≤cut2为综合型，二产占比>cut2为生产制造型。{TIE_RULE}。"
        )
    else:
        ind_text = (
            f"采用项目执行的p82_nonresource_q25_q75规则：先对未列入2013资源型城市名单（resource_city_2013非YES）且具有第二产业占比的"
            f"城市（n={ind_cp.get('n_base', 0)}）计算二产占比线性插值25%分位q25={_fmt_cut(ind_cp.get('q25'))}%和75%分位q75={_fmt_cut(ind_cp.get('q75'))}%，"
            f"再将该切点应用于全部具有第二产业占比的城市（含资源型城市）：第二产业占比≥q75为生产制造型，≤q25为服务业主导型，介于两者之间为综合型。"
            f"{TIE_RULE}；不使用样稿演示的40%/60%或第三产业60%阈值。"
        )
    pop_lo = pop_cp.get("lower_pct", -10.0)
    pop_hi = pop_cp.get("upper_pct", 10.0)
    pop_text = (
        f"以同年配对的常住人口与户籍人口计算M（百分比数值，如19.42表示19.42%）：M>{pop_hi:.0f}%为人口集聚型，"
        f"{pop_lo:.0f}%≤M≤{pop_hi:.0f}%为人口基本平衡型，M<{pop_lo:.0f}%为人口外流型；M恰等于10%或-10%时归入人口基本平衡型，不跨组拆分。"
        "仅当配对常住人口与户籍人口同年份且户籍人口大于0时计算M，跨年或缺失配对不计算。"
    )
    region_lines = "；".join(f"{reg}：{'、'.join(provs)}" for reg, provs in NBS_REGION_PROVINCES.items())

    defs = {
        "city_size": {
            "key": "city_size",
            "label": "城市规模",
            "definition": (
                "以2022年城区人口与城区暂住人口之和作为城市规模的政策代理口径（万人），按国家城市规模划分标准归并为四组，"
                "即超大城市与特大城市合并、Ⅰ型与Ⅱ型大城市合并、中等城市单列、Ⅰ型与Ⅱ型小城市合并。"
            ),
            "formula": "城市规模口径人口（万人）＝城区人口＋城区暂住人口（2022年住建部口径代理值）",
            "classification_text": (
                "城区规模口径人口≥500万人为超大及特大城市；100万—500万人（含100万、不含500万）为大城市；"
                "50万—100万人（含50万、不含100万）为中等城市；<50万人为小城市。该四组与七级规模（超大≥1000万、特大500—1000万、"
                "Ⅰ型大300—500万、Ⅱ型大100—300万、中等50—100万、Ⅰ型小20—50万、Ⅱ型小<20万）合并结果完全等价。"
            ),
            "cutpoints": {"boundaries_wan": [50.0, 100.0, 500.0]},
            "classification_text_detail": (
                "超大及特大城市≥500万人，大城市[100,500)万人，中等城市[50,100)万人，小城市<50万人；"
                "边界值归入较高一组（50归中等、100归大城市、500归超大及特大）。"
            ),
            "year_note": "规模口径固定为2022年住建部城市建设统计年鉴截面，无逐年更新。",
            "source_note": (
                "数据来源与口径：住房和城乡建设部《中国城市建设统计年鉴2022》表2-2（按城市分列）。"
                "本指标为政策代理口径（城区人口+城区暂住人口），并非标准七普城区常住人口，且城区人口不等于全市行政区域常住人口，"
                "严禁用全市户籍人口、全市常住人口或市辖区总人口替代。"
            ),
            "caliber_notes": [
                "城区人口≠全市常住人口：本维度只刻画城区空间规模代理，不用行政区总人口替代。",
                "该底表为2022年横截面，用于划分城市规模类型，不代表各留言年度的实时城区人口。",
                common_missing,
                common_causal,
            ],
        },
        "economic": {
            "key": "economic",
            "label": "经济发展水平",
            "definition": (
                "采用人均地区生产总值（人均GDP，元/人）衡量城市经济发展水平，优先采用统计部门直接公布的人均GDP，"
                "缺失公布值且同年GDP总量与同年常住人口均齐全时，以同年官方GDP÷同年常住人口推算并单独标注derived_same_year_official来源。"
            ),
            "formula": "人均GDP＝地区生产总值÷同期常住人口（单位换算：亿元×10000÷万人＝元/人）",
            "classification_text": eco_text,
            "cutpoints": {"cut1": eco_cp.get("cut1"), "cut2": eco_cp.get("cut2"), "unit": "元/人"},
            "classification_text_detail": eco_text + " 人均GDP保留官方公布值与同年官方推算值两类口径并分别统计城市数、分别披露指标年份分布。",
            "year_note": "各城市指标年份以gdp_per_capita_year为准，分年度频数见year_distribution；跨年份名义人均GDP未做价格平减。",
            "source_note": (
                "数据来源与口径：各城市统计公报/统计年鉴官方发布值（official_published），或同年官方GDP与同年官方常住人口推算值"
                "（derived_same_year_official），事实包与报告分别披露两类城市数。不用商业城市排行榜替代人均GDP。"
            ),
            "caliber_notes": [
                "official_published为统计部门直接公布的人均GDP；derived_same_year_official仅在GDP年份与常住人口年份完全一致时计算，两类口径分开计数披露。",
                "不同城市指标年份可能不同，本维度为样本横截面三分位相对比较，未做跨年份价格平减。",
                common_missing,
                common_causal,
            ],
        },
        "income": {
            "key": "income",
            "label": "居民富裕程度",
            "definition": (
                "严格采用城镇居民人均可支配收入衡量城市居民富裕程度，包含工资性收入、经营净收入、财产净收入和转移净收入四部分。"
            ),
            "formula": "城镇居民人均可支配收入（元/人）＝城镇常住居民工资性收入＋经营净收入＋财产净收入＋转移净收入（人均口径，直接取官方公布值）",
            "classification_text": inc_text,
            "cutpoints": {"cut1": inc_cp.get("cut1"), "cut2": inc_cp.get("cut2"), "unit": "元"},
            "classification_text_detail": inc_text + " 严格限定城镇口径，绝不混用全体居民或农村居民人均可支配收入。",
            "year_note": "各城市收入年份以urban_income_year为准，频数见year_distribution；名义收入未做价格平减。",
            "source_note": (
                "数据来源与口径：各城市统计公报公布的城镇（常住）居民人均可支配收入（元），严格排除全体居民收入与农村收入。"
                "不同年份名义收入未剔除价格因素，仅作同组相对位置划分。"
            ),
            "caliber_notes": [
                "城镇口径≠全体居民口径≠农村口径，本维度只使用城镇居民人均可支配收入。",
                "名义收入跨年份未做价格平减，分组解释侧重城市间相对位置而非精确购买力。",
                common_missing,
                common_causal,
            ],
        },
        "industry": {
            "key": "industry",
            "label": "产业结构",
            "definition": (
                "以第二产业增加值占地区生产总值比重刻画产业生产结构，按项目执行的非资源城市二产占比25%/75%分位规则划分"
                "生产制造型、服务业主导型和综合型；资源型城市依据国家2013年名录独立标注，作为可与上述三组重叠的独立属性对照。"
            ),
            "formula": "第二产业占比＝第二产业增加值÷地区生产总值×100%；第三产业占比＝第三产业增加值÷地区生产总值×100%",
            "classification_text": ind_text,
            "cutpoints": {
                "q25": ind_cp.get("q25"),
                "q75": ind_cp.get("q75"),
                "rules_mode": ind_mode,
                "unit": "%",
            },
            "classification_text_detail": ind_text + " 资源型城市（2013名单，resource_city_2013=YES）与非资源型城市（未列入2013名单）的比较为独立重叠维度，不覆盖三类产业结构分组。",
            "year_note": "各城市产业占比年份以industry_share_year为准，频数见year_distribution。",
            "source_note": (
                "数据来源与口径：各城市统计公报三次产业增加值及比重；资源型城市依据《全国资源型城市可持续发展规划（2013—2020年）》"
                "（国发〔2013〕45号）名单标识。未列入2013名单仅表示不在该版国家名单中，不等同于永久不具有资源型产业特征。"
            ),
            "caliber_notes": [
                "第二产业包含工业和建筑业，生产制造型是二产占比相对较高的代理分组，不等同于纯制造业城市。",
                "资源型与非资源型为独立重叠比较，与生产制造型/服务业主导型/综合型三类分组同时存在、互不替代。",
                common_missing,
                common_causal,
            ],
        },
        "population": {
            "key": "population",
            "label": "人口结构",
            "definition": (
                "采用同年配对的全市常住人口与户籍人口的相对差异（M值）作为人口集聚或外流的代理指标，"
                "刻画人口存量登记地与常住地的偏离方向。"
            ),
            "formula": "M＝（常住人口－户籍人口）÷户籍人口×100%（百分比数值，如19.42表示19.42%）",
            "classification_text": pop_text,
            "cutpoints": {"lower_pct": float(pop_lo), "upper_pct": float(pop_hi), "unit": "%"},
            "classification_text_detail": pop_text + " 户籍人口缺失、为零或常住与户籍年份不一致时一律不计算M。",
            "year_note": "各城市M值年份以pop_struct_year（常住与户籍共同年份）为准，频数见year_distribution。",
            "source_note": (
                "数据来源与口径：各城市官方统计公报常住人口与户籍人口（万人），仅使用同一年份配对值计算。"
                "M是存量相对差异代理值，不是当年人口净迁移率或年度净流入率，也不包含短期流动人口的完整变动。"
            ),
            "caliber_notes": [
                "M为常住与户籍存量相对差异代理，不是年度人口净迁移率，不能直接解释为当年流入或流出多少人。",
                "受城市级户籍人口公开覆盖率限制，M有效城市数通常明显少于289城，结论仅限有效样本城市，不外推全体城市。",
                common_missing,
                common_causal,
            ],
        },
        "region": {
            "key": "region",
            "label": "区域位置",
            "definition": "按照国家统计局四大经济区域划分，依据城市所属省级行政区将城市归入东部、中部、西部、东北四大区域。",
            "formula": "区域位置＝NBS四大经济区域映射表（城市所属省级行政区）",
            "classification_text": f"按国家统计局四大地区标准划分：{region_lines}。",
            "cutpoints": {
                "region_provinces": {k: list(v) for k, v in NBS_REGION_PROVINCES.items()},
            },
            "classification_text_detail": (
                f"{region_lines}。使用独立的region_official字段，不以产品历史华东/华北等reporting_region字段代替国家统计局四大区域。"
            ),
            "year_note": "区域划分为稳定的行政区划归属（国家统计局四大经济区域口径），无年度缺失插补。",
            "source_note": (
                "数据来源与口径：国家统计局四大经济区域划分标准，基于城市所属省级行政区映射生成region_official字段；"
                "不使用华东、华北等传统地理分区替代四大经济区域。"
            ),
            "caliber_notes": [
                "region_official为国家统计局四大经济区域口径，与平台历史reporting_region（华东/华北等）字段含义不同。",
                common_missing,
                common_causal,
            ],
        },
    }
    # Attach shared tie rule and quantile method for structured consumers
    for d in defs.values():
        d["tie_rule"] = TIE_RULE
        d["quantile_method"] = QUANTILE_METHOD
    return defs
