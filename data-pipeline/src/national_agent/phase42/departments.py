"""Department classification for the city-brief "main replying department" card.

The 甲方 brief requires the top department card to prefer functional departments
over district-level territorial units. The source data only records the replying
department, so the card must be named "主要回复部门" and never presented as the
actual handling (承办) department.

Classification is a documented, ordered rule table. It is applied to
``department_normalized`` and never rewrites that value.
"""
from __future__ import annotations

from dataclasses import dataclass

CHANNEL = "channel"
LOCAL = "local_government"
FUNCTIONAL = "functional_department"
ENTERPRISE = "enterprise"
OTHER = "other"

CATEGORY_LABELS = {
    CHANNEL: "受理渠道",
    LOCAL: "属地单位",
    FUNCTIONAL: "职能部门",
    ENTERPRISE: "企事业单位",
    OTHER: "其他",
}

# Ordered rules: the first matching rule wins.
RULES: list[tuple[str, tuple[str, ...]]] = [
    (
        CHANNEL,
        ("信箱", "热线", "留言", "后台", "平台", "网站", "门户", "12345", "受理中心", "转办"),
    ),
    (
        LOCAL,
        ("管委会", "管理区", "开发区", "园区", "街道", "乡镇", "镇政府", "乡政府", "村委会", "社区", "人民政府", "政府"),
    ),
    (
        ENTERPRISE,
        ("公司", "银行", "集团", "企业", "有限", "股份", "合作社", "协会", "基金会"),
    ),
    (
        FUNCTIONAL,
        (
            "委员会",
            "办公室",
            "局",
            "委",
            "办",
            "厅",
            "部",
            "中心",
            "署",
            "司",
            "队",
            "院",
            "校",
            "馆",
            "站",
            "所",
            "处",
            "科",
        ),
    ),
]

BARE_UNIT_SUFFIXES = ("区", "县", "市", "旗", "盟", "州")


@dataclass(frozen=True)
class DepartmentClassification:
    raw: str
    category: str
    rule: str


def classify(name: str | None) -> DepartmentClassification:
    if name is None:
        return DepartmentClassification(raw="", category=OTHER, rule="null")
    text = str(name).strip()
    if not text:
        return DepartmentClassification(raw="", category=OTHER, rule="empty")
    for category, keywords in RULES:
        for kw in keywords:
            if kw in text:
                return DepartmentClassification(raw=text, category=category, rule=f"{category}:{kw}")
    if text.endswith(BARE_UNIT_SUFFIXES):
        return DepartmentClassification(raw=text, category=LOCAL, rule="local:bare_unit_suffix")
    return DepartmentClassification(raw=text, category=OTHER, rule="other:no_rule")


def category_of(name: str | None) -> str:
    return classify(name).category


def preferred_category_order() -> tuple[str, ...]:
    """Brief card preference: functional first, territorial units last."""
    return (FUNCTIONAL, ENTERPRISE, OTHER, LOCAL, CHANNEL)
