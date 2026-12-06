"""Typical citizen voice candidates for the city brief.

The national classification input carries ``privacy_status =
deterministic_masked_pending_case_review`` for every row, and a sampled row still
contained an unmasked personal name. Residual identifiers therefore cannot be
excluded automatically, so this module:

* selects real, traceable candidate messages for a city-quarter;
* applies a deterministic second masking pass for display purposes;
* records that no display authorisation exists, so candidates stay in the
  controlled evidence area and never enter the public release package;
* lets an authorised reviewer inject reviewed cases into a report later without
  any code change.
"""
from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import Any

import polars as pl

from .config import Phase42Config

# Deterministic second-pass patterns. These are display safeguards on top of the
# upstream deterministic masking; they are not a substitute for case review.
PATTERNS: list[tuple[str, str]] = [
    (r"\d{11}", "[号码已脱敏]"),
    (r"\d{15,19}", "[证件号已脱敏]"),
    (r"\d{4}[-年/]\d{1,2}[-月/]\d{1,2}日?", "[日期已脱敏]"),
    (r"\d{1,2}月\d{1,2}日", "[日期已脱敏]"),
    (r"\d{4}年", "[年份已脱敏]"),
    (r"[一-龥]{1,8}(?:小区|花园|家园|公寓|大厦|广场|新村|苑|城)\d*[一-龥]*\d*(?:栋|幢|号楼|单元|室|号)", "[地址已脱敏]"),
    (r"[一-龥]{1,10}(?:路|街|巷|弄|大道)\d*号?", "[地址已脱敏]"),
    (r"(?:https?://|www\.)[^\s，。；、]+", "[链接已脱敏]"),
    (r"\d{3,}", "[数字已脱敏]"),
]

EXCERPT_MAX_CHARS = 120


def second_pass_mask(text: str) -> str:
    out = text
    for pattern, replacement in PATTERNS:
        out = re.sub(pattern, replacement, out)
    return out


def make_excerpt(text: str, max_chars: int = EXCERPT_MAX_CHARS) -> str:
    masked = second_pass_mask(text.strip())
    if len(masked) <= max_chars:
        return masked
    return masked[:max_chars].rstrip() + "……"


@dataclass
class CaseCandidate:
    message_id: str
    city_id: str
    quarter: str
    l1_id: str
    l2_id: str
    post_date: str | None
    desensitized_excerpt: str
    anonymized_summary: str
    selection_basis: dict[str, Any]
    authorization_status: str = "PENDING_CASE_REVIEW"
    publishable: bool = False
    privacy_status: str = "deterministic_masked_pending_case_review"
    review_notes: list[str] = field(default_factory=list)


def build_candidates(
    cfg: Phase42Config,
    facts_path,
    overlay_dir,
    city_id: str,
    quarter: str,
    top_l2_ids: list[str],
    limit: int = 5,
) -> list[CaseCandidate]:
    """Select real candidate messages for one city-quarter.

    Selection is restricted to the city's own top issues so that a candidate is
    representative of the reported hotspot rather than of an arbitrary message.
    """
    if not top_l2_ids:
        return []

    wanted = (
        pl.scan_parquet(facts_path)
        .filter(
            (pl.col("reporting_city_id") == city_id)
            & (pl.col("quarter_effective") == quarter)
            & (pl.col("v3_status") == "ok")
            & (pl.col("v3_topic_l2_id").is_in(top_l2_ids))
            & (pl.col("privacy_review_status") == "ok")
            & (pl.col("data_quality_status") == "ok")
        )
        .select(
            "message_id",
            "v3_topic_l1_id",
            "v3_topic_l2_id",
            "v3_l2_confidence",
            "post_date_effective",
            "platform_raw",
            "department_normalized",
        )
        .sort("v3_l2_confidence", descending=True)
        .head(limit * 4)
        .collect()
    )
    if wanted.height == 0:
        return []

    message_ids = wanted["message_id"].to_list()
    texts: dict[str, dict] = {}
    for part in sorted(overlay_dir.glob("part-*.parquet")):
        table = pl.scan_parquet(part).filter(pl.col("message_id").is_in(message_ids)).collect()
        if table.height == 0:
            continue
        for row in table.to_dicts():
            texts[row["message_id"]] = row
        if len(texts) >= len(message_ids):
            break

    candidates: list[CaseCandidate] = []
    for row in wanted.to_dicts():
        text_row = texts.get(row["message_id"])
        if not text_row:
            continue
        content = text_row.get("content_masked") or ""
        if not content.strip():
            continue
        candidates.append(
            CaseCandidate(
                message_id=row["message_id"],
                city_id=city_id,
                quarter=quarter,
                l1_id=row["v3_topic_l1_id"],
                l2_id=row["v3_topic_l2_id"],
                post_date=None if row["post_date_effective"] is None else str(row["post_date_effective"]),
                desensitized_excerpt=make_excerpt(content),
                anonymized_summary=(
                    "匿名化摘要（非居民原话）：该条诉求归入二级议题 "
                    f"{row['v3_topic_l2_id']}，由 {row.get('platform_raw') or '未知平台'} 提交，"
                    f"回复部门为 {row.get('department_normalized') or '未记录'}。"
                ),
                selection_basis={
                    "rule": "城市季度内、主题分类 ok、属于该市 Top 议题、隐私与数据质量状态为 ok",
                    "l2_confidence": row["v3_l2_confidence"],
                    "platform": row.get("platform_raw"),
                    "department": row.get("department_normalized"),
                },
                review_notes=[
                    "上游文本为确定性脱敏，未经逐条案例复核。",
                    "抽样中已发现未脱敏人名，自动二次脱敏无法保证排除全部个人标识。",
                    "未经授权不得进入公开发布包。",
                ],
            )
        )
        if len(candidates) >= limit:
            break
    return candidates


def public_case_section(
    candidates: list[CaseCandidate],
    reason: str | None = None,
    library_status: dict | None = None,
) -> dict:
    """Section payload for a report that must not expose real cases."""
    payload = {
        "status": "CASE_UNAVAILABLE",
        "reason": reason
        or (
            "真实诉求文本的隐私状态为 deterministic_masked_pending_case_review，"
            "尚未完成逐条案例复核与展示授权；自动二次脱敏无法保证排除全部个人标识，"
            "因此本报告不展示典型市民声音。"
        ),
        "cases": [],
        "candidate_count": len(candidates),
        "authorization_required": True,
    }
    if library_status:
        payload["case_library_status"] = library_status
    return payload


def local_case_section(candidates: list[CaseCandidate], selected: int = 2) -> dict:
    """Section payload for controlled local review only, never for the release package."""
    chosen = candidates[:selected]
    return {
        "status": "AVAILABLE" if chosen else "CASE_UNAVAILABLE",
        "reason": None if chosen else "没有满足筛选条件的候选案例",
        "authorization_status": "PENDING_CASE_REVIEW",
        "publishable": False,
        "warning": "以下为待授权候选，仅用于受控环境复核，不得进入公开发布包。",
        "cases": [
            {
                "message_id": c.message_id,
                "post_date": c.post_date,
                "l1_id": c.l1_id,
                "l2_id": c.l2_id,
                "desensitized_excerpt": c.desensitized_excerpt,
                "excerpt_kind": "脱敏原声",
                "anonymized_summary": c.anonymized_summary,
                "summary_kind": "匿名化摘要（非居民原话）",
                "selection_basis": c.selection_basis,
            }
            for c in chosen
        ],
    }
