"""Phase 6.0 full-corpus audit of every city-quarter fact pack.

Checks the semantic invariants that the 5.5 validator did not have, and reports
the real distribution of report modes and reference levels. A pack that merely
*generates* is not the same as a report that meets a research standard, so the
distribution is reported alongside the failure count.
"""
from __future__ import annotations

import argparse
import json
import os
import sys
from collections import Counter
from pathlib import Path

SCRIPT = Path(__file__).resolve()
PROJECT_ROOT = SCRIPT.parents[1]
sys.path.insert(0, str(PROJECT_ROOT / "src"))

from national_agent.phase42.config import get_config, reset_config_cache  # noqa: E402
from national_agent.phase42.factpack import (  # noqa: E402
    ProductStore,
    assemble_fact_pack,
    build_eligibility_index,
)
from national_agent.phase42.cases import public_case_section  # noqa: E402
from national_agent.phase42.report import (  # noqa: E402
    render_html,
    render_markdown,
    validate_report,
)
from national_agent.phase42.taxonomy import Taxonomy  # noqa: E402

TOL = 1e-6


def _close(a, b, tol=TOL) -> bool:
    return a is not None and b is not None and abs(float(a) - float(b)) <= tol


def check_pack(pack: dict, markdown: str, html_text: str) -> list[str]:
    problems: list[str] = []
    status = pack.get("report_status") or {}
    model = pack.get("content_model") or {}
    sections = model.get("sections") or {}
    order = model.get("section_order") or []
    p2 = pack.get("part2_top_issues") or {}
    p3 = pack.get("part3_features") or {}
    p4 = pack.get("part4_cases") or {}
    p5 = pack.get("part5_changes") or {}
    display = p3.get("display") or {}
    ref_status = p3.get("reference_status") or {}
    level = pack.get("level")

    # 1. header status and rendered sections agree
    status_ids = [s["id"] for s in status.get("sections") or []]
    if status_ids != order:
        problems.append(f"section_inventory_mismatch:{status_ids}!={order}")
    for sid in order:
        if sid not in sections:
            problems.append(f"section_missing_from_model:{sid}")

    # 2. insufficient sample must not produce structural claims
    if level == "INSUFFICIENT_SAMPLE":
        if status.get("mode") != "D_DATA_NOTE":
            problems.append(f"insufficient_sample_mode:{status.get('mode')}")
        if p2.get("status") == "AVAILABLE" and p2.get("items"):
            problems.append("insufficient_sample_has_ranking")
        if display.get("items"):
            problems.append("insufficient_sample_has_feature_items")
        for card in (sections.get("voices") or {}).get("cards") or []:
            if "%" in (card.get("text") or "") and not card.get("percentages_suppressed"):
                problems.append("insufficient_sample_voice_percentage")
        if "top10" in order:
            problems.append("insufficient_sample_renders_top10")

    # 3. an alternative reference must never impersonate the fixed five
    if display.get("level") and display["level"] != "A_fixed_five":
        label = str(display.get("label") or "")
        if "固定五城" in label and "非五城口径" not in label:
            problems.append(f"alternative_reference_claims_fixed_five:{label}")
        if (sections.get("features") or {}).get("official_feature_met"):
            problems.append("alternative_reference_marked_official")
    if ref_status.get("formal_conclusion_allowed") and not ref_status.get(
        "policy_approved_by_client"
    ):
        problems.append("formal_conclusion_without_client_approval")

    # 4. reference membership must match the cities actually used
    cohorts = p3.get("reference_cohorts") or {}
    primary = cohorts.get(p3.get("primary_statistic_id") or "") or {}
    used_ids = [str(x.get("city_id")) for x in (primary.get("used") or [])]
    target = str((pack.get("city") or {}).get("city_id") or "")
    expected_includes = target in used_ids
    if bool(ref_status.get("fixed_cohort_includes_target")) != expected_includes:
        problems.append("reference_membership_mismatch")
    if int(ref_status.get("fixed_cohort_actual_cities") or 0) != len(used_ids):
        problems.append("reference_count_mismatch")

    # 5. the reference mean must be recomputable from the per-city shares
    for item in display.get("items") or []:
        stat_id = item.get("statistic_id")
        stat = None
        for cand in (p3.get("items") or []):
            if cand.get("l2_id") == item.get("l2_id"):
                stat = (cand.get("statistics") or {}).get(stat_id)
                break
        if not stat:
            continue
        shares = ((stat.get("sensitivity") or {}).get("reference_city_shares")) or {}
        if shares:
            recomputed = sum(float(v) for v in shares.values()) / len(shares)
            if not _close(recomputed, stat.get("reference_share"), 1e-4):
                problems.append(
                    f"reference_mean_not_recomputable:{item.get('l2_id')}:"
                    f"{recomputed}!={stat.get('reference_share')}"
                )
            # a used city with a valid denominator and no records must appear
            # as a real 0, never be dropped
            if len(shares) != int(stat.get("reference_city_count") or 0):
                problems.append(f"reference_city_count_vs_shares:{item.get('l2_id')}")
        if (item.get("support") or {}).get("low_support"):
            problems.append(f"low_support_item_displayed:{item.get('l2_id')}")

    # 6. change denominators and zero transitions
    comp = p5.get("comparability") or {}
    curr_ok = comp.get("current_topic_ok_rows")
    prev_ok = comp.get("previous_topic_ok_rows")
    for item in p5.get("items") or []:
        if curr_ok:
            if not _close(
                (item.get("current_messages") or 0) / curr_ok * 100,
                item.get("current_share_pct"),
                1e-2,
            ):
                problems.append(f"current_share_denominator:{item.get('l2_id')}")
        if prev_ok:
            if not _close(
                (item.get("previous_messages") or 0) / prev_ok * 100,
                item.get("previous_share_pct"),
                1e-2,
            ):
                problems.append(f"previous_share_denominator:{item.get('l2_id')}")
        expected_zero = bool(
            (item.get("current_messages") or 0) == 0 or (item.get("previous_messages") or 0) == 0
        )
        if bool(item.get("zero_transition")) != expected_zero:
            problems.append(f"zero_transition_flag:{item.get('l2_id')}")

    # 7. a non-comparable quarter must never be presented as a trend
    if p5.get("status") != "AVAILABLE" and (sections.get("changes") or {}).get("mode") == "trend":
        problems.append("non_comparable_marked_as_trend")
    if comp.get("aggregation_complete") is False and p5.get("items"):
        problems.append("changes_published_with_incomplete_aggregation")

    # 8. joint ctype denominator must be the issue's own denominator
    for card in (sections.get("voices") or {}).get("cards") or []:
        if card.get("is_resident_quote") and p4.get("status") != "AVAILABLE":
            problems.append("unauthorized_quote_displayed")

    # 9. cohort disclosure must state the real counts
    cohort_note = (sections.get("features") or {}).get("cohort_note") or ""
    if display.get("level") == "A_fixed_five":
        planned = int(ref_status.get("fixed_cohort_planned_cities") or 0)
        actual = int(ref_status.get("fixed_cohort_actual_cities") or 0)
        if planned and f"{actual}/{planned} 城" not in cohort_note:
            problems.append("cohort_disclosure_missing_counts")

    # 10. legacy zero-exclusion wording must be gone
    if "该议题在部分参考城市无记录" in markdown or "该议题在部分参考城市无记录" in html_text:
        problems.append("legacy_zero_exclusion_text")

    return problems


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", required=True)
    parser.add_argument("--data-root", required=True)
    parser.add_argument("--release-root", required=True)
    parser.add_argument("--out", required=True)
    parser.add_argument("--limit", type=int, default=0)
    args = parser.parse_args()

    os.environ["RADS_CONFIG_PATH"] = args.config
    os.environ["RADS_DATA_ROOT"] = args.data_root
    os.environ["RADS_RELEASE_ROOT"] = args.release_root
    reset_config_cache()
    cfg = get_config()
    taxonomy = Taxonomy(cfg.input_path("taxonomy"), department_map=cfg.section("taxonomy_departments"))
    store = ProductStore(cfg=cfg, taxonomy=taxonomy)

    index = build_eligibility_index(store)
    combos = [
        (str(r["reporting_city_id"]), str(r["quarter"]))
        for r in index.to_dicts()
        if str(r.get("level")) != "NO_DATA"
    ]
    if args.limit:
        combos = combos[: args.limit]

    modes: Counter[str] = Counter()
    comparison: Counter[str] = Counter()
    reference_avail: Counter[str] = Counter()
    change_modes: Counter[str] = Counter()
    levels: Counter[str] = Counter()
    failures: list[dict] = []
    checked = 0

    for city_id, quarter in combos:
        try:
            pack = assemble_fact_pack(store, city_id, quarter, cases=public_case_section([]))
        except Exception as exc:  # noqa: BLE001
            failures.append({"city": city_id, "quarter": quarter, "error": f"assemble:{exc}"[:200]})
            continue
        markdown = render_markdown(pack)
        html_text = render_html(pack)
        problems = check_pack(pack, markdown, html_text)
        validation = validate_report(pack, markdown, html_text)
        if not validation["ok"]:
            problems.extend(f"validator:{p}" for p in validation["problems"])
        checked += 1

        status = pack.get("report_status") or {}
        modes[status.get("mode") or "?"] += 1
        comparison[status.get("comparison_method") or "?"] += 1
        reference_avail[status.get("reference_availability") or "?"] += 1
        change_modes[status.get("quarter_change_mode") or "?"] += 1
        levels[pack.get("level") or "?"] += 1
        if problems:
            failures.append({"city": city_id, "quarter": quarter, "problems": problems})

    result = {
        "generated_at_utc": __import__("time").strftime("%Y-%m-%dT%H:%M:%SZ", __import__("time").gmtime()),
        "combos_total": len(combos),
        "checked": checked,
        "failed": len(failures),
        "failures": failures[:200],
        "distribution": {
            "report_mode": dict(modes),
            "comparison_method": dict(comparison),
            "reference_availability": dict(reference_avail),
            "quarter_change_mode": dict(change_modes),
            "data_readiness": dict(levels),
        },
        "note": (
            "全部事实包可生成不等于全部报告达到正式研究标准；"
            "分布中的 D_DATA_NOTE 与 C_DESCRIPTIVE 报告不提供跨城比较结论。"
        ),
    }
    Path(args.out).write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({k: result[k] for k in ("combos_total", "checked", "failed")}, ensure_ascii=False))
    print(json.dumps(result["distribution"], ensure_ascii=False, indent=2))
    return 0 if not failures else 1


if __name__ == "__main__":
    raise SystemExit(main())
