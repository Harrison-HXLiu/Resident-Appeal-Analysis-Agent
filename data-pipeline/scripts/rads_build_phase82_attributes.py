#!/usr/bin/env python3
"""Build the Phase 8.2 four-dimension attributes product for a product release.

Reads the consolidated Phase 8.2 evidence JSON (FOUR_DIM_COVERAGE_QUALITY_V1.json)
and writes ``statistics/attributes_overview.json`` that the data service serves at
``/api/v1/attributes/overview`` (aliases: ``/attributes/overview``).

This script only restructures existing evidence; it never computes new metrics and
never fabricates data. Every value is labelled as AI reference / deterministic
date arithmetic as in the source evidence.
"""
from __future__ import annotations

import argparse
import json
import time
from pathlib import Path

DIM_LABELS = {
    "nature": "诉求性质",
    "sentiment": "情感倾向",
    "response_efficiency": "政府回应效率",
    "response_mode": "政府回应方式",
}


def _dist_list(counts: dict | None) -> list[dict]:
    if not isinstance(counts, dict):
        return []
    total = sum(int(v) for v in counts.values() if isinstance(v, (int, float)))
    rows = []
    for k, v in counts.items():
        if not isinstance(v, (int, float)):
            continue
        rows.append({"label": str(k), "count": int(v), "share_pct": round(100.0 * float(v) / total, 2) if total else None})
    rows.sort(key=lambda r: (-r["count"], r["label"]))
    return rows


def _pack_dimension(key: str, src: dict) -> dict:
    out: dict = {"key": key, "label": DIM_LABELS.get(key, key), "source": dict(src)}
    for k in ("sample_n", "n", "metric_name", "scope", "coverage", "duration_nonnegative", "anomalies",
              "observation_window_reply_rates_pct", "city_quarter_table", "ai_test_retest_exact_agreement",
              "ai_test_retest_kappa", "sft_dev_vs_ai_ref", "base_zero_shot_dev_vs_ai_ref", "disagreement_adjudication",
              "final_is_applicable_rate", "multi_label_rate_among_applicable", "passA", "conflicts",
              "adjudication_status_counts", "prev_na_subset", "recommendation", "quality_note", "coverage_note"):
        if k in src:
            out[k] = src[k]
    if "distribution_ai_pass1" in src:
        out["distribution"] = _dist_list(src.get("distribution_ai_pass1"))
    if "final_label_counts" in src:
        out["distribution"] = _dist_list(src.get("final_label_counts"))
    if "final_primary_counts" in src:
        out["primary_distribution"] = _dist_list(src.get("final_primary_counts"))
    return out


def build_overview(four_dim_path: Path, generated_at: str | None = None) -> dict:
    src = json.loads(four_dim_path.read_text(encoding="utf-8"))
    dims_src = src.get("dimensions") or {}
    missing = [d for d in DIM_LABELS if d not in dims_src]
    if missing:
        raise SystemExit(f"source evidence missing dimensions: {missing}")
    dims = {key: _pack_dimension(key, dims_src[key]) for key in DIM_LABELS}
    limitations = list(src.get("limitations") or [])
    return {
        "schema": "rads-phase82-attributes-overview-v1",
        "generated_at": generated_at or time.strftime("%Y-%m-%dT%H:%M:%S%z"),
        "version": "phase82-four-dim-v1",
        "attribute_model_version": "phase82-attr_r16",
        "label_source": "AI_REFERENCE_NOT_HUMAN_GOLD_AND_DETERMINISTIC_DATE_ARITHMETIC",
        "four_dim_status": "research_candidate_pending_client_confirmation",
        "version_manifest": src.get("version_manifest"),
        "dimensions": dims,
        "limitations": limitations,
        "evidence_source": four_dim_path.name,
        "note": "Only the four retained dimensions are exposed: nature, sentiment, response_efficiency, response_mode. "
                "Legacy ctype remains in legacy API fields for backward compatibility and is removed from the new release UI.",
    }


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--four-dim", required=True, help="FOUR_DIM_COVERAGE_QUALITY_V1.json path")
    ap.add_argument("--out", required=True, help="output statistics/attributes_overview.json path")
    ap.add_argument("--generated-at", default=None)
    args = ap.parse_args(argv)
    payload = build_overview(Path(args.four_dim), args.generated_at)
    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({"out": str(out), "dims": list(payload["dimensions"]), "schema": payload["schema"]}, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
