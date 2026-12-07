#!/usr/bin/env python3
"""Build the city-quarter report eligibility index and optionally render reports.

The index recomputes the eligible city-quarter set from the V3 products; it does
not preserve any historical combination count. Rendering reads only the small
product tables, so any eligible combination can be produced on demand.
"""
from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path

SCRIPT = Path(__file__).resolve()
PROJECT_ROOT = SCRIPT.parents[1]
sys.path.insert(0, str(PROJECT_ROOT / "src"))

from national_agent.phase42.cases import public_case_section  # noqa: E402
from national_agent.phase42.config import get_config, reset_config_cache  # noqa: E402
from national_agent.phase42.factpack import (  # noqa: E402
    ProductStore,
    assemble_fact_pack,
    build_eligibility_index,
)
from national_agent.phase42.report import render_html, render_markdown, validate_report  # noqa: E402
from national_agent.phase42.taxonomy import Taxonomy  # noqa: E402


def _load_case_library_status(cfg) -> dict | None:
    import json as _json

    register = Path(cfg.output_path("evidence_dir")).parent.parent / "gate_c3_cases" / "CASE_REVIEW_REGISTER.json"
    if not register.exists():
        return None
    summary = _json.loads(register.read_text(encoding="utf-8"))["summary"]
    return {
        "total_candidates": summary["candidates_total"],
        "display_approved": summary["display_approved"],
        "pending_approval": summary["pending_approval"],
        "case_unavailable": summary["case_unavailable"],
        "review_register_status": "REGISTERED",
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--index-out", required=True)
    parser.add_argument("--render", nargs="*", default=[], help="city_id:quarter pairs to render")
    parser.add_argument("--render-out", default=None)
    parser.add_argument("--config", default=None)
    parser.add_argument("--data-root", default=None)
    parser.add_argument("--release-root", default=None)
    parser.add_argument("--cache-root", default=None)
    args = parser.parse_args(argv)

    if args.config:
        os.environ["RADS_CONFIG_PATH"] = args.config
    if args.data_root:
        os.environ["RADS_DATA_ROOT"] = args.data_root
    if args.release_root:
        os.environ["RADS_RELEASE_ROOT"] = args.release_root
    if args.cache_root:
        os.environ["RADS_CACHE_ROOT"] = args.cache_root
    reset_config_cache()
    cfg = get_config()

    taxonomy = Taxonomy(cfg.input_path("taxonomy"), department_map=cfg.section("taxonomy_departments"))
    store = ProductStore(cfg=cfg, taxonomy=taxonomy)

    index = build_eligibility_index(store)
    index_out = Path(args.index_out)
    index_out.parent.mkdir(parents=True, exist_ok=True)
    index.write_parquet(index_out, compression="zstd")

    summary = {
        "release_id": cfg.release_id,
        "statistics_version": cfg.statistics_version,
        "combinations": index.height,
        "cities": index["reporting_city_id"].n_unique(),
        "quarters": index["quarter"].n_unique(),
        "level_counts": {r["level"]: r["len"] for r in index.group_by("level").len().to_dicts()},
        "with_previous_quarter": int(index["has_previous_quarter"].sum()),
        "note": "组合数量由 V3 产品实测决定，不保留历史 7,040 口径。",
    }
    index_out.with_suffix(".summary.json").write_text(
        json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    print(json.dumps(summary, ensure_ascii=False, indent=2))

    if args.render:
        out_dir = Path(args.render_out or (index_out.parent / "rendered"))
        out_dir.mkdir(parents=True, exist_ok=True)
        results = []
        for pair in args.render:
            city_id, quarter = pair.split(":")
            pack = assemble_fact_pack(
                store, city_id, quarter,
                cases=public_case_section([], library_status=_load_case_library_status(cfg)),
            )
            markdown = render_markdown(pack)
            html_text = render_html(pack)
            validation = validate_report(pack, markdown, html_text)
            stem = f"{city_id}-{quarter}"
            (out_dir / f"{stem}.factpack.json").write_text(
                json.dumps(pack, ensure_ascii=False, indent=2), encoding="utf-8"
            )
            (out_dir / f"{stem}.md").write_text(markdown, encoding="utf-8")
            (out_dir / f"{stem}.html").write_text(html_text, encoding="utf-8")
            (out_dir / f"{stem}.validation.json").write_text(
                json.dumps(validation, ensure_ascii=False, indent=2), encoding="utf-8"
            )
            results.append(
                {
                    "city_id": city_id,
                    "quarter": quarter,
                    "report_id": pack.get("report_id"),
                    "level": pack.get("level"),
                    "degradations": pack.get("degradations"),
                    "messages": (pack.get("denominators") or {}).get("messages"),
                    "validation_ok": validation["ok"],
                    "validation_problems": validation["problems"],
                    "sections": {
                        "top_issues": len((pack.get("part2_top_issues") or {}).get("items") or []),
                        "features": len((pack.get("part3_features") or {}).get("items") or []),
                        "cases": (pack.get("part4_cases") or {}).get("status"),
                        "changes": (pack.get("part5_changes") or {}).get("status"),
                    },
                }
            )
        (out_dir / "render_results.json").write_text(
            json.dumps(results, ensure_ascii=False, indent=2), encoding="utf-8"
        )
        print(json.dumps(results, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
