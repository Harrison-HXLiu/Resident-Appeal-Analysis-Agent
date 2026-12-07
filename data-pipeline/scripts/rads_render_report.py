#!/usr/bin/env python3
"""Render a city-quarter brief from the pre-aggregated Phase 4.2 products.

No national scan happens here: the fact pack is assembled from the small
product tables, so any eligible city-quarter can be rendered on demand.

Case policy
-----------
``public``  (default) never emits real citizen text; section four reports the
             reason the cases are unavailable.
``local``   emits pending-authorisation candidates for controlled review only and
             must never be written into a public release package.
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

from national_agent.phase42.cases import (  # noqa: E402
    build_candidates,
    local_case_section,
    public_case_section,
)
from national_agent.phase42.config import get_config, reset_config_cache  # noqa: E402
from national_agent.phase42.factpack import ProductStore, assemble_fact_pack  # noqa: E402
from national_agent.phase42.report import render_html, render_markdown, validate_report  # noqa: E402
from national_agent.phase42.taxonomy import Taxonomy  # noqa: E402


def _load_case_library_status(cfg) -> dict | None:
    import json as _json
    from pathlib import Path as _Path

    register = _Path(
        cfg.output_path("evidence_dir").parent.parent / "gate_c3_cases" / "CASE_REVIEW_REGISTER.json"
    )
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
    parser.add_argument("--city-id", required=True)
    parser.add_argument("--quarter", required=True)
    parser.add_argument("--out-dir", required=True)
    parser.add_argument("--case-policy", choices=["public", "local"], default="public")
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

    taxonomy = Taxonomy(
        cfg.input_path("taxonomy"),
        department_map=cfg.section("taxonomy_departments"),
    )
    store = ProductStore(cfg=cfg, taxonomy=taxonomy)

    cases = None
    if args.case_policy == "local":
        top_l2 = [
            r["v3_topic_l2_id"]
            for r in sorted(
                store.l2_rows(args.city_id, args.quarter),
                key=lambda r: int(r["messages"]),
                reverse=True,
            )[:3]
        ]
        candidates = build_candidates(
            cfg,
            cfg.output_path("facts_v3"),
            cfg.input_path("overlay_dir"),
            args.city_id,
            args.quarter,
            top_l2,
        )
        cases = local_case_section(candidates)
    else:
        cases = public_case_section([], library_status=_load_case_library_status(cfg))

    pack = assemble_fact_pack(store, args.city_id, args.quarter, cases=cases)
    markdown = render_markdown(pack)
    html_text = render_html(pack)
    validation = validate_report(pack, markdown, html_text)

    out_dir = Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    stem = f"{args.city_id}-{args.quarter}"
    (out_dir / f"{stem}.factpack.json").write_text(
        json.dumps(pack, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    (out_dir / f"{stem}.md").write_text(markdown, encoding="utf-8")
    (out_dir / f"{stem}.html").write_text(html_text, encoding="utf-8")
    (out_dir / f"{stem}.validation.json").write_text(
        json.dumps(validation, ensure_ascii=False, indent=2), encoding="utf-8"
    )

    print(
        json.dumps(
            {
                "report_id": pack.get("report_id"),
                "level": pack.get("level"),
                "degradations": pack.get("degradations"),
                "validation_ok": validation["ok"],
                "validation_problems": validation["problems"],
                "case_policy": args.case_policy,
                "out_dir": str(out_dir),
            },
            ensure_ascii=False,
            indent=2,
        )
    )
    return 0 if validation["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
