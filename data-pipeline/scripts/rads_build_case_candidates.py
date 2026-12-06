#!/usr/bin/env python3
"""Generate real typical-citizen-voice candidates for review.

Output goes to the controlled evidence area only. Candidates carry
``authorization_status = PENDING_CASE_REVIEW`` and ``publishable = false``; they
must never be copied into a public release package.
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

from national_agent.phase42.cases import build_candidates  # noqa: E402
from national_agent.phase42.config import get_config, reset_config_cache  # noqa: E402
from national_agent.phase42.factpack import ProductStore  # noqa: E402
from national_agent.phase42.taxonomy import Taxonomy  # noqa: E402


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", required=True)
    parser.add_argument("--pairs", nargs="+", required=True, help="city_id:quarter pairs")
    parser.add_argument("--limit", type=int, default=5)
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

    payload = {
        "gate": "B5.4",
        "authorization_status": "PENDING_CASE_REVIEW",
        "publishable": False,
        "policy": (
            "候选案例仅用于受控环境复核。上游文本隐私状态为 "
            "deterministic_masked_pending_case_review，未完成逐条案例复核；"
            "自动二次脱敏无法保证排除全部个人标识。未获授权不得进入公开发布包。"
        ),
        "candidates": [],
    }

    for pair in args.pairs:
        city_id, quarter = pair.split(":")
        top_l2 = [
            r["v3_topic_l2_id"]
            for r in sorted(
                store.l2_rows(city_id, quarter), key=lambda r: int(r["messages"]), reverse=True
            )[:3]
        ]
        candidates = build_candidates(
            cfg,
            cfg.output_path("facts_v3"),
            cfg.input_path("overlay_dir"),
            city_id,
            quarter,
            top_l2,
            limit=args.limit,
        )
        payload["candidates"].append(
            {
                "city_id": city_id,
                "quarter": quarter,
                "top_l2_ids": top_l2,
                "candidate_count": len(candidates),
                "items": [
                    {
                        "message_id": c.message_id,
                        "post_date": c.post_date,
                        "l1_id": c.l1_id,
                        "l2_id": c.l2_id,
                        "l2_name": taxonomy.l2_name(c.l2_id),
                        "desensitized_excerpt": c.desensitized_excerpt,
                        "excerpt_kind": "脱敏原声（待授权）",
                        "anonymized_summary": c.anonymized_summary,
                        "summary_kind": "匿名化摘要（非居民原话）",
                        "selection_basis": c.selection_basis,
                        "authorization_status": c.authorization_status,
                        "publishable": c.publishable,
                        "privacy_status": c.privacy_status,
                        "review_notes": c.review_notes,
                    }
                    for c in candidates
                ],
            }
        )

    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    total = sum(c["candidate_count"] for c in payload["candidates"])
    print(f"combinations={len(payload['candidates'])} candidates={total} wrote {out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
