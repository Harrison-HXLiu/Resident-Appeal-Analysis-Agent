#!/usr/bin/env python3
"""Phase 8.2 — fold completed national attr_r16 batch (nature + sentiment) into attributes_overview.json.

Runs AFTER the resumable full-batch manifest reports complete. Only replaces nature/sentiment
distributions and explicit data scope; response_efficiency/response_mode dimensions are untouched.
Labels remain AI reference (not human gold); no personal profiling.
"""
from __future__ import annotations

import argparse
import json
import time
from pathlib import Path

import pyarrow.parquet as pq


def dist_from_counts(counts: dict[str, int]) -> list[dict]:
    total = sum(counts.values())
    rows = [{"label": k, "count": int(v), "share_pct": round(100.0 * v / total, 2) if total else None}
            for k, v in counts.items() if v > 0]
    rows.sort(key=lambda r: (-r["count"], r["label"]))
    return rows


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--overview-in", required=True)
    ap.add_argument("--manifest", required=True)
    ap.add_argument("--tiles-dir", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--summary-out", default=None)
    ap.add_argument("--expected-rows", type=int, default=1992550, help="full pool total; override only for tiny fixture tests")
    args = ap.parse_args()

    man = json.loads(Path(args.manifest).read_text(encoding="utf-8"))
    if not man.get("complete") or int(man.get("rows_done", 0)) != args.expected_rows:
        raise SystemExit(f"attr full batch not complete: complete={man.get('complete')} rows_done={man.get('rows_done')}")
    if int(man.get("tiles_done", 0)) != int(man.get("tiles_planned", -1)):
        raise SystemExit("tile count mismatch; refusing overview update")

    tiles = sorted(Path(args.tiles_dir).glob("tile_c*_t*.parquet"))
    if len(tiles) != int(man.get("tiles_planned", -1)):
        raise SystemExit(f"tiles on disk {len(tiles)} != planned {man.get('tiles_planned')}")
    nature_counts: dict[str, int] = {}
    sent_counts: dict[str, int] = {}
    total = parsed_n = parsed_s = 0
    for tf in tiles:
        t = pq.read_table(tf, columns=["nature", "sentiment", "nature_parse_ok", "sentiment_parse_ok"]).to_pydict()
        total += len(t["nature"])
        for n, ok in zip(t["nature"], t["nature_parse_ok"]):
            if ok and n:
                nature_counts[n] = nature_counts.get(n, 0) + 1
                parsed_n += 1
        for s, ok in zip(t["sentiment"], t["sentiment_parse_ok"]):
            if ok and s:
                sent_counts[s] = sent_counts.get(s, 0) + 1
                parsed_s += 1
    assert total == args.expected_rows, f"tile rows {total} != {args.expected_rows}"

    payload = json.loads(Path(args.overview_in).read_text(encoding="utf-8"))
    dims = payload.get("dimensions") or {}
    scope_label = ("全国去重候选池全量（1,992,550条）attr_r16 批量推理；经 PID 直连及 content_hash 去重继承回映正式历史；"
                   "AI 参考标注，非人工金标；政府回应方式仍需有效回复正文，不在本批推理范围")
    for key, counts, parsed in (("nature", nature_counts, parsed_n), ("sentiment", sent_counts, parsed_s)):
        dim = dims.get(key)
        if not isinstance(dim, dict):
            raise SystemExit(f"overview missing dimension {key}")
        dim["distribution"] = dist_from_counts(counts)
        dim["sample_n"] = int(total)
        dim["n"] = int(parsed)
        dim["parsed_rows"] = int(parsed)
        dim["parse_rate"] = round(parsed / total, 4) if total else None
        dim["national_full_scope"] = True
        dim["data_scope_label"] = scope_label
        dim["coverage"] = scope_label
        dim["label_source"] = "AI_REFERENCE_NOT_HUMAN_GOLD"
        dim["attribute_model_version"] = "phase82-attr_r16"
        dim["batch_source"] = {
            "batch_schema": man.get("schema"),
            "rows_total": args.expected_rows,
            "parsed_rows": parsed,
            "tiles_done": man.get("tiles_done"),
            "adapter_dir": man.get("adapter_dir"),
            "generated_at": man.get("updated_at"),
        }
    payload["generated_at"] = time.strftime("%Y-%m-%dT%H:%M:%S%z")
    payload["version"] = "phase82-four-dim-v2-full-attr-batch"
    payload["data_scope_summary"] = {
        k: {"national_full_scope": bool(v.get("national_full_scope")),
            "data_scope_label": v.get("data_scope_label"),
            "n": v.get("sample_n") or v.get("n") or (v.get("duration_nonnegative") or {}).get("n")}
        for k, v in dims.items()
    }
    payload["attr_batch_full_summary"] = {
        "rows_total": total, "nature_parsed": parsed_n, "sentiment_parsed": parsed_s,
        "nature_parse_rate": round(parsed_n / total, 4), "sentiment_parse_rate": round(parsed_s / total, 4),
        "nature_distribution": dist_from_counts(nature_counts),
        "sentiment_distribution": dist_from_counts(sent_counts),
        "label_source": "AI_REFERENCE_NOT_HUMAN_GOLD",
        "model_version": "phase82-attr_r16",
    }
    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    if args.summary_out:
        Path(args.summary_out).write_text(json.dumps(payload["attr_batch_full_summary"], ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({"out": str(out), "rows": total, "nature_parsed": parsed_n, "sentiment_parsed": parsed_s,
                      "nature_top": payload["attr_batch_full_summary"]["nature_distribution"][:3],
                      "sentiment_top": payload["attr_batch_full_summary"]["sentiment_distribution"][:3]}, ensure_ascii=False))


if __name__ == "__main__":
    main()
