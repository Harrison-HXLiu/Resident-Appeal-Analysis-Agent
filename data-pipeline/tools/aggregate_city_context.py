"""Gate 9 prep: city x quarter context aggregates from the RC2 overlay.

Slim aggregation (no text written out): per city/quarter totals, reply
coverage, and ctype distribution.  Feeds the city quarterly brief engine.

Outputs (city_report/):
  city_quarter_context.parquet   city_code, quarter, total_messages, replied_messages
  city_quarter_ctype.parquet     city_code, quarter, ctype, messages
"""

from __future__ import annotations

import os

import json
import time
from pathlib import Path

ROOT = Path(os.environ.get("RADS_PROJECT_ROOT",
                    str(Path(__file__).resolve().parents[4])))
OVERLAY = ROOT / "_phase26_recovery_v2" / "overlay" / "rads_phase2_overlay_v2"
OUT = ROOT / "_phase4_semantic_delivery" / "city_report"


def main() -> int:
    import polars as pl

    OUT.mkdir(parents=True, exist_ok=True)
    t0 = time.time()
    lf = pl.scan_parquet(str(OVERLAY / "part-*.parquet")).select([
        "city_code", "post_date", "ctype_raw", "reply_masked"])
    lf = lf.with_columns([
        pl.when(pl.col("post_date").is_not_null())
        .then(pl.col("post_date").dt.year().cast(pl.Utf8) + "-Q" +
              (((pl.col("post_date").dt.month() - 1) // 3) + 1).cast(pl.Utf8))
        .otherwise(pl.lit("")).alias("quarter"),
        (pl.col("reply_masked").is_not_null() & (pl.col("reply_masked").str.len_chars() > 0))
        .alias("has_reply"),
    ])
    context = (lf.group_by(["city_code", "quarter"]).agg(
        pl.len().alias("total_messages"),
        pl.col("has_reply").sum().alias("replied_messages"),
    ))
    context.collect().write_parquet(OUT / "city_quarter_context.parquet")
    ctx_df = pl.read_parquet(OUT / "city_quarter_context.parquet")
    total = int(ctx_df["total_messages"].sum())
    manifest = json.loads((OVERLAY / "manifest.json").read_text(encoding="utf-8"))
    expected = int(manifest["rows_written"])
    print(json.dumps({
        "context_done": True, "rows": total, "expected": expected,
        "rows_match_manifest": total == expected,
        "elapsed": round(time.time() - t0, 1)}), flush=True)

    ctype = (lf.with_columns(
        pl.when(pl.col("ctype_raw").is_null() | (pl.col("ctype_raw").str.len_chars() == 0))
        .then(pl.lit("未知")).otherwise(pl.col("ctype_raw")).alias("ctype"))
        .group_by(["city_code", "quarter", "ctype"]).agg(pl.len().alias("messages")))
    ctype.collect().write_parquet(OUT / "city_quarter_ctype.parquet")
    print(json.dumps({"ctype_done": True, "elapsed": round(time.time() - t0, 1)}), flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
