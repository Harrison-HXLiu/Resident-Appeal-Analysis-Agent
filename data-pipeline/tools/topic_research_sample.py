"""Gate 2 research sample: city-stratified bounded sample from the RC2 overlay.

Deterministic selection: keep rows whose crc32(message_id) % 1000 < rate,
then cap each city at ``per_city`` rows (lowest crc32 wins).  Every chosen row
passes through ``build_safe_model_input`` (purpose ``embedding``); flagged or
quarantined rows are dropped and counted.

Output: parquet with message_id, city_code, quarter, title_masked, content_masked,
input_hash, plus a manifest json.  No raw unmasked text is touched.
"""

from __future__ import annotations

import os

import json
import sys
import time
import zlib
from datetime import datetime, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

ROOT = Path(os.environ.get("RADS_PROJECT_ROOT",
                    str(Path(__file__).resolve().parents[4])))
REPO = Path(os.environ.get("RADS_PIPELINE_ROOT",
                    str(Path(__file__).resolve().parents[1])))
OVERLAY = ROOT / "_phase26_recovery_v2" / "overlay" / "rads_phase2_overlay_v2"
OUT_DIR = ROOT / "_phase4_semantic_delivery" / "taxonomy"

sys.path.insert(0, str(REPO / "src"))

from national_agent.phase4.safe_input import (  # noqa: E402
    build_safe_model_input,
    load_quarantine_registry,
)

RATE_PERMILLE = 300         # ~1.37M candidates; caps yield ~78k within 50k-100k target
PER_CITY_CAP = 500
TARGET_ROWS = 90_000


def main() -> int:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    quarantine_file = ROOT / "_phase4_semantic_delivery" / "privacy" / "privacy_case_registry_quarantine_ids.json"
    quarantine = load_quarantine_registry(quarantine_file) if quarantine_file.exists() else frozenset()
    files = sorted(OVERLAY.glob("part-*.parquet"))
    if not files:
        raise SystemExit("no overlay parts")
    candidates: dict[str, list[tuple[int, dict]]] = {}
    scanned = 0
    kept = 0
    t0 = time.time()
    heartbeat = OUT_DIR / "sample_heartbeat.json"
    for index, path in enumerate(files):
        parquet = pq.ParquetFile(path)
        cols = [c for c in ("message_id", "city_code", "quarter", "title_masked", "content_masked", "privacy_version")
                if c in parquet.schema_arrow.names]
        for batch in parquet.iter_batches(batch_size=4096, columns=cols, use_threads=False):
            for row in batch.to_pylist():
                scanned += 1
                message_id = str(row.get("message_id") or "")
                if not message_id:
                    continue
                h = zlib.crc32(message_id.encode("utf-8"))
                if h % 1000 >= RATE_PERMILLE:
                    continue
                city = str(row.get("city_code") or "")
                bucket = candidates.setdefault(city, [])
                bucket.append((h, {
                    "message_id": message_id,
                    "city_code": city,
                    "quarter": row.get("quarter") or "",
                    "title_masked": row.get("title_masked") or "",
                    "content_masked": row.get("content_masked") or "",
                }))
                kept += 1
        parquet.close()
        if (index + 1) % 100 == 0 or index + 1 == len(files):
            heartbeat.write_text(json.dumps({
                "parts_done": index + 1, "parts_total": len(files), "rows_scanned": scanned,
                "candidates": kept, "cities": len(candidates),
                "elapsed_seconds": round(time.time() - t0, 1),
                "updated_at": datetime.now(timezone.utc).isoformat(),
            }, ensure_ascii=False), encoding="utf-8")
    selected: list[dict] = []
    for city, bucket in candidates.items():
        bucket.sort(key=lambda item: item[0])
        selected.extend(item for _, item in bucket[:PER_CITY_CAP])
    selected.sort(key=lambda r: r["message_id"])
    if len(selected) > TARGET_ROWS:
        selected = selected[:TARGET_ROWS]
    rows = []
    flagged = 0
    for item in selected:
        safe = build_safe_model_input(
            message_id=item["message_id"],
            row={"title_masked": item["title_masked"], "content_masked": item["content_masked"]},
            purpose="embedding",
            quarantine_ids=quarantine,
        )
        if not safe.usable:
            flagged += 1
            continue
        rows.append({
            "message_id": item["message_id"],
            "city_code": item["city_code"],
            "quarter": item["quarter"],
            "title_masked": item["title_masked"],
            "content_masked": item["content_masked"],
            "input_hash": safe.input_hash,
        })
    table = pa.Table.from_pylist(rows)
    sample_path = OUT_DIR / "topic_research_sample.parquet"
    pq.write_table(table, sample_path)
    manifest = {
        "sample_version": "topic-research-sample-1.0.0",
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "overlay": str(OVERLAY),
        "parts": len(files),
        "rows_scanned": scanned,
        "rate_permille": RATE_PERMILLE,
        "per_city_cap": PER_CITY_CAP,
        "candidates": kept,
        "cities_sampled": len({r["city_code"] for r in rows}),
        "rows_before_gate": len(selected),
        "rows_flagged_or_quarantined": flagged,
        "rows_final": len(rows),
        "privacy_gate": "build_safe_model_input purpose=embedding",
        "elapsed_seconds": round(time.time() - t0, 1),
        "raw_text_written_to_manifest": False,
    }
    (OUT_DIR / "topic_research_sample_manifest.json").write_text(
        json.dumps(manifest, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps(manifest, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
