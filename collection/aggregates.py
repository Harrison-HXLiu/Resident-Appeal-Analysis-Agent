"""Official aggregate statistics land in a separate table.

Weekly/monthly/annual 12345 reports never enter message counts. Rows are
(region, period, metric, value, unit) with document hash and source URL.
"""
from __future__ import annotations

import hashlib
import json
from datetime import datetime
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from .importers import file_sha256, iter_rows


def _now() -> str:
    return datetime.now().astimezone().isoformat()


def import_aggregate_file(path: Path, *, source_id: str, region_column: str = "region",
                          period_column: str = "period", metric_column: str = "metric",
                          value_column: str = "value", unit_column: str = "unit",
                          url_column: str = "source_url") -> dict[str, Any]:
    path = Path(path)
    sha = file_sha256(path)
    batch_id = f"agg-{sha[:16]}"
    rows, errors = [], []
    for index, row in enumerate(iter_rows(path)):
        region = str(row.get(region_column) or "").strip()
        period = str(row.get(period_column) or "").strip()
        metric = str(row.get(metric_column) or "").strip()
        raw_value = row.get(value_column)
        try:
            value = float(raw_value)
        except (TypeError, ValueError):
            value = None
        if not region or not period or not metric or value is None:
            errors.append({"row_index": index, "codes": ["INVALID_AGGREGATE_ROW"]})
            continue
        rows.append({
            "source_id": source_id, "batch_id": batch_id, "region": region,
            "period": period, "metric": metric, "value": value,
            "unit": str(row.get(unit_column) or "").strip(),
            "source_url": str(row.get(url_column) or "").strip(),
            "doc_sha256": sha, "imported_at": _now(),
        })
    return {"batch_id": batch_id, "file_sha256": sha, "rows": rows, "errors": errors}


def commit_aggregates(root: Path, *, batch_id: str, source_id: str, rows: list[dict[str, Any]],
                      raw_path: Path | None, raw_sha: str | None) -> dict[str, Any]:
    root = Path(root)
    bronze_dir = root / "bronze" / "aggregates" / source_id.replace(":", "__") / batch_id
    manifest_path = bronze_dir / "manifest.json"
    if manifest_path.exists():
        return {"status": "NOOP", "batch_id": batch_id, "idempotent": True,
                "stats": json.loads(manifest_path.read_text(encoding="utf-8")).get("stats", {})}
    out_dir = root / "silver" / "aggregates" / source_id.replace(":", "__")
    out_dir.mkdir(parents=True, exist_ok=True)
    shard = out_dir / f"{batch_id}.parquet"
    if rows:
        pq.write_table(pa.Table.from_pylist(rows), shard, compression="zstd")
    manifest = {
        "batch_id": batch_id, "source_id": source_id, "rows": len(rows),
        "raw_path": str(raw_path) if raw_path else None, "raw_sha256": raw_sha,
        "shard": str(shard.relative_to(root)), "created_at": _now(),
        "table": "official_aggregate", "note": "separate from message counts",
    }
    bronze_dir.mkdir(parents=True, exist_ok=True)
    descriptor = manifest_path.with_suffix(".tmp")
    descriptor.write_text(json.dumps(manifest, ensure_ascii=False, indent=2, sort_keys=True), encoding="utf-8")
    descriptor.replace(manifest_path)
    return {"status": "SUCCEEDED", "batch_id": batch_id, "rows": len(rows)}


def aggregate_summary(root: Path) -> dict[str, Any]:
    root = Path(root)
    shards = sorted((root / "silver" / "aggregates").glob("**/*.parquet"))
    rows = sum(pq.ParquetFile(path).metadata.num_rows for path in shards)
    return {"shards": len(shards), "aggregate_rows": rows,
            "note": "official aggregates are stored separately from resident messages"}
