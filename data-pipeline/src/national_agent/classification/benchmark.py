"""Real-silver throughput measurements without accuracy claims."""
from __future__ import annotations

from datetime import datetime
from pathlib import Path
from typing import Any, Sequence
import json
import math
import os
import time

from .rules import RuleClassifier
from .taxonomy import Taxonomy


def _percentile(values: Sequence[float], quantile: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    position = (len(ordered) - 1) * quantile
    lower = math.floor(position)
    upper = math.ceil(position)
    if lower == upper:
        return ordered[lower]
    return ordered[lower] * (upper - position) + ordered[upper] * (position - lower)


def _rss_mb() -> float | None:
    try:
        import psutil
        return float(psutil.Process(os.getpid()).memory_info().rss) / 1024**2
    except Exception:
        return None


def _peak_rss_mb() -> float | None:
    try:
        import psutil
        info = psutil.Process(os.getpid()).memory_info()
        # Windows exposes the process high-water mark; other platforms fall back
        # to current RSS and the report labels that limitation explicitly.
        peak = getattr(info, "peak_wset", None)
        return float(peak if peak is not None else info.rss) / 1024**2
    except Exception:
        return _rss_mb()


def _input_row_count(parquet_paths: Sequence[Path]) -> int:
    import pyarrow.parquet as pq

    total = 0
    for path in parquet_paths:
        parquet = pq.ParquetFile(path)
        if "is_current" in parquet.schema_arrow.names:
            for batch in parquet.iter_batches(batch_size=65536, columns=["is_current"]):
                values = batch.column(0).to_pylist()
                if any(value is None for value in values):
                    raise ValueError(f"strict is_current validation failed in {path}: Null is not allowed")
                total += values.count(True)
        else:
            total += parquet.metadata.num_rows
    return total


def _validate_inputs(parquet_paths: Sequence[Path]) -> int:
    if not parquet_paths:
        raise ValueError("no parquet inputs")
    import pyarrow.parquet as pq

    for path in parquet_paths:
        names = pq.ParquetFile(path).schema_arrow.names
        missing = {"message_id", "title", "body", "is_current"} - set(names)
        if missing:
            raise ValueError(f"{path} missing required columns: {sorted(missing)}")
    return _input_row_count(parquet_paths)


def _measure_one(
    parquet_paths: Sequence[Path],
    available: int,
    requested: int,
    predictor: Any,
    *,
    batch_size: int,
) -> dict[str, Any]:
    import pyarrow.parquet as pq

    target = min(int(requested), available)
    measured: dict[str, Any] = {
        "requested_rows": int(requested), "target_rows": target,
        "status": "measured" if target == requested else "insufficient_rows",
    }
    if target == 0:
        measured.update({"actual_rows": 0, "elapsed_seconds": 0.0, "rps": None, "peak_rss_mb": _peak_rss_mb()})
        return measured
    processed = 0
    weak_labeled = 0
    unclassified = 0
    batch_seconds: list[float] = []
    started = time.perf_counter()
    stop = False
    for path in parquet_paths:
        if stop:
            break
        parquet = pq.ParquetFile(path)
        columns = [name for name in ("message_id", "title", "body", "is_current") if name in parquet.schema_arrow.names]
        for batch in parquet.iter_batches(batch_size=batch_size, columns=columns, use_threads=True):
            rows = []
            for row in batch.to_pylist():
                if row.get("is_current") is False:
                    continue
                if row.get("is_current") is not True:
                    raise ValueError(f"strict is_current validation failed at message_id={row.get('message_id')!r}")
                rows.append(row)
            texts = [f"{row.get('title') or ''}\n{row.get('body') or ''}".strip() for row in rows]
            batch_started = time.perf_counter()
            results = predictor(texts)
            batch_seconds.append(time.perf_counter() - batch_started)
            for result in results:
                if processed >= target:
                    stop = True
                    break
                processed += 1
                if result.classification_status == "weak_labeled":
                    weak_labeled += 1
                else:
                    unclassified += 1
            if processed >= target:
                stop = True
                break
    elapsed = time.perf_counter() - started
    measured.update({
        "actual_rows": processed,
        "elapsed_seconds": round(elapsed, 6),
        "rps": round(processed / elapsed, 3) if elapsed else None,
        "rows_per_second": round(processed / elapsed, 3) if elapsed else None,
        "batch_count": len(batch_seconds),
        "batch_size_limit": batch_size,
        "batch_p50_seconds": round(_percentile(batch_seconds, 0.50), 6),
        "batch_p95_seconds": round(_percentile(batch_seconds, 0.95), 6),
        "weak_labeled_rows": weak_labeled,
        "unclassified_rows": unclassified,
        "weak_label_coverage": round(weak_labeled / processed, 6) if processed else None,
        "peak_rss_mb": round(_peak_rss_mb(), 2) if _peak_rss_mb() is not None else None,
        "rss_mb_at_end": round(_rss_mb(), 2) if _rss_mb() is not None else None,
        "timing_scope": "Parquet read + Python row materialization + batch backend inference; model load excluded",
    })
    return measured


def measure_real_throughput(
    parquet_paths: Sequence[Path],
    taxonomy: Taxonomy,
    sizes: Sequence[int] = (10000, 100000),
    *,
    output_dir: str | Path | None = None,
    rule: str = "B",
    model_paths: Sequence[str | Path] = (),
    batch_size: int = 512,
    input_scope: str = "silver",
    model_hashes: dict[str, str] | None = None,
) -> dict[str, Any]:
    """Measure rule and locally trained TF-IDF backends on the same real input."""
    from .ml import TfidfClassifier

    available = _validate_inputs(parquet_paths)
    rule_classifier = RuleClassifier(taxonomy, rule)
    backends: list[dict[str, Any]] = [{
        "backend": f"rule_{rule.lower()}",
        "backend_type": "rule",
        "model_version": rule_classifier.model_version,
        "artifact": None,
        "measurements": [
            _measure_one(parquet_paths, available, size, lambda texts: rule_classifier.predict_batch(texts), batch_size=batch_size)
            for size in sizes
        ],
    }]
    normalized_hashes = {str(Path(path).resolve()): value for path, value in (model_hashes or {}).items()}
    for model_path in model_paths:
        expected_sha256 = normalized_hashes.get(str(Path(model_path).resolve()))
        model = TfidfClassifier.load(model_path, expected_sha256=expected_sha256)
        if model.taxonomy.version != taxonomy.version:
            raise ValueError(f"model taxonomy mismatch for {model_path}")
        from ..privacy.redaction import redact_text

        def predict_redacted(texts: Sequence[str], loaded_model: TfidfClassifier = model) -> list[Any]:
            return loaded_model.predict([redact_text(text, limit=2400).text for text in texts])

        backends.append({
            "backend": f"tfidf_{model.kind}_{model.backend}",
            "backend_type": "tfidf",
            "model_version": model.model_version,
            "artifact": str(Path(model_path)),
            "artifact_sha256": __import__("hashlib").sha256(Path(model_path).read_bytes()).hexdigest(),
            "artifact_sha256_verified": expected_sha256 is not None,
            "measurements": [
                _measure_one(parquet_paths, available, size, predict_redacted, batch_size=batch_size)
                for size in sizes
            ],
        })
    report = {
        "generated_at": datetime.now().astimezone().isoformat(),
        "input_parquet_files": len(parquet_paths),
        "input_parquet_paths": [str(path) for path in parquet_paths],
        "input_scope": input_scope,
        "available_input_rows": available,
        "batch_size": batch_size,
        "backends": backends,
        # Compatibility summary for the original rule-only report consumers.
        "backend": f"rule_{rule.lower()}",
        "model_version": rule_classifier.model_version,
        "measurements": backends[0]["measurements"],
        "taxonomy_version": taxonomy.version,
        "data_source": "warehouse/silver/messages real Parquet only",
        "synthetic_rows_used": 0,
        "accuracy_claimed": False,
        "weak_labels_only_measure_pipeline": True,
        "gpu_used": False,
        "network_used": False,
        "raw_text_in_report": False,
        "peak_rss_note": "peak_rss_mb is the benchmark process high-water mark; backends run sequentially in one process, so it is not backend-isolated memory.",
    }
    if output_dir is not None:
        target = Path(output_dir)
        target.mkdir(parents=True, exist_ok=True)
        (target / "throughput_benchmark.json").write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    return report
