"""Gate 6: national candidate classification of the RC2 overlay (4,582,432 rows).

Contract fields per row (phase4-classification-record-1.0.0):
  message_id, content_hash, classification_input_hash, model_input_hash,
  topic_l1_id, topic_l2_id, ctype_normalized, auxiliary_topic_ids,
  model_confidence, classification_status, taxonomy_version, model_version,
  privacy_version, classified_at; plus compatibility aliases used by
  Gate 8/10/11 (l1_id, l2_id, l1_confidence, l2_confidence, status,
  city_code, quarter) and traceability fields (ctype_raw, confidence,
  classification_run_id, cache_hit, weak_label_only, is_gold, backend).

Honesty rules:
  - every input row gets an explicit status (ok / privacy status / empty_text);
  - no forced "其他" filling; ctype_normalized stays None until a vetted
    normalizer exists (ctype-candidate-1.0.0 is pending_approval);
  - predictions are candidate labels, never human gold.

Robustness: JSONL task records, atomic part writes, row-count resume checks,
version-lock on resume, OOM downgrade by recursive batch halving, resource
preflight (disk floor 25 GiB), heartbeat with ETA.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import shutil
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

import sys as _sys
import pathlib as _pl

for _p in _pl.Path(__file__).resolve().parents:
    if (_p / "legacy_paths.py").exists():
        _sys.path.insert(0, str(_p))
        break

from legacy_paths import project_root  # noqa: E402

ROOT = project_root()
REPO = ROOT / "collaboration" / "Resident-Appeal-Analysis-Agent" / "data-pipeline"
DELIV = ROOT / "_phase4_semantic_delivery"
W41 = ROOT / "02_ACTIVE" / "phase41_semantic_quality"
OVERLAY = ROOT / "_phase26_recovery_v2" / "overlay" / "rads_phase2_overlay_v2"
OUT = W41 / "gate8" / "national_classification_v2_candidate"
QUARANTINE = DELIV / "privacy" / "privacy_case_registry_quarantine_ids.json"
TAXONOMY = W41 / "taxonomy_v1_1" / "taxonomy_v1.1.yaml"
MODEL_PT = W41 / "gate6" / "model_D.pt"
TRAIN_DATA = W41 / "gate6" / "dataset_train.parquet"
MACBERT = DELIV / "model_cache" / "hfl--chinese-macbert-base"
MODEL_VERSION = "phase41-macbert-hier-1.0.0"

sys.path.insert(0, str(DELIV / "tools"))
sys.path.insert(0, str(REPO / "src"))
sys.path.insert(0, str(W41 / "tools"))

from national_agent.phase4.safe_input import build_safe_model_input, load_quarantine_registry  # noqa: E402
from gate6_train_transformer import Net  # noqa: E402

MAXLEN = 320
INFER_BATCH = 64
HEARTBEAT_EVERY = 25
LOW_CONF_THRESHOLD = 0.5
SCHEMA_VERSION = "phase41-classification-record-2.0.0"
CLASSIFICATION_VERSION = "phase41-national-classification-2.0.0-candidate"
RELEASE_ID = "national-classification-v2-candidate"
DISK_FLOOR_BYTES = 25 * 1024 ** 3
RAW_OVERLAY_COLUMNS = ("message_id", "content_hash", "classification_input_hash",
                       "title_masked", "content_masked", "ctype_raw",
                       "city_code", "post_date")

RECORD_SCHEMA = pa.schema([
    ("message_id", pa.string()), ("content_hash", pa.string()),
    ("classification_input_hash", pa.string()), ("model_input_hash", pa.string()),
    ("topic_l1_id", pa.string()), ("topic_l2_id", pa.string()),
    ("ctype_normalized", pa.string()), ("auxiliary_topic_ids", pa.string()),
    ("model_confidence", pa.float64()), ("classification_status", pa.string()),
    ("taxonomy_version", pa.string()), ("model_version", pa.string()),
    ("privacy_version", pa.string()), ("classified_at", pa.string()),
    ("l1_id", pa.string()), ("l2_id", pa.string()),
    ("l1_confidence", pa.float64()), ("l2_confidence", pa.float64()),
    ("status", pa.string()), ("city_code", pa.string()), ("quarter", pa.string()),
    ("post_month", pa.string()), ("post_year", pa.string()),
    ("ctype_raw", pa.string()), ("confidence", pa.float64()),
    ("classification_run_id", pa.string()), ("cache_hit", pa.bool_()),
    ("weak_label_only", pa.bool_()), ("is_gold", pa.bool_()), ("backend", pa.string()),
])


def utcnow() -> str:
    return datetime.now(timezone.utc).isoformat()


def year_month_of(value) -> tuple[str | None, str | None]:
    if value is None:
        return None, None
    year, month = getattr(value, "year", None), getattr(value, "month", None)
    if year is None or month is None:
        try:
            year, month = int(str(value)[:4]), int(str(value)[5:7])
        except (TypeError, ValueError):
            return None, None
    if not (1 <= month <= 12):
        return None, None
    return str(year), f"{year}-{month:02d}"


def quarter_of(value) -> str | None:
    if value is None:
        return None
    year, month = getattr(value, "year", None), getattr(value, "month", None)
    if year is None or month is None:
        text = str(value)
        try:
            year, month = int(text[:4]), int(text[5:7])
        except (TypeError, ValueError):
            return None
    if not (1 <= month <= 12):
        return None
    return f"{year}-Q{(month - 1) // 3 + 1}"


def file_hashes() -> dict[str, str]:
    doc = json.loads((OVERLAY / "manifest.json").read_text(encoding="utf-8"))
    return {Path(entry["path"]).name: entry["sha256"] for entry in doc.get("files", [])}


def load_versions() -> dict:
    import yaml
    taxonomy = yaml.safe_load(TAXONOMY.read_text(encoding="utf-8"))
    overlay_manifest = json.loads((OVERLAY / "manifest.json").read_text(encoding="utf-8"))
    return {
        "taxonomy_version": taxonomy["taxonomy_version"],
        "model_version": MODEL_VERSION,
        "privacy_version": overlay_manifest["privacy_version"],
    }


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--model-dir", default=str(DELIV / "model_training" / "best"))
    parser.add_argument("--limit-parts", type=int, default=0)
    parser.add_argument("--batch", type=int, default=INFER_BATCH)
    args = parser.parse_args()

    free = shutil.disk_usage(ROOT).free
    if free < DISK_FLOOR_BYTES:
        print(json.dumps({"status": "RESOURCE_GUARD", "reason": "disk below 25 GiB floor",
                          "free_gib": round(free / 1024 ** 3, 1)}))
        return 4

    import torch
    import polars as pl
    from transformers import AutoTokenizer
    versions = load_versions()
    train = pl.read_parquet(TRAIN_DATA)
    l1_labels = sorted(set(train["l1"].to_list()))
    l2_labels = sorted(set(train["l2"].to_list()))
    l2_by_l1: dict[str, list[int]] = {l1: [] for l1 in l1_labels}
    for idx, label in enumerate(l2_labels):
        l2_by_l1[label.split("s")[0]].append(idx)
    tokenizer = AutoTokenizer.from_pretrained(MACBERT, local_files_only=True)
    model = Net(MACBERT, len(l1_labels), len(l2_labels), "hier").cuda()
    model.load_state_dict(torch.load(MODEL_PT, map_location="cuda"))
    model.eval()
    config = {"encoder_dir": str(MACBERT)}
    mask = torch.full((len(l1_labels), len(l2_labels)), float("-inf"))
    for i, l1 in enumerate(l1_labels):
        for j in l2_by_l1[l1]:
            mask[i, j] = 0.0
    mask = mask.cuda()

    core_config = {
        "record_schema_version": SCHEMA_VERSION,
        "classification_version": CLASSIFICATION_VERSION,
        "classification_release_id": RELEASE_ID,
        "model_version": versions["model_version"],
        "taxonomy_version": versions["taxonomy_version"],
        "privacy_version": versions["privacy_version"],
        "encoder": config["encoder_dir"],
        "l1_labels": l1_labels,
        "l2_labels": l2_labels,
        "max_len": MAXLEN,
        "low_conf_threshold": LOW_CONF_THRESHOLD,
        "ctype_normalized_policy": "None: ctype-candidate-1.0.0 pending_approval; ctype_raw carried instead",
    }
    run_id = "gate6-" + hashlib.sha256(json.dumps(core_config, sort_keys=True, ensure_ascii=False)
                                       .encode("utf-8")).hexdigest()[:12]
    run_config_path = OUT / "run_config.json"
    if run_config_path.exists():
        existing = json.loads(run_config_path.read_text(encoding="utf-8"))
        drift = [k for k in core_config if existing.get(k) != core_config[k]]
        if drift:
            print(json.dumps({"status": "VERSION_CONFLICT", "fields": drift,
                              "existing_run_id": existing.get("run_id"), "new_run_id": run_id}))
            return 3
        run_id = existing["run_id"]
    else:
        run_config_path.parent.mkdir(parents=True, exist_ok=True)
        run_config_path.write_text(json.dumps({**core_config, "run_id": run_id,
                                               "created_at_utc": utcnow()},
                                              ensure_ascii=False, indent=1), encoding="utf-8")

    quarantine = load_quarantine_registry(QUARANTINE) if QUARANTINE.exists() else frozenset()
    input_hashes = file_hashes()
    pred_dir = OUT / "predictions"
    pred_dir.mkdir(parents=True, exist_ok=True)
    task_records_path = OUT / "task_records.jsonl"
    parts = sorted(OVERLAY.glob("part-*.parquet"))
    if args.limit_parts:
        parts = parts[:args.limit_parts]

    def infer(texts: list[str]):
        enc = tokenizer(texts, padding=True, truncation=True, max_length=MAXLEN,
                        return_tensors="pt").to("cuda")
        with torch.inference_mode():
            with torch.autocast("cuda", dtype=torch.float16):
                logits1, logits2 = model(enc["input_ids"], enc["attention_mask"])
        probs1 = logits1.float().softmax(dim=-1)
        conf1, idx1 = probs1.max(dim=-1)
        logits2 = logits2.float() + mask[idx1]
        probs2 = logits2.softmax(dim=-1)
        conf2, idx2 = probs2.max(dim=-1)
        return idx1.cpu().tolist(), conf1.cpu().tolist(), idx2.cpu().tolist(), conf2.cpu().tolist()

    def predict_with_fallback(texts: list[str]):
        try:
            return infer(texts)
        except RuntimeError as exc:
            if "out of memory" not in str(exc).lower():
                raise
            torch.cuda.empty_cache()
            if len(texts) == 1:
                print(json.dumps({"fatal": "cuda_oom_at_batch_1", "message_id": "unknown"}), flush=True)
                raise
            mid = len(texts) // 2
            a = predict_with_fallback(texts[:mid])
            b = predict_with_fallback(texts[mid:])
            return tuple(a[i] + b[i] for i in range(4))

    def base_record(mid: str, row: dict, status: str) -> dict:
        return {
            "message_id": mid,
            "content_hash": row.get("content_hash"),
            "classification_input_hash": row.get("classification_input_hash"),
            "model_input_hash": None,
            "topic_l1_id": None, "topic_l2_id": None,
            "ctype_normalized": None,
            "auxiliary_topic_ids": "[]",
            "model_confidence": None, "classification_status": status,
            "taxonomy_version": versions["taxonomy_version"],
            "model_version": versions["model_version"],
            "privacy_version": versions["privacy_version"],
            "classified_at": None,
            "l1_id": None, "l2_id": None, "l1_confidence": None, "l2_confidence": None,
            "status": status, "city_code": row.get("city_code"),
            "quarter": quarter_of(row.get("post_date")),
            "post_year": year_month_of(row.get("post_date"))[0],
            "post_month": year_month_of(row.get("post_date"))[1],
            "ctype_raw": row.get("ctype_raw"), "confidence": None,
            "classification_run_id": run_id, "cache_hit": False,
            "weak_label_only": True, "is_gold": False, "backend": "phase41-macbert-hier",
        }

    started = time.time()
    session_parts, session_rows, session_ok = 0, 0, 0
    skipped_parts = 0
    with task_records_path.open("a", encoding="utf-8") as task_log:
        for part in parts:
            out_path = pred_dir / part.name
            input_rows = pq.ParquetFile(part).metadata.num_rows
            if out_path.exists():
                if pq.ParquetFile(out_path).metadata.num_rows == input_rows:
                    skipped_parts += 1
                    session_parts += 1
                    continue
                out_path.unlink()

            part_started = time.time()
            table = pq.read_table(part, columns=[c for c in RAW_OVERLAY_COLUMNS
                                                 if c in pq.ParquetFile(part).schema_arrow.names])
            rows = table.to_pylist()
            records: list[dict] = []
            buffer_texts: list[str] = []
            buffer_metas: list[dict] = []

            def flush_buffer() -> None:
                nonlocal session_ok
                if not buffer_texts:
                    return
                idx1, conf1, idx2, conf2 = predict_with_fallback(buffer_texts)
                stamp = utcnow()
                for meta, text, i1, c1, i2, c2 in zip(buffer_metas, buffer_texts,
                                                      idx1, conf1, idx2, conf2):
                    rec = base_record(str(meta.get("message_id") or ""), meta, "ok")
                    rec.update({
                        "model_input_hash": hashlib.sha256(text.encode("utf-8")).hexdigest(),
                        "topic_l1_id": l1_labels[i1], "topic_l2_id": l2_labels[i2],
                        "l1_id": l1_labels[i1], "l2_id": l2_labels[i2],
                        "l1_confidence": round(float(c1), 4),
                        "l2_confidence": round(float(c2), 4),
                        "model_confidence": round(float(c1), 4),
                        "confidence": round(float(c1), 4),
                        "classified_at": stamp,
                    })
                    records.append(rec)
                session_ok += len(buffer_texts)
                buffer_texts.clear()
                buffer_metas.clear()

            for row in rows:
                mid = str(row.get("message_id") or "")
                safe = build_safe_model_input(
                    message_id=mid,
                    row={"title_masked": row.get("title_masked") or "",
                         "content_masked": row.get("content_masked") or ""},
                    purpose="classification",
                    quarantine_ids=quarantine,
                )
                if not safe.usable:
                    records.append(base_record(mid, row, safe.status))
                    continue
                if not safe.text.strip():
                    records.append(base_record(mid, row, "empty_text"))
                    continue
                buffer_texts.append(safe.text)
                buffer_metas.append(row)
                if len(buffer_texts) >= args.batch:
                    flush_buffer()
            flush_buffer()

            tmp_path = out_path.with_suffix(".parquet.tmp")
            pq.write_table(pa.Table.from_pylist(records, schema=RECORD_SCHEMA), tmp_path)
            os.replace(tmp_path, out_path)
            task_log.write(json.dumps({
                "part": part.name, "input_rows": input_rows, "output_rows": len(records),
                "input_sha256": input_hashes.get(part.name),
                "elapsed_seconds": round(time.time() - part_started, 2),
                "written_at_utc": utcnow(),
            }, ensure_ascii=False) + "\n")
            task_log.flush()
            session_parts += 1
            session_rows += len(records)
            if session_parts % HEARTBEAT_EVERY == 0 or session_parts == len(parts):
                elapsed = time.time() - started
                rate = session_rows / max(elapsed, 1e-9)
                heartbeat = {
                    "parts_done": session_parts, "parts_total": len(parts),
                    "skipped_resume_parts": skipped_parts,
                    "rows_done_session": session_rows, "rows_per_second": round(rate, 1),
                    "eta_seconds": round((len(parts) - session_parts) * (elapsed / max(session_parts, 1)), 1),
                    "updated_at": utcnow(),
                }
                (OUT / "heartbeat.json").write_text(json.dumps(heartbeat, ensure_ascii=False),
                                                    encoding="utf-8")
                print(json.dumps(heartbeat, ensure_ascii=False), flush=True)

    elapsed = time.time() - started
    import polars as pl
    scanned = (pl.scan_parquet(str(pred_dir / "part-*.parquet"))
               .select(["status"]).collect().group_by("status").len().sort("status"))
    totals = {row["status"]: row["len"] for row in scanned.to_dicts()}
    total_rows = int(sum(totals.values()))
    l1_dist = (pl.scan_parquet(str(pred_dir / "part-*.parquet"))
               .group_by("l1_id").len().sort("len", descending=True).collect().to_dicts())
    quarter_dist = (pl.scan_parquet(str(pred_dir / "part-*.parquet"))
                    .group_by("quarter").len().sort("quarter").collect().to_dicts())
    low_conf = (pl.scan_parquet(str(pred_dir / "part-*.parquet"))
                .filter((pl.col("status") == "ok") & (pl.col("l1_confidence") < LOW_CONF_THRESHOLD))
                .select(pl.len()).collect().item())
    ok_total = int(totals.get("ok", 0))
    manifest = {
        "classification_version": CLASSIFICATION_VERSION,
        "classification_release_id": RELEASE_ID,
        "approval_status": "candidate_pending_approval",
        "record_schema_version": SCHEMA_VERSION,
        "generated_at_utc": utcnow(),
        "run_id": run_id,
        "model_dir": str(MODEL_PT.parent),
        "encoder": config["encoder_dir"],
        "model_version": versions["model_version"],
        "taxonomy_version": versions["taxonomy_version"],
        "privacy_version": versions["privacy_version"],
        "l1_labels": len(l1_labels), "l2_labels": len(l2_labels),
        "parts": len(parts), "rows": total_rows,
        "status_counts": totals,
        "l1_distribution": {row["l1_id"]: row["len"] for row in l1_dist},
        "quarter_distribution": {str(row["quarter"]): row["len"] for row in quarter_dist},
        "low_confidence_threshold": LOW_CONF_THRESHOLD,
        "low_confidence_rows": int(low_conf),
        "low_confidence_ratio_of_ok": round(low_conf / ok_total, 4) if ok_total else None,
        "coverage_of_valid_text": round(ok_total / 4582418, 4),
        "valid_text_messages_denominator": 4582418,
        "rows_per_second_session": round(total_rows / max(elapsed, 1e-9), 1),
        "elapsed_seconds_session": round(elapsed, 1),
        "cache": {"enabled": False, "cache_hits": 0},
        "ctype_normalized_policy": core_config["ctype_normalized_policy"],
        "label_status": "TEACHER_LABEL_STUDENT_MODEL_NOT_HUMAN_ACCURACY",
        "privacy_gate": "build_safe_model_input purpose=classification",
        "input_file_hashes": "overlay manifest per-part sha256",
    }
    (OUT / "classification_manifest.json").write_text(
        json.dumps(manifest, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps({"classification_done": total_rows, "parts": len(parts),
                      "ok": ok_total, "coverage_of_valid_text": manifest["coverage_of_valid_text"]}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
