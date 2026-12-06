# -*- coding: utf-8 -*-
"""A7: national ctype candidate with TF-IDF word+char LogisticRegression.

Independent versioned output; observed_type (platform ctype_raw) is carried
unchanged and never overwritten by model predictions. CPU-only, resumable by
part, heartbeat + resource guard, per-part atomic writes.
"""
import argparse
import hashlib
import json
import os
import shutil
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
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
WD = ROOT / "02_ACTIVE" / "phase41_semantic_quality"
B = ROOT / "02_ACTIVE" / "phase42_model_freeze"
OVERLAY = ROOT / "_phase26_recovery_v2" / "overlay" / "rads_phase2_overlay_v2"
OUT = B / "national" / "national_ctype_v2_tfidf_candidate"
MODEL = B / "ctype" / "tfidf_plus_model.pkl"
TAXONOMY = WD / "taxonomy_v1_1" / "taxonomy_v1.1.yaml"
QUARANTINE = ROOT / "_phase4_semantic_delivery" / "privacy" / "privacy_case_registry_quarantine_ids.json"
sys.path.insert(0, str(ROOT / "_phase4_semantic_delivery" / "tools"))
sys.path.insert(0, str(ROOT / "collaboration" / "Resident-Appeal-Analysis-Agent" / "data-pipeline" / "src"))
from national_agent.phase4.safe_input import build_safe_model_input, load_quarantine_registry  # noqa: E402

BATCH = 4000
DISK_FLOOR = 25 * 1024 ** 3
RAM_FLOOR = 0.8 * 1024 ** 3
HEARTBEAT_EVERY = 50
CTYPE_VERSION = "phase42-national-ctype-2.0.0-tfidf-candidate"
MODEL_VERSION = "phase42-tfidf-wordchar-logreg-1.0.0"
RELEASE_ID = "national-ctype-v2-tfidf-candidate"

SCHEMA = pa.schema([
    ("message_id", pa.string()), ("observed_type", pa.string()),
    ("predicted_type", pa.string()), ("ctype_confidence", pa.float64()),
    ("status", pa.string()), ("ctype_version", pa.string()),
    ("model_version", pa.string()), ("taxonomy_version", pa.string()),
    ("privacy_version", pa.string()), ("created_at", pa.string()),
    ("content_hash", pa.string()), ("input_hash", pa.string()),
    ("city_code", pa.string()), ("post_date", pa.string()),
])


def utcnow():
    return datetime.now(timezone.utc).isoformat()


def quarter_of(value):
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


def free_ram():
    try:
        import psutil
        return psutil.virtual_memory().available
    except Exception:
        return None


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--limit-parts", type=int, default=0)
    ap.add_argument("--batch", type=int, default=BATCH)
    args = ap.parse_args()
    if shutil.disk_usage(ROOT).free < DISK_FLOOR:
        print(json.dumps({"status": "RESOURCE_GUARD", "reason": "disk floor"}))
        return 4
    import pickle
    import yaml
    obj = pickle.load(open(MODEL, "rb"))
    feats, clf, classes = obj["features"], obj["model"], list(obj["classes"])
    temp_path = MODEL.parent / "tfidf_plus_temperature.json"
    temperature = float(json.loads(temp_path.read_text(encoding="utf-8"))["temperature"]) \
        if temp_path.exists() else 1.0
    tax = yaml.safe_load(TAXONOMY.read_text(encoding="utf-8"))
    privacy = json.loads((OVERLAY / "manifest.json").read_text(encoding="utf-8"))["privacy_version"]
    core = {"ctype_version": CTYPE_VERSION, "release_id": RELEASE_ID,
            "model_version": MODEL_VERSION, "model_sha256": hashlib.sha256(
                MODEL.read_bytes()).hexdigest(),
            "taxonomy_version": tax["taxonomy_version"], "privacy_version": privacy,
            "classes": classes, "batch": args.batch,
            "calibration_temperature": temperature}
    cfg_path = OUT / "run_config.json"
    if cfg_path.exists():
        old = json.loads(cfg_path.read_text(encoding="utf-8"))
        drift = [k for k in core if old.get(k) != core[k]]
        if drift:
            print(json.dumps({"status": "VERSION_CONFLICT", "fields": drift}))
            return 3
    else:
        OUT.mkdir(parents=True, exist_ok=True)
        cfg_path.write_text(json.dumps({**core, "created_at": utcnow()},
                                       ensure_ascii=False, indent=1), encoding="utf-8")
    pred_dir = OUT / "predictions"
    pred_dir.mkdir(parents=True, exist_ok=True)
    quarantine = load_quarantine_registry(QUARANTINE) if QUARANTINE.exists() else frozenset()
    parts = sorted(OVERLAY.glob("part-*.parquet"))
    if args.limit_parts:
        parts = parts[:args.limit_parts]
    log = OUT / "task_records.jsonl"
    started = time.time()
    done_parts, rows_done, skipped = 0, 0, 0
    with log.open("a", encoding="utf-8") as fh:
        for part in parts:
            op = pred_dir / part.name
            n_in = pq.ParquetFile(part).metadata.num_rows
            if op.exists():
                if pq.ParquetFile(op).metadata.num_rows == n_in:
                    skipped += 1
                    done_parts += 1
                    continue
                op.unlink()
            available = free_ram()
            if available is not None and available < RAM_FLOOR:
                time.sleep(30)
            t0 = time.time()
            table = pq.read_table(part, columns=["message_id", "content_hash", "ctype_raw",
                                                 "title_masked", "content_masked", "city_code",
                                                 "post_date"]).to_pylist()
            records, texts, metas = [], [], []
            stamp = utcnow()

            def flush():
                if not texts:
                    return
                X = feats.transform(texts)
                z = clf.decision_function(X)
                z = z / temperature
                z = z - z.max(1, keepdims=True)
                prob = np.exp(z)
                prob = prob / prob.sum(1, keepdims=True)
                idx = prob.argmax(1)
                for meta, i, conf in zip(metas, idx, prob.max(1)):
                    records.append({
                        "message_id": meta.get("message_id"),
                        "observed_type": meta.get("ctype_raw"),
                        "predicted_type": classes[i],
                        "ctype_confidence": round(float(conf), 4),
                        "status": "ok", "ctype_version": CTYPE_VERSION,
                        "model_version": MODEL_VERSION,
                        "taxonomy_version": tax["taxonomy_version"],
                        "privacy_version": privacy, "created_at": stamp,
                        "content_hash": meta.get("content_hash"),
                        "input_hash": meta.get("_input_hash"),
                        "city_code": meta.get("city_code"),
                        "post_date": str(meta.get("post_date")) if meta.get("post_date") else None,
                    })
                texts.clear()
                metas.clear()

            for row in table:
                safe = build_safe_model_input(
                    message_id=str(row.get("message_id") or ""),
                    row={"title_masked": row.get("title_masked") or "",
                         "content_masked": row.get("content_masked") or ""},
                    purpose="classification", quarantine_ids=quarantine)
                if not safe.usable:
                    records.append({
                        "message_id": row.get("message_id"),
                        "observed_type": row.get("ctype_raw"), "predicted_type": None,
                        "ctype_confidence": None, "status": safe.status,
                        "ctype_version": CTYPE_VERSION, "model_version": MODEL_VERSION,
                        "taxonomy_version": tax["taxonomy_version"],
                        "privacy_version": privacy, "created_at": stamp,
                        "content_hash": row.get("content_hash"), "input_hash": safe.input_hash,
                        "city_code": row.get("city_code"),
                        "post_date": str(row.get("post_date")) if row.get("post_date") else None,
                    })
                    continue
                if not safe.text.strip():
                    records.append({
                        "message_id": row.get("message_id"),
                        "observed_type": row.get("ctype_raw"), "predicted_type": None,
                        "ctype_confidence": None, "status": "empty_text",
                        "ctype_version": CTYPE_VERSION, "model_version": MODEL_VERSION,
                        "taxonomy_version": tax["taxonomy_version"],
                        "privacy_version": privacy, "created_at": stamp,
                        "content_hash": row.get("content_hash"), "input_hash": safe.input_hash,
                        "city_code": row.get("city_code"),
                        "post_date": str(row.get("post_date")) if row.get("post_date") else None,
                    })
                    continue
                row["_input_hash"] = safe.input_hash
                texts.append(safe.text)
                metas.append(row)
                if len(texts) >= args.batch:
                    flush()
            flush()
            tmp = op.with_suffix(".parquet.tmp")
            pq.write_table(pa.Table.from_pylist(records, schema=SCHEMA), tmp)
            os.replace(tmp, op)
            fh.write(json.dumps({
                "part": part.name, "input_rows": n_in, "output_rows": len(records),
                "elapsed_seconds": round(time.time() - t0, 2),
                "at": utcnow()}, ensure_ascii=False) + "\n")
            fh.flush()
            done_parts += 1
            rows_done += len(records)
            if done_parts % HEARTBEAT_EVERY == 0 or done_parts == len(parts):
                elapsed = time.time() - started
                new_parts = done_parts - skipped
                hb = {"parts_done": done_parts, "parts_total": len(parts),
                      "skipped_resume_parts": skipped,
                      "rows_done_session": rows_done,
                      "parts_per_minute": round(new_parts / max(elapsed, 1) * 60, 2),
                      "eta_minutes": round((len(parts) - done_parts) /
                                           max(new_parts / max(elapsed, 1), 1e-9) / 60, 1),
                      "updated_at": utcnow()}
                (OUT / "heartbeat.json").write_text(json.dumps(hb, ensure_ascii=False),
                                                    encoding="utf-8")
                print(json.dumps(hb, ensure_ascii=False), flush=True)
    import polars as pl
    scanned = pl.scan_parquet(str(pred_dir / "part-*.parquet"))
    counts = {r["status"]: r["len"] for r in
              scanned.group_by("status").len().collect().to_dicts()}
    total = int(sum(counts.values()))
    ok = int(counts.get("ok", 0))
    conf = scanned.filter(pl.col("status") == "ok").select(
        pl.col("ctype_confidence").mean().alias("mean"),
        (pl.col("ctype_confidence") < 0.5).sum().alias("lt05"),
        (pl.col("ctype_confidence") >= 0.6).sum().alias("ge06"),
        (pl.col("ctype_confidence") >= 0.8).sum().alias("ge08"),
        (pl.col("ctype_confidence") >= 0.9).sum().alias("ge09")).collect().to_dicts()[0]
    manifest = {"ctype_version": CTYPE_VERSION, "release_id": RELEASE_ID,
                "approval_status": "candidate_pending_approval",
                "model_version": MODEL_VERSION, "model_sha256": core["model_sha256"],
                "taxonomy_version": tax["taxonomy_version"], "privacy_version": privacy,
                "calibration_temperature": temperature,
                "generated_at": utcnow(), "parts": len(parts), "rows": total,
                "status_counts": counts, "ok_rows": ok,
                "coverage_of_inputs": round(ok / total, 4) if total else None,
                "confidence_mean_ok": round(conf["mean"], 4) if conf["mean"] is not None else None,
                "confidence_below_0.5_ok": int(conf["lt05"]),
                "confidence_ge_0.6_ok": int(conf["ge06"]),
                "confidence_ge_0.8_ok": int(conf["ge08"]),
                "confidence_ge_0.9_ok": int(conf["ge09"]),
                "observed_type_policy": "platform ctype_raw carried as observed_type, never overwritten",
                "label_status": "MODEL_CANDIDATE_NOT_HUMAN_GOLD",
                "quality_note": "independent blind-reference full-coverage acc 0.779 macro 0.644; "
                                "calibrated >=0.6 coverage 0.736 macro 0.740; >=0.9 coverage 0.343 macro 0.803"}
    (OUT / "ctype_manifest.json").write_text(json.dumps(manifest, ensure_ascii=False, indent=1),
                                             encoding="utf-8")
    print(json.dumps({"done": total, "ok": ok, "parts": len(parts)}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
