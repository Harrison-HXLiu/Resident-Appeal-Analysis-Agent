# -*- coding: utf-8 -*-
"""A7: national topic candidate inference with the selected D+ model.

Head-tail 192/128 token view (matches D+ training), hierarchical L2 masking,
per-part atomic writes, version lock, resume by part, heartbeat and guards.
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

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import torch
import torch.nn.functional as F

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
EXP = B / "experiments"
OUT = B / "national" / "national_topic_v3_candidate"
TAXONOMY = WD / "taxonomy_v1_1" / "taxonomy_v1.1.yaml"
QUARANTINE = ROOT / "_phase4_semantic_delivery" / "privacy" / "privacy_case_registry_quarantine_ids.json"
MAC = ROOT / "_phase4_semantic_delivery" / "model_cache" / "hfl--chinese-macbert-base"
TRAIN = EXP / "dataset_train_plus.parquet"
sys.path.insert(0, str(ROOT / "_phase4_semantic_delivery" / "tools"))
sys.path.insert(0, str(ROOT / "collaboration" / "Resident-Appeal-Analysis-Agent" / "data-pipeline" / "src"))
sys.path.insert(0, str(EXP))
from national_agent.phase4.safe_input import build_safe_model_input, load_quarantine_registry  # noqa: E402
from train_dplus import Net  # noqa: E402

MAXLEN, HEAD, TAIL = 320, 192, 128
INFER_BATCH = 64
HEARTBEAT_EVERY = 25
LOW_CONF = 0.5
SCHEMA_VERSION = "phase41-classification-record-2.0.0"
CLASSIFICATION_VERSION = "phase42-national-classification-3.0.0-candidate"
RELEASE_ID = "national-classification-v3-candidate"
MODEL_VERSION = "phase42-dplus-macbert-hier-1.0.0"
DISK_FLOOR = 25 * 1024 ** 3
RAM_FLOOR = 0.25 * 1024 ** 3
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


def year_month_of(value):
    if value is None:
        return None, None
    year, month = getattr(value, "year", None), getattr(value, "month", None)
    if year is None or month is None:
        text = str(value)
        try:
            year, month = int(text[:4]), int(text[5:7])
        except (TypeError, ValueError):
            return None, None
    if not (1 <= month <= 12):
        return None, None
    return str(year), f"{year}-{month:02d}"


def free_ram():
    try:
        import psutil
        return psutil.virtual_memory().available
    except Exception:
        return None


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--tag", default="Dplus_base")
    ap.add_argument("--limit-parts", type=int, default=0)
    ap.add_argument("--batch", type=int, default=INFER_BATCH)
    args = ap.parse_args()
    if shutil.disk_usage(ROOT).free < DISK_FLOOR:
        print(json.dumps({"status": "RESOURCE_GUARD", "reason": "disk floor"}))
        return 4
    import yaml
    import polars as pl
    from transformers import AutoTokenizer
    train = pl.read_parquet(TRAIN)
    l1_labels = sorted(set(train["l1"].to_list()))
    l2_labels = sorted(set(train["l2"].to_list()))
    l2_by_l1 = {l1: [] for l1 in l1_labels}
    for idx, label in enumerate(l2_labels):
        l2_by_l1[label.split("s")[0]].append(idx)
    tax = yaml.safe_load(TAXONOMY.read_text(encoding="utf-8"))
    overlay_manifest = json.loads((OVERLAY / "manifest.json").read_text(encoding="utf-8"))
    model_path = EXP / f"model_{args.tag}.pt"
    core = {"record_schema_version": SCHEMA_VERSION,
            "classification_version": CLASSIFICATION_VERSION,
            "classification_release_id": RELEASE_ID, "model_version": MODEL_VERSION,
            "taxonomy_version": tax["taxonomy_version"],
            "privacy_version": overlay_manifest["privacy_version"],
            "model_file": model_path.name,
            "model_sha256": hashlib.sha256(model_path.read_bytes()).hexdigest(),
            "l1_labels": l1_labels, "l2_labels": l2_labels,
            "max_len": MAXLEN, "head": HEAD, "tail": TAIL,
            "low_conf_threshold": LOW_CONF,
            "ctype_normalized_policy": "not_available_in_phase42_national_topic_run"}
    OUT.mkdir(parents=True, exist_ok=True)
    cfg = OUT / "run_config.json"
    if cfg.exists():
        old = json.loads(cfg.read_text(encoding="utf-8"))
        drift = [k for k in core if old.get(k) != core[k]]
        if drift:
            print(json.dumps({"status": "VERSION_CONFLICT", "fields": drift}))
            return 3
    else:
        cfg.write_text(json.dumps({**core, "created_at": utcnow()}, ensure_ascii=False,
                                  indent=1), encoding="utf-8")
    tokenizer = AutoTokenizer.from_pretrained(MAC, local_files_only=True)
    model = Net(MAC, len(l1_labels), len(l2_labels)).cuda()
    model.load_state_dict(torch.load(model_path, map_location="cuda"))
    model.eval()
    mask = torch.full((len(l1_labels), len(l2_labels)), float("-inf"))
    for i, l1 in enumerate(l1_labels):
        for j in l2_by_l1[l1]:
            mask[i, j] = 0.0
    mask = mask.cuda()

    def ids_of_batch(texts):
        enc = tokenizer(texts, add_special_tokens=False, truncation=False)
        out = []
        for ids in enc["input_ids"]:
            if len(ids) > MAXLEN:
                ids = ids[:HEAD] + ids[-TAIL:]
            ids = [tokenizer.cls_token_id] + ids[:MAXLEN - 2] + [tokenizer.sep_token_id]
            pad = MAXLEN - len(ids)
            out.append((ids + [tokenizer.pad_token_id] * pad,
                        [1] * len(ids) + [0] * pad))
        return out

    def infer(texts):
        try:
            pairs = ids_of_batch(texts)
            a = torch.tensor([p[0] for p in pairs]).cuda()
            m = torch.tensor([p[1] for p in pairs]).cuda()
            with torch.inference_mode():
                with torch.autocast("cuda", dtype=torch.float16):
                    o1, o2 = model(a, m)
            p1 = o1.float().softmax(-1); c1, i1 = p1.max(-1)
            o2 = o2.float() + mask[i1]
            p2 = o2.softmax(-1); c2, i2 = p2.max(-1)
            return i1.cpu().tolist(), c1.cpu().tolist(), i2.cpu().tolist(), c2.cpu().tolist()
        except RuntimeError as exc:
            if "out of memory" not in str(exc).lower():
                raise
            torch.cuda.empty_cache()
            if len(texts) == 1:
                raise
            mid = len(texts) // 2
            a = infer(texts[:mid]); b = infer(texts[mid:])
            return tuple(a[i] + b[i] for i in range(4))

    quarantine = load_quarantine_registry(QUARANTINE) if QUARANTINE.exists() else frozenset()
    pred_dir = OUT / "predictions"
    pred_dir.mkdir(parents=True, exist_ok=True)
    parts = sorted(OVERLAY.glob("part-*.parquet"))
    if args.limit_parts:
        parts = parts[:args.limit_parts]
    log = OUT / "task_records.jsonl"
    started = time.time(); done_parts = rows_session = skipped = 0
    with log.open("a", encoding="utf-8") as fh:
        for part in parts:
            op = pred_dir / part.name
            n_in = pq.ParquetFile(part).metadata.num_rows
            if op.exists():
                if pq.ParquetFile(op).metadata.num_rows == n_in:
                    skipped += 1; done_parts += 1; continue
                op.unlink()
            available = free_ram()
            if available is not None and available < RAM_FLOOR:
                time.sleep(30)
            t0 = time.time()
            rows = pq.read_table(part, columns=["message_id", "content_hash",
                                                "classification_input_hash", "title_masked",
                                                "content_masked", "ctype_raw", "city_code",
                                                "post_date"]).to_pylist()
            records, texts, metas = [], [], []

            def flush():
                if not texts:
                    return
                i1, c1, i2, c2 = infer(texts)
                stamp = utcnow()
                for meta, text, a, ca, b, cb in zip(metas, texts, i1, c1, i2, c2):
                    records.append({
                        "message_id": str(meta.get("message_id") or ""),
                        "content_hash": meta.get("content_hash"),
                        "classification_input_hash": meta.get("classification_input_hash"),
                        "model_input_hash": hashlib.sha256(text.encode("utf-8")).hexdigest(),
                        "topic_l1_id": l1_labels[a], "topic_l2_id": l2_labels[b],
                        "ctype_normalized": None, "auxiliary_topic_ids": "[]",
                        "model_confidence": round(float(ca), 4),
                        "classification_status": "ok", "taxonomy_version": tax["taxonomy_version"],
                        "model_version": MODEL_VERSION,
                        "privacy_version": overlay_manifest["privacy_version"],
                        "classified_at": stamp, "l1_id": l1_labels[a], "l2_id": l2_labels[b],
                        "l1_confidence": round(float(ca), 4), "l2_confidence": round(float(cb), 4),
                        "status": "ok", "city_code": meta.get("city_code"),
                        "quarter": quarter_of(meta.get("post_date")),
                        "post_year": year_month_of(meta.get("post_date"))[0],
                        "post_month": year_month_of(meta.get("post_date"))[1],
                        "ctype_raw": meta.get("ctype_raw"), "confidence": round(float(ca), 4),
                        "classification_run_id": RELEASE_ID, "cache_hit": False,
                        "weak_label_only": True, "is_gold": False,
                        "backend": "phase42-dplus-macbert-hier"})
                texts.clear(); metas.clear()

            def base_record(row, status):
                y, mo = year_month_of(row.get("post_date"))
                return {"message_id": str(row.get("message_id") or ""),
                        "content_hash": row.get("content_hash"),
                        "classification_input_hash": row.get("classification_input_hash"),
                        "model_input_hash": None, "topic_l1_id": None, "topic_l2_id": None,
                        "ctype_normalized": None, "auxiliary_topic_ids": "[]",
                        "model_confidence": None, "classification_status": status,
                        "taxonomy_version": tax["taxonomy_version"],
                        "model_version": MODEL_VERSION,
                        "privacy_version": overlay_manifest["privacy_version"],
                        "classified_at": None, "l1_id": None, "l2_id": None,
                        "l1_confidence": None, "l2_confidence": None, "status": status,
                        "city_code": row.get("city_code"), "quarter": quarter_of(row.get("post_date")),
                        "post_year": y, "post_month": mo, "ctype_raw": row.get("ctype_raw"),
                        "confidence": None, "classification_run_id": RELEASE_ID,
                        "cache_hit": False, "weak_label_only": True, "is_gold": False,
                        "backend": "phase42-dplus-macbert-hier"}

            for row in rows:
                safe = build_safe_model_input(
                    message_id=str(row.get("message_id") or ""),
                    row={"title_masked": row.get("title_masked") or "",
                         "content_masked": row.get("content_masked") or ""},
                    purpose="classification", quarantine_ids=quarantine)
                if not safe.usable:
                    records.append(base_record(row, safe.status)); continue
                if not safe.text.strip():
                    records.append(base_record(row, "empty_text")); continue
                texts.append(safe.text); metas.append(row)
                if len(texts) >= args.batch:
                    flush()
            flush()
            tmp = op.with_suffix(".parquet.tmp")
            pq.write_table(pa.Table.from_pylist(records, schema=RECORD_SCHEMA), tmp)
            os.replace(tmp, op)
            fh.write(json.dumps({"part": part.name, "input_rows": n_in,
                                 "output_rows": len(records),
                                 "elapsed_seconds": round(time.time() - t0, 2),
                                 "written_at_utc": utcnow()}, ensure_ascii=False) + "\n")
            fh.flush()
            done_parts += 1; rows_session += len(records)
            if done_parts % HEARTBEAT_EVERY == 0 or done_parts == len(parts):
                elapsed = time.time() - started
                new_parts = done_parts - skipped
                hb = {"parts_done": done_parts, "parts_total": len(parts),
                      "skipped_resume_parts": skipped, "rows_done_session": rows_session,
                      "rows_per_second": round(rows_session / max(elapsed, 1e-9), 1),
                      "eta_minutes": round((len(parts) - done_parts) /
                                           max(new_parts / max(elapsed, 1e-9), 1e-9) / 60, 1),
                      "updated_at": utcnow()}
                (OUT / "heartbeat.json").write_text(json.dumps(hb, ensure_ascii=False),
                                                    encoding="utf-8")
                print(json.dumps(hb, ensure_ascii=False), flush=True)
    scanned = pl.scan_parquet(str(pred_dir / "part-*.parquet"))
    counts = {r["status"]: r["len"] for r in scanned.group_by("status").len().collect().to_dicts()}
    total = int(sum(counts.values())); ok = int(counts.get("ok", 0))
    low = scanned.filter((pl.col("status") == "ok")
                         & (pl.col("l1_confidence") < LOW_CONF)).select(pl.len()).collect().item()
    manifest = {"classification_version": CLASSIFICATION_VERSION, "release_id": RELEASE_ID,
                "approval_status": "candidate_pending_approval",
                "record_schema_version": SCHEMA_VERSION, "generated_at": utcnow(),
                "model_file": model_path.name, "model_sha256": core["model_sha256"],
                "model_version": MODEL_VERSION, "taxonomy_version": tax["taxonomy_version"],
                "privacy_version": overlay_manifest["privacy_version"],
                "parts": len(parts), "rows": total, "status_counts": counts,
                "ok_rows": ok, "coverage_of_inputs": round(ok / total, 4) if total else None,
                "low_confidence_threshold": LOW_CONF, "low_confidence_rows": int(low),
                "low_confidence_ratio_of_ok": round(low / ok, 4) if ok else None,
                "label_status": "TEACHER_LABEL_STUDENT_MODEL_NOT_HUMAN_ACCURACY",
                "reference_source": "SAME_SOURCE_BLIND_REFERENCE",
                "rollback": "V2 national candidate remains unchanged at gate8/national_classification_v2_candidate"}
    (OUT / "classification_manifest.json").write_text(
        json.dumps(manifest, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps({"done": total, "ok": ok, "parts": len(parts)}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
