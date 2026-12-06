# -*- coding: utf-8 -*-
"""A7: national ctype candidate inference with frozen D encoder + 7-class head."""
import argparse
import hashlib
import json
import os
import pickle
import shutil
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import torch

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
OUT = B / "national_ctype_v1_candidate"
MAC = ROOT / "_phase4_semantic_delivery" / "model_cache" / "hfl--chinese-macbert-base"
CKPT = WD / "gate6" / "model_D.pt"
CTYPE = B / "ctype" / "ctype_model.pkl"
QUARANTINE = ROOT / "_phase4_semantic_delivery" / "privacy" / "privacy_case_registry_quarantine_ids.json"
sys.path.insert(0, str(ROOT / "_phase4_semantic_delivery" / "tools"))
sys.path.insert(0, str(ROOT / "collaboration" / "Resident-Appeal-Analysis-Agent" / "data-pipeline" / "src"))
from national_agent.phase4.safe_input import build_safe_model_input, load_quarantine_registry  # noqa: E402

MAXLEN = 320
BATCH = 64
VERSION = "phase42-national-ctype-1.0.0-candidate"
MODEL_VERSION = "phase42-macbert-ctype-head-1.0.0"
SCHEMA = pa.schema([
    ("message_id", pa.string()), ("ctype_predicted", pa.string()),
    ("ctype_confidence", pa.float64()), ("ctype_source", pa.string()),
    ("status", pa.string()), ("model_version", pa.string()),
    ("taxonomy_version", pa.string()), ("created_at", pa.string()),
    ("content_hash", pa.string()),
])


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--limit-parts", type=int, default=0)
    args = ap.parse_args()
    free = shutil.disk_usage(ROOT).free
    if free < 25 * 1024 ** 3:
        raise SystemExit("disk below floor")
    obj = pickle.load(open(CTYPE, "rb")); clf = obj["model"]; classes = list(clf.classes_)
    from transformers import AutoModel, AutoTokenizer
    tok = AutoTokenizer.from_pretrained(MAC, local_files_only=True)
    enc = AutoModel.from_pretrained(MAC, local_files_only=True).cuda()
    st = torch.load(CKPT, map_location="cpu")
    enc.load_state_dict({k[4:]: v for k, v in st.items() if k.startswith("enc.")})
    enc.eval()
    pred_dir = OUT / "predictions"; pred_dir.mkdir(parents=True, exist_ok=True)
    q = load_quarantine_registry(QUARANTINE) if QUARANTINE.exists() else frozenset()
    parts = sorted(OVERLAY.glob("part-*.parquet"))
    if args.limit_parts: parts = parts[:args.limit_parts]
    log = OUT / "task_records.jsonl"; started = time.time(); done = 0
    with log.open("a", encoding="utf-8") as fh:
        for part in parts:
            op = pred_dir / part.name
            n_in = pq.ParquetFile(part).metadata.num_rows
            if op.exists() and pq.ParquetFile(op).metadata.num_rows == n_in:
                done += 1; continue
            rows = pq.read_table(part, columns=["message_id", "title_masked", "content_masked",
                                                "content_hash", "classification_input_hash"]).to_pylist()
            recs = []; texts = []; metas = []
            def flush():
                if not texts: return
                embs = []
                with torch.no_grad():
                    for i in range(0, len(texts), BATCH):
                        e = tok(texts[i:i + BATCH], truncation=True, max_length=MAXLEN,
                                padding=True, return_tensors="pt").to("cuda")
                        with torch.cuda.amp.autocast():
                            h = enc(input_ids=e["input_ids"], attention_mask=e["attention_mask"]).last_hidden_state[:, 0]
                        embs.append(h.float().cpu().numpy())
                E = np.concatenate(embs, 0)
                prob = clf.predict_proba(E); pred = prob.argmax(1)
                stamp = datetime.now(timezone.utc).isoformat()
                for meta, pi, pr in zip(metas, pred, prob.max(1)):
                    recs.append({"message_id": meta["message_id"], "ctype_predicted": classes[pi],
                                 "ctype_confidence": round(float(pr), 4), "ctype_source": "model_predicted",
                                 "status": "ok", "model_version": MODEL_VERSION,
                                 "taxonomy_version": "phase41-taxonomy-1.1.0", "created_at": stamp,
                                 "content_hash": meta.get("content_hash")})
                texts.clear(); metas.clear()
            for r in rows:
                safe = build_safe_model_input(message_id=str(r.get("message_id") or ""),
                                              row={"title_masked": r.get("title_masked") or "",
                                                   "content_masked": r.get("content_masked") or ""},
                                              purpose="classification", quarantine_ids=q)
                if not safe.usable or not safe.text.strip():
                    recs.append({"message_id": r.get("message_id"),
                                 "ctype_predicted": None, "ctype_confidence": None,
                                 "ctype_source": "observed_type_unavailable",
                                 "status": safe.status if not safe.usable else "empty_text",
                                 "model_version": MODEL_VERSION,
                                 "taxonomy_version": "phase41-taxonomy-1.1.0",
                                 "created_at": datetime.now(timezone.utc).isoformat(),
                                 "content_hash": r.get("content_hash")})
                    continue
                texts.append(safe.text); metas.append(r)
                if len(texts) >= BATCH: flush()
            flush()
            tmp = op.with_suffix(".parquet.tmp")
            pq.write_table(pa.Table.from_pylist(recs, schema=SCHEMA), tmp); os.replace(tmp, op)
            fh.write(json.dumps({"part": part.name, "rows": len(recs),
                                 "elapsed": round(time.time() - started, 1),
                                 "at": datetime.now(timezone.utc).isoformat()}, ensure_ascii=False) + "\n")
            fh.flush(); done += 1
            if done % 25 == 0:
                hb = {"parts_done": done, "parts_total": len(parts),
                      "rows_per_second": round((done * 1600) / max(1, time.time() - started), 1),
                      "updated_at": datetime.now(timezone.utc).isoformat()}
                (OUT / "heartbeat.json").write_text(json.dumps(hb), encoding="utf-8")
                print(json.dumps(hb))
    print(json.dumps({"parts": len(parts), "elapsed": round(time.time() - started, 1)}))


if __name__ == "__main__":
    main()
