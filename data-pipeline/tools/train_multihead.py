"""Gate 5/6: train the production two-head classifier on the teacher labels.

Trains TwoHeadClassifier (L1 18 + L2 pair labels) on the final annotation
parquet.  Val = validation split, golden = golden_candidate + others.
Best checkpoint (by val L1 macro-F1) saved to model_training/best/ with
heads.json carrying label orders for batch inference.
"""

from __future__ import annotations

import os

import argparse
import json
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(os.environ.get("RADS_PROJECT_ROOT",
                    str(Path(__file__).resolve().parents[4])))
DELIV = ROOT / "_phase4_semantic_delivery"
OUT = DELIV / "model_training"
TAXONOMY = ROOT / "collaboration" / "Resident-Appeal-Analysis-Agent" / "data-pipeline" / "configs" / "taxonomy_v1_frozen.yaml"
sys.path.insert(0, str(DELIV / "tools"))
sys.path.insert(0, str(ROOT / "collaboration" / "Resident-Appeal-Analysis-Agent" / "data-pipeline" / "src"))

from train_l1_classifier import SEED, MAXLEN, load_frame, split_frames, set_seed  # noqa: E402

CACHE = DELIV / "model_cache"


def taxonomy_labels() -> tuple[list[str], list[str]]:
    import yaml
    doc = yaml.safe_load(TAXONOMY.read_text(encoding="utf-8"))
    l1_labels, l2_labels = [], []
    for label in doc["labels"]:
        l1 = label["label_id"].split("_")[0]
        l1_labels.append(l1)
        for entry in label["secondary"]:
            l2_labels.append(f"{l1}::{entry['l2_name']}")
    return sorted(l1_labels), l2_labels


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--encoder", default="hfl--chinese-macbert-base")
    parser.add_argument("--epochs", type=int, default=5)
    parser.add_argument("--batch", type=int, default=16)
    parser.add_argument("--lr", type=float, default=2e-5)
    args = parser.parse_args()

    set_seed()
    OUT.mkdir(parents=True, exist_ok=True)
    import numpy as np
    import polars as pl
    import torch
    from torch.utils.data import DataLoader, Dataset
    from transformers import AutoTokenizer
    from national_model import HeadConfig, TwoHeadClassifier, load_encoder, save_checkpoint

    df = load_frame()
    df = df.filter(pl.col("l1_id").is_not_null()
                   & pl.col("l2_name").is_not_null()
                   & pl.col("l2_name").ne(""))
    train, val, golden = split_frames(df)
    l1_labels, l2_labels = taxonomy_labels()
    l1_index = {label: i for i, label in enumerate(l1_labels)}
    l2_index = {label: i for i, label in enumerate(l2_labels)}
    print(json.dumps({"train": train.height, "val": val.height, "golden": golden.height,
                      "l1": len(l1_labels), "l2": len(l2_labels)}), flush=True)

    encoder_dir = str(CACHE / args.encoder)
    tokenizer = AutoTokenizer.from_pretrained(encoder_dir, local_files_only=True)
    encoder = load_encoder(encoder_dir)
    model = TwoHeadClassifier(encoder, encoder.config.hidden_size, len(l1_labels), len(l2_labels)).cuda()

    class Dataset2(Dataset):
        def __init__(self, frame):
            self.texts = frame["text"].to_list()
            self.l1 = [l1_index[v] for v in frame["l1_id"].to_list()]
            self.l2 = [l2_index[f"{a}::{b}"] for a, b in zip(frame["l1_id"].to_list(), frame["l2_name"].to_list())]

        def __len__(self):
            return len(self.texts)

        def __getitem__(self, i):
            return self.texts[i], self.l1[i], self.l2[i]

    def collate(batch):
        texts, l1, l2 = zip(*batch)
        enc = tokenizer(list(texts), padding=True, truncation=True, max_length=MAXLEN, return_tensors="pt")
        return enc, torch.tensor(l1), torch.tensor(l2)

    loader = DataLoader(Dataset2(train), batch_size=args.batch, shuffle=True, collate_fn=collate, num_workers=0)
    optimizer = torch.optim.AdamW(model.parameters(), lr=args.lr, weight_decay=0.01)
    total = len(loader) * args.epochs
    scheduler = torch.optim.lr_scheduler.LambdaLR(
        optimizer, lambda s: min(1.0, (s + 1) / max(total * 0.1, 1)) * max(0.0, 1 - s / total))

    def predict(frame):
        model.eval()
        texts = frame["text"].to_list()
        out_l1, out_l2 = [], []
        with torch.inference_mode():
            for start in range(0, len(texts), 64):
                enc = tokenizer(texts[start:start + 64], padding=True, truncation=True,
                                max_length=MAXLEN, return_tensors="pt").to("cuda")
                logits1, logits2 = model(**enc)
                out_l1.extend(l1_labels[i] for i in logits1.argmax(dim=-1).cpu().tolist())
                out_l2.extend(l2_labels[i] for i in logits2.argmax(dim=-1).cpu().tolist())
        return out_l1, out_l2

    def metrics(frame):
        from sklearn.metrics import f1_score
        p1, p2 = predict(frame)
        t1 = frame["l1_id"].to_list()
        t2 = [f"{a}::{b}" for a, b in zip(t1, frame["l2_name"].to_list())]
        return {
            "l1_macro_f1": round(float(f1_score(t1, p1, average="macro", zero_division=0)), 4),
            "l1_accuracy": round(float(np.mean([a == b for a, b in zip(t1, p1)])), 4),
            "l2_macro_f1": round(float(f1_score(t2, p2, average="macro", zero_division=0)), 4),
            "l2_accuracy": round(float(np.mean([a == b for a, b in zip(t2, p2)])), 4),
            "n": frame.height,
        }

    history = []
    best_f1, best_state = -1.0, None
    for epoch in range(1, args.epochs + 1):
        model.train()
        running = 0.0
        t0 = time.time()
        for enc, y1, y2 in loader:
            enc = {k: v.cuda() for k, v in enc.items()}
            logits1, logits2 = model(**enc)
            loss = (torch.nn.functional.cross_entropy(logits1, y1.cuda())
                    + torch.nn.functional.cross_entropy(logits2, y2.cuda()))
            loss.backward()
            optimizer.step()
            scheduler.step()
            optimizer.zero_grad(set_to_none=True)
            running += float(loss.detach())
        val_metrics = metrics(val)
        history.append({"epoch": epoch, "train_loss": round(running / len(loader), 4),
                        "val": val_metrics, "elapsed": round(time.time() - t0, 1)})
        print(json.dumps(history[-1]), flush=True)
        if val_metrics["l1_macro_f1"] > best_f1:
            best_f1 = val_metrics["l1_macro_f1"]
            best_state = {k: v.detach().cpu().clone() for k, v in model.state_dict().items()}
    if best_state is not None:
        model.load_state_dict(best_state)

    config = HeadConfig(encoder_dir=encoder_dir, l1_labels=l1_labels, l2_labels=l2_labels, max_len=MAXLEN)
    save_checkpoint(model, tokenizer, config, OUT / "best")
    final = {
        "model_version": "phase4-multihead-1.0.0",
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "encoder": args.encoder,
        "seed": SEED,
        "epochs": args.epochs,
        "batch": args.batch,
        "lr": args.lr,
        "label_status": "TEACHER_LABEL_AGREEMENT_NOT_HUMAN_ACCURACY",
        "val": metrics(val),
        "golden": metrics(golden),
        "history": history,
        "checkpoint": str(OUT / "best"),
    }
    (OUT / "model_training_manifest.json").write_text(json.dumps(final, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps({"multihead_val_l1_macro_f1": final["val"]["l1_macro_f1"],
                      "golden_l1_macro_f1": final["golden"]["l1_macro_f1"]}), flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
