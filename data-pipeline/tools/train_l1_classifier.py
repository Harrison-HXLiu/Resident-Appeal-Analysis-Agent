"""Gate 5: L1 classifier research and training on the 6,250 teacher labels.

Splits (from annotation release):
  train  = dataset_split in {dev, low_frequency_supplement}
  val    = dataset_split == validation
  golden = dataset_split == golden_candidate        (held out end-to-end)
  robustness slices = sample_roles cross_city_generalization /
                      cross_time_generalization

Models compared:
  tfidf_logreg   char 2-4gram TF-IDF + multinomial logistic regression
  bge_logreg     BGE-base-zh CLS embedding + logistic regression
  macbert_ft     chinese-macbert-base fine-tune (5 epochs, best on val)
  roberta_ft     chinese-roberta-wwm-ext fine-tune (same protocol)

Labels are LLM teacher labels (TEACHER_LABEL_AGREEMENT_NOT_HUMAN_ACCURACY);
metrics measure student-vs-teacher agreement, not human accuracy.

Outputs (model_research/):
  metrics.json  best_macbert/  best_roberta/  (checkpoint with best val macro-F1)
"""

from __future__ import annotations

import argparse
import json
import os
import random
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(os.environ.get("RADS_PROJECT_ROOT",
                    str(Path(__file__).resolve().parents[4])))
REPO = Path(os.environ.get("RADS_PIPELINE_ROOT",
                    str(Path(__file__).resolve().parents[1])))
DELIV = ROOT / "_phase4_semantic_delivery"
ANNOT = DELIV / "llm_annotations" / "annotation_executor_reviewed.parquet"
SRC = ROOT / "_phase3_classification_statistics" / "annotation_release" / "annotation_all.parquet"
CACHE = DELIV / "model_cache"
OUT = DELIV / "model_research"
TAXONOMY = REPO / "configs" / "taxonomy_v1_frozen.yaml"

SEED = 20261204
MAXLEN = 256


def set_seed(seed: int = SEED) -> None:
    random.seed(seed)
    os.environ.setdefault("PYTHONHASHSEED", str(seed))
    try:
        import numpy as np
        import torch
        np.random.seed(seed)
        torch.manual_seed(seed)
        torch.cuda.manual_seed_all(seed)
    except ImportError:
        pass


def load_frame():
    import polars as pl
    annot = pl.read_parquet(ANNOT)
    texts = pl.read_parquet(SRC, columns=["message_id", "title_masked", "content_masked",
                                         "dataset_split", "sample_roles"])
    df = annot.join(texts, on="message_id", how="left", suffix="_src")
    df = df.with_columns([
        (pl.col("title_masked").fill_null("") + "\n" + pl.col("content_masked").fill_null(""))
        .str.strip_chars().alias("text"),
        pl.coalesce([pl.col("dataset_split"), pl.col("dataset_split_src")]).alias("split"),
    ])
    df = df.filter(pl.col("l1_id").is_not_null())
    return df


def split_frames(df):
    import polars as pl
    train = df.filter(pl.col("split").is_in(["dev", "low_frequency_supplement"]))
    val = df.filter(pl.col("split") == "validation")
    golden = df.filter(pl.col("split") == "golden_candidate")
    others = df.filter(~pl.col("split").is_in(["dev", "low_frequency_supplement", "validation", "golden_candidate"]))
    return train, val, pl.concat([golden, others]) if others.height else golden


def slice_masks(df):
    roles = df["sample_roles"].fill_null("")
    return {
        "cross_city": roles.str.contains("cross_city_generalization"),
        "cross_time": roles.str.contains("cross_time_generalization"),
    }


def evaluate(y_true, y_pred, labels) -> dict:
    from sklearn.metrics import accuracy_score, f1_score
    per_class = f1_score(y_true, y_pred, labels=labels, average=None, zero_division=0)
    return {
        "accuracy": round(float(accuracy_score(y_true, y_pred)), 4),
        "macro_f1": round(float(f1_score(y_true, y_pred, labels=labels, average="macro", zero_division=0)), 4),
        "weighted_f1": round(float(f1_score(y_true, y_pred, labels=labels, average="weighted", zero_division=0)), 4),
        "per_class_f1": {label: round(float(v), 4) for label, v in zip(labels, per_class)},
        "n": int(len(y_true)),
    }


def run_tfidf(train, val, golden, labels) -> dict:
    from sklearn.feature_extraction.text import TfidfVectorizer
    from sklearn.linear_model import LogisticRegression
    t0 = time.time()
    vectorizer = TfidfVectorizer(analyzer="char_wb", ngram_range=(2, 4),
                                 max_features=200_000, min_df=2, sublinear_tf=True)
    x_train = vectorizer.fit_transform(train["text"].to_list())
    x_val = vectorizer.transform(val["text"].to_list())
    x_gold = vectorizer.transform(golden["text"].to_list())
    clf = LogisticRegression(max_iter=2000, C=2.0, class_weight="balanced", n_jobs=-1)
    clf.fit(x_train, train["l1_id"].to_list())
    out = {"val": evaluate(val["l1_id"].to_list(), clf.predict(x_val).tolist(), labels),
           "golden": evaluate(golden["l1_id"].to_list(), clf.predict(x_gold).tolist(), labels),
           "elapsed_seconds": round(time.time() - t0, 1),
           "features": int(x_train.shape[1])}
    masks = slice_masks(golden)
    for name, mask in masks.items():
        sub = golden.filter(mask)
        if sub.height:
            x_sub = vectorizer.transform(sub["text"].to_list())
            out[name] = evaluate(sub["l1_id"].to_list(), clf.predict(x_sub).tolist(), labels)
    return out


def run_bge(train, val, golden, labels) -> dict:
    import numpy as np
    import torch
    from transformers import AutoModel, AutoTokenizer
    from sklearn.linear_model import LogisticRegression
    t0 = time.time()

    def embed(texts: list[str]) -> "np.ndarray":
        tokenizer = AutoTokenizer.from_pretrained(CACHE / "BAAI--bge-base-zh-v1.5", local_files_only=True)
        model = AutoModel.from_pretrained(CACHE / "BAAI--bge-base-zh-v1.5",
                                          torch_dtype=torch.float16, local_files_only=True).cuda().eval()
        vectors = []
        with torch.inference_mode():
            for start in range(0, len(texts), 64):
                batch = texts[start:start + 64]
                inputs = tokenizer(batch, padding=True, truncation=True, max_length=MAXLEN,
                                   return_tensors="pt").to("cuda")
                hidden = model(**inputs).last_hidden_state[:, 0]
                vectors.append(hidden.float().cpu().numpy())
        del model
        torch.cuda.empty_cache()
        return np.concatenate(vectors)

    x_train = embed(train["text"].to_list())
    x_val = embed(val["text"].to_list())
    x_gold = embed(golden["text"].to_list())
    clf = LogisticRegression(max_iter=4000, C=4.0, class_weight="balanced", n_jobs=-1)
    clf.fit(x_train, train["l1_id"].to_list())
    out = {"val": evaluate(val["l1_id"].to_list(), clf.predict(x_val).tolist(), labels),
           "golden": evaluate(golden["l1_id"].to_list(), clf.predict(x_gold).tolist(), labels),
           "elapsed_seconds": round(time.time() - t0, 1)}
    masks = slice_masks(golden)
    for name, mask in masks.items():
        sub = golden.filter(mask)
        if sub.height:
            x_sub = embed(sub["text"].to_list())
            out[name] = evaluate(sub["l1_id"].to_list(), clf.predict(x_sub).tolist(), labels)
    return out


def finetune(model_dir: Path, tag: str, train, val, golden, labels) -> dict:
    import numpy as np
    import torch
    from torch.utils.data import DataLoader, Dataset
    from transformers import AutoModelForSequenceClassification, AutoTokenizer
    t0 = time.time()
    label2id = {label: idx for idx, label in enumerate(labels)}

    class Enc(Dataset):
        def __init__(self, texts, y):
            self.texts, self.y = texts, y

        def __len__(self):
            return len(self.texts)

        def __getitem__(self, idx):
            return self.texts[idx], self.y[idx]

    tokenizer = AutoTokenizer.from_pretrained(model_dir, local_files_only=True)
    model = AutoModelForSequenceClassification.from_pretrained(
        model_dir, num_labels=len(labels), local_files_only=True,
        problem_type="single_label_classification").cuda()

    def collate(batch):
        texts, y = zip(*batch)
        enc = tokenizer(list(texts), padding=True, truncation=True, max_length=MAXLEN, return_tensors="pt")
        return enc, torch.tensor(y)

    train_y = [label2id[v] for v in train["l1_id"].to_list()]
    val_texts, val_y_raw = val["text"].to_list(), val["l1_id"].to_list()
    gold_texts, gold_y_raw = golden["text"].to_list(), golden["l1_id"].to_list()

    loader = DataLoader(Enc(train["text"].to_list(), train_y), batch_size=16, shuffle=True,
                        collate_fn=collate, num_workers=0)
    optimizer = torch.optim.AdamW(model.parameters(), lr=2e-5, weight_decay=0.01)
    total_steps = len(loader) * 5
    scheduler = torch.optim.lr_scheduler.LambdaLR(
        optimizer, lambda step: min(1.0, (step + 1) / max(total_steps * 0.1, 1)) *
        max(0.0, 1 - step / total_steps))

    def predict(texts: list[str]) -> list[str]:
        model.eval()
        preds = []
        with torch.inference_mode():
            for start in range(0, len(texts), 64):
                enc = tokenizer(texts[start:start + 64], padding=True, truncation=True,
                                max_length=MAXLEN, return_tensors="pt").to("cuda")
                logits = model(**enc).logits
                preds.extend(labels[i] for i in logits.argmax(dim=-1).cpu().tolist())
        return preds

    best = {"macro_f1": -1.0}
    best_state = None
    history = []
    for epoch in range(5):
        model.train()
        running = 0.0
        for enc, y in loader:
            enc = {k: v.cuda() for k, v in enc.items()}
            out = model(**enc, labels=y.cuda())
            loss = out.loss
            loss.backward()
            optimizer.step()
            scheduler.step()
            optimizer.zero_grad(set_to_none=True)
            running += float(loss.detach())
        val_metrics = evaluate(val_y_raw, predict(val_texts), labels)
        history.append({"epoch": epoch + 1, "train_loss": round(running / len(loader), 4),
                        "val_macro_f1": val_metrics["macro_f1"]})
        if val_metrics["macro_f1"] > best["macro_f1"]:
            best = {"macro_f1": val_metrics["macro_f1"], "epoch": epoch + 1}
            best_state = {k: v.detach().cpu().clone() for k, v in model.state_dict().items()}
    if best_state is not None:
        model.load_state_dict(best_state)

    out_dir = OUT / f"best_{tag}"
    model.save_pretrained(out_dir)
    tokenizer.save_pretrained(out_dir)

    out = {"val": evaluate(val_y_raw, predict(val_texts), labels),
           "golden": evaluate(gold_y_raw, predict(gold_texts), labels),
           "history": history,
           "best_epoch": best.get("epoch"),
           "elapsed_seconds": round(time.time() - t0, 1),
           "checkpoint": str(out_dir)}
    masks = slice_masks(golden)
    for name, mask in masks.items():
        sub_texts = [t for t, keep in zip(gold_texts, mask.to_list()) if keep]
        sub_y = [y for y, keep in zip(gold_y_raw, mask.to_list()) if keep]
        if sub_texts:
            out[name] = evaluate(sub_y, predict(sub_texts), labels)
    del model
    torch.cuda.empty_cache()
    return out


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--models", default="tfidf,bge,macbert,roberta")
    args = parser.parse_args()
    set_seed()
    OUT.mkdir(parents=True, exist_ok=True)
    import yaml
    import torch
    if not torch.cuda.is_available():
        raise SystemExit("CUDA required")
    taxonomy = yaml.safe_load(TAXONOMY.read_text(encoding="utf-8"))
    labels = [label["label_id"].split("_")[0] for label in taxonomy["labels"]]
    df = load_frame()
    train, val, golden = split_frames(df)
    print(json.dumps({"train": train.height, "val": val.height, "golden": golden.height,
                      "labels": len(labels)}), flush=True)
    results = {"run": datetime.now(timezone.utc).isoformat(), "seed": SEED, "max_len": MAXLEN,
               "label_status": "TEACHER_LABEL_AGREEMENT_NOT_HUMAN_ACCURACY",
               "split_sizes": {"train": train.height, "val": val.height, "golden": golden.height}}
    wanted = [m.strip() for m in args.models.split(",") if m.strip()]

    def flush() -> None:
        (OUT / "metrics.json").write_text(json.dumps(results, ensure_ascii=False, indent=1),
                                          encoding="utf-8")

    if "tfidf" in wanted:
        results["tfidf_logreg"] = run_tfidf(train, val, golden, labels)
        print(json.dumps({"tfidf_done": results["tfidf_logreg"]["val"]["macro_f1"]}), flush=True)
        flush()
    if "bge" in wanted:
        results["bge_logreg"] = run_bge(train, val, golden, labels)
        print(json.dumps({"bge_done": results["bge_logreg"]["val"]["macro_f1"]}), flush=True)
        flush()
    if "macbert" in wanted:
        results["macbert_ft"] = finetune(CACHE / "hfl--chinese-macbert-base", "macbert", train, val, golden, labels)
        print(json.dumps({"macbert_done": results["macbert_ft"]["val"]["macro_f1"]}), flush=True)
        flush()
    if "roberta" in wanted:
        results["roberta_ft"] = finetune(CACHE / "hfl--chinese-roberta-wwm-ext", "roberta", train, val, golden, labels)
        print(json.dumps({"roberta_done": results["roberta_ft"]["val"]["macro_f1"]}), flush=True)
        flush()
    (OUT / "metrics.json").write_text(json.dumps(results, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps({"metrics_written": str(OUT / "metrics.json")}), flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
