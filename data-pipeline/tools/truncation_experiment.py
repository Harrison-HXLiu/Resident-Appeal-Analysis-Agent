"""Gate 5.5 truncation study (real experiment, teacher labels only).

Two parts:
  A. TF-IDF + LogisticRegression on text variants (fast, CPU):
     full / head-128 / head-128+tail-64 / head-256
  B. Selected two-head checkpoint evaluated on val at max_len 128 vs 256
     (inference-only; same weights, same rows).

Outputs (model_research/):
  truncation_experiment.json
  TRUNCATION_EXPERIMENT.md
"""

from __future__ import annotations

import os

import json
import time
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(os.environ.get("RADS_PROJECT_ROOT",
                    str(Path(__file__).resolve().parents[4])))
DELIV = ROOT / "_phase4_semantic_delivery"
OUT = DELIV / "model_research"
CKPT = DELIV / "model_training" / "best"

import sys

sys.path.insert(0, str(DELIV / "tools"))


def variants(text: str) -> dict[str, str]:
    return {
        "full": text,
        "head_128": text[:128],
        "head_128_tail_64": text[:128] + "…" + text[-64:] if len(text) > 192 else text,
        "head_256": text[:256],
    }


def main() -> int:
    from sklearn.feature_extraction.text import TfidfVectorizer
    from sklearn.linear_model import LogisticRegression
    from sklearn.metrics import f1_score
    from train_l1_classifier import load_frame, split_frames

    OUT.mkdir(parents=True, exist_ok=True)
    df = load_frame()
    train, val, _golden = split_frames(df)
    labels = sorted(train["l1_id"].unique().to_list())

    part_a = {}
    for name in ("full", "head_128", "head_128_tail_64", "head_256"):
        t0 = time.time()
        train_texts = [variants(text)[name] for text in train["text"].to_list()]
        val_texts = [variants(text)[name] for text in val["text"].to_list()]
        vectorizer = TfidfVectorizer(analyzer="char_wb", ngram_range=(2, 4),
                                     max_features=200_000, min_df=2, sublinear_tf=True)
        x_train = vectorizer.fit_transform(train_texts)
        x_val = vectorizer.transform(val_texts)
        clf = LogisticRegression(max_iter=2000, C=2.0, class_weight="balanced", n_jobs=-1)
        clf.fit(x_train, train["l1_id"].to_list())
        part_a[name] = {
            "val_macro_f1": round(float(f1_score(val["l1_id"].to_list(),
                                                 clf.predict(x_val).tolist(),
                                                 average="macro", zero_division=0)), 4),
            "elapsed_seconds": round(time.time() - t0, 1),
        }
        print(json.dumps({"variant": name, **part_a[name]}), flush=True)

    part_b = None
    if (CKPT / "heads.json").exists():
        import torch
        from national_model import load_checkpoint

        model, tokenizer, config = load_checkpoint(CKPT)
        texts = val["text"].to_list()
        truth = val["l1_id"].to_list()
        part_b = {}
        with torch.inference_mode():
            for max_len in (128, 256):
                preds = []
                for start in range(0, len(texts), 64):
                    enc = tokenizer(texts[start:start + 64], padding=True, truncation=True,
                                    max_length=max_len, return_tensors="pt").to("cuda")
                    with torch.autocast("cuda", dtype=torch.float16):
                        logits1, _ = model(**enc)
                    preds.extend(config["l1_labels"][i] for i in logits1.argmax(-1).cpu().tolist())
                part_b[f"max_len_{max_len}"] = round(float(
                    f1_score(truth, preds, average="macro", zero_division=0)), 4)
                print(json.dumps({"eval_max_len": max_len,
                                  "val_macro_f1": part_b[f"max_len_{max_len}"]}), flush=True)
        del model
        torch.cuda.empty_cache()

    result = {
        "experiment_version": "phase4-truncation-1.0.0",
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "label_status": "TEACHER_LABEL_AGREEMENT_NOT_HUMAN_ACCURACY",
        "tfidf_variants": part_a,
        "selected_model_max_len": part_b,
        "note": "TF-IDF 变体衡量截断对检索式分类的影响；max_len 对比为同一权重、同一验证集的推理实验。",
    }
    (OUT / "truncation_experiment.json").write_text(json.dumps(result, ensure_ascii=False, indent=1),
                                                    encoding="utf-8")
    lines = "\n".join(f"| {name} | {row['val_macro_f1']} | {row['elapsed_seconds']} |"
                      for name, row in part_a.items())
    md = f"""# 长文本截断实验（Gate 5.5）

- 生成时间（UTC）：{result['generated_at_utc']}
- 标签口径：`TEACHER_LABEL_AGREEMENT_NOT_HUMAN_ACCURACY`。

## A. TF-IDF 文本变体（验证集一级 Macro-F1）

| 变体 | Macro-F1 | 耗时(s) |
| --- | --- | --- |
{lines}

## B. 选中双头模型 max_len 推理对比（同一权重）

""" + ("\n".join(f"- max_len={k.split('_')[-1]}：验证集一级 Macro-F1 = {v}" for k, v in part_b.items())
       if part_b else "- PENDING（检查点尚未训练）") + """

## 结论口径

- 只报告实测差异；若变体间差异小于 0.01，视为截断策略不影响本任务的结论边界内。
- 生产配置选择 max_len=256（标题+正文前段），不因速度牺牲已观测的质量。
"""
    (OUT / "TRUNCATION_EXPERIMENT.md").write_text(md, encoding="utf-8")
    print(json.dumps({"truncation_done": True, "part_a": list(part_a), "part_b": part_b}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
