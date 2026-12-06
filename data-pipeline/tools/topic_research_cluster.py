"""Gate 2: embed the research sample with BGE and cluster into fine-grained L2 candidates.

Pipeline:
1. Load topic_research_sample.parquet (masked text, safe-gate approved).
2. Encode title+content with BAAI/bge-base-zh-v1.5 (CLS pooling, L2-normalised, fp16 GPU).
3. MiniBatchKMeans k sweep with Calinski-Harabasz on a deterministic subsample;
   HDBSCAN on a subsample for noise-rate estimate.
4. For the chosen k, label clusters with top TF-IDF terms (jieba tokens,
   privacy-placeholder filtered) and cross-tab against candidate L2 names
   from the Phase 3 taxonomy.
5. Write: embeddings.npy, cluster_assignments.parquet, cluster_profile.json,
   k_sweep.json, cluster_terms.jsonl — aggregates only, no raw text.

No raw text leaves this process; profiles carry cluster sizes and terms only.
"""

from __future__ import annotations

import os

import json
import re
import sys
import time
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

ROOT = Path(os.environ.get("RADS_PROJECT_ROOT",
                    str(Path(__file__).resolve().parents[4])))
MODEL_DIR = ROOT / "_phase4_semantic_delivery" / "model_cache" / "BAAI--bge-base-zh-v1.5"
OUT_DIR = ROOT / "_phase4_semantic_delivery" / "taxonomy"
SAMPLE = OUT_DIR / "topic_research_sample.parquet"

SEED = 20261203
K_GRID = (80, 120, 160, 200, 240)
MAX_LEN = 256
BATCH = 64
TERM_STOP = set("""的 了 在 是 我 有 和 就 不 人 都 一 一个 上 也 很 到 说 要 去 你 会 着 没有 看 好 自己 这 请 领导 政府 部门 相关 希望 反映 问题 情况 小区 我们 他们 你们 现在 已经 还是 但是 因为 所以 如果 可以 什么 怎么 这样 那样 时候 一直 进行 要求 处理 解决 答复 回复 咨询 投诉 建议 求助 市民 居民 群众 请问 谢谢""".split())


def utcnow() -> str:
    return datetime.now(timezone.utc).isoformat()


def log(event: str, **fields: object) -> None:
    print(json.dumps({"event": event, "at": utcnow(), **fields}, ensure_ascii=False), flush=True)


def encode(texts: list[str], model_dir: Path) -> np.ndarray:
    import torch
    from transformers import AutoModel, AutoTokenizer

    tokenizer = AutoTokenizer.from_pretrained(str(model_dir))
    model = AutoModel.from_pretrained(str(model_dir), torch_dtype=torch.float16)
    device = "cuda" if torch.cuda.is_available() else "cpu"
    model = model.to(device).eval()
    vectors: list[np.ndarray] = []
    t0 = time.time()
    with torch.no_grad():
        for start in range(0, len(texts), BATCH):
            batch = texts[start:start + BATCH]
            encoded = tokenizer(batch, padding=True, truncation=True, max_length=MAX_LEN, return_tensors="pt")
            encoded = {k: v.to(device) for k, v in encoded.items()}
            output = model(**encoded)
            cls = output.last_hidden_state[:, 0]
            cls = torch.nn.functional.normalize(cls.float(), p=2, dim=1)
            vectors.append(cls.cpu().numpy())
            if (start // BATCH + 1) % 200 == 0:
                done = start + len(batch)
                rate = done / max(time.time() - t0, 1e-6)
                log("encode_progress", done=done, total=len(texts), rate=round(rate, 1))
    return np.concatenate(vectors, axis=0)


def main() -> int:
    import jieba
    from sklearn.cluster import HDBSCAN, MiniBatchKMeans
    from sklearn.feature_extraction.text import TfidfVectorizer
    from sklearn.metrics import calinski_harabasz_score

    OUT_DIR.mkdir(parents=True, exist_ok=True)
    table = pq.read_table(SAMPLE)
    rows = table.to_pylist()
    texts = [f"{r['title_masked']}\n{r['content_masked']}".strip() for r in rows]
    log("sample_loaded", rows=len(texts))

    emb_path = OUT_DIR / "sample_embeddings.npy"
    if emb_path.exists():
        embeddings = np.load(emb_path)
        log("embeddings_reused", shape=list(embeddings.shape))
    else:
        embeddings = encode(texts, MODEL_DIR)
        np.save(emb_path, embeddings)
        log("embeddings_saved", shape=list(embeddings.shape))

    rng = np.random.default_rng(SEED)
    probe_idx = rng.choice(len(texts), size=min(20000, len(texts)), replace=False)
    probe = embeddings[probe_idx]

    sweep = []
    km_by_k = {}
    for k in K_GRID:
        t0 = time.time()
        km = MiniBatchKMeans(n_clusters=k, random_state=SEED, batch_size=4096, n_init=3, max_iter=200)
        km.fit(embeddings)
        labels_probe = km.predict(probe)
        ch = calinski_harabasz_score(probe, labels_probe)
        sweep.append({"k": k, "calinski_harabasz": round(float(ch), 2),
                      "inertia": round(float(km.inertia_), 2),
                      "elapsed_seconds": round(time.time() - t0, 1)})
        km_by_k[k] = km
        log("kmeans_fit", k=k, ch=sweep[-1]["calinski_harabasz"], elapsed=sweep[-1]["elapsed_seconds"])

    hdb = HDBSCAN(min_cluster_size=200, metric="euclidean", n_jobs=-1)
    hdb_labels = hdb.fit_predict(probe)
    noise_rate = float((hdb_labels == -1).mean())
    n_hdb_clusters = int(len(set(hdb_labels)) - (1 if -1 in hdb_labels else 0))
    log("hdbscan_probe", noise_rate=round(noise_rate, 4), clusters=n_hdb_clusters)

    best = max(sweep, key=lambda item: item["calinski_harabasz"])
    best_k = best["k"]
    km = km_by_k[best_k]
    labels = km.predict(embeddings)
    log("final_clustering", k=best_k)

    # TF-IDF cluster terms on the sample.
    def tokenize(text: str) -> list[str]:
        tokens = []
        for token in jieba.cut(text):
            t = token.strip()
            if len(t) < 2 or t in TERM_STOP:
                continue
            if re.fullmatch(r"[A-Za-z0-9*_]+", t) and len(t) < 4:
                continue
            tokens.append(t)
        return tokens

    vectorizer = TfidfVectorizer(tokenizer=tokenize, max_features=40000, min_df=3, max_df=0.4, sublinear_tf=True)
    matrix = vectorizer.fit_transform(texts)
    vocab = np.array(vectorizer.get_feature_names_out())
    cluster_terms = {}
    cluster_sizes = Counter(labels.tolist())
    for cluster_id in sorted(cluster_sizes):
        mask = labels == cluster_id
        centroid = np.asarray(matrix[mask].mean(axis=0)).ravel()
        top = centroid.argsort()[::-1][:25]
        cluster_terms[int(cluster_id)] = [vocab[i] for i in top if centroid[i] > 0]

    assignments = pa.Table.from_pylist([
        {"message_id": r["message_id"], "city_code": r["city_code"], "quarter": r["quarter"],
         "cluster": int(label), "input_hash": r["input_hash"]}
        for r, label in zip(rows, labels)
    ])
    pq.write_table(assignments, OUT_DIR / "cluster_assignments.parquet")

    profile = {
        "profile_version": "topic-cluster-profile-1.0.0",
        "generated_at_utc": utcnow(),
        "sample_rows": len(texts),
        "embedding_model": str(MODEL_DIR),
        "embedding_dim": int(embeddings.shape[1]),
        "k_sweep": sweep,
        "chosen_k": best_k,
        "hdbscan_probe": {"probe_rows": len(probe_idx), "noise_rate": round(noise_rate, 4),
                           "clusters": n_hdb_clusters, "min_cluster_size": 200},
        "cluster_sizes": {str(k): v for k, v in sorted(cluster_sizes.items())},
        "raw_text_written": False,
    }
    (OUT_DIR / "k_sweep.json").write_text(json.dumps({"sweep": sweep, "chosen_k": best_k}, ensure_ascii=False, indent=1), encoding="utf-8")
    with (OUT_DIR / "cluster_terms.jsonl").open("w", encoding="utf-8") as handle:
        for cluster_id, terms in cluster_terms.items():
            handle.write(json.dumps({"cluster": cluster_id, "size": cluster_sizes[cluster_id], "terms": terms}, ensure_ascii=False) + "\n")
    (OUT_DIR / "cluster_profile.json").write_text(json.dumps(profile, ensure_ascii=False, indent=1), encoding="utf-8")
    log("done", k=best_k, clusters=len(cluster_sizes), smallest=min(cluster_sizes.values()))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
