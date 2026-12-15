#!/usr/bin/env python3
"""Study 4 supplement — clustering validity check for base Qwen3.5-9B hidden-state embeddings.
Samples 3,000 S80K high-confidence v2expand predictions (proportional L1 quotas, deterministic sha1), extracts
final-layer last-token hidden states on RAW text only (no taxonomy prompt), runs KMeans k=18/30/50 with
internal validity (silhouette/DB/CH), seed stability, external agreement with predicted L1/L2, kNN label
agreement, and a char-ngram TF-IDF KMeans baseline. Embedding validity check only; NOT human gold."""
from __future__ import annotations

import argparse
import hashlib
import json
import time
from pathlib import Path

import numpy as np
import pandas as pd
import torch
from sklearn.cluster import KMeans
from sklearn.feature_extraction.text import TfidfVectorizer
from sklearn.metrics import adjusted_rand_score, calinski_harabasz_score, davies_bouldin_score, normalized_mutual_info_score, silhouette_score


def purity(y_true, labels):
    tot = 0
    for c in set(labels):
        idx = labels == c
        vals, cnts = np.unique(y_true[idx], return_counts=True)
        tot += int(cnts.max())
    return tot / max(1, len(y_true))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--model-dir", default="/root/autodl-tmp/rads/models/Qwen3.5-9B")
    ap.add_argument("--taxonomy", default="/root/autodl-tmp/rads/datasets/phase81/taxonomy/TAXONOMY_V01.json")
    ap.add_argument("--shards-dir", default="/root/autodl-tmp/rads/outputs/phase81/full100k_v2_shards")
    ap.add_argument("--meta", default="/root/autodl-tmp/rads/datasets/phase81/empirical_sample_100k_v1.parquet")
    ap.add_argument("--out-dir", default="/root/autodl-tmp/rads/outputs/phase81/study4_hidden_cluster_check")
    ap.add_argument("--n", type=int, default=3000)
    ap.add_argument("--max-len", type=int, default=256)
    ap.add_argument("--min-logprob", type=float, default=-0.02)
    ap.add_argument("--stratum", default="S80K_CITY_STRATIFIED")
    ap.add_argument("--batch-size", type=int, default=16)
    ap.add_argument("--seed", type=int, default=20261215)
    args = ap.parse_args()

    tax = json.load(open(args.taxonomy, encoding="utf-8"))
    l1_name = {x["l1_id"]: x["l1_name"] for x in tax["l1"]}
    l2_by = {x["l2_id"]: x for x in tax["l2"]}
    parts = []
    for i in range(10):
        pp = Path(args.shards_dir) / f"shard_{i:02d}.parquet"
        if pp.exists():
            parts.append(pd.read_parquet(pp, columns=["sample_id", "primary_l1", "primary_l2", "parse_ok", "legal_l2", "mean_logprob"]))
    pred = pd.concat(parts, ignore_index=True)
    meta = pd.read_parquet(args.meta, columns=["sample_id", "stratum", "city", "text"])
    df = pred.merge(meta, on="sample_id", how="left")
    df = df[df["parse_ok"] & df["legal_l2"] & df["primary_l1"].isin(l1_name) & df["primary_l2"].isin(l2_by)].copy()
    if args.stratum:
        df = df[df["stratum"] == args.stratum]
    df = df[df["mean_logprob"].astype(float) >= args.min_logprob]
    shares = df["primary_l1"].value_counts(normalize=True)
    chosen = []
    for l1 in shares.index:
        g = df[df["primary_l1"] == l1]
        q = max(1, int(round(shares[l1] * args.n)))
        h = [hashlib.sha1(("hc:" + str(s)).encode()).hexdigest() for s in g["sample_id"]]
        chosen.append(g.assign(_h=h).sort_values("_h").head(min(q, len(g))).drop(columns=["_h"]))
    sub = pd.concat(chosen, ignore_index=True)
    if len(sub) > args.n:
        h = [hashlib.sha1(("hc_trim:" + str(s)).encode()).hexdigest() for s in sub["sample_id"]]
        sub = sub.assign(_h=h).sort_values("_h").head(args.n).drop(columns=["_h"])
    elif len(sub) < args.n:
        rest = df[~df["sample_id"].isin(set(sub["sample_id"]))]
        h = [hashlib.sha1(("hc_fill:" + str(s)).encode()).hexdigest() for s in rest["sample_id"]]
        extra = rest.assign(_h=h).sort_values("_h").head(args.n - len(sub)).drop(columns=["_h"])
        sub = pd.concat([sub, extra], ignore_index=True)
    sub = sub.sort_values("sample_id").reset_index(drop=True)
    texts = [str(t) for t in sub["text"].tolist()]
    y1 = sub["primary_l1"].to_numpy()
    y2 = sub["primary_l2"].to_numpy()
    print(f"sampled {len(sub)} rows; L1s={sub['primary_l1'].nunique()} L2s={sub['primary_l2'].nunique()}", flush=True)

    from transformers import AutoTokenizer, AutoModelForImageTextToText
    tok = AutoTokenizer.from_pretrained(args.model_dir, local_files_only=True)
    if tok.pad_token_id is None:
        tok.pad_token = tok.eos_token
    t0 = time.time()
    enc = tok(texts, truncation=True, max_length=args.max_len, add_special_tokens=True, padding=False)["input_ids"]
    tok_s = time.time() - t0
    model = AutoModelForImageTextToText.from_pretrained(args.model_dir, dtype=torch.bfloat16, attn_implementation="sdpa",
                                                        local_files_only=True, low_cpu_mem_usage=True)
    if hasattr(model, "set_use_kernels"):
        try:
            model.set_use_kernels(False)
        except Exception:
            pass
    model.to("cuda").eval()
    pad = tok.pad_token_id
    bs = max(1, args.batch_size)
    feats = []
    n_tok = 0
    t1 = time.time()
    with torch.no_grad():
        for s in range(0, len(enc), bs):
            chunk = enc[s:s + bs]
            mlen = max(len(x) for x in chunk)
            ids = torch.tensor([[pad] * (mlen - len(x)) + x for x in chunk], dtype=torch.long, device="cuda")
            attn = torch.tensor([[0] * (mlen - len(x)) + [1] * len(x) for x in chunk], dtype=torch.long, device="cuda")
            out = model(input_ids=ids, attention_mask=attn, output_hidden_states=True, use_cache=False)
            h = out.hidden_states[-1].float()
            v = h[:, -1]  # left-padded: last position is the last real token
            v = torch.nn.functional.normalize(v, p=2, dim=1)
            feats.append(v.cpu())
            n_tok += int(attn.sum())
            if (s // bs) % 25 == 0:
                print(f"extract {min(s + bs, len(enc))}/{len(enc)} elapsed={time.time() - t1:.1f}s", flush=True)
    X = torch.cat(feats, 0).numpy().astype(np.float32)
    extract_s = time.time() - t1
    peak_gib = torch.cuda.max_memory_allocated() / 2**30
    out = Path(args.out_dir)
    out.mkdir(parents=True, exist_ok=True)
    np.save(out / "hidden_last_L2norm.npy", X)
    sub[["sample_id", "city", "primary_l1", "primary_l2"]].to_csv(out / "hidden_sample_ids.csv", index=False, encoding="utf-8-sig")

    res_k = {}
    labels_store = {}
    for k in (18, 30, 50):
        km = KMeans(n_clusters=k, n_init=10, random_state=args.seed).fit(X)
        lab = km.labels_
        labels_store[k] = lab
        res_k[str(k)] = {
            "k": k, "inertia": float(km.inertia_),
            "silhouette_cosine": float(silhouette_score(X, lab, metric="cosine", sample_size=min(3000, len(X)), random_state=0)),
            "davies_bouldin": float(davies_bouldin_score(X, lab)),
            "calinski_harabasz": float(calinski_harabasz_score(X, lab)),
            "nmi_l1": float(normalized_mutual_info_score(y1, lab)), "ari_l1": float(adjusted_rand_score(y1, lab)),
            "nmi_l2": float(normalized_mutual_info_score(y2, lab)), "ari_l2": float(adjusted_rand_score(y2, lab)),
            "purity_l1": float(purity(y1, lab)), "purity_l2": float(purity(y2, lab)),
            "sizes_min": int(np.bincount(lab).min()), "sizes_max": int(np.bincount(lab).max()),
        }
        print(f"k={k} sil={res_k[str(k)]['silhouette_cosine']:.4f} nmiL1={res_k[str(k)]['nmi_l1']:.4f} ariL1={res_k[str(k)]['ari_l1']:.4f} purityL1={res_k[str(k)]['purity_l1']:.3f}", flush=True)

    # seed stability at k=30 (n_init=1 different seeds)
    seed_runs = []
    for sd in (1, 2, 3):
        lab_s = KMeans(n_clusters=30, n_init=1, random_state=sd).fit(X).labels_
        seed_runs.append(lab_s)
    aris = []
    for i in range(3):
        for j in range(i + 1, 3):
            aris.append(float(adjusted_rand_score(seed_runs[i], seed_runs[j])))
    stability = {"k": 30, "seeds": [1, 2, 3], "pairwise_ari_mean": float(np.mean(aris)), "pairwise_aris": aris,
                 "ari_vs_main": [float(adjusted_rand_score(labels_store[30], r)) for r in seed_runs]}

    # kNN (cosine 10-NN) external agreement on L1
    S = X @ X.T
    np.fill_diagonal(S, -np.inf)
    nn = np.argpartition(-S, 10, axis=1)[:, :10]
    same = (y1[nn] == y1[:, None]).mean(1)
    votes = []
    for i in range(len(X)):
        vals, cnts = np.unique(y1[nn[i]], return_counts=True)
        votes.append(vals[cnts.argmax()])
    votes = np.array(votes)
    _, base_cnts = np.unique(y1, return_counts=True)
    base_share = base_cnts.max() / len(y1)
    knn = {"k": 10, "l1_neighbor_same_rate": float(same.mean()), "l1_majority_vote_agreement": float((votes == y1).mean()),
           "l1_majority_baseline_share": float(base_share)}

    # TF-IDF char n-gram KMeans baseline
    t2 = time.time()
    vec = TfidfVectorizer(analyzer="char", ngram_range=(2, 4), max_features=20000, sublinear_tf=True, min_df=2)
    Xt = vec.fit_transform(texts)
    tfidf = {}
    for k in (18, 30):
        lab = KMeans(n_clusters=k, n_init=10, random_state=args.seed).fit_predict(Xt)
        tfidf[str(k)] = {"k": k, "nmi_l1": float(normalized_mutual_info_score(y1, lab)), "ari_l1": float(adjusted_rand_score(y1, lab)),
                         "nmi_l2": float(normalized_mutual_info_score(y2, lab)), "ari_l2": float(adjusted_rand_score(y2, lab)),
                         "purity_l1": float(purity(y1, lab)), "purity_l2": float(purity(y2, lab))}
    print(f"tfidf baseline done in {time.time() - t2:.1f}s", flush=True)

    # cluster profiles for hidden k=18 (external descriptors only; aggregates)
    feat_names = np.array(vec.get_feature_names_out())
    lab18 = labels_store[18]
    profiles = []
    for c in sorted(set(lab18), key=lambda x: -(lab18 == x).sum()):
        idx = lab18 == c
        l1vals, l1cnts = np.unique(y1[idx], return_counts=True)
        o = np.argsort(-l1cnts)
        top_l1 = [{"l1_id": str(l1vals[j]), "l1_name": l1_name.get(str(l1vals[j]), ""), "share": float(l1cnts[j] / idx.sum())} for j in o[:3]]
        l2vals, l2cnts = np.unique(y2[idx], return_counts=True)
        o2 = np.argsort(-l2cnts)
        top_l2 = [{"l2_id": str(l2vals[j]), "l2_name": l2_by.get(str(l2vals[j]), {}).get("l2_name", ""), "share": float(l2cnts[j] / idx.sum())} for j in o2[:3]]
        mean_vec = np.asarray(Xt[idx].mean(axis=0)).ravel()
        glob = np.asarray(Xt.mean(axis=0)).ravel()
        diff = mean_vec - glob
        top_idx = np.argsort(-diff)[:6]
        profiles.append({"cluster": int(c), "size": int(idx.sum()), "top_l1": top_l1, "top_l2": top_l2,
                         "top_char_ngrams": [str(feat_names[j]) for j in top_idx]})

    s30 = res_k["30"]
    t30 = tfidf["30"]
    conclusion = (
        f"k=30 hidden-state KMeans: silhouette(cosine)={s30['silhouette_cosine']:.3f}, NMI(L1)={s30['nmi_l1']:.3f}, ARI(L1)={s30['ari_l1']:.3f}, purity(L1)={s30['purity_l1']:.3f}; "
        f"10-NN same-L1 neighbour rate={knn['l1_neighbor_same_rate']:.3f} (majority-class baseline share={base_share:.3f}); seed-stability ARI(k=30)={stability['pairwise_ari_mean']:.3f}; "
        f"TF-IDF char-ngram baseline k=30 NMI(L1)={t30['nmi_l1']:.3f}, ARI(L1)={t30['ari_l1']:.3f}. "
        + ("Hidden-state embeddings show higher L1 agreement than the TF-IDF baseline." if (s30['nmi_l1'] > t30['nmi_l1'] and s30['ari_l1'] > t30['ari_l1']) else "Hidden-state embeddings do NOT clearly beat the TF-IDF char-ngram baseline on L1 agreement.")
        + " Base-model hidden states are therefore only a weak/auxiliary semantic signal for open-topic clustering and should not replace the fixed 158-class classifier; clustering is used only as an exploratory validity check (AI/statistical evidence, not human gold)."
    )
    summary = {
        "study": "Study 4 supplement — clustering validity check for base Qwen3.5-9B hidden-state embeddings (raw-text only, no taxonomy prompt)",
        "sample": {"n": int(len(X)), "stratum": args.stratum, "min_logprob": args.min_logprob, "max_len": args.max_len,
                   "cities": int(sub["city"].nunique()), "l1_classes": int(sub["primary_l1"].nunique()), "l2_classes": int(sub["primary_l2"].nunique())},
        "embedding": {"source": "final-layer last-token hidden state on raw text (left-padded; h[:,-1]); L2-normalized; dim=%d" % X.shape[1],
                      "tokenize_s": round(tok_s, 3), "extract_s": round(extract_s, 3), "extract_samples_per_s": round(len(X) / max(extract_s, 1e-6), 2),
                      "tokens_per_s": round(n_tok / max(extract_s, 1e-6), 1), "peak_alloc_gib": round(peak_gib, 3),
                      "embeddings_saved": "hidden_last_L2norm.npy on AutoDL only (not in delivery)"},
        "kmeans_hidden": res_k, "stability_k30": stability, "knn10": knn, "tfidf_kmeans": tfidf,
        "cluster_profiles_hidden_k18": profiles,
        "conclusion": conclusion,
        "notes": ["Embedding validity check only: base model is not an embedding model; hidden states are extracted from raw text with no taxonomy names to keep the open-discovery path independent.",
                  "External labels are v2expand SFT predictions (teacher/AI-assisted, not human gold) used only as an external reference for clustering agreement; purity/NMI/ARI measure agreement, not accuracy.",
                  "KMeans on 3,000 sampled S80K high-confidence rows; k=18 matches L1 count, k=30/50 explore finer granularity; sample is not population-proportional.",
                  "No raw resident text is included in the summary JSON; cluster profiles show only aggregate label composition and top char n-grams."],
        "label_source": "STATISTICAL_VALIDITY_CHECK_ON_BASE_MODEL_HIDDEN_STATES_USING_SFT_PRED_LABELS_AS_EXTERNAL_REFERENCE_NOT_HUMAN_GOLD",
        "elapsed_s": round(time.time() - t0, 2),
    }
    (out / "STUDY4_HIDDEN_CLUSTER_CHECK_V1.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({"knn10": knn, "stability_k30_ari": stability["pairwise_ari_mean"], "k30": s30, "tfidf30": t30}, ensure_ascii=False)[:1200])


if __name__ == "__main__":
    main()
