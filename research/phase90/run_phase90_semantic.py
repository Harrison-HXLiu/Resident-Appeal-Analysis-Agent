"""RADS Phase 9.0 semantic issue evidence pipeline (CPU only, no external APIs).

Runs on AutoDL CPU. Produces:
  - SEMANTIC_EVIDENCE_PUBLIC_V1.json
  - SEMANTIC_EVIDENCE_TRACE_CONTROLLED_V1.json
  - SEMANTIC_QA_SUMMARY_V1.json

Only short issue phrases, counts, shares and metadata enter the public JSON.
Only PII-scanned short excerpts (<=80 chars) + pids enter the controlled JSON.
"""

from __future__ import annotations

import os

# Prevent BLAS/OpenMP oversubscription before importing numpy/sklearn.
for _v in (
    "OMP_NUM_THREADS", "OPENBLAS_NUM_THREADS", "MKL_NUM_THREADS",
    "NUMEXPR_NUM_THREADS", "VECLIB_MAXIMUM_THREADS", "BLIS_NUM_THREADS",
):
    os.environ[_v] = "1"

import argparse
import copy
import datetime as dt
import glob
import hashlib
import json
import math
import sys
import time
from collections import Counter
from concurrent.futures import ProcessPoolExecutor
from typing import Any, Dict, List, Mapping, Sequence

import numpy as np
import pandas as pd
import pyarrow.parquet as pq
import yaml
from sklearn.cluster import KMeans
from sklearn.decomposition import TruncatedSVD
from sklearn.feature_extraction.text import TfidfVectorizer
from sklearn.metrics import silhouette_score
from sklearn.preprocessing import normalize
from threadpoolctl import threadpool_limits

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import semantic_evidence_core as core  # noqa: E402

CLEAN_VERSION = "phase90_clean_v1_20261222"
CONTROLLED_ACCESS_LEVEL = "CONTROLLED_RESEARCH_ONLY_NOT_FOR_PUBLIC_WEB_OR_GIT"
CONTROLLED_SOURCE_SCOPE = "1.99M去重标注候选池分层抽样"
SUPPORT_SHARE_LABEL = "聚类簇占本L2分层抽样样本的比例"
DATE_MIN_ALLOWED = "2000-01-01"
DATE_MAX_ALLOWED = "2026-12-22"
SEED_DEFAULT = 20261222

POOL_COLUMNS = ["pid", "platform_key", "city", "message_date", "text"]


# ---------------------------------------------------------------------------
# Parallel pool reading + secondary PII redaction/cleaning
# ---------------------------------------------------------------------------


def _clean_batch_worker(batch_df: pd.DataFrame) -> pd.DataFrame:
    raw_texts = batch_df["text"].tolist()
    cleaned_texts = [core.clean_text(x) for x in raw_texts]
    dates = pd.to_datetime(batch_df["message_date"], errors="coerce")
    min_ts = pd.Timestamp(DATE_MIN_ALLOWED)
    max_ts = pd.Timestamp(DATE_MAX_ALLOWED)
    date_valid_arr = (dates.notna() & (dates >= min_ts) & (dates <= max_ts)).to_numpy()
    date_iso = []
    years = []
    for d, ok in zip(dates, date_valid_arr):
        if ok:
            date_iso.append(pd.Timestamp(d).strftime("%Y-%m-%d"))
            years.append(int(pd.Timestamp(d).year))
        else:
            date_iso.append(None)
            years.append(None)
    raw_nonempty = [
        bool(x is not None and str(x).strip() != "")
        for x in raw_texts
    ]
    platforms = [
        "__MISSING_PLATFORM__" if (p is None or str(p).strip() == "") else str(p)
        for p in batch_df["platform_key"].tolist()
    ]
    cities = [
        "" if (c is None or str(c) == "None") else str(c)
        for c in batch_df["city"].tolist()
    ]
    out = pd.DataFrame({
        "pid": batch_df["pid"].astype(str).tolist(),
        "platform_key": platforms,
        "city": cities,
        "date_iso": date_iso,
        "date_valid": date_valid_arr,
        "year": years,
        "raw_text_nonempty": raw_nonempty,
        "cleaned_text": cleaned_texts,
        "clean_len": [len(t) for t in cleaned_texts],
    })
    return out


def load_and_clean_pool(pool_files: Sequence[str], cache_path: str, use_cache: bool, workers: int):
    meta_path = cache_path + ".meta.json"
    fingerprint = {
        "clean_version": CLEAN_VERSION,
        "pool_files": [
            (os.path.basename(p), os.path.getsize(p), int(os.path.getmtime(p)))
            for p in pool_files
        ],
    }
    if use_cache and os.path.exists(cache_path) and os.path.exists(meta_path):
        try:
            with open(meta_path, "r", encoding="utf-8") as f:
                old_meta = json.load(f)
            if old_meta.get("fingerprint") == fingerprint:
                df = pd.read_parquet(cache_path)
                if len(df) == sum(pq.ParquetFile(p).metadata.num_rows for p in pool_files):
                    return df, True
        except Exception:
            pass

    t0 = time.time()
    batches = []

    def batch_iter():
        for path in pool_files:
            pf = pq.ParquetFile(path)
            for b in pf.iter_batches(batch_size=20000, columns=POOL_COLUMNS):
                yield b.to_pandas()

    with ProcessPoolExecutor(max_workers=workers) as ex:
        pending = []
        it = batch_iter()
        exhausted = False
        while True:
            while not exhausted and len(pending) < workers * 2:
                try:
                    bdf = next(it)
                except StopIteration:
                    exhausted = True
                    break
                pending.append(ex.submit(_clean_batch_worker, bdf))
            if not pending:
                break
            batches.append(pending.pop(0).result())

    df = pd.concat(batches, ignore_index=True)
    del batches
    if use_cache:
        tmp = cache_path + ".tmp.parquet"
        df.to_parquet(tmp, index=False)
        os.replace(tmp, cache_path)
        with open(meta_path + ".tmp", "w", encoding="utf-8") as f:
            json.dump({"fingerprint": fingerprint}, f, ensure_ascii=False)
        os.replace(meta_path + ".tmp", meta_path)
    return df, False


# ---------------------------------------------------------------------------
# Deterministic stratified sampling per L2
# ---------------------------------------------------------------------------


def sample_l2_stratified(
    l2_sub: pd.DataFrame,
    l2_id: str,
    seed: int,
    sample_cap: int,
    max_platform_share: float = 0.20,
) -> tuple[pd.DataFrame, Dict[str, Any]]:
    pool_l2_count = int(len(l2_sub))
    date_valid = l2_sub["date_valid"].astype(bool)
    excluded_date_anomaly_n = int((~date_valid).sum())
    raw_ok = l2_sub["raw_text_nonempty"].astype(bool)
    excluded_empty_text_n = int((date_valid & ~raw_ok).sum())
    pool_n = int((date_valid & raw_ok).sum())
    assert pool_n == pool_l2_count - excluded_date_anomaly_n - excluded_empty_text_n

    elig = l2_sub[date_valid & raw_ok]
    pool_clean_dropped_lt10_n = int((elig["clean_len"] < 10).sum())
    clean_sub = elig[elig["clean_len"] >= 10].copy()
    clean_eligible_n = int(len(clean_sub))
    target_sample_n = int(min(sample_cap, pool_n))
    insufficient_clean_candidates = clean_eligible_n < target_sample_n
    effective_target = min(target_sample_n, clean_eligible_n)

    clean_sub = clean_sub.reset_index(drop=True)
    platform_counts = {
        str(k): int(v) for k, v in clean_sub["platform_key"].value_counts().items()
    }
    p_quotas, cap_meta = core.platform_quotas_sqrt_with_cap(
        platform_counts, effective_target, max_platform_share=max_platform_share
    )

    # Pre-group positional indices by (platform_key, year) for fast deterministic draw.
    grouped_positions: Dict[tuple, List[int]] = {}
    pvals = clean_sub["platform_key"].tolist()
    yvals = clean_sub["year"].tolist()
    pids = clean_sub["pid"].tolist()
    for i, (p, y) in enumerate(zip(pvals, yvals)):
        grouped_positions.setdefault((p, int(y)), []).append(i)

    selected_positions: List[int] = []
    year_quota_plan_total: Dict[str, int] = Counter()
    for p in sorted(p_quotas.keys()):
        qp = p_quotas[p]
        if qp == 0:
            continue
        year_counts = {
            y: len(grouped_positions[(pp, y)])
            for (pp, y) in grouped_positions
            if pp == p and len(grouped_positions[(pp, y)]) > 0
        }
        y_weights = {y: math.sqrt(float(n)) for y, n in year_counts.items()}
        y_quotas = core.water_filling_allocate(y_weights, year_counts, qp)
        for y in sorted(y_quotas.keys()):
            qpy = y_quotas[y]
            if qpy == 0:
                continue
            pos_sorted = sorted(grouped_positions[(p, y)], key=lambda i: pids[i])
            assert len(pos_sorted) >= qpy
            rng = np.random.default_rng(core.stable_seed(seed, l2_id, p, y))
            draw = rng.choice(len(pos_sorted), size=qpy, replace=False)
            chosen = [pos_sorted[int(j)] for j in sorted(draw.tolist())]
            selected_positions.extend(chosen)
            year_quota_plan_total[str(y)] += qpy

    assert len(selected_positions) == effective_target
    assert len(set(selected_positions)) == effective_target

    sample_df = clean_sub.iloc[selected_positions].copy()
    sample_df = sample_df.sort_values(
        by=["platform_key", "date_iso", "pid"], kind="mergesort"
    ).reset_index(drop=True)

    # Realized platform quotas must equal planned quotas exactly.
    realized_p = Counter(sample_df["platform_key"].tolist())
    expected_p = {p: q for p, q in p_quotas.items() if q > 0}
    assert dict(realized_p) == expected_p, (dict(realized_p), expected_p)

    sample_n = int(len(sample_df))
    p_counts_real = {str(k): int(v) for k, v in sample_df["platform_key"].value_counts().items()}
    top_p, top_p_n = sorted(p_counts_real.items(), key=lambda kv: (-kv[1], kv[0]))[0]
    # Pool platform share among step-2 eligible rows for skew-mitigation comparison.
    pool_p_counts = Counter(elig["platform_key"].tolist())
    top_pool_p, top_pool_n = sorted(pool_p_counts.items(), key=lambda kv: (-kv[1], kv[0]))[0]
    top_platform_pool_share = float(top_pool_n / pool_n) if pool_n else 0.0

    n_cities = int(sample_df["city"].map(lambda c: c if c else "__UNKNOWN_CITY__").nunique())
    year_distribution = {
        str(int(k)): int(v)
        for k, v in sorted(sample_df["year"].value_counts().items(), key=lambda kv: int(kv[0]))
    }
    dates_list = sample_df["date_iso"].tolist()
    meta = {
        "pool_l2_count": pool_l2_count,
        "pool_n": pool_n,
        "sample_n": sample_n,
        "target_sample_n": target_sample_n,
        "clean_eligible_pool_n": clean_eligible_n,
        "excluded_date_anomaly_n": excluded_date_anomaly_n,
        "excluded_empty_text_n": excluded_empty_text_n,
        "pool_clean_dropped_lt10_n": pool_clean_dropped_lt10_n,
        "sample_clean_dropped_lt10_n": int((sample_df["clean_len"] < 10).sum()),
        "clean_dropped_lt10_n": int((sample_df["clean_len"] < 10).sum()),
        "insufficient_clean_candidates": bool(insufficient_clean_candidates),
        "n_platforms": int(sample_df["platform_key"].nunique()),
        "n_cities": n_cities,
        "top_platform_key": str(top_p),
        "top_platform_sample_share": float(top_p_n / sample_n) if sample_n else 0.0,
        "top_platform_pool_key": str(top_pool_p),
        "top_platform_pool_share": top_platform_pool_share,
        "platform_sample_counts": {k: p_counts_real[k] for k in sorted(p_counts_real)},
        "platform_quota_plan": {k: int(p_quotas[k]) for k in sorted(p_quotas)},
        "year_distribution": year_distribution,
        "year_quota_plan": {k: int(year_quota_plan_total[k]) for k in sorted(year_quota_plan_total)},
        "date_min": min(dates_list) if dates_list else None,
        "date_max": max(dates_list) if dates_list else None,
        "sample_clean_min_len": int(sample_df["clean_len"].min()) if sample_n else 0,
    }
    meta.update(cap_meta)
    return sample_df, meta


# ---------------------------------------------------------------------------
# Worker: semantic clustering + extractive phrase mining per L2 (CPU only)
# ---------------------------------------------------------------------------


def _centroid_of(Z: np.ndarray, idxs: Sequence[int]) -> np.ndarray:
    c = Z[list(idxs)].mean(axis=0)
    nrm = float(np.linalg.norm(c))
    if nrm > 0:
        c = c / nrm
    return c


def cluster_and_mine_l2_worker(task: Dict[str, Any]) -> Dict[str, Any]:
    with threadpool_limits(limits=1):
        return _cluster_and_mine_l2_inner(task)


def _cluster_and_mine_l2_inner(task: Dict[str, Any]) -> Dict[str, Any]:
    texts: List[str] = task["cleaned_texts"]
    l2_id = task["l2_id"]
    seed = int(task["seed"])
    max_issues = int(task.get("max_issues", 5))
    minor_merge_thresh = float(task.get("minor_merge_cosine_distance_threshold", 0.45))
    n = len(texts)
    l2_seed = core.stable_seed(seed, l2_id, "l2") % (2**31 - 1)

    min_df_used = 2
    try:
        vec = TfidfVectorizer(
            analyzer="char", ngram_range=(2, 4), min_df=2,
            sublinear_tf=True, max_features=30000,
        )
        X = vec.fit_transform(texts)
    except ValueError:
        min_df_used = 1
        vec = TfidfVectorizer(
            analyzer="char", ngram_range=(2, 4), min_df=1,
            sublinear_tf=True, max_features=30000,
        )
        X = vec.fit_transform(texts)
    vocab_size = int(len(vec.vocabulary_))

    n_comp_req = min(40, max(2, n - 1))
    n_comp = max(1, min(n_comp_req, X.shape[1] - 1))
    svd = TruncatedSVD(n_components=n_comp, random_state=l2_seed % (2**32 - 1))
    Z = svd.fit_transform(X)
    Z_norm = normalize(Z, norm="l2")

    k_metrics: Dict[str, Any] = {}
    runs: Dict[int, Dict[str, Any]] = {}
    for k in (3, 4, 5, 6, 7, 8):
        if k >= n or k < 2:
            continue
        km = KMeans(
            n_clusters=k, n_init=5,
            random_state=(l2_seed + k) % (2**32 - 1), max_iter=300,
        )
        labels = km.fit_predict(Z_norm)
        uniq, counts = np.unique(labels, return_counts=True)
        n_unique = int(len(uniq))
        min_size = int(counts.min()) if len(counts) else 0
        if n_unique < 2 or n_unique >= n:
            k_metrics[str(k)] = {"valid": False, "n_unique_clusters": n_unique}
            continue
        try:
            sil = float(silhouette_score(Z_norm, labels, metric="cosine"))
        except ValueError:
            k_metrics[str(k)] = {"valid": False, "n_unique_clusters": n_unique}
            continue
        runs[k] = {
            "k": k, "labels": labels, "sil": sil,
            "min_size": min_size, "sizes": [int(c) for c in counts],
            "n_unique": n_unique,
        }
        k_metrics[str(k)] = {
            "valid": True,
            "silhouette": round(sil, 6),
            "min_cluster_size": min_size,
            "cluster_sizes": sorted([int(c) for c in counts], reverse=True),
        }

    if not runs:
        # Degenerate fallback: single group with all docs (only if n tiny/identical).
        chosen_k = 1
        labels = np.zeros(n, dtype=int)
        silhouette = 0.0
        k_note = "degenerate_single_cluster_fallback"
        chosen_n_clusters_observed = 1
        sil_by_k = {}
    else:
        pref_k = [
            k for k in (4, 5, 6, 7, 8)
            if k in runs and runs[k]["min_size"] >= max(10.0, 0.03 * n)
        ]
        if pref_k:
            chosen_k = max(pref_k, key=lambda k: (runs[k]["sil"], -k))
            k_note = "best_silhouette_4_8_min_size_ok"
        else:
            fb = [k for k in (3, 4, 5, 6) if k in runs]
            fb_sub = [k for k in fb if runs[k]["min_size"] >= max(5.0, 0.02 * n)]
            use_cands = fb_sub if fb_sub else (fb if fb else list(runs.keys()))
            chosen_k = max(use_cands, key=lambda k: (runs[k]["sil"], -k))
            k_note = "homogeneous_or_skew_relaxed_k3_6" if fb_sub else "best_valid_k_fallback"
        labels = runs[chosen_k]["labels"]
        silhouette = float(runs[chosen_k]["sil"])
        chosen_n_clusters_observed = int(runs[chosen_k]["n_unique"])
        sil_by_k = {str(k): round(float(runs[k]["sil"]), 6) for k in sorted(runs)}

    # Build initial KMeans groups ordered deterministically.
    raw_groups = []
    for g in sorted(set(int(x) for x in labels.tolist())):
        members = sorted(int(i) for i in np.flatnonzero(labels == g))
        if members:
            raw_groups.append(members)
    raw_groups.sort(key=lambda m: (m[0]))

    major_min_size_float = max(8.0, 0.03 * n)
    major_groups: Dict[str, List[int]] = {}
    minor_groups: List[List[int]] = []
    promoted_largest_fallback = False
    for idx_g, members in enumerate(raw_groups):
        key = f"M{idx_g}"
        if len(members) >= major_min_size_float:
            major_groups[key] = list(members)
        else:
            minor_groups.append(list(members))

    if not major_groups:
        if raw_groups:
            biggest = max(raw_groups, key=lambda m: len(m))
            major_groups = {"M0": list(biggest)}
            minor_groups = [list(m) for m in raw_groups if m is not biggest]
            promoted_largest_fallback = True

    # Merge minor clusters into nearest major centroid if within cosine distance threshold.
    minor_groups.sort(key=lambda m: (-len(m), m[0]))
    unmerged_minor_groups: List[List[int]] = []
    minor_merged_into_major_n = 0
    for m_members in minor_groups:
        if not major_groups:
            unmerged_minor_groups.append(list(m_members))
            continue
        mc = _centroid_of(Z_norm, m_members)
        best_g = None
        best_d = None
        for g in sorted(major_groups.keys()):
            gc = _centroid_of(Z_norm, major_groups[g])
            cos_sim = float(np.dot(mc, gc))
            cos_sim = max(-1.0, min(1.0, cos_sim))
            d = 1.0 - cos_sim
            if best_d is None or (d, g) < (best_d, best_g):
                best_d = d
                best_g = g
        if best_d is not None and best_d <= minor_merge_thresh and best_g is not None:
            major_groups[best_g] = sorted(major_groups[best_g] + list(m_members))
            minor_merged_into_major_n += len(m_members)
        else:
            unmerged_minor_groups.append(list(m_members))

    unmerged_minor_other_members = [i for m in unmerged_minor_groups for i in m]
    unmerged_minor_other_n = len(unmerged_minor_other_members)

    # Document-to-group map for c-TF-IDF / lift background (all non-group docs in "other").
    doc_group_of_sample_idx: List[Any] = ["__OTHER__"] * n
    group_sizes: Dict[Any, int] = {}
    for g in sorted(major_groups.keys()):
        members = sorted(major_groups[g])
        major_groups[g] = members
        group_sizes[g] = len(members)
        for i in members:
            doc_group_of_sample_idx[i] = g
    if unmerged_minor_other_n > 0:
        group_sizes["__OTHER__"] = int(unmerged_minor_other_n)

    # Order major clusters by cluster_doc_n desc (deterministic tie by first local idx).
    ordered_major_keys = sorted(
        major_groups.keys(),
        key=lambda g: (-len(major_groups[g]), major_groups[g][0]),
    )

    selected_clusters: List[Dict[str, Any]] = []
    selected_primary_phrases: List[str] = []
    used_kp_global: set[str] = set()
    used_major_keys: set[str] = set()
    n_dropped_major_for_phrase = 0

    for g in ordered_major_keys:
        if len(selected_clusters) >= max_issues:
            break
        members = major_groups[g]
        if len(members) < 2:
            continue
        cluster_texts = [texts[i] for i in members]
        ranked = core.rank_cluster_phrase_candidates(
            cluster_texts=cluster_texts,
            l2_sample_texts=texts,
            doc_group_of_sample_idx=doc_group_of_sample_idx,
            group_sizes=group_sizes,
            group_key=g,
        )
        phrase, keyphrases, flags = core.select_primary_and_keyphrases(
            ranked_candidates=ranked,
            already_primary_phrases=selected_primary_phrases,
            cluster_doc_n=len(members),
            max_keyphrases=3,
            used_keyphrases_global=used_kp_global,
        )
        if phrase is None:
            n_dropped_major_for_phrase += 1
            continue

        members_sorted = sorted(members)
        cent = _centroid_of(Z_norm, members_sorted)
        dists = [float(1.0 - float(np.dot(Z_norm[i], cent))) for i in members_sorted]
        cand_meta = flags.pop("selected_candidate_meta", None)
        meta_clean = {}
        if cand_meta:
            for mk in ("score", "c_value", "ctfidf", "lift", "in_cluster_share"):
                meta_clean[mk] = float(cand_meta[mk])
            meta_clean["in_cluster_df"] = int(cand_meta["in_cluster_df"])
            meta_clean["in_l2_sample_n"] = int(cand_meta["in_l2_sample_n"])

        selected_clusters.append({
            "source_group_key": g,
            "member_local_indices": members_sorted,
            "member_distances": dists,
            "phrase": phrase,
            "keyphrases": keyphrases,
            "candidate_meta": meta_clean,
            "selection_flags": flags,
        })
        selected_primary_phrases.append(phrase)
        used_major_keys.add(g)

    n_major_after_merge = len(major_groups)
    unselected_major_doc_n = sum(
        len(major_groups[g]) for g in major_groups if g not in used_major_keys
    )
    # Verify partition reconciliation on worker side as an internal sanity check.
    worker_selected_total = sum(len(sc["member_local_indices"]) for sc in selected_clusters)
    assert (
        worker_selected_total + unmerged_minor_other_n + unselected_major_doc_n == n
    ), (worker_selected_total, unmerged_minor_other_n, unselected_major_doc_n, n)

    return {
        "l2_id": l2_id,
        "chosen_k": int(chosen_k),
        "chosen_n_clusters_observed": int(chosen_n_clusters_observed),
        "silhouette": float(silhouette),
        "silhouette_by_k": sil_by_k,
        "k_selection_note": k_note,
        "k_metrics": k_metrics,
        "tfidf_vocab_size": vocab_size,
        "min_df_used": min_df_used,
        "svd_components_actual": int(n_comp),
        "major_min_cluster_size_threshold": float(major_min_size_float),
        "minor_merge_cosine_distance_threshold": minor_merge_thresh,
        "minor_merged_into_major_doc_n": int(minor_merged_into_major_n),
        "n_major_clusters_after_minor_merge": int(n_major_after_merge),
        "unmerged_minor_other_n": int(unmerged_minor_other_n),
        "unselected_major_doc_n": int(unselected_major_doc_n),
        "n_dropped_major_for_phrase": int(n_dropped_major_for_phrase),
        "promoted_largest_fallback": bool(promoted_largest_fallback),
        "selected_clusters": selected_clusters,
    }


# ---------------------------------------------------------------------------
# Taxonomy / labels / pool loading & authoritative join
# ---------------------------------------------------------------------------


def parse_taxonomy(taxonomy_path: str):
    with open(taxonomy_path, "r", encoding="utf-8") as f:
        data = yaml.safe_load(f)
    taxonomy_version = str(data["taxonomy_version"])
    l1_order: List[str] = []
    l1_names: Dict[str, str] = {}
    l1_to_l2s: Dict[str, List[str]] = {}
    l2_to_l1: Dict[str, str] = {}
    l2_names: Dict[str, str] = {}
    for item in data["labels"]:
        raw_l1_id = str(item["label_id"])
        l1_id = raw_l1_id[:-3] if raw_l1_id.endswith("_l1") else raw_l1_id
        assert l1_id.startswith("L")
        l1_order.append(l1_id)
        l1_names[l1_id] = str(item["name"])
        l1_to_l2s[l1_id] = []
        for s in item["secondary"]:
            l2_id = str(s["l2_id"])
            l2_name = str(s["l2_name"])
            l1_to_l2s[l1_id].append(l2_id)
            l2_to_l1[l2_id] = l1_id
            l2_names[l2_id] = l2_name
    l1_order = sorted(l1_order)
    return {
        "taxonomy_version": taxonomy_version,
        "l1_order": l1_order,
        "l1_names": l1_names,
        "l1_to_l2s": l1_to_l2s,
        "l2_to_l1": l2_to_l1,
        "l2_names": l2_names,
        "l2_count": len(l2_to_l1),
    }


def r8(x: Any) -> float:
    return round(float(x), 8)


def sha256_file(path: str) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def atomic_write_json(obj: Any, path: str) -> int:
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8", newline="\n") as f:
        json.dump(obj, f, ensure_ascii=False, indent=2)
        f.write("\n")
    os.replace(tmp, path)
    return os.path.getsize(path)


# ---------------------------------------------------------------------------
# Main pipeline
# ---------------------------------------------------------------------------


def main() -> int:
    parser = argparse.ArgumentParser(description="RADS Phase 9 semantic evidence")
    parser.add_argument(
        "--taxonomy",
        default="/root/autodl-tmp/rads/phase90_semantic/taxonomy_phase83_v02.yaml",
    )
    parser.add_argument(
        "--labels",
        default="/root/autodl-tmp/rads/outputs/phase83/taxonomy_update/labels/candidate_labels_v3_r17.parquet",
    )
    parser.add_argument(
        "--pool-glob",
        default="/root/autodl-tmp/rads/datasets/phase82/national_pool_v1/pool_chunk_*.parquet",
    )
    parser.add_argument(
        "--runtime-dir", default="/root/autodl-tmp/rads/phase90_semantic"
    )
    parser.add_argument(
        "--out-dir", default="/root/autodl-tmp/rads/outputs/phase90_semantic"
    )
    parser.add_argument("--max-workers", type=int, default=8)
    parser.add_argument("--seed", type=int, default=SEED_DEFAULT)
    parser.add_argument("--sample-cap", type=int, default=None)
    parser.add_argument("--smoke", action="store_true")
    parser.add_argument("--smoke-l2-ids", default="T002,T077,T037")
    parser.add_argument("--no-cache", action="store_true")
    parser.add_argument("--minor-merge-threshold", type=float, default=0.45)
    parser.add_argument("--max-issues", type=int, default=5)
    args = parser.parse_args()

    t_start = time.time()
    workers = int(args.max_workers)
    if not (1 <= workers <= 8):
        raise ValueError("max-workers must be within 1..8 (CPU politeness policy)")
    os.makedirs(args.out_dir, exist_ok=True)
    os.makedirs(args.runtime_dir, exist_ok=True)

    timings: Dict[str, float] = {}
    smoke_mode = bool(args.smoke)
    sample_cap = int(args.sample_cap) if args.sample_cap is not None else (80 if smoke_mode else 400)
    max_platform_share = 0.20

    # 1. Taxonomy, labels, pool.
    t0 = time.time()
    tax = parse_taxonomy(args.taxonomy)
    pool_files = sorted(glob.glob(args.pool_glob))
    if not pool_files:
        raise FileNotFoundError(f"No pool files matched {args.pool_glob}")

    labels_cols = [
        "pid", "l1_id", "l2_id", "l2_name", "v3_status",
        "legal_l2", "parse_ok", "label_version",
    ]
    labels_df = pd.read_parquet(args.labels, columns=labels_cols)
    labels_rows_total = int(len(labels_df))
    labels_pid_unique_n = int(labels_df["pid"].nunique())
    labels_label_version_all_counts = {
        str(k): int(v) for k, v in labels_df["label_version"].value_counts(dropna=False).items()
    }
    lab_ok = labels_df[
        (labels_df["v3_status"] == "ok") & labels_df["l2_id"].notna()
    ].copy()
    labels_v3_status_ok_n = int((labels_df["v3_status"] == "ok").sum())
    labels_v3_ok_nonnull_l2_n = int(len(lab_ok))
    labels_ok_pid_unique_n = int(lab_ok["pid"].nunique())
    if labels_ok_pid_unique_n != labels_v3_ok_nonnull_l2_n:
        raise AssertionError("labels filtered pid is not unique; cannot guarantee 1:1 join")
    lab_ok["label_l1_norm"] = (
        lab_ok["l1_id"].astype(str).str.replace(r"_l1$", "", regex=True)
    )
    lab_ok = lab_ok.rename(columns={
        "l1_id": "label_l1_raw",
        "l2_name": "label_l2_name",
    })
    label_versions_ok = {
        str(k): int(v) for k, v in lab_ok["label_version"].value_counts(dropna=False).items()
    }
    label_version_value = (
        next(iter(label_versions_ok.keys())) if len(label_versions_ok) == 1
        else ",".join(sorted(label_versions_ok.keys()))
    )
    del labels_df

    cache_path = os.path.join(args.runtime_dir, "cleaned_pool_cache.parquet")
    pool_df, cache_hit = load_and_clean_pool(
        pool_files, cache_path, use_cache=not args.no_cache, workers=workers
    )
    pool_rows_total = int(len(pool_df))
    pool_pid_unique_n = int(pool_df["pid"].nunique())
    if pool_pid_unique_n != pool_rows_total:
        raise AssertionError("pool pid is not unique; 1:1 join cardinality violated")

    pool_pid_set = set(pool_df["pid"])
    label_pid_set = set(lab_ok["pid"])
    pool_pids_matched_to_labels_n = int(pool_df["pid"].isin(label_pid_set).sum())
    labels_pids_matched_to_pool_n = int(lab_ok["pid"].isin(pool_pid_set).sum())
    del pool_pid_set, label_pid_set

    joined = pool_df.merge(
        lab_ok[[
            "pid", "label_l1_raw", "label_l1_norm", "l2_id", "label_l2_name",
            "v3_status", "legal_l2", "parse_ok", "label_version",
        ]],
        on="pid", how="inner", validate="1:1",
    )
    joined_rows_1to1_n = int(len(joined))
    del pool_df, lab_ok

    # Authoritative YAML names and L1->L2 mapping.
    joined["l1_id"] = joined["l2_id"].map(tax["l2_to_l1"])
    joined["l2_name_yaml"] = joined["l2_id"].map(tax["l2_names"])
    unmapped_l2_rows = int(joined["l1_id"].isna().sum())
    label_l1_mismatch_rows = int((joined["label_l1_norm"] != joined["l1_id"]).sum())
    label_l2_name_mismatch_rows = int((joined["label_l2_name"] != joined["l2_name_yaml"]).sum())

    timings["load_clean_join_seconds"] = round(time.time() - t0, 3)

    # 2. Pool L1/L2 counts and rankings for all 158 L2s.
    t0 = time.time()
    l2_to_name = tax["l2_names"]
    pool_l1_totals = joined.groupby("l1_id")["pid"].size().to_dict()
    pool_l2_counts_series = joined.groupby("l2_id")["pid"].size().to_dict()
    pool_total_denominator = int(len(joined))

    pool_l1_counts: Dict[str, Any] = {}
    for l1_id in tax["l1_order"]:
        c = int(pool_l1_totals.get(l1_id, 0))
        l2_present = sum(1 for l2 in tax["l1_to_l2s"][l1_id] if int(pool_l2_counts_series.get(l2, 0)) > 0)
        pool_l1_counts[l1_id] = {
            "l1_name": tax["l1_names"][l1_id],
            "count": c,
            "share_of_pool": r8(c / pool_total_denominator) if pool_total_denominator else 0.0,
            "l2_n_in_taxonomy": len(tax["l1_to_l2s"][l1_id]),
            "l2_n_present_in_pool": int(l2_present),
        }

    # Build provisional rankings to compute target set, then attach is_target_l2.
    l2_rankings_in_l1: Dict[str, List[Dict[str, Any]]] = {}
    target_by_l1: Dict[str, List[str]] = {}
    target_l2_ordered: List[str] = []
    target_set: set[str] = set()

    for l1_id in tax["l1_order"]:
        denom = int(pool_l1_counts[l1_id]["count"])
        raw_entries = []
        for l2_id in tax["l1_to_l2s"][l1_id]:
            c = int(pool_l2_counts_series.get(l2_id, 0))
            raw_entries.append((l2_id, c))
        raw_entries.sort(key=lambda item: (-item[1], item[0]))
        entries = []
        for r, (l2_id, c) in enumerate(raw_entries, start=1):
            entries.append({
                "l2_id": l2_id,
                "l2_name": l2_to_name[l2_id],
                "rank_in_l1": r,
                "count": c,
                "pool_l2_count": c,
                "share_of_l1_in_pool": r8(c / denom) if denom else 0.0,
                "share_of_pool": r8(c / pool_total_denominator) if pool_total_denominator else 0.0,
                "is_target_l2": False,
            })
        l2_rankings_in_l1[l1_id] = entries
        top3_ids = [e["l2_id"] for e in entries[: min(3, len(entries))]]
        target_by_l1[l1_id] = top3_ids
        for l2_id in top3_ids:
            if l2_id not in target_set:
                target_set.add(l2_id)
                target_l2_ordered.append(l2_id)
        for e in entries:
            if e["l2_id"] in target_set and e["l2_id"] in top3_ids:
                e["is_target_l2"] = True

    pool_l2_counts_nested: Dict[str, Any] = {}
    for l1_id in tax["l1_order"]:
        pool_l2_counts_nested[l1_id] = {}
        for e in l2_rankings_in_l1[l1_id]:
            pool_l2_counts_nested[l1_id][e["l2_id"]] = {
                "l2_name": e["l2_name"],
                "count": e["count"],
                "share_of_l1_in_pool": e["share_of_l1_in_pool"],
                "share_of_pool": e["share_of_pool"],
                "rank_in_l1": e["rank_in_l1"],
            }

    target_l2_count_expected_union = len(target_set)
    if smoke_mode:
        run_l2_ids = [x.strip() for x in args.smoke_l2_ids.split(",") if x.strip()]
        unknown_smoke = [x for x in run_l2_ids if x not in target_set]
        if unknown_smoke:
            raise ValueError(f"smoke l2 ids not in full target union: {unknown_smoke}")
    else:
        run_l2_ids = list(target_l2_ordered)

    # Pre-index positions of joined rows by l2_id.
    joined = joined.reset_index(drop=True)
    l2_to_positions: Dict[str, np.ndarray] = {
        str(k): np.asarray(grp, dtype=np.int64)
        for k, grp in joined.groupby("l2_id").indices.items()
    }
    timings["rankings_seconds"] = round(time.time() - t0, 3)

    # 3. Stratified sampling for analyzed target L2s.
    t0 = time.time()
    sampled_by_l2: Dict[str, pd.DataFrame] = {}
    sample_meta_by_l2: Dict[str, Dict[str, Any]] = {}
    for l2_id in run_l2_ids:
        positions = l2_to_positions[l2_id]
        l2_sub = joined.iloc[positions]
        sample_df, meta = sample_l2_stratified(
            l2_sub, l2_id, seed=int(args.seed), sample_cap=sample_cap,
            max_platform_share=max_platform_share,
        )
        sampled_by_l2[l2_id] = sample_df
        sample_meta_by_l2[l2_id] = meta
    timings["sampling_seconds"] = round(time.time() - t0, 3)

    # 4. Parallel clustering + phrase mining across L2s.
    t0 = time.time()
    worker_tasks = []
    for l2_id in run_l2_ids:
        sdf = sampled_by_l2[l2_id]
        worker_tasks.append({
            "l2_id": l2_id,
            "cleaned_texts": sdf["cleaned_text"].tolist(),
            "seed": int(args.seed),
            "max_issues": int(args.max_issues),
            "minor_merge_cosine_distance_threshold": float(args.minor_merge_threshold),
        })
    worker_results: Dict[str, Dict[str, Any]] = {}
    with ProcessPoolExecutor(max_workers=workers) as ex:
        futures = {ex.submit(cluster_and_mine_l2_worker, t): t["l2_id"] for t in worker_tasks}
        # Collect in submission order for deterministic behavior and clean logs.
        for fut, l2_id in futures.items():
            res = fut.result()
            worker_results[l2_id] = res
            print(
                f"[worker-done] {l2_id} sample_n={len(sampled_by_l2[l2_id])} "
                f"k={res['chosen_k']} sil={res['silhouette']:.4f} "
                f"issues={len(res['selected_clusters'])}",
                flush=True,
            )
    timings["clustering_and_mining_seconds"] = round(time.time() - t0, 3)

    # 5. Main-process independent recomputation of all support numbers, excerpts, QA.
    t0 = time.time()
    generated_at = dt.datetime.now(dt.timezone.utc).isoformat()
    by_l2_public: Dict[str, Any] = {}
    by_l2_controlled: Dict[str, Any] = {}
    member_lists_by_l2: Dict[str, List[List[int]]] = {}
    sample_texts_by_l2: Dict[str, List[str]] = {}
    sample_pids_by_l2: Dict[str, List[str]] = {}
    worker_support_mismatches = 0

    per_l2_verification: Dict[str, Any] = {}
    l2_qa_notes: Dict[str, List[str]] = {}

    for l2_id in run_l2_ids:
        l1_id = tax["l2_to_l1"][l2_id]
        sdf = sampled_by_l2[l2_id]
        s_meta = sample_meta_by_l2[l2_id]
        w = worker_results[l2_id]
        texts = sdf["cleaned_text"].tolist()
        pids = sdf["pid"].tolist()
        sample_texts_by_l2[l2_id] = texts
        sample_pids_by_l2[l2_id] = pids
        sample_n = len(texts)

        concrete_public: List[Dict[str, Any]] = []
        concrete_trace: List[Dict[str, Any]] = []
        member_lists: List[List[int]] = []
        notes: List[str] = []

        for ci, sc in enumerate(w["selected_clusters"], start=1):
            members = [int(i) for i in sc["member_local_indices"]]
            dists = [float(d) for d in sc["member_distances"]]
            phrase = sc["phrase"]
            keyphrases = list(sc["keyphrases"])
            cluster_doc_n = len(members)

            rec_cluster_n = sum(1 for i in members if phrase in texts[i])
            rec_l2_n = sum(1 for t in texts if phrase in t)
            cm = sc.get("candidate_meta") or {}
            if cm:
                if int(cm.get("in_cluster_df", rec_cluster_n)) != rec_cluster_n:
                    worker_support_mismatches += 1
                if int(cm.get("in_l2_sample_n", rec_l2_n)) != rec_l2_n:
                    worker_support_mismatches += 1

            issue_public = {
                "cluster_index": ci,
                "phrase": phrase,
                "keyphrases": keyphrases,
                "support_in_cluster_n": int(rec_cluster_n),
                "support_in_cluster_share": r8(rec_cluster_n / cluster_doc_n),
                "support_in_sample_n": int(cluster_doc_n),
                "support_in_sample_share": r8(cluster_doc_n / sample_n),
                "support_in_l2_sample_n": int(rec_l2_n),
                "support_in_l2_sample_share": r8(rec_l2_n / sample_n),
            }
            concrete_public.append(issue_public)
            member_lists.append(members)

            ex_list = core.make_cluster_excerpts(
                cleaned_texts=texts,
                member_indices=members,
                member_distances=dists,
                phrase=phrase,
                max_excerpts=2,
                max_chars=80,
            )
            trace_excerpts = []
            for ex in ex_list:
                li = int(ex["sample_local_index"])
                trace_excerpts.append({
                    "pid": pids[li],
                    "excerpt_masked": ex["excerpt_masked"],
                    "source_scope": CONTROLLED_SOURCE_SCOPE,
                    "sample_local_index": li,
                    "centroid_cosine_distance": ex["centroid_cosine_distance"],
                    "pii_scan_hits_by_type": ex["pii_scan_hits_by_type"],
                })
            issue_trace = copy.deepcopy(issue_public)
            issue_trace["evidence_excerpts"] = trace_excerpts
            concrete_trace.append(issue_trace)

            if sc["selection_flags"].get("primary_support_gate_relaxed"):
                notes.append("primary_support_gate_relaxed")
            if sc["selection_flags"].get("primary_redundancy_gate_relaxed"):
                notes.append("primary_redundancy_gate_relaxed")

        other_unclustered_n = int(sample_n - sum(i["support_in_sample_n"] for i in concrete_public))
        other_unclustered_share = float(other_unclustered_n / sample_n) if sample_n else 0.0

        pool_l1_denom = int(pool_l1_counts[l1_id]["count"])
        silhouette_val = float(w["silhouette"])
        low_sil = bool(silhouette_val < 0.15)
        if low_sil:
            notes.append("low_silhouette_cautious_interpretation")
        if w["k_selection_note"] != "best_silhouette_4_8_min_size_ok":
            notes.append(w["k_selection_note"])
        if s_meta["platform_cap_relaxed"]:
            notes.append("platform_cap_relaxed_for_feasibility")
        if sample_n < sample_cap:
            notes.append("sample_n_below_target_cap_due_to_pool_size")
        if w["promoted_largest_fallback"]:
            notes.append("promoted_largest_cluster_fallback")
        if w["unmerged_minor_other_n"] > 0:
            notes.append("some_minor_clusters_grouped_into_other")

        # Keep notes unique, short strings (all <60 chars).
        notes_clean = sorted(set(str(n)[:55] for n in notes))

        public_entry = {
            "l2_id": l2_id,
            "l2_name": tax["l2_names"][l2_id],
            "l1_id": l1_id,
            "l1_name": tax["l1_names"][l1_id],
            "pool_l2_count": int(s_meta["pool_l2_count"]),
            "pool_l1_denominator": pool_l1_denom,
            "share_of_l1_in_pool": r8(s_meta["pool_l2_count"] / pool_l1_denom) if pool_l1_denom else 0.0,
            "share_of_pool": r8(s_meta["pool_l2_count"] / pool_total_denominator) if pool_total_denominator else 0.0,
            "pool_n": int(s_meta["pool_n"]),
            "sample_n": int(s_meta["sample_n"]),
            "n_platforms": int(s_meta["n_platforms"]),
            "n_cities": int(s_meta["n_cities"]),
            "top_platform_key": s_meta["top_platform_key"],
            "top_platform_sample_share": r8(s_meta["top_platform_sample_share"]),
            "top_platform_pool_key": s_meta["top_platform_pool_key"],
            "top_platform_pool_share": r8(s_meta["top_platform_pool_share"]),
            "platform_cap_configured_share": float(s_meta["platform_cap_configured_share"]),
            "platform_cap_relaxed": bool(s_meta["platform_cap_relaxed"]),
            "excluded_date_anomaly_n": int(s_meta["excluded_date_anomaly_n"]),
            "excluded_empty_text_n": int(s_meta["excluded_empty_text_n"]),
            "pool_clean_dropped_lt10_n": int(s_meta["pool_clean_dropped_lt10_n"]),
            "sample_clean_dropped_lt10_n": int(s_meta["sample_clean_dropped_lt10_n"]),
            "clean_dropped_lt10_n": int(s_meta["clean_dropped_lt10_n"]),
            "year_distribution": s_meta["year_distribution"],
            "date_min": s_meta["date_min"],
            "date_max": s_meta["date_max"],
            "chosen_k": int(w["chosen_k"]),
            "chosen_n_clusters_observed": int(w["chosen_n_clusters_observed"]),
            "silhouette": r8(w["silhouette"]),
            "silhouette_by_k": {k: r8(v) for k, v in w["silhouette_by_k"].items()},
            "k_selection_note": w["k_selection_note"],
            "tfidf_vocab_size": int(w["tfidf_vocab_size"]),
            "min_df_used": int(w["min_df_used"]),
            "svd_components_actual": int(w["svd_components_actual"]),
            "minor_merged_into_major_doc_n": int(w["minor_merged_into_major_doc_n"]),
            "n_major_clusters_after_minor_merge": int(w["n_major_clusters_after_minor_merge"]),
            "unmerged_minor_other_n": int(w["unmerged_minor_other_n"]),
            "unselected_major_doc_n": int(w["unselected_major_doc_n"]),
            "selected_cluster_count": len(concrete_public),
            "other_unclustered_n": other_unclustered_n,
            "other_unclustered_share_of_sample": r8(other_unclustered_share),
            "other_unclustered_note": "含未合并小簇及未展示主簇文档，保证占比和为1",
            "support_share_note": SUPPORT_SHARE_LABEL,
            "low_silhouette_flag": low_sil,
            "concrete_issues": concrete_public,
            "l2_qa_notes": notes_clean,
        }
        trace_entry = copy.deepcopy(public_entry)
        trace_entry["concrete_issues"] = concrete_trace

        by_l2_public[l2_id] = public_entry
        by_l2_controlled[l2_id] = trace_entry
        member_lists_by_l2[l2_id] = member_lists
        l2_qa_notes[l2_id] = notes_clean
        per_l2_verification[l2_id] = core.verify_l2_issue_support_and_shares(
            public_entry, member_lists, texts
        )

    # -----------------------------------------------------------------------
    # Global computed QA checks
    # -----------------------------------------------------------------------
    analyzed_l1s = sorted({tax["l2_to_l1"][l2_id] for l2_id in run_l2_ids})
    l1_covered_n = len(analyzed_l1s)
    l1_covered_18_of_18 = (l1_covered_n == 18)

    all_l2_in_rankings = sorted(
        e["l2_id"] for entries in l2_rankings_in_l1.values() for e in entries
    )
    all_l2_in_pool_l2_counts = sorted(
        l2_id for d in pool_l2_counts_nested.values() for l2_id in d
    )
    all_158_l2_covered_in_rankings = (
        len(all_l2_in_rankings) == tax["l2_count"]
        and len(set(all_l2_in_rankings)) == tax["l2_count"]
        and set(all_l2_in_rankings) == set(tax["l2_names"].keys())
    )
    all_158_l2_in_pool_l2_counts = (
        len(all_l2_in_pool_l2_counts) == tax["l2_count"]
        and set(all_l2_in_pool_l2_counts) == set(tax["l2_names"].keys())
    )
    all_l2_shares_consistent = True
    for l1_id, entries in l2_rankings_in_l1.items():
        s_l1 = sum(e["share_of_l1_in_pool"] for e in entries)
        c_sum = sum(e["count"] for e in entries)
        # Shares are rounded to 8 decimals; sum-of-rounded-shares tolerance 1e-6.
        if abs(s_l1 - 1.0) > 1e-6 and pool_l1_counts[l1_id]["count"] > 0:
            all_l2_shares_consistent = False
        if c_sum != pool_l1_counts[l1_id]["count"]:
            all_l2_shares_consistent = False

    # Target selection exactness vs independent recomputation from rankings.
    independent_target_set = set()
    for l1_id, entries in l2_rankings_in_l1.items():
        for e in sorted(entries, key=lambda x: (-x["count"], x["l2_id"]))[: min(3, len(entries))]:
            independent_target_set.add(e["l2_id"])
    target_union_matches_rankings = (independent_target_set == set(target_l2_ordered))
    analyzed_all_target_l2s_pass = (
        set(run_l2_ids) == set(target_l2_ordered) and len(run_l2_ids) == target_l2_count_expected_union
    )

    # Aggregate per-L2 verification booleans (computed, not hardcoded).
    ver_keys_all = [
        "sample_n_matches_texts",
        "cluster_membership_disjoint_and_complete_with_other_pass",
        "phrase_substring_verification_pass",
        "primary_min_two_cluster_docs_pass",
        "all_phrases_nonempty_pass",
        "all_phrases_unique_per_l2_pass",
        "all_phrases_length_3_to_12_pass",
        "all_keyphrases_verified_pass",
        "support_reconciliation_pass",
        "cluster_shares_plus_other_sum_to_one_pass",
    ]
    agg_verification = {
        k: all(bool(per_l2_verification[l2][k]) for l2 in run_l2_ids)
        for k in ver_keys_all
    }
    max_share_sum_abs_error = max(
        float(per_l2_verification[l2]["max_share_sum_abs_error"]) for l2 in run_l2_ids
    )

    # Date / clean-length / platform cap checks on realized sample metadata.
    date_eligibility_pass = True
    sample_min_clean_len_overall = 999999
    platform_cap_pass = True
    platform_cap_relaxed_l2s = []
    for l2_id in run_l2_ids:
        m = sample_meta_by_l2[l2_id]
        if not (
            m["date_min"] is not None
            and m["date_max"] is not None
            and m["date_min"] >= DATE_MIN_ALLOWED
            and m["date_max"] <= DATE_MAX_ALLOWED
            and sum(m["year_distribution"].values()) == m["sample_n"]
        ):
            date_eligibility_pass = False
        # Exact target sample rule check: sample_n == min(cap, pool_n) when clean pool sufficient.
        expected_draw = min(sample_cap, m["pool_n"])
        if m["sample_n"] != expected_draw and not m["insufficient_clean_candidates"]:
            date_eligibility_pass = False
        sample_min_clean_len_overall = min(sample_min_clean_len_overall, int(m["sample_clean_min_len"]))
        if m["sample_clean_min_len"] < 10:
            date_eligibility_pass = False
        if (not m["platform_cap_relaxed"]) and (m["top_platform_sample_share"] > max_platform_share + 1e-12):
            platform_cap_pass = False
        if m["platform_cap_relaxed"]:
            platform_cap_relaxed_l2s.append(l2_id)

    # Trace excerpt verification (source membership, phrase containment, length, PII).
    pii_canary = core.run_pii_canary_tests()
    excerpt_count = 0
    excerpts_two_per_issue = True
    excerpts_pii_residual_hits_total = 0
    excerpt_max_len_chars = 0
    excerpt_min_len_chars = 10**9
    excerpt_contains_phrase_pass = True
    excerpt_source_membership_verified_pass = True
    excerpt_no_ellipsis_pass = True
    controlled_access_level_present = True
    controlled_excerpt_blobs: List[str] = []

    for l2_id in run_l2_ids:
        texts = sample_texts_by_l2[l2_id]
        pids = sample_pids_by_l2[l2_id]
        for idx_i, issue in enumerate(by_l2_controlled[l2_id]["concrete_issues"]):
            exs = issue.get("evidence_excerpts", [])
            excerpt_count += len(exs)
            if len(exs) != 2:
                excerpts_two_per_issue = False
            members = member_lists_by_l2[l2_id][idx_i]
            phrase = issue["phrase"]
            for ex in exs:
                s = ex["excerpt_masked"]
                controlled_excerpt_blobs.append(s)
                excerpt_max_len_chars = max(excerpt_max_len_chars, len(s))
                excerpt_min_len_chars = min(excerpt_min_len_chars, len(s))
                if pii_total := core.pii_total_hits(core.scan_pii(s)):
                    excerpts_pii_residual_hits_total += pii_total
                if phrase not in s:
                    excerpt_contains_phrase_pass = False
                if "..." in s:
                    excerpt_no_ellipsis_pass = False
                li = ex.get("sample_local_index")
                if (
                    not isinstance(li, int)
                    or li not in members
                    or not (0 <= li < len(texts))
                    or pids[li] != ex.get("pid")
                    or s not in texts[li]
                    or ex.get("source_scope") != CONTROLLED_SOURCE_SCOPE
                ):
                    excerpt_source_membership_verified_pass = False

    # Controlled access level is top-level (set below before re-verifying).
    trace_obj = {
        "schema": "rads-phase9-semantic-evidence-trace-controlled-v1",
        "access_level": CONTROLLED_ACCESS_LEVEL,
        "generated_at": generated_at,
        "taxonomy_version": tax["taxonomy_version"],
        "label_version": label_version_value,
        "label_pool_scope": "1.99M去重标注候选池（13分片全量1:1连接v3标签）",
        "privacy_note": "仅限离线受控研究审计，禁止公网发布或提交Git",
        "sampling_policy_ref": {
            "seed": int(args.seed),
            "sample_cap": sample_cap,
            "support_share_note": SUPPORT_SHARE_LABEL,
        },
        "by_l2": by_l2_controlled,
    }
    controlled_access_level_present = (
        trace_obj["access_level"] == CONTROLLED_ACCESS_LEVEL
    )
    if excerpt_min_len_chars == 10**9:
        excerpt_min_len_chars = 0

    # Public JSON leak checks (serialized with ensure_ascii=False).
    public_obj = {
        "schema": "rads-phase9-semantic-evidence-public-v1",
        "generated_at": generated_at,
        "taxonomy_version": tax["taxonomy_version"],
        "label_version": label_version_value,
        "label_pool_scope": "1.99M去重标注候选池（13分片全量1:1连接v3标签）",
        "label_pool_scope_note": "候选池去重标注口径，勿与全量发布analytics分母混用",
        "sampling_policy": {
            "seed": int(args.seed),
            "sample_target_cap": sample_cap,
            "sample_n_rule": "min(400, pool_n)" if sample_cap == 400 else f"smoke_min({sample_cap}, pool_n)",
            "max_platform_share": max_platform_share,
            "platform_allocation_method": "sqrt_count_waterfill_cap",
            "year_balance_method": "sqrt_year_count_within_platform",
            "date_min_allowed": DATE_MIN_ALLOWED,
            "date_max_allowed": DATE_MAX_ALLOWED,
            "clean_min_chars": 10,
            "support_share_note": SUPPORT_SHARE_LABEL,
            "platform_pool_share_note": "top_platform_pool_share为步骤2合格池分母",
        },
        "method_metadata": {
            "tfidf_analyzer": "char",
            "tfidf_ngram_range": [2, 4],
            "tfidf_min_df": 2,
            "tfidf_sublinear_tf": True,
            "tfidf_max_features_per_l2": 30000,
            "svd_max_components": 40,
            "k_search_range_primary": [4, 8],
            "k_fallback_range_note": "同质或小簇偏斜时允许k=3..6并记录说明",
            "kmeans_n_init": 5,
            "major_cluster_min_rule": "max(8, 0.03*sample_n)",
            "minor_merge_cosine_distance_threshold": float(args.minor_merge_threshold),
            "max_issues_per_l2": int(args.max_issues),
            "phrase_min_len": 3,
            "phrase_max_len": 12,
            "share_round_decimals": 8,
            "phrase_selection_note": "C值+c-TF-IDF+簇间提升度+词边界归一，主短语互不包含",
            "blocklist_policy_note": core.BLOCKLIST_POLICY_NOTE,
            "generic_blocklist_exact_size": len(core.GENERIC_BLOCKLIST),
            "process_pool_max_workers": workers,
            "cpu_only_no_external_api": True,
            "keyphrases_definition_note": "同簇其他相关抽取短语（不含主短语）",
        },
        "label_join": {
            "pool_files_n": len(pool_files),
            "pool_rows_total": pool_rows_total,
            "pool_pid_unique_n": pool_pid_unique_n,
            "labels_rows_total": labels_rows_total,
            "labels_pid_unique_n": labels_pid_unique_n,
            "labels_v3_status_ok_n": int(labels_v3_status_ok_n),
            "labels_v3_ok_nonnull_l2_n": labels_v3_ok_nonnull_l2_n,
            "labels_ok_pid_unique_n": labels_ok_pid_unique_n,
            "pool_pids_matched_to_labels_n": pool_pids_matched_to_labels_n,
            "labels_pids_matched_to_pool_n": labels_pids_matched_to_pool_n,
            "joined_rows_1to1_n": joined_rows_1to1_n,
            "join_cardinality": "1:1",
            "label_version_ok_counts": label_versions_ok,
            "label_version_all_rows_counts": labels_label_version_all_counts,
            "label_l1_mismatch_rows": label_l1_mismatch_rows,
            "label_l2_name_mismatch_rows": label_l2_name_mismatch_rows,
            "unmapped_l2_rows": unmapped_l2_rows,
            "cleaned_pool_cache_hit": bool(cache_hit),
        },
        "pool_l1_counts": pool_l1_counts,
        "pool_l2_counts": pool_l2_counts_nested,
        "l2_rankings_in_l1": l2_rankings_in_l1,
        "target_selection": {
            "top_n_per_l1": 3,
            "target_l2_count": target_l2_count_expected_union,
            "target_l2_ids_by_l1": target_by_l1,
            "analyzed_l2_count": len(run_l2_ids),
            "analyzed_l2_ids": list(run_l2_ids),
            "smoke_mode": bool(smoke_mode),
            "target_l2_note": "各L1池内计数前3（不足3取全部）并集去重",
        },
        "by_l2": by_l2_public,
    }

    public_json_str = json.dumps(public_obj, ensure_ascii=False, indent=2)
    public_strings, public_keys = core.walk_public_strings_and_keys(public_obj)
    public_forbidden_keys = {"pid", "pids", "evidence_excerpts", "excerpt_masked", "excerpt"}
    public_forbidden_key_hits = sum(1 for _, k in public_keys if k in public_forbidden_keys)
    public_strings_over_60_all = sum(1 for _, s in public_strings if len(s) > 60)
    public_strings_over_60_non_exempt = sum(
        1 for p, s in public_strings
        if len(s) > 60 and not any(tag in p for tag in ("note", "name", "id", "l1_", "l2_"))
    )
    long_public_strings_preview = [
        {"path": p, "len": len(s)} for p, s in public_strings if len(s) > 60
    ][:10]

    sample_texts_ge20 = [
        t for l2_id in run_l2_ids for t in sample_texts_by_l2[l2_id] if len(t) >= 20
    ]
    public_verbatim_resident_leak_hits = sum(1 for t in sample_texts_ge20 if t in public_json_str)
    public_excerpt_leak_hits = sum(1 for s in controlled_excerpt_blobs if len(s) >= 20 and s in public_json_str)
    public_pii_scan = core.scan_pii(public_json_str)
    public_pii_scan_total = core.pii_total_hits(public_pii_scan)

    # Silhouette summary for cautious report phrasing.
    sil_values = [float(by_l2_public[l2]["silhouette"]) for l2 in run_l2_ids]
    low_silhouette_l2s = [
        {
            "l2_id": l2,
            "l2_name": by_l2_public[l2]["l2_name"],
            "silhouette": float(by_l2_public[l2]["silhouette"]),
            "chosen_k": int(by_l2_public[l2]["chosen_k"]),
        }
        for l2 in run_l2_ids if by_l2_public[l2]["low_silhouette_flag"]
    ]
    low_silhouette_l2s.sort(key=lambda d: d["silhouette"])

    join_cardinality_1to1_pass = bool(
        joined_rows_1to1_n == pool_pids_matched_to_labels_n
        and pool_pid_unique_n == pool_rows_total
        and labels_ok_pid_unique_n == labels_v3_ok_nonnull_l2_n
    )

    l1_coverage_requirement_pass = (
        bool(l1_covered_18_of_18) if not smoke_mode else bool(
            set(analyzed_l1s) == {tax["l2_to_l1"][l2] for l2 in run_l2_ids} and len(run_l2_ids) == 3
        )
    )
    required_check_flags = {
        "l1_coverage_requirement_pass": l1_coverage_requirement_pass,
        "analyzed_target_l2s_pass": bool(analyzed_all_target_l2s_pass) if not smoke_mode else bool(len(run_l2_ids) == 3),
        "target_union_matches_rankings": bool(target_union_matches_rankings),
        "all_158_l2_covered_in_rankings": bool(all_158_l2_covered_in_rankings),
        "all_158_l2_in_pool_l2_counts": bool(all_158_l2_in_pool_l2_counts),
        "all_l2_shares_and_denominators_consistent": bool(all_l2_shares_consistent),
        "all_phrases_nonempty_pass": bool(agg_verification["all_phrases_nonempty_pass"]),
        "all_phrases_unique_per_l2_pass": bool(agg_verification["all_phrases_unique_per_l2_pass"]),
        "all_phrases_length_3_to_12_pass": bool(agg_verification["all_phrases_length_3_to_12_pass"]),
        "phrase_substring_verification_pass": bool(agg_verification["phrase_substring_verification_pass"]),
        "primary_min_two_cluster_docs_pass": bool(agg_verification["primary_min_two_cluster_docs_pass"]),
        "all_keyphrases_verified_pass": bool(agg_verification["all_keyphrases_verified_pass"]),
        "support_reconciliation_pass": bool(agg_verification["support_reconciliation_pass"]),
        "worker_support_claims_match_main_recount_pass": bool(worker_support_mismatches == 0),
        "cluster_shares_plus_other_sum_to_one_pass": bool(agg_verification["cluster_shares_plus_other_sum_to_one_pass"]),
        "cluster_membership_disjoint_and_complete_with_other_pass": bool(
            agg_verification["cluster_membership_disjoint_and_complete_with_other_pass"]
        ),
        "sample_n_matches_texts": bool(agg_verification["sample_n_matches_texts"]),
        "date_and_clean_length_eligibility_pass": bool(date_eligibility_pass),
        "platform_cap_pass": bool(platform_cap_pass),
        "join_cardinality_1to1_pass": bool(join_cardinality_1to1_pass),
        "taxonomy_parent_and_names_consistent": bool(
            unmapped_l2_rows == 0 and label_l1_mismatch_rows == 0 and label_l2_name_mismatch_rows == 0
        ),
        "pii_canary_pass": bool(pii_canary["pass"]),
        "excerpts_pii_zero_residual_pass": bool(excerpts_pii_residual_hits_total == 0),
        "excerpts_length_le_80_and_90_pass": bool(0 < excerpt_max_len_chars <= 80 and excerpt_max_len_chars <= 90),
        "excerpts_two_per_cluster_pass": bool(excerpts_two_per_issue),
        "excerpt_contains_phrase_pass": bool(excerpt_contains_phrase_pass),
        "excerpt_source_membership_verified_pass": bool(excerpt_source_membership_verified_pass),
        "excerpt_no_ellipsis_pass": bool(excerpt_no_ellipsis_pass),
        "controlled_access_level_pass": bool(controlled_access_level_present),
        "public_no_forbidden_excerpt_or_pid_keys_pass": bool(public_forbidden_key_hits == 0),
        "public_no_string_over_60_pass": bool(public_strings_over_60_all == 0),
        "public_strings_over_60_non_exempt_zero_pass": bool(public_strings_over_60_non_exempt == 0),
        "public_verbatim_resident_leak_zero_pass": bool(public_verbatim_resident_leak_hits == 0),
        "public_excerpt_leak_zero_pass": bool(public_excerpt_leak_hits == 0),
        "public_pii_scan_zero_pass": bool(public_pii_scan_total == 0),
    }

    timings["qa_and_assembly_seconds"] = round(time.time() - t0, 3)
    runtime_seconds = round(time.time() - t_start, 3)

    qa_obj = {
        "schema": "rads-phase9-semantic-qa-summary-v1",
        "generated_at": dt.datetime.now(dt.timezone.utc).isoformat(),
        "smoke_mode": bool(smoke_mode),
        "out_dir": args.out_dir,
        "runtime_seconds": runtime_seconds,
        "timings_seconds": timings,
        "seed": int(args.seed),
        "sample_cap": sample_cap,
        "process_pool_max_workers": workers,
        "l1_covered_n": l1_covered_n,
        "l1_covered_ids": analyzed_l1s,
        "l1_covered_18_of_18": bool(l1_covered_18_of_18),
        "target_l2_count": target_l2_count_expected_union,
        "analyzed_l2_count": len(run_l2_ids),
        "taxonomy_l2_total": tax["l2_count"],
        "required_check_flags": required_check_flags,
        "all_required_checks_pass": bool(all(required_check_flags.values())),
        "label_pool_join": public_obj["label_join"],
        "l2_pool_scope_totals": {
            "pool_total_denominator_for_share_of_pool": pool_total_denominator,
            "pool_l1_count_sum_check": int(sum(v["count"] for v in pool_l1_counts.values())),
            "pool_l2_count_sum_check": int(sum(
                e["count"] for entries in l2_rankings_in_l1.values() for e in entries
            )),
            "excluded_date_anomaly_n_over_target_analyzed_l2s": int(sum(
                sample_meta_by_l2[l2]["excluded_date_anomaly_n"] for l2 in run_l2_ids
            )),
            "sampled_total_n": int(sum(len(sample_texts_by_l2[l2]) for l2 in run_l2_ids)),
            "sample_clean_min_len_overall": int(sample_min_clean_len_overall),
        },
        "support_and_share_checks": {
            **agg_verification,
            "max_share_sum_abs_error_over_l2s": float(max_share_sum_abs_error),
            "rounded_share_sum_tolerance": 1e-6,
            "worker_support_vs_main_recount_mismatches": int(worker_support_mismatches),
            "per_l2_verification": per_l2_verification,
        },
        "platform_cap_relaxed_l2s": platform_cap_relaxed_l2s,
        "pii_checks": {
            "pii_canary_pass": bool(pii_canary["pass"]),
            "pii_canary_detail": pii_canary,
            "excerpt_count": int(excerpt_count),
            "excerpts_pii_residual_hits_total": int(excerpts_pii_residual_hits_total),
            "excerpt_max_len_chars": int(excerpt_max_len_chars),
            "excerpt_min_len_chars": int(excerpt_min_len_chars),
            "public_pii_scan_hits_by_type": public_pii_scan,
            "public_pii_scan_total_hits": int(public_pii_scan_total),
        },
        "public_leak_and_schema_checks": {
            "public_forbidden_key_hits": int(public_forbidden_key_hits),
            "public_strings_over_60_all": int(public_strings_over_60_all),
            "public_strings_over_60_non_exempt": int(public_strings_over_60_non_exempt),
            "long_public_strings_preview": long_public_strings_preview,
            "public_strings_total_checked": len(public_strings),
            "public_verbatim_leak_check_n_sampled_texts_ge20": len(sample_texts_ge20),
            "public_verbatim_resident_leak_hits": int(public_verbatim_resident_leak_hits),
            "public_excerpt_leak_hits": int(public_excerpt_leak_hits),
            "public_excerpts_present_count": 0 if public_forbidden_key_hits == 0 else public_forbidden_key_hits,
            "contains_evidence_excerpts_substring_in_public_json": ("evidence_excerpts" in public_json_str),
        },
        "clustering_diagnostics": {
            "low_silhouette_threshold": 0.15,
            "low_silhouette_count": len(low_silhouette_l2s),
            "low_silhouette_l2s": low_silhouette_l2s,
            "min_silhouette": float(min(sil_values)) if sil_values else None,
            "median_silhouette": float(np.median(sil_values)) if sil_values else None,
            "max_silhouette": float(max(sil_values)) if sil_values else None,
            "l2_qa_notes": l2_qa_notes,
            "per_l2_cluster_summary": {
                l2: {
                    "l2_name": by_l2_public[l2]["l2_name"],
                    "sample_n": by_l2_public[l2]["sample_n"],
                    "chosen_k": by_l2_public[l2]["chosen_k"],
                    "silhouette": by_l2_public[l2]["silhouette"],
                    "k_selection_note": by_l2_public[l2]["k_selection_note"],
                    "k_metrics": worker_results[l2]["k_metrics"],
                    "n_major_clusters_after_minor_merge": by_l2_public[l2]["n_major_clusters_after_minor_merge"],
                    "unmerged_minor_other_n": by_l2_public[l2]["unmerged_minor_other_n"],
                    "unselected_major_doc_n": by_l2_public[l2]["unselected_major_doc_n"],
                    "other_unclustered_share_of_sample": by_l2_public[l2]["other_unclustered_share_of_sample"],
                }
                for l2 in run_l2_ids
            },
        },
        "sampling_details_by_l2": {
            l2: {
                k: sample_meta_by_l2[l2][k]
                for k in (
                    "pool_l2_count", "pool_n", "sample_n", "target_sample_n",
                    "clean_eligible_pool_n", "excluded_date_anomaly_n", "excluded_empty_text_n",
                    "pool_clean_dropped_lt10_n", "sample_clean_dropped_lt10_n",
                    "n_platforms", "n_cities", "top_platform_key",
                    "top_platform_sample_share", "top_platform_pool_share",
                    "platform_cap_relaxed", "platform_cap_effective_count",
                    "platform_cap_desired_count", "date_min", "date_max",
                )
            }
            for l2 in run_l2_ids
        },
        "notes_scope": {
            "support_share_definition": SUPPORT_SHARE_LABEL,
            "population_percentage_caveat_note": "样本簇占比非全国总体占比，受分层抽样设计约束",
            "controlled_file_rule_note": "含pid与<=80字脱敏摘录，仅限受控审计，禁止公网或Git",
        },
    }

    smoke_qa_path = "/root/autodl-tmp/rads/outputs/phase90_semantic_smoke/SEMANTIC_QA_SUMMARY_V1.json"
    smoke_precheck = {"smoke_qa_file_found": bool(os.path.exists(smoke_qa_path))}
    if os.path.exists(smoke_qa_path):
        try:
            with open(smoke_qa_path, "r", encoding="utf-8") as f:
                sq = json.load(f)
            smoke_precheck.update({
                "smoke_mode": bool(sq.get("smoke_mode")),
                "smoke_sample_cap": sq.get("sample_cap"),
                "smoke_analyzed_l2_count": sq.get("analyzed_l2_count"),
                "smoke_all_required_checks_pass": bool(sq.get("all_required_checks_pass")),
                "smoke_phrase_substring_verification_pass": bool(
                    sq.get("required_check_flags", {}).get("phrase_substring_verification_pass")
                ),
                "smoke_support_reconciliation_pass": bool(
                    sq.get("required_check_flags", {}).get("support_reconciliation_pass")
                ),
                "smoke_pii_canary_pass": bool(sq.get("pii_checks", {}).get("pii_canary_pass")),
            })
        except Exception as e:
            smoke_precheck["smoke_qa_read_error"] = str(type(e).__name__)
    qa_obj["smoke_precheck"] = smoke_precheck

    public_path = os.path.join(args.out_dir, "SEMANTIC_EVIDENCE_PUBLIC_V1.json")
    trace_path = os.path.join(args.out_dir, "SEMANTIC_EVIDENCE_TRACE_CONTROLLED_V1.json")
    qa_path = os.path.join(args.out_dir, "SEMANTIC_QA_SUMMARY_V1.json")

    atomic_write_json(public_obj, public_path)
    atomic_write_json(trace_obj, trace_path)
    atomic_write_json(qa_obj, qa_path)

    # Confirm public file on disk contains no excerpts/pids and matches leak checks.
    with open(public_path, "r", encoding="utf-8") as f:
        disk_public_text = f.read()
    disk_public_forbidden_absent = (
        "evidence_excerpts" not in disk_public_text
        and "excerpt_masked" not in disk_public_text
        and CONTROLLED_ACCESS_LEVEL not in disk_public_text
    )
    if not disk_public_forbidden_absent:
        raise AssertionError("public JSON on disk contains forbidden trace markers")

    # Concise console summary (phrases and metrics ONLY; never resident excerpts).
    summary_print = {
        "smoke_mode": smoke_mode,
        "out_dir": args.out_dir,
        "pool_rows_total": pool_rows_total,
        "labels_v3_ok_nonnull_l2_n": labels_v3_ok_nonnull_l2_n,
        "joined_rows_1to1_n": joined_rows_1to1_n,
        "label_version": label_version_value,
        "taxonomy_version": tax["taxonomy_version"],
        "target_l2_count": target_l2_count_expected_union,
        "analyzed_l2_count": len(run_l2_ids),
        "runtime_seconds": runtime_seconds,
        "timings_seconds": timings,
        "all_required_checks_pass": qa_obj["all_required_checks_pass"],
        "required_check_flags": required_check_flags,
        "excerpts_pii_residual_hits_total": excerpts_pii_residual_hits_total,
        "pii_canary_pass": pii_canary["pass"],
        "low_silhouette_l2s": low_silhouette_l2s,
        "output_files": {
            os.path.basename(p): {"bytes": os.path.getsize(p), "sha256": sha256_file(p)}
            for p in (public_path, trace_path, qa_path)
        },
        "sample_phrases_preview": {
            l2: {
                "l2_name": by_l2_public[l2]["l2_name"],
                "silhouette": round(by_l2_public[l2]["silhouette"], 4),
                "top_platform_sample_share": round(by_l2_public[l2]["top_platform_sample_share"], 4),
                "top_platform_pool_share": round(by_l2_public[l2]["top_platform_pool_share"], 4),
                "phrases": [
                    {
                        "phrase": i["phrase"],
                        "cluster_share_pct": round(100.0 * i["support_in_sample_share"], 2),
                        "l2_sample_phrase_share_pct": round(100.0 * i["support_in_l2_sample_share"], 2),
                    }
                    for i in by_l2_public[l2]["concrete_issues"]
                ],
            }
            for l2 in run_l2_ids
        },
    }
    print("PHASE90_SEMANTIC_RUN_SUMMARY_JSON_BEGIN")
    print(json.dumps(summary_print, ensure_ascii=False, indent=2))
    print("PHASE90_SEMANTIC_RUN_SUMMARY_JSON_END")
    return 0 if qa_obj["all_required_checks_pass"] else 2


if __name__ == "__main__":
    sys.exit(main())
