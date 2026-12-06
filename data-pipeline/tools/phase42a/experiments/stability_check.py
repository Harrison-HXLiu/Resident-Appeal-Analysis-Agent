# -*- coding: utf-8 -*-
"""A5.2 observational business-stability check: V2 vs selected D+ candidate."""
import argparse
import json
import os
import sys
from collections import Counter

import numpy as np
import polars as pl
import torch
import torch.nn.functional as F
from scipy.stats import spearmanr
from transformers import AutoTokenizer

import sys as _sys
import pathlib as _pl

for _p in _pl.Path(__file__).resolve().parents:
    if (_p / "legacy_paths.py").exists():
        _sys.path.insert(0, str(_p))
        break

from legacy_paths import project_root  # noqa: E402

ROOT = str(project_root())
WD = os.path.join(ROOT, "02_ACTIVE", "phase41_semantic_quality")
B = os.path.join(ROOT, "02_ACTIVE", "phase42_model_freeze")
OUT = os.path.join(B, "experiments")
OVERLAY = os.path.join(ROOT, "_phase26_recovery_v2", "overlay", "rads_phase2_overlay_v2")
FACTS = os.path.join(WD, "gate7", "research_message_facts_v2.parquet")
MAC = os.path.join(ROOT, "_phase4_semantic_delivery", "model_cache", "hfl--chinese-macbert-base")
CITIES = {"320500": "苏州市", "370200": "青岛市", "420600": "襄阳市",
          "341100": "滁州市", "460200": "三亚市"}
PER_CITY_QUARTER = 500
sys.path.insert(0, os.path.join(WD, "tools"))
import annotation_workbench as aw  # noqa: E402
from train_dplus import Net  # noqa: E402


def ht_ids(tok, text, max_len=320, head=192, tail=128):
    ids = tok(text or "", add_special_tokens=False, truncation=False)["input_ids"]
    if len(ids) > max_len:
        ids = ids[:head] + ids[-tail:]
    ids = [tok.cls_token_id] + ids[:max_len - 2] + [tok.sep_token_id]
    mask = [1] * len(ids) + [0] * (max_len - len(ids))
    ids = ids + [tok.pad_token_id] * (max_len - len(ids))
    return torch.tensor(ids), torch.tensor(mask)


def jaccard(a, b, k=10):
    sa, sb = set(a[:k]), set(b[:k])
    return round(len(sa & sb) / max(1, len(sa | sb)), 4)


def shares(labels, universe):
    c = Counter(labels); n = max(1, len(labels))
    return {u: c.get(u, 0) / n for u in universe}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--tag", default="Dplus_base")
    args = ap.parse_args()
    f = pl.scan_parquet(FACTS)
    base = f.filter(pl.col("city_code_official").is_in(list(CITIES))
                    & (pl.col("data_quality_status") == "ok")
                    & pl.col("quarter").is_not_null())
    qcount = base.group_by(["city_code_official", "quarter"]).len().collect()
    picks = []
    for code in CITIES:
        sub = qcount.filter(pl.col("city_code_official") == code).sort("quarter", descending=True)
        qs = [r["quarter"] for r in sub.to_dicts() if r["len"] >= 200][:2]
        picks.extend((code, q) for q in qs)
    sampled = []
    for code, q in picks:
        sub = base.filter((pl.col("city_code_official") == code) & (pl.col("quarter") == q)) \
            .select(["message_id", "city_code_official", "quarter", "topic_l1_id", "topic_l2_id",
                     "model_confidence"]).collect()
        sub = sub.with_columns(pl.col("message_id").hash(seed=42).alias("_h")) \
            .sort("_h").head(PER_CITY_QUARTER).drop("_h")
        sampled.append(sub)
    sample = pl.concat(sampled)
    ids = set(sample["message_id"].to_list())
    texts = {}
    for part in sorted(os.listdir(OVERLAY)):
        if not part.endswith(".parquet"):
            continue
        t = pl.read_parquet(os.path.join(OVERLAY, part),
                            columns=["message_id", "title_masked", "content_masked"])
        t = t.filter(pl.col("message_id").is_in(ids))
        for r in t.to_dicts():
            texts[r["message_id"]] = ((r["title_masked"] or "") + " " +
                                      (r["content_masked"] or "")).strip()
        if len(texts) == len(ids):
            break
    sample = sample.filter(pl.col("message_id").is_in(list(texts)))
    tr = pl.read_parquet(os.path.join(OUT, "dataset_train_plus.parquet"))
    l1s = sorted(set(tr["l1"].to_list())); l2s = sorted(set(tr["l2"].to_list()))
    m1 = {x: i for i, x in enumerate(l1s)}; m2 = {x: i for i, x in enumerate(l2s)}
    parent = {r["l2"]: r["l1"] for r in tr.select(["l1", "l2"]).unique().to_dicts()}
    children = {i: [] for i in m1.values()}
    for c, p in parent.items():
        children[m1[p]].append(m2[c])
    tok = AutoTokenizer.from_pretrained(MAC, local_files_only=True)
    net = Net(MAC, len(l1s), len(l2s)).cuda()
    net.load_state_dict(torch.load(os.path.join(OUT, f"model_{args.tag}.pt"),
                                   map_location="cuda"))
    net.eval()
    rows = sample.to_dicts()
    keep = []
    terms = json.load(open(os.path.join(B, "test_v3", "workbench", "private",
                                        "privacy_entity_terms.json"),
                           encoding="utf-8"))["approved_terms"]
    for r in rows:
        safe, _, res = aw.sanitize(texts[r["message_id"]], terms)
        if res or len(safe) < 10:
            continue
        r["text"] = safe
        keep.append(r)
    p1, p2, conf = [], [], []
    with torch.no_grad():
        for i in range(0, len(keep), 16):
            batch = keep[i:i + 16]
            a = torch.stack([ht_ids(tok, r["text"])[0] for r in batch]).cuda()
            m = torch.stack([ht_ids(tok, r["text"])[1] for r in batch]).cuda()
            with torch.cuda.amp.autocast():
                o1, o2 = net(a, m)
            q1 = o1.argmax(1); q2 = o2.clone()
            for j, pred in enumerate(q1.tolist()):
                mask = torch.full_like(q2[j], -1e4)
                if children.get(pred):
                    mask[children[pred]] = q2[j, children[pred]]
                q2[j] = mask
            p1.extend(q1.cpu().tolist()); p2.extend(q2.argmax(1).cpu().tolist())
            conf.extend(F.softmax(o1.float(), 1).max(1)[0].cpu().tolist())
    for r, a, b, c in zip(keep, p1, p2, conf):
        r["dp_l1"] = l1s[a]; r["dp_l2"] = l2s[b]; r["dp_conf"] = round(c, 4)
    data = pl.DataFrame(keep)
    tax_l1 = sorted(set(data["topic_l1_id"].to_list()) | set(data["dp_l1"].to_list()))
    tax_l2 = sorted(set(data["topic_l2_id"].to_list()) | set(data["dp_l2"].to_list()))
    national = f.filter(pl.col("data_quality_status") == "ok") \
        .group_by("topic_l1_id").len().collect()
    ntot = national["len"].sum()
    nat_share = {r["topic_l1_id"]: r["len"] / ntot for r in national.to_dicts()}

    def city_metrics(sub, tag):
        v1 = sub["topic_l1_id"].to_list(); d1 = sub["dp_l1"].to_list()
        v2 = sub["topic_l2_id"].to_list(); d2 = sub["dp_l2"].to_list()
        sv, sd = shares(v1, tax_l1), shares(d1, tax_l1)
        t10v = [k for k, _ in Counter(v2).most_common(10)]
        t10d = [k for k, _ in Counter(d2).most_common(10)]
        top3v = [k for k, _ in Counter(v1).most_common(3)]
        top3d = [k for k, _ in Counter(d1).most_common(3)]
        rho = spearmanr([sv[k] for k in tax_l1], [sd[k] for k in tax_l1]).statistic
        return {"n": sub.height,
                "top10_l2_jaccard": jaccard(t10v, t10d, 10),
                "top3_l1_overlap": round(len(set(top3v) & set(top3d)) / 3, 4),
                "l1_share_spearman": round(float(rho), 4) if rho == rho else None,
                "l1_share_mae_pp": round(float(np.mean([abs(sv[k] - sd[k]) for k in tax_l1])) * 100, 2),
                "v2_top3_l1": top3v, "dp_top3_l1": top3d}

    out = {"tag": args.tag, "reference_source": "SAME_SOURCE_BLIND_REFERENCE",
           "sample_rows": data.height, "cities": {}, "quarters": {}}
    for code, name in CITIES.items():
        sub = data.filter(pl.col("city_code_official") == code)
        if sub.height:
            out["cities"][code] = {"name": name, **city_metrics(sub, args.tag)}
            for q in sorted(set(sub["quarter"].to_list())):
                out["quarters"][f"{code}-{q}"] = city_metrics(
                    sub.filter(pl.col("quarter") == q), args.tag)
    # quarter direction stability (Q2 vs Q1) where both available
    dirs = {}
    for code in CITIES:
        sub = data.filter(pl.col("city_code_official") == code)
        qs = sorted(set(sub["quarter"].to_list()))
        if len(qs) >= 2:
            q1, q2 = qs[0], qs[1]
            a = sub.filter(pl.col("quarter") == q1); b = sub.filter(pl.col("quarter") == q2)
            sv1 = shares(a["topic_l1_id"].to_list(), tax_l1)
            sv2 = shares(b["topic_l1_id"].to_list(), tax_l1)
            sd1 = shares(a["dp_l1"].to_list(), tax_l1); sd2 = shares(b["dp_l1"].to_list(), tax_l1)
            dv = [sv2[k] - sv1[k] for k in tax_l1]; dd = [sd2[k] - sd1[k] for k in tax_l1]
            rho = spearmanr(dv, dd).statistic
            mask = [abs(x) >= 0.002 or abs(y) >= 0.002 for x, y in zip(dv, dd)]
            sign = [np.sign(x) == np.sign(y) for x, y, m in zip(dv, dd, mask) if m]
            dirs[code] = {"q_from": q1, "q_to": q2,
                          "delta_spearman": round(float(rho), 4) if rho == rho else None,
                          "sign_agreement": round(float(np.mean(sign)), 4) if sign else None,
                          "n_l1_compared": len(sign)}
    out["quarter_direction"] = dirs
    # confidence caliber: D+ high-confidence subset vs V2 on same subset
    hi = data.filter(pl.col("dp_conf") >= 0.6)
    out["high_confidence"] = {"threshold": 0.6, "coverage": round(hi.height / data.height, 4),
                              "v2_vs_dp_top10_jaccard": None, "rows": hi.height}
    if hi.height >= 50:
        m = city_metrics(hi, args.tag)
        out["high_confidence"]["v2_vs_dp_top10_jaccard"] = m["top10_l2_jaccard"]
        out["high_confidence"]["l1_share_mae_pp"] = m["l1_share_mae_pp"]
    json.dump(out, open(os.path.join(OUT, f"A5_STABILITY_{args.tag}.json"), "w",
                        encoding="utf-8"), ensure_ascii=False, indent=1)
    print(json.dumps(out, ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
