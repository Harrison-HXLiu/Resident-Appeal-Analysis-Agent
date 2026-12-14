#!/usr/bin/env python3
"""Build 1,200-row Phase 8.1 four-dimensional attribute candidate sample (privacy-minimized).
Groups: WITH_REPLY_TEXT (600), NO_REPLY_TEXT (300), TIME_ANOMALY_OR_MISSING (300) across the 45 empirical cities.
"""
from __future__ import annotations

import collections
import glob
import hashlib
import json
import re
import sys
import time
from pathlib import Path

import numpy as np
import pandas as pd

ACTIVE81 = Path(__file__).resolve().parents[3]
ROOT = ACTIVE81.parents[1]
OUT = ACTIVE81 / "05_attributes"
REPO = ACTIVE81 / "repo"
sys.path.insert(0, str(REPO))
from collection.privacy import redact_text, FORBIDDEN_COLUMNS  # noqa: E402

EXTRA = {
    "MOBILE_SEP": re.compile(r"(?<!\d)1[3-9]\d[-\s]?\d{4}[-\s]?\d{4}(?!\d)"),
    "LANDLINE_BARE": re.compile(r"(?<!\d)0\d{2,3}\d{7,8}(?!\d)"),
}
RESID = {
    "MOBILE": re.compile(r"(?<!\d)1[3-9]\d{9}(?!\d)"),
    "ID18": re.compile(r"(?<!\d)\d{17}[\dXx](?!\d)"),
    "EMAIL": re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}"),
}
COLS = ["message_id", "record_city_name", "source_city_name", "platform_key", "message_date", "reply_date",
        "message_datetime", "reply_datetime", "title", "body", "reply_body", "raw_category",
        "analytics_eligible", "is_current", "content_hash"]


def redact(text):
    t, h = redact_text(text or "")
    hits = dict(h or {})
    for k, p in EXTRA.items():
        t, n = p.subn(f"[{k}]", t or "")
        if n:
            hits[k] = hits.get(k, 0) + n
    return t, hits


def parse(s):
    try:
        return pd.to_datetime(s, errors="coerce", format="mixed")
    except TypeError:
        return pd.to_datetime(s, errors="coerce")


def main():
    t0 = time.time()
    OUT.mkdir(parents=True, exist_ok=True)
    sel = pd.read_csv(ACTIVE81 / "04_datasets/empirical_sample_v1/selected_45_cities.csv")
    sel_cities = set(sel["city"].astype(str))
    ann_map = pd.read_parquet(ROOT / "02_ACTIVE/phase72_teacher_multilabel/04_datasets/ALL_TEACHER_MAPPING.parquet")
    test_map = pd.read_parquet(ROOT / "02_ACTIVE/phase72_teacher_multilabel/07_model_evaluation/INDEPENDENT_TEST_MAPPING.parquet")
    excl = set(ann_map["message_id"].dropna().astype(str)) | set(test_map["message_id"].dropna().astype(str))
    frames = []
    for f in sorted(glob.glob(str(ROOT / "warehouse/enriched/messages/*.parquet"))):
        d = pd.read_parquet(f, columns=COLS)
        d = d[(d["is_current"] == True) & (d["analytics_eligible"] == True)]
        d = d.assign(city=d["record_city_name"].fillna(d["source_city_name"]))
        d = d[d["city"].astype(str).isin(sel_cities)]
        frames.append(d)
    df = pd.concat(frames, ignore_index=True)
    df = df[~df["message_id"].astype(str).isin(excl)]
    df = df.drop_duplicates("content_hash").drop_duplicates("message_id").reset_index(drop=True)
    df["text"] = (df["title"].fillna("") + " " + df["body"].fillna("")).str.strip()
    df = df[(df["text"].str.len() >= 15) & (df["text"].str.len() <= 2000)].reset_index(drop=True)
    cutoff = pd.Timestamp("2026-12-14") + pd.Timedelta(hours=23, minutes=59, seconds=59)
    mdt = parse(df["message_datetime"]).combine_first(parse(df["message_date"]))
    rdt = parse(df["reply_datetime"]).combine_first(parse(df["reply_date"]))
    df["msg_dt"] = mdt; df["rep_dt"] = rdt
    dur = (rdt - mdt).dt.total_seconds() / 86400.0
    df["dur_days"] = dur
    df["reply_text_len"] = df["reply_body"].fillna("").astype(str).str.strip().str.len()
    df["raw_category"] = df["raw_category"].fillna("UNKNOWN").astype(str).str.strip().replace("", "UNKNOWN")
    with_reply_text = df["reply_text_len"] >= 10
    usable_pair = df["msg_dt"].notna() & df["rep_dt"].notna() & (df["msg_dt"] <= cutoff) & (df["rep_dt"] <= cutoff) & (dur >= 0)
    anomaly_time = (df["msg_dt"] > cutoff) | (df["rep_dt"] > cutoff) | (dur < 0) | (df["rep_dt"].isna() & df["msg_dt"].notna())
    g_with = df[with_reply_text & usable_pair].copy(); g_with["sampling_group"] = "WITH_REPLY_TEXT"
    g_no = df[~with_reply_text].copy(); g_no["sampling_group"] = "NO_REPLY_TEXT"
    g_anom = df[anomaly_time & ~df.index.isin(g_with.index)].copy(); g_anom["sampling_group"] = "TIME_ANOMALY_OR_MISSING"
    rng = np.random.RandomState(20261214)
    quota = {"WITH_REPLY_TEXT": 14, "NO_REPLY_TEXT": 7, "TIME_ANOMALY_OR_MISSING": 6}
    picked = []
    for c in sorted(sel_cities):
        for grp, g in [("WITH_REPLY_TEXT", g_with), ("NO_REPLY_TEXT", g_no), ("TIME_ANOMALY_OR_MISSING", g_anom)]:
            sub = g[g["city"] == c]
            q = quota[grp]
            if len(sub) > 0:
                picked.append(sub.sample(n=min(q, len(sub)), random_state=int(rng.randint(0, 2**31 - 1))))
    out = pd.concat(picked, ignore_index=True)
    # top up per group to targets if city caps caused shortfall
    targets = {"WITH_REPLY_TEXT": 600, "NO_REPLY_TEXT": 300, "TIME_ANOMALY_OR_MISSING": 300}
    for grp, target in targets.items():
        cur = out[out["sampling_group"] == grp]
        if len(cur) < target:
            pool = {"WITH_REPLY_TEXT": g_with, "NO_REPLY_TEXT": g_no, "TIME_ANOMALY_OR_MISSING": g_anom}[grp]
            rest = pool[~pool["message_id"].isin(out["message_id"])]
            extra = rest.sample(n=min(target - len(cur), len(rest)), random_state=20261214 + len(cur))
            out = pd.concat([out, extra], ignore_index=True)
        elif len(cur) > target:
            drop_idx = cur.sample(n=len(cur) - target, random_state=20261214).index
            out = out.drop(index=drop_idx).reset_index(drop=True)
    out = out.sort_values(["sampling_group", "city", "platform_key", "year_dummy"] if "year_dummy" in out.columns else ["sampling_group", "city", "platform_key", "message_id"]).reset_index(drop=True)
    out["sample_id"] = [f"A{i+1:04d}" for i in range(len(out))]
    out["year"] = out["msg_dt"].dt.year
    out["quarter"] = out["msg_dt"].dt.quarter
    out["reply_body_original"] = out["reply_body"].fillna("").astype(str)
    # redact both resident text and reply body
    hits_t = collections.Counter(); hits_r = collections.Counter(); red_text, red_reply = [], []
    orig_text = out["text"].tolist(); orig_reply = out["reply_body"].fillna("").astype(str).tolist()
    for t in orig_text:
        tt, h = redact(t); red_text.append(tt); hits_t.update(h)
    for r in orig_reply:
        rr, h = redact(r); red_reply.append(rr); hits_r.update(h)
    out["text"] = red_text; out["reply_body"] = red_reply
    out["reply_text_len"] = out["reply_body"].fillna("").astype(str).str.len()
    out["privacy_filtered_text"] = [a != b for a, b in zip(orig_text, red_text)]
    out["privacy_filtered_reply"] = [a != b for a, b in zip(orig_reply, red_reply)]
    out["duration_days"] = out["dur_days"].round(4)
    out["time_anomaly_future"] = (out["msg_dt"] > cutoff) | (out["rep_dt"] > cutoff)
    out["time_anomaly_negative"] = out["dur_days"] < 0
    out["reply_missing"] = out["rep_dt"].isna()
    out = out.rename(columns={"city": "city"})
    keep = ["sample_id", "sampling_group", "city", "platform_key", "year", "quarter", "raw_category", "text", "reply_body", "reply_text_len",
            "duration_days", "time_anomaly_future", "time_anomaly_negative", "reply_missing"]
    final = out[keep].copy()
    for c in FORBIDDEN_COLUMNS:
        if c in final.columns:
            final = final.drop(columns=[c])
    residual = {"text": {k: sum(1 for t in final["text"] if p.search(t or "")) for k, p in RESID.items()},
                "reply_body": {k: sum(1 for t in final["reply_body"].fillna("") if p.search(t or "")) for k, p in RESID.items()}}
    outp = OUT / "attribute_candidate_sample_1200_v1.parquet"
    final.to_parquet(outp, index=False)
    manifest = {
        "created_at": time.strftime("%Y-%m-%d %H:%M:%S"), "rows": int(len(final)),
        "groups": final["sampling_group"].value_counts().to_dict(), "cities": int(final["city"].nunique()),
        "platforms": int(final["platform_key"].nunique()),
        "raw_category_distribution_top": final["raw_category"].value_counts().head(15).to_dict(),
        "reply_text_nonempty": int((final["reply_text_len"] > 0).sum()),
        "time_anomaly_future": int(final["time_anomaly_future"].sum()), "time_anomaly_negative": int(final["time_anomaly_negative"].sum()),
        "reply_missing": int(final["reply_missing"].sum()),
        "privacy_hits_text": dict(hits_t), "privacy_hits_reply_body": dict(hits_r), "residual_pii_rows": residual,
        "columns": list(final.columns),
        "sha256": hashlib.sha256(open(outp, "rb").read()).hexdigest(),
        "note": "Candidate sample only; labels for four dimensions not yet annotated. Reply text redacted for phone/ID/email/card. Old 300-row 10-dim pilot retained only as historical reference.",
    }
    (OUT / "ATTRIBUTE_SAMPLE_1200_V1_MANIFEST.json").write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps(manifest, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
