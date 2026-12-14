#!/usr/bin/env python3
"""Build privacy-minimized research datasets for AutoDL upload.
Only de-identified text + research fields leave the local controlled workspace; raw corpus is never exported.
"""
from __future__ import annotations

import argparse
import collections
import csv
import glob
import hashlib
import json
import re
import sys
from pathlib import Path

import pandas as pd

ACTIVE81 = Path(__file__).resolve().parents[3]
PROJECT_ROOT = ACTIVE81.parents[1]
ACTIVE = PROJECT_ROOT / "02_ACTIVE"
REPO = ACTIVE81 / "repo"
sys.path.insert(0, str(REPO))
from collection.privacy import redact_text, FORBIDDEN_COLUMNS  # noqa: E402

EXTRA_PATTERNS = {
    "MOBILE_SEP": re.compile(r"(?<!\d)1[3-9]\d[-\s]?\d{4}[-\s]?\d{4}(?!\d)"),
    "LANDLINE_BARE": re.compile(r"(?<!\d)0\d{2,3}\d{7,8}(?!\d)"),
    "RESIDUAL_MOBILE": re.compile(r"(?<!\d)1[3-9]\d{9}(?!\d)"),
    "RESIDUAL_ID18": re.compile(r"(?<!\d)\d{17}[\dXx](?!\d)"),
    "RESIDUAL_EMAIL": re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}"),
}
CHECK_PATTERNS = {k: EXTRA_PATTERNS[k] for k in ("RESIDUAL_MOBILE", "RESIDUAL_ID18", "RESIDUAL_EMAIL")}


def sha256(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for b in iter(lambda: f.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()


def redact_supplementary(text: str) -> tuple[str, dict[str, int]]:
    hits: dict[str, int] = {}
    out = text
    for name in ("MOBILE_SEP", "LANDLINE_BARE"):
        out, n = EXTRA_PATTERNS[name].subn(f"[{name}]", out)
        if n:
            hits[name] = n
    return out, hits


def scan_residual(texts) -> dict[str, int]:
    res = {k: 0 for k in CHECK_PATTERNS}
    for t in texts:
        for k, p in CHECK_PATTERNS.items():
            if p.search(t or ""):
                res[k] += 1
    return res


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default=str(ACTIVE81 / "04_datasets/upload"))
    args = ap.parse_args()
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    tax = json.load(open(ACTIVE81 / "02_taxonomy/TAXONOMY_V01.json", encoding="utf-8"))
    v01_by_id = {r["l2_id"]: r for r in tax["l2"]}
    x21 = {r["v2_l2_id"]: r for r in csv.DictReader(open(ACTIVE81 / "02_taxonomy/CROSSWALK_V21_TO_V01.csv", encoding="utf-8-sig"))}

    # ---------- 1) national 100K sanitized ----------
    src = ACTIVE / "phase73_topic_attribute_research/04_datasets/NATIONAL_SAMPLE_100K.parquet"
    df = pd.read_parquet(src)
    hit_totals = collections.Counter()
    filtered = 0
    texts = []
    for t in df["text"].fillna(""):
        t1, hits = redact_text(t)
        t2, hits2 = redact_supplementary(t1 or "")
        merged = dict(hits or {})
        for k, v in (hits2 or {}).items():
            merged[k] = merged.get(k, 0) + v
        if merged:
            filtered += 1
            for k, v in merged.items():
                hit_totals[k] += v
        texts.append(t2)
    dfn = df.drop(columns=["message_id"]).copy()
    dfn["text"] = texts
    dfn["pii_hits_json"] = [json.dumps({k: v for k, v in m.items()}) if m else "" for m in []] if False else ""
    # per-row compact hit counts are not exported (avoid extra linkage signal); only aggregate stats
    dfn = dfn[["sid", "city", "platform_key", "year", "text"]]
    dfn["text_len"] = dfn["text"].str.len()
    p_nat = out / "national_sample_100k_sanitized.parquet"
    dfn.to_parquet(p_nat, index=False)
    residual_nat = scan_residual(dfn["text"].tolist())

    # ---------- 2) teacher annotations + texts ----------
    text_df = pd.read_parquet(ACTIVE / "phase72_teacher_multilabel/.tmp/ann_text_8597.parquet")
    text_map = dict(zip(text_df["sample_id"].astype(str), text_df["text"].fillna("")))
    anns = []
    for f in sorted(glob.glob(str(ACTIVE / "phase72_teacher_multilabel/.tmp/ship/ann/*_teacher.jsonl"))):
        for line in open(f, encoding="utf-8"):
            if line.strip():
                anns.append(json.loads(line))

    def map_old(l2_old):
        if not l2_old:
            return None
        return x21.get(l2_old)

    rows = []
    teacher_hits = collections.Counter()
    teacher_filtered = 0
    for a in anns:
        sid = str(a.get("sample_id"))
        raw = text_map.get(sid, "")
        t1, hits = redact_text(raw)
        t2, hits2 = redact_supplementary(t1 or "")
        merged = dict(hits or {})
        for k, v in (hits2 or {}).items():
            merged[k] = merged.get(k, 0) + v
        if merged:
            teacher_filtered += 1
            for k, v in merged.items():
                teacher_hits[k] += v
        status = a.get("classification_status") or ""
        pt = a.get("primary_topic") or {}
        old_l1 = pt.get("l1") if isinstance(pt, dict) else None
        old_l2 = pt.get("l2") if isinstance(pt, dict) else None
        m = map_old(old_l2)
        policy = None
        v01_l2 = None
        v01_l2_name = None
        reasons = ""
        if status != "OK":
            split = "NON_OK"
            policy = "NOT_OK_STATUS"
        elif not old_l2:
            split = "L1_ONLY"
            policy = "PRIMARY_L1_ONLY"
        elif m is None:
            split = "UNKNOWN_OLD_LABEL"
            policy = "UNKNOWN_V2_LABEL"
        else:
            policy = m["inherit_policy"]
            reasons = m["review_reasons"]
            ids = m["v01_l2_id"].split("|") if m["v01_l2_id"] else []
            v01_l2 = m["v01_l2_id"]
            v01_l2_name = m["v01_l2_name"]
            if policy == "INHERIT_ELIGIBLE" and len(ids) == 1:
                split = "INHERIT_PRIMARY"
            else:
                split = "REVIEW_PRIMARY"
        # map primary L1 from v01 when unambiguous; else from old cXX
        v01_l1 = ""
        if v01_l2 and len(v01_l2.split("|")) == 1 and v01_l2.split("|")[0] in v01_by_id:
            v01_l1 = v01_by_id[v01_l2.split("|")[0]]["l1_id"]
        elif old_l1 and re.fullmatch(r"c\d{2}", str(old_l1)):
            v01_l1 = "L" + str(old_l1)[1:]
        # secondary topics: only keep those that are v01-inherit-eligible and unambiguous
        sec_ok = []
        sec_drop = 0
        for st in a.get("secondary_topics") or []:
            sl2 = st.get("l2") if isinstance(st, dict) else None
            sm = map_old(sl2) if sl2 else None
            if sm and sm["inherit_policy"] == "INHERIT_ELIGIBLE" and len(sm["v01_l2_id"].split("|")) == 1:
                sid_v01 = sm["v01_l2_id"]
                if sid_v01 in v01_by_id:
                    sec_ok.append({"l2_id": sid_v01, "l2_name": v01_by_id[sid_v01]["l2_name"]})
            else:
                sec_drop += 1
        rows.append({
            "sample_id": sid, "text": t2, "text_len": len(t2),
            "classification_status": status, "old_taxonomy_version": a.get("taxonomy_version"),
            "old_primary_l1": old_l1, "old_primary_l2": old_l2,
            "v01_primary_l1": v01_l1, "v01_primary_l2": v01_l2, "v01_primary_l2_name": v01_l2_name,
            "inherit_policy": policy, "review_reasons": reasons, "reuse_split": split,
            "secondary_topics_v01_json": json.dumps(sec_ok, ensure_ascii=False),
            "secondary_dropped_count": sec_drop,
            "appeal_type": a.get("appeal_type"),
            "confidence_level": a.get("confidence_level"),
            "boundary_conflict": bool(a.get("boundary_conflict", False)),
            "needs_review": bool(a.get("needs_review", False)),
            "privacy_filtered": bool(merged),
        })
    tdf = pd.DataFrame(rows)
    for c in FORBIDDEN_COLUMNS:
        if c in tdf.columns:
            tdf = tdf.drop(columns=[c])
    p_full = out / "teacher_v01_work.parquet"
    tdf.to_parquet(p_full, index=False)
    p_inherit = out / "teacher_v01_inherit_train.parquet"
    tr = tdf[tdf["reuse_split"] == "INHERIT_PRIMARY"].copy()
    tr["secondary_l2_ids"] = tr["secondary_topics_v01_json"].map(lambda s: "|".join(x["l2_id"] for x in json.loads(s)))
    tr = tr[["sample_id", "text", "v01_primary_l1", "v01_primary_l2", "v01_primary_l2_name", "secondary_l2_ids", "appeal_type"]]
    tr.to_parquet(p_inherit, index=False)
    p_review = out / "teacher_v01_review_queue.parquet"
    rv = tdf[tdf["reuse_split"].isin(["REVIEW_PRIMARY", "L1_ONLY"])].copy()
    rv[["sample_id", "text", "classification_status", "old_primary_l1", "old_primary_l2", "v01_primary_l2",
        "inherit_policy", "review_reasons", "reuse_split", "confidence_level", "boundary_conflict", "needs_review"]].to_parquet(p_review, index=False)
    residual_teacher = scan_residual(tdf["text"].tolist())

    stats = {
        "national_sample": {
            "rows": int(len(dfn)), "cities": int(dfn["city"].nunique()), "platforms": int(dfn["platform_key"].nunique()),
            "source_sha256": sha256(src), "output_sha256": sha256(p_nat),
            "redaction_filtered_rows": filtered, "redaction_hits": dict(hit_totals), "residual_pattern_rows": residual_nat,
            "columns": list(dfn.columns),
        },
        "teacher_work": {
            "rows": int(len(tdf)), "reuse_split": tdf["reuse_split"].value_counts().to_dict(),
            "inherit_policy": tdf["inherit_policy"].value_counts().to_dict(),
            "redaction_filtered_rows": teacher_filtered, "redaction_hits": dict(teacher_hits),
            "residual_pattern_rows": residual_teacher,
            "inherit_train_rows": int(len(tr)), "inherit_train_l1_classes": int(tr["v01_primary_l1"].nunique()),
            "inherit_train_l2_classes": int(tr["v01_primary_l2"].nunique()),
            "review_queue_rows": int(len(rv)),
            "output_sha256": {"work": sha256(p_full), "inherit_train": sha256(p_inherit), "review_queue": sha256(p_review)},
            "note": "Only de-identified research text and labels; no resident identifiers, raw IDs, contact fields or raw corpus exported.",
        },
        "files_bytes": {p.name: p.stat().st_size for p in (p_nat, p_full, p_inherit, p_review)},
    }
    json.dump(stats, open(out / "DATASET_MANIFEST.json", "w", encoding="utf-8"), ensure_ascii=False, indent=2)
    print(json.dumps(stats, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
