#!/usr/bin/env python3
"""Phase 8.3 — apply reviewed label changes to the full candidate label export.

Inputs (controlled environment only):
- candidate_labels_v3_r16.parquet (1,992,550 pids)
- social-card AI review results (shards merged into one parquet)
- 30-message reviewed decisions + pid lookup
- taxonomy v0.2 yaml

Output: candidate_labels_v3_r17.parquet (same rows, auditable change columns) + summary json.
No raw message text is written to the output or summary.
"""
from __future__ import annotations

import argparse, glob, json, time
from pathlib import Path

import pandas as pd
import yaml

ROOT = Path("/root/autodl-tmp/rads")
BASE = ROOT / "outputs/phase82/national_rescan_v2_2026/full_scan_candidate_export_v1/candidate_labels_v3_r16.parquet"
REVIEW_DIRS = [ROOT / "outputs/phase83/taxonomy_update/social_card/review_w0", ROOT / "outputs/phase83/taxonomy_update/social_card/review_w1"]
TAX = ROOT / "code/phase83/taxonomy_phase83_v02.yaml"
DECISIONS = ROOT / "datasets/phase83/30_message_review_decisions.json"
LOOKUP = ROOT / "datasets/phase83/rereview30_pid_lookup.csv"
OUT_DIR = ROOT / "outputs/phase83/taxonomy_update/labels"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--base", default=str(BASE))
    ap.add_argument("--taxonomy", default=str(TAX))
    ap.add_argument("--decisions", default=str(DECISIONS))
    ap.add_argument("--lookup", default=str(LOOKUP))
    ap.add_argument("--review-dir", action="append", default=None)
    ap.add_argument("--out-dir", default=str(OUT_DIR))
    ap.add_argument("--p-yes-threshold", type=float, default=0.60)
    ap.add_argument("--stage1-hi", type=float, default=0.65)
    ap.add_argument("--stage1-lo", type=float, default=0.40)
    ap.add_argument("--stage2", default=str(ROOT / "outputs/phase83/taxonomy_update/social_card/review_stage2_v1/social_card_review_stage2_results_v1.parquet"))
    args = ap.parse_args()
    t0 = time.time()
    out_dir = Path(args.out_dir); out_dir.mkdir(parents=True, exist_ok=True)
    tax = yaml.safe_load(Path(args.taxonomy).read_text(encoding="utf-8"))
    l2_name, l2_to_l1, valid_l1, valid_l2 = {}, {}, set(), set()
    for lab in tax["labels"]:
        lid = str(lab["label_id"]).split("_", 1)[0]
        valid_l1.add(lid)
        for sec in lab.get("secondary", []) or []:
            l2_name[sec["l2_id"]] = sec["l2_name"]
            l2_to_l1[sec["l2_id"]] = sec.get("l1_id", lid)
            valid_l2.add(sec["l2_id"])
    base = pd.read_parquet(args.base)
    for c in ("l1_id", "l2_id", "l2_name"):
        if c not in base.columns:
            raise SystemExit(f"base labels missing {c}")
    n = len(base)
    base["_ord"] = range(n)
    base["phase83_orig_l1_id"] = base["l1_id"]
    base["phase83_orig_l2_id"] = base["l2_id"]
    base["phase83_change_reason"] = ""
    base["phase83_review_p_yes"] = pd.NA
    base["phase83_review_confidence"] = pd.NA
    base["phase83_sample_id"] = ""

    # 1) T149 -> T150 mapping (historical compatibility; expected 0 rows in current base)
    t149 = base["l2_id"].eq("T149")
    n_t149 = int(t149.sum())
    if n_t149:
        base.loc[t149, "l2_id"] = "T150"
        base.loc[t149, "phase83_change_reason"] = "T149_merged_into_T150"

    # 2) 30 reviewed messages (override AI review; highest priority)
    dec_raw = json.loads(Path(args.decisions).read_text(encoding="utf-8"))
    dec = {d["sample_id"]: d for d in dec_raw["decisions"]}
    lookup = pd.read_csv(args.lookup)
    lookup["sample_id"] = lookup["sample_id"].astype(str)
    lookup = lookup[lookup["sample_id"].isin(dec)]
    sample_by_pid = lookup.groupby("pid")["sample_id"].apply(lambda s: ",".join(sorted(set(s)))).to_dict()
    n_dec_rows = 0
    for pid, sid in sample_by_pid.items():
        d = dec[sid.split(",")[0]]
        mask = base["pid"].eq(pid)
        if not mask.any():
            continue
        base.loc[mask, "l1_id"] = d["l1_id"]
        base.loc[mask, "l2_id"] = d["l2_id"]
        base.loc[mask, "phase83_change_reason"] = "reviewed_30_message"
        base.loc[mask, "phase83_sample_id"] = sid
        n_dec_rows += int(mask.sum())

    # 3) social-card AI review -> T161
    if args.review_dir:
        rdirs = args.review_dir
    else:
        base_sc = ROOT / "outputs/phase83/taxonomy_update/social_card"
        rdirs = [str(p) for p in sorted(base_sc.glob("review_w*")) if p.is_dir()]
    frames = []
    for d in rdirs:
        sp = sorted(Path(d).glob("shards/shard_*.parquet"))
        if sp:
            frames.append(pd.concat([pd.read_parquet(x) for x in sp], ignore_index=True))
    if not frames:
        raise SystemExit("social-card review results missing")
    rev = pd.concat(frames, ignore_index=True).drop_duplicates("pid")
    rev["p_yes"] = pd.to_numeric(rev["p_yes"], errors="coerce")
    rev["review_confidence"] = pd.to_numeric(rev["review_confidence"], errors="coerce")
    stage2_path = Path(args.stage2) if args.stage2 else None
    has_s2 = bool(stage2_path and stage2_path.exists())
    if has_s2:
        s2 = pd.read_parquet(stage2_path)[["pid", "stage2_pred", "stage2_p_yes", "stage2_confidence"]].drop_duplicates("pid")
        rev = rev.merge(s2, on="pid", how="left")
    else:
        rev["stage2_pred"] = None; rev["stage2_p_yes"] = pd.NA; rev["stage2_confidence"] = pd.NA
    # final decision: high-confidence stage1 YES -> YES; stage1 NO <= lo -> NO; ambiguous band -> stage2 (if available) else stage1 argmax
    s1_yes = rev["review_pred"].eq("YES") & rev["p_yes"].ge(args.stage1_hi)
    s1_no = rev["p_yes"].lt(args.stage1_lo)
    amb = ~(s1_yes | s1_no)
    if has_s2:
        final_yes = s1_yes | (amb & rev["stage2_pred"].eq("YES"))
    else:
        final_yes = rev["review_pred"].eq("YES") & rev["p_yes"].ge(args.p_yes_threshold)
    rev["final_yes"] = final_yes.fillna(False)
    rev["decision_source"] = "stage1_high_or_low"
    rev.loc[amb & has_s2, "decision_source"] = "stage2_adjudication"
    rev.loc[amb & ~has_s2, "decision_source"] = "stage1_threshold"
    rev["p_yes"] = pd.to_numeric(rev["p_yes"], errors="coerce")
    rev["p_yes"] = pd.to_numeric(rev.get("p_yes"), errors="coerce")
    rev["review_confidence"] = pd.to_numeric(rev.get("review_confidence"), errors="coerce")
    # join diagnostic fields
    diag = rev[["pid", "review_pred", "p_yes", "review_confidence", "final_yes", "stage2_pred", "stage2_p_yes", "decision_source"]].copy()
    base = base.merge(diag, left_on="pid", right_on="pid", how="left")
    base["phase83_review_p_yes"] = base["p_yes"]
    base["phase83_review_confidence"] = base["review_confidence"]
    is_decided = base["phase83_change_reason"].eq("reviewed_30_message")
    yes_mask = base["final_yes"].fillna(False).astype(bool) & ~is_decided
    n_yes_total = int(base["review_pred"].eq("YES").sum())
    n_yes_ge = int(base["final_yes"].fillna(False).astype(bool).sum())
    base.loc[yes_mask, "l1_id"] = "L08"
    base.loc[yes_mask, "l2_id"] = "T161"
    base.loc[yes_mask, "phase83_change_reason"] = "social_card_ai_review"
    # 30 decisions already applied; keep their reason (overrides social-card rule)
    # If a 30-decision pid also got AI NO/YES, phase83_review columns remain visible.
    changed = base["phase83_change_reason"].ne("") & ~(base["phase83_orig_l1_id"].eq(base["l1_id"]) & base["phase83_orig_l2_id"].eq(base["l2_id"]))
    # T161 rows from 30 decisions count as changed even if original was T161 (none expected)
    base.loc[base["phase83_change_reason"].eq("reviewed_30_message"), "phase83_change_reason"] = base.loc[base["phase83_change_reason"].eq("reviewed_30_message"), "phase83_change_reason"]
    base["l2_name"] = base["l2_id"].map(l2_name).fillna(base["l2_name"])
    base["l1_id"] = base["l2_id"].map(l2_to_l1).fillna(base["l1_id"])
    base["label_version"] = "v3_r17"
    if "release_id" in base.columns:
        base["base_release_id"] = base["release_id"]
    base["release_id"] = "phase83-v3_r17-taxonomy-v0.2"
    # validation
    bad_l2 = sorted(set(base["l2_id"].dropna()) - valid_l2)
    bad_l1 = sorted(set(base["l1_id"].dropna()) - valid_l1)
    if bad_l2 or bad_l1:
        raise SystemExit(f"invalid labels after update: l1={bad_l1} l2={bad_l2}")
    if base["pid"].duplicated().any():
        raise SystemExit("duplicate pid after update")
    out = base.sort_values("_ord").drop(columns=["_ord", "review_pred", "p_yes", "review_confidence"])
    out_path = out_dir / "candidate_labels_v3_r17.parquet"
    tmp = out_path.with_suffix(".tmp.parquet")
    out.to_parquet(tmp, index=False, compression="zstd"); tmp.replace(out_path)

    ch = out[out["phase83_change_reason"].ne("") & ~(out["phase83_orig_l1_id"].eq(out["l1_id"]) & out["phase83_orig_l2_id"].eq(out["l2_id"]))]
    moved = ch.groupby(["phase83_orig_l2_id", "l2_id"]).size().sort_values(ascending=False).head(20)
    summary = {
        "schema": "rads-phase83-label-update-v1",
        "generated_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
        "rows": int(len(out)),
        "base_rows": int(n),
        "review_rows": int(len(rev)),
        "review_pred_counts": rev["review_pred"].value_counts().to_dict(),
        "p_yes_threshold": args.p_yes_threshold,
        "stage1_hi": args.stage1_hi, "stage1_lo": args.stage1_lo, "stage2_used": has_s2,
        "stage2_rows": int(rev["stage2_pred"].notna().sum()) if has_s2 else 0,
        "stage2_pred_counts": rev["stage2_pred"].dropna().value_counts().to_dict() if has_s2 else {},
        "decision_source_counts": rev["decision_source"].value_counts().to_dict(),
        "review_yes_total": n_yes_total,
        "final_yes_total": n_yes_ge,
        "t149_mapped_rows": n_t149,
        "reviewed_30_pid_rows": n_dec_rows,
        "reviewed_30_unique_pids": int(len(sample_by_pid)),
        "reclassified_to_T161_total_rows": int(out["l2_id"].eq("T161").sum()),
        "reclassified_to_T161_from_review": int((ch["phase83_change_reason"] == "social_card_ai_review").sum()),
        "reviewed_30_final_counts": out.loc[out["phase83_sample_id"].ne(""), "l2_id"].value_counts().to_dict(),
        "changed_rows": int(len(ch)),
        "final_T161_count": int(out["l2_id"].eq("T161").sum()),
        "final_T150_count": int(out["l2_id"].eq("T150").sum()),
        "final_T149_count": int(out["l2_id"].eq("T149").sum()),
        "top_moves": [{"from": a, "to": b, "rows": int(v)} for (a, b), v in moved.items()],
        "label_version": "v3_r17",
        "taxonomy_version": tax.get("taxonomy_version"),
        "output": str(out_path),
        "elapsed_s": round(time.time() - t0, 1),
    }
    (out_dir / "PHASE83_LABEL_UPDATE_SUMMARY_V1.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps(summary, ensure_ascii=False))


if __name__ == "__main__":
    main()
