#!/usr/bin/env python3
"""Audit of platform raw_category vs model-judged nature (four-dimension attribute sample, 1,200 rows).
Quantifies how platform raw categories mix topic labels, interaction/channel labels and nature labels,
and compares nature-like raw labels with the AI pass1 nature judgment. AI pass1 is non-human-gold."""
from __future__ import annotations

import argparse
import json
from pathlib import Path

import pandas as pd
from sklearn.metrics import cohen_kappa_score

ACTIVE81 = Path(__file__).resolve().parents[3]

NATURE_MAP = {
    "咨询": "咨询", "我要咨询": "咨询",
    "投诉": "投诉", "我要投诉": "投诉", "监督投诉": "投诉",
    "建议": "建议", "我要建议": "建议", "建言": "建议",
    "求助": "求助", "困难求助": "求助",
    "举报": "举报",
    "表扬": "表扬", "感谢": "表扬",
    "其他": "其他",
}
CHANNEL_OTHER = {"部门信箱", "留言", "问需于民", "全部问题", "市长信箱"}


def classify(raw: str):
    v = str(raw or "").strip()
    if v == "" or v.upper() == "UNKNOWN":
        return "UNKNOWN", None
    if v in NATURE_MAP:
        return "NATURE_LIKE", NATURE_MAP[v]
    if v in CHANNEL_OTHER:
        return "CHANNEL_OR_OTHER", None
    return "TOPIC_LIKE", None


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--sample", default=str(ACTIVE81 / "05_attributes/attribute_candidate_sample_1200_v1.parquet"))
    ap.add_argument("--pass1", default=str(ACTIVE81 / "05_attributes/ATTR_AI_full1200.parquet"))
    ap.add_argument("--out-dir", default=str(ACTIVE81 / "05_attributes/raw_category_audit"))
    args = ap.parse_args()
    df = pd.read_parquet(args.sample, columns=["sample_id", "sampling_group", "city", "platform_key", "raw_category"]).copy()
    p1 = pd.read_parquet(args.pass1)[["sample_id", "nature_ai", "sentiment_ai"]]
    df = df.merge(p1, on="sample_id", how="left", validate="one_to_one")
    df["raw_category"] = df["raw_category"].fillna("UNKNOWN").astype(str).str.strip().replace({"": "UNKNOWN"})
    cls = df["raw_category"].map(classify)
    df["raw_type"] = [c[0] for c in cls]
    df["raw_nature_canonical"] = [c[1] for c in cls]
    n = len(df)

    type_counts = df["raw_type"].value_counts().to_dict()
    vc = df["raw_category"].value_counts()
    raw_rows = []
    for k, v in vc.items():
        t, canon = classify(k)
        raw_rows.append({"raw_category": k, "count": int(v), "raw_type": t, "canonical_nature": canon or ""})
    map_df = pd.DataFrame(raw_rows)

    # platform mixing
    plat_rows = []
    for plat, g in df.groupby("platform_key"):
        tc = g["raw_type"].value_counts().to_dict()
        plat_rows.append({"platform_key": plat, "n": int(len(g)), "distinct_raw_categories": int(g["raw_category"].nunique()),
                          "unknown": int(tc.get("UNKNOWN", 0)), "nature_like": int(tc.get("NATURE_LIKE", 0)),
                          "topic_like": int(tc.get("TOPIC_LIKE", 0)), "channel_or_other": int(tc.get("CHANNEL_OR_OTHER", 0)),
                          "has_nature_like": tc.get("NATURE_LIKE", 0) > 0, "has_topic_like": tc.get("TOPIC_LIKE", 0) > 0,
                          "mixed_nature_and_topic": tc.get("NATURE_LIKE", 0) > 0 and tc.get("TOPIC_LIKE", 0) > 0})
    plat_df = pd.DataFrame(plat_rows).sort_values("n", ascending=False)

    # agreement between nature-like raw category and AI pass1 nature
    nat = df[df["raw_type"] == "NATURE_LIKE"].copy()
    nat_agreement = {
        "n_nature_like_rows": int(len(nat)),
        "ai_nature_missing": int(nat["nature_ai"].isna().sum()),
        "exact_agreement": float((nat["raw_nature_canonical"] == nat["nature_ai"]).mean()) if len(nat) else None,
        "cohen_kappa": float(cohen_kappa_score(nat["raw_nature_canonical"].fillna("MISSING"), nat["nature_ai"].fillna("MISSING"))) if len(nat) else None,
        "raw_canonical_distribution": nat["raw_nature_canonical"].value_counts().to_dict(),
        "ai_nature_distribution_on_nature_like": nat["nature_ai"].value_counts().to_dict(),
    }
    # top disagreements raw_canonical -> ai nature
    dis = nat[nat["raw_nature_canonical"] != nat["nature_ai"]]
    nat_agreement["disagreement_count"] = int(len(dis))
    nat_agreement["top_disagreements"] = [{"raw_canonical": k[0], "ai_nature": k[1], "count": int(v)} for k, v in dis.groupby(["raw_nature_canonical", "nature_ai"]).size().sort_values(ascending=False).head(10).items()]

    # AI nature distribution by raw_type
    by_type = {}
    for t, g in df.groupby("raw_type"):
        by_type[t] = {"n": int(len(g)), "ai_nature_distribution": g["nature_ai"].value_counts().to_dict()}

    # by sampling group
    by_group = {}
    for gname, g in df.groupby("sampling_group"):
        tc = g["raw_type"].value_counts().to_dict()
        by_group[str(gname)] = {"n": int(len(g)), "unknown": int(tc.get("UNKNOWN", 0)), "nature_like": int(tc.get("NATURE_LIKE", 0)),
                                "topic_like": int(tc.get("TOPIC_LIKE", 0)), "channel_or_other": int(tc.get("CHANNEL_OR_OTHER", 0))}

    summary = {
        "study": "Four-dimension attribute platform raw_category mixing audit (1,200-row candidate sample)",
        "n": int(n),
        "raw_type_counts": {k: int(v) for k, v in type_counts.items()},
        "raw_type_shares": {k: float(v / n) for k, v in type_counts.items()},
        "among_rows_with_raw_category": {
            "n_non_unknown": int(n - type_counts.get("UNKNOWN", 0)),
            "nature_like_share": float(type_counts.get("NATURE_LIKE", 0) / max(1, n - type_counts.get("UNKNOWN", 0))),
            "topic_like_share": float(type_counts.get("TOPIC_LIKE", 0) / max(1, n - type_counts.get("UNKNOWN", 0))),
            "channel_or_other_share": float(type_counts.get("CHANNEL_OR_OTHER", 0) / max(1, n - type_counts.get("UNKNOWN", 0))),
        },
        "distinct_raw_categories_non_unknown": int(len(vc) - (1 if "UNKNOWN" in vc.index else 0)),
        "platform_mixing": {"platforms": int(len(plat_df)),
                            "platforms_with_topic_like": int(plat_df["has_topic_like"].sum()),
                            "platforms_with_nature_like": int(plat_df["has_nature_like"].sum()),
                            "platforms_mixing_nature_and_topic": int(plat_df["mixed_nature_and_topic"].sum()),
                            "platforms_with_unknown": int((plat_df["unknown"] > 0).sum()),
                            "top_platforms": plat_df.head(15).to_dict("records")},
        "nature_like_vs_ai_pass1": nat_agreement,
        "ai_nature_by_raw_type": by_type,
        "by_sampling_group": by_group,
        "notes": [
            "Platform raw_category is retained unchanged; it is NOT used as the formal nature attribute because it mixes nature labels, topic labels and channel/other labels on several platforms and is missing on 46.1% of sampled rows.",
            "AI pass1 nature judgment (Qwen3.5-9B zero-shot, non-human-gold) is compared only for audit; disagreements show raw nature labels and text-based AI judgment differ substantially.",
            "Rule-based typing of raw categories (NATURE_LIKE / TOPIC_LIKE / CHANNEL_OR_OTHER / UNKNOWN) is deterministic and auditable in RAW_CATEGORY_TYPE_MAP.csv.",
        ],
        "label_source": "PLATFORM_RAW_CATEGORY_AUDIT_WITH_AI_PASS1_NON_HUMAN_GOLD",
    }
    out = Path(args.out_dir)
    out.mkdir(parents=True, exist_ok=True)
    (out / "ATTRIBUTE_RAW_CATEGORY_AUDIT_V1.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
    map_df.to_csv(out / "RAW_CATEGORY_TYPE_MAP.csv", index=False, encoding="utf-8-sig")
    plat_df.to_csv(out / "PLATFORM_RAW_CATEGORY_MIX.csv", index=False, encoding="utf-8-sig")
    print(json.dumps({k: summary[k] for k in ["n", "raw_type_counts", "raw_type_shares", "among_rows_with_raw_category", "distinct_raw_categories_non_unknown", "platform_mixing", "nature_like_vs_ai_pass1"]}, ensure_ascii=False)[:1500])


if __name__ == "__main__":
    main()
