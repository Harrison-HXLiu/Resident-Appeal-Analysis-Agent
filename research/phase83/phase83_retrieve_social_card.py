#!/usr/bin/env python3
"""Phase 8.3 — targeted retrieval of social-security-card service candidates from the full dedup pool."""
from __future__ import annotations

import glob, json, os, re, time
from pathlib import Path
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import pandas as pd

POOL = "/root/autodl-tmp/rads/datasets/phase82/national_pool_v1/pool_chunk_*.parquet"
LABELS = "/root/autodl-tmp/rads/outputs/phase82/national_rescan_v2_2026/full_scan_candidate_export_v1/candidate_labels_v3_r16.parquet"
OUT = Path("/root/autodl-tmp/rads/outputs/phase83/taxonomy_update/social_card")
BROAD_RE = "社保卡|社会保障卡|医保卡"
SERVICE_RE = ("申领|申办|办理|补办|补换|补领|换领|换卡|补卡|挂失|解挂|激活|启用|注销|领取|制卡|进度|密码|重置|"
              "照片|信息采集|信息变更|办卡|开卡|销卡|银行功能|金融功能|电子社保卡|电子医保卡|服务网点|银行网点|"
              "即时制卡|邮寄|快递|上门|到期|更换|新办|怎么办|怎么弄|如何|在哪|哪里|查询|制卡中|未领到|没收到")


def norm(s: str) -> str:
    return re.sub(r"\s+", "", str(s or ""))


def main():
    t0 = time.time(); OUT.mkdir(parents=True, exist_ok=True)
    hits = []
    for f in sorted(glob.glob(POOL)):
        tbl = pq.read_table(f, columns=["pid", "identity_key", "content_hash", "city", "platform_key", "message_date", "raw_category", "text"])
        sub = tbl.filter(pc.match_substring_regex(tbl["text"], BROAD_RE))
        if sub.num_rows:
            hits.append(sub)
    h = pa.concat_tables(hits).to_pandas()
    h["text"] = h["text"].fillna("").astype(str)
    # attach current v3 labels
    lab = pd.read_parquet(LABELS, columns=["pid", "l1_id", "l2_id", "l2_name", "v3_status", "mean_logprob"])
    h = h.merge(lab, on="pid", how="left")
    h["has_social_card"] = h["text"].str.contains("社保卡|社会保障卡", regex=True)
    h["has_medical_card"] = h["text"].str.contains("医保卡", regex=True)
    front = h["text"].str.slice(0, 80).str.contains(BROAD_RE, regex=True)
    service = h["text"].str.contains(SERVICE_RE, regex=True)
    short_card = (h["text"].str.len() <= 80) & h["text"].str.slice(0, 40).str.contains(BROAD_RE, regex=True)
    h["review_candidate"] = ((front & service) | short_card).astype(bool)
    h["_text_norm"] = h["text"].map(norm)
    h = h.drop_duplicates("_text_norm").reset_index(drop=True)
    broad_path = OUT / "social_card_candidates_broad_v1.parquet"
    rev_path = OUT / "social_card_review_candidates_v1.parquet"
    h.to_parquet(broad_path, index=False, compression="zstd")
    rev = h[h["review_candidate"]].copy().reset_index(drop=True)
    rev.to_parquet(rev_path, index=False, compression="zstd")
    summary = {"schema": "rads-phase83-social-card-retrieval-v1", "generated_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
               "pool_files": len(glob.glob(POOL)), "broad_rows": int(len(h)), "review_rows": int(len(rev)),
               "has_social_card": int(h["has_social_card"].sum()), "has_medical_card": int(h["has_medical_card"].sum()),
               "review_has_social_card": int(rev["has_social_card"].sum()),
               "broad_pattern": BROAD_RE, "service_pattern": SERVICE_RE,
               "review_rule": "card term within first 80 chars AND service/action/question term anywhere, OR short<=80-char message with card term in first 40 chars; dedup by normalized text",
               "outputs": {"broad": str(broad_path), "review": str(rev_path)},
               "review_current_l2_top": rev["l2_name"].fillna("missing").value_counts().head(15).to_dict(),
               "elapsed_s": round(time.time() - t0, 1)}
    (OUT / "RETRIEVAL_SUMMARY_V1.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps(summary, ensure_ascii=False))


if __name__ == "__main__":
    main()
