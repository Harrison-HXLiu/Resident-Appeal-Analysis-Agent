#!/usr/bin/env python3
"""Phase 8.2 — local pre-upload PACKAGING ONLY (streaming, low memory).
1) response_efficiency_v1: compact date/status fields for ALL current analytics-eligible formal rows
   (no text, no message ids — pseudonymous pid + content_hash only) so the full-history
   "已记录回复时间差" audit runs on AutoDL, not locally.
2) response_mode_sample_input_v1: deterministic hash sample of 1,000 rows with real reply text,
   text + reply_body redacted locally (streaming) before upload for blind re-labeling.
3) prev_not_applicable_with_reply_119: rows from the Phase 8.1 1,200 AI trial that had reply text
   but were labeled 不适用 (already-deidentified sample; residual PII re-checked)."""
from __future__ import annotations

import glob
import hashlib
import json
import re
import sys
import time
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

ACTIVE82 = Path(__file__).resolve().parents[3]
ROOT = ACTIVE82.parents[1]
REPO = ACTIVE82 / "repo"
sys.path.insert(0, str(REPO))
from collection.privacy import redact_text  # noqa: E402

EXTRA_PATTERNS = [re.compile(r"(?<!\d)1[3-9]\d[-\s]?\d{4}[-\s]?\d{4}(?!\d)"), re.compile(r"(?<!\d)0\d{2,3}\d{7,8}(?!\d)")]
RESIDUAL = [re.compile(r"(?<!\d)1[3-9]\d{9}(?!\d)"), re.compile(r"(?<!\d)\d{17}[\dXx](?!\d)"), re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")]
QUICK = re.compile(r"@|\d{7,}")
CHUNK_ROWS = 100_000
MODE_SAMPLE_N = 1000
MODE_PER_PLATFORM_CAP = 120
MODE_HASH_MOD = 400
REPLY_CAP = 3000


def redact_fast(t: str):
    if not QUICK.search(t):
        return t, False, False
    rt, h = redact_text(t)
    hit = bool(h)
    for p in EXTRA_PATTERNS:
        rt, n = p.subn("[EXTRA]", rt)
        if n:
            hit = True
    resid = any(p.search(rt) for p in RESIDUAL)
    return rt, hit, resid


def pid_of(mid: str) -> str:
    return hashlib.sha1(("p82:" + mid).encode("utf-8")).hexdigest()[:16]


def main():
    out_dir = ACTIVE82 / "02_data/upload_phase82/response_v1"
    out_dir.mkdir(parents=True, exist_ok=True)
    for old in out_dir.glob("eff_chunk_*.parquet"):
        old.unlink()
    files = sorted(glob.glob(str(ROOT / "warehouse/enriched/messages/*.parquet")))
    cols = ["message_id", "record_city_name", "source_city_name", "record_province_name", "source_province_name",
            "platform_key", "message_date", "message_date_status", "message_datetime",
            "reply_date", "reply_date_status", "reply_datetime", "reply_body", "title", "body",
            "content_hash", "is_current", "analytics_eligible"]
    eff_cols = ["pid", "content_hash", "city", "province", "platform_key",
                "message_date", "message_date_status", "message_datetime",
                "reply_date", "reply_date_status", "reply_datetime", "has_reply_body"]
    buf = []; buf_rows = 0; chunk_idx = 0; total = 0
    eff_files = []
    mode_cands = []
    t0 = time.time()
    mode_redacted = 0; mode_resid = 0; mode_seen = 0

    def flush():
        nonlocal buf, buf_rows, chunk_idx
        if not buf:
            return
        df = pd.concat(buf, ignore_index=True)
        name = f"eff_chunk_{chunk_idx:02d}.parquet"
        path = out_dir / name
        tbl = pa.Table.from_pandas(df, preserve_index=False)
        pq.write_table(tbl, path)
        eff_files.append({"file": name, "rows": int(len(df)), "bytes": int(path.stat().st_size),
                          "sha256": hashlib.sha256(path.read_bytes()).hexdigest()})
        chunk_idx += 1
        buf = []; buf_rows = 0
        print(f"wrote {name} rows={len(df)} total={total} mode_seen={mode_seen} elapsed={time.time()-t0:.1f}s", flush=True)

    for i, f in enumerate(files):
        d = pd.read_parquet(f, columns=cols)
        d = d[(d["is_current"] == True) & (d["analytics_eligible"] == True)]
        if not len(d):
            continue
        mids = d["message_id"].astype(str)
        pids = [pid_of(m) for m in mids]
        city = d["record_city_name"].fillna(d["source_city_name"])
        prov = d["record_province_name"].fillna(d["source_province_name"])
        rb = d["reply_body"].fillna("").astype(str)
        has_rb = rb.str.strip().str.len() > 0
        # ---- efficiency compact frame ----
        part = pd.DataFrame({
            "pid": pids,
            "content_hash": d["content_hash"].astype(str),
            "city": city,
            "province": prov,
            "platform_key": d["platform_key"].astype(str),
            "message_date": d["message_date"],
            "message_date_status": d["message_date_status"].astype(str),
            "message_datetime": pd.to_datetime(d["message_datetime"], errors="coerce"),
            "reply_date": d["reply_date"],
            "reply_date_status": d["reply_date_status"].astype(str),
            "reply_datetime": pd.to_datetime(d["reply_datetime"], errors="coerce"),
            "has_reply_body": has_rb.values,
        })[eff_cols]
        buf.append(part); buf_rows += len(part); total += len(part)
        # ---- response-mode hash sample (reply text present, valid text length) ----
        text = (d["title"].fillna("") + " " + d["body"].fillna("")).astype(str).str.strip()
        ok = has_rb & (text.str.len() >= 15) & (text.str.len() <= 2000)
        if ok.any():
            idxs = d.index[ok]
            for j, mid, pid in zip(idxs, mids[ok].values, [p for p, o in zip(pids, ok.values) if o]):
                h = int(hashlib.sha1(("r82mode:" + pid).encode("utf-8")).hexdigest()[:8], 16)
                if h % MODE_HASH_MOD != 0:
                    continue
                mode_seen += 1
                t_raw = str(text.loc[j])
                r_raw = str(rb.loc[j])[:REPLY_CAP]
                t_red, h1, r1 = redact_fast(t_raw)
                r_red, h2, r2 = redact_fast(r_raw)
                mode_redacted += int(h1) + int(h2)
                mode_resid += int(r1) + int(r2)
                mode_cands.append({
                    "pid": pid, "hash": h, "city": city.loc[j], "province": prov.loc[j],
                    "platform_key": str(d["platform_key"].loc[j]),
                    "message_date": str(d["message_date"].loc[j]),
                    "reply_date": str(d["reply_date"].loc[j]),
                    "reply_len": len(r_raw), "text": t_red, "reply_body": r_red,
                })
        while buf_rows >= CHUNK_ROWS:
            flush()
        if i % 100 == 0:
            print(f"read {i}/{len(files)} total={total} mode_seen={mode_seen} elapsed={time.time()-t0:.1f}s", flush=True)
    flush()

    # ---- response-mode deterministic sample: hash order, per-platform cap, fill remainder ----
    mode_cands.sort(key=lambda x: x["hash"])
    picked = []; per_plat = {}
    for c in mode_cands:
        pk = c["platform_key"]
        if per_plat.get(pk, 0) < MODE_PER_PLATFORM_CAP:
            picked.append(c); per_plat[pk] = per_plat.get(pk, 0) + 1
            if len(picked) >= MODE_SAMPLE_N:
                break
    if len(picked) < MODE_SAMPLE_N:
        chosen = {c["pid"] for c in picked}
        for c in mode_cands:
            if c["pid"] not in chosen:
                picked.append(c); chosen.add(c["pid"])
                if len(picked) >= MODE_SAMPLE_N:
                    break
    mdf = pd.DataFrame(picked)
    # drop hash column before writing; keep platform distribution summary
    plat_dist = mdf["platform_key"].value_counts().to_dict() if len(mdf) else {}
    if len(mdf):
        mdf = mdf.drop(columns=["hash"])
    mode_path = out_dir / "response_mode_sample_input_v1.parquet"
    mdf.to_parquet(mode_path, index=False)

    # ---- prior-not-applicable-with-reply re-check subset (from Phase 8.1 deidentified 1,200 sample) ----
    ann = pd.read_parquet(ROOT / "02_ACTIVE/phase81_cloud_research/05_attributes/ATTR_AI_full1200.parquet")
    smp = pd.read_parquet(ROOT / "02_ACTIVE/phase81_cloud_research/05_attributes/attribute_candidate_sample_1200_v1.parquet")
    na_ids = set(ann.loc[ann["response_modes_ai"].astype(str).str.contains("不适用", na=False), "sample_id"])
    sub = smp[smp["sample_id"].isin(na_ids) & (smp["reply_body"].fillna("").astype(str).str.strip().str.len() > 0)].copy()
    prev_red = 0; prev_resid = 0
    for col in ["text", "reply_body"]:
        vals = sub[col].fillna("").astype(str).tolist()
        outs = []
        for t in vals:
            rt, h, r = redact_fast(t[:REPLY_CAP] if col == "reply_body" else t)
            outs.append(rt); prev_red += int(h); prev_resid += int(r)
        sub[col] = outs
    prev_path = out_dir / "prev_not_applicable_with_reply_119_v1.parquet"
    sub.to_parquet(prev_path, index=False)

    manifest = {
        "generated_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
        "efficiency": {"rows": int(total), "chunks": len(eff_files),
                       "columns": eff_cols, "files": eff_files},
        "response_mode_sample": {
            "hash_mod": MODE_HASH_MOD, "hash_rule": "sha1('r82mode:'+pid)[:8] % 400 == 0",
            "candidates": int(mode_seen), "selected": int(len(mdf)),
            "platform_cap": MODE_PER_PLATFORM_CAP, "platforms_covered": int(len(plat_dist)),
            "redacted_text_hits": int(mode_redacted), "residual_pii_hits": int(mode_resid),
            "platform_distribution": {str(k): int(v) for k, v in list(plat_dist.items())[:40]},
            "file": mode_path.name, "sha256": hashlib.sha256(mode_path.read_bytes()).hexdigest(),
            "columns": list(mdf.columns),
        },
        "prev_not_applicable_reply_check": {
            "rows": int(len(sub)), "redacted_hits": int(prev_red), "residual_pii_hits": int(prev_resid),
            "file": prev_path.name, "sha256": hashlib.sha256(prev_path.read_bytes()).hexdigest(),
        },
        "note": "Local pre-upload packaging only: no raw message ids, no raw reply bodies; texts redacted with Phase 8.1 privacy rules + residual regex check.",
    }
    (out_dir / "MANIFEST_RESPONSE_V1.json").write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({"eff_rows": total, "eff_chunks": len(eff_files), "mode_candidates": mode_seen,
                      "mode_selected": int(len(mdf)), "mode_platforms": int(len(plat_dist)),
                      "mode_resid": mode_resid, "prev_na_rows": int(len(sub)), "prev_resid": prev_resid},
                     ensure_ascii=False))


if __name__ == "__main__":
    main()
