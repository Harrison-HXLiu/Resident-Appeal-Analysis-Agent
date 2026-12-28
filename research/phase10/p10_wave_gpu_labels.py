# -*- coding: utf-8 -*-
"""Generic Phase-10 wave GPU labeling (input rows from P10_WAVE_DIR/input_rows.parquet, official v3_r17 local review, off289 filter)."""
from __future__ import annotations

import collections
import gc
import json
import os
import re
import subprocess
import sys
import time
from pathlib import Path

WORK = Path(os.environ["P10_WAVE_DIR"])
WORK.mkdir(parents=True, exist_ok=True)
for sub in ("tmp", "hf_home", "triton_cache", "inductor_cache", "numba_cache"):
    (WORK / sub).mkdir(exist_ok=True)

os.nice(10)
for k, v in {
    "OMP_NUM_THREADS": "4", "MKL_NUM_THREADS": "4", "OPENBLAS_NUM_THREADS": "4", "NUMEXPR_NUM_THREADS": "4",
    "PYTHONDONTWRITEBYTECODE": "1", "TOKENIZERS_PARALLELISM": "false", "HF_HUB_OFFLINE": "1", "TRANSFORMERS_OFFLINE": "1",
    "HF_HOME": str(WORK / "hf_home"), "TMPDIR": str(WORK / "tmp"), "TRITON_CACHE_DIR": str(WORK / "triton_cache"),
    "TORCHINDUCTOR_CACHE_DIR": str(WORK / "inductor_cache"), "NUMBA_CACHE_DIR": str(WORK / "numba_cache"),
    "PYTORCH_CUDA_ALLOC_CONF": "expandable_segments:True",
}.items():
    os.environ[k] = v

DS_SRC = "/ssd/rads_phase91/deep_code"
NA_SRC = "/home/ubuntu/rads_phase90_code_v2/data-pipeline/src"
P81 = "/root/autodl-tmp/rads/code/phase81"
P82 = "/root/autodl-tmp/rads/code/phase82"
P83 = "/root/autodl-tmp/rads/code/phase83"
for p in (P83 + "/scripts", NA_SRC, DS_SRC, P81, P82, P83):
    if p not in sys.path:
        sys.path.insert(0, p)

import pandas as pd  # noqa: E402
import torch  # noqa: E402
import yaml  # noqa: E402

torch.set_num_threads(4)
import p10_ds_consumption_prep as DS  # noqa: E402
import phase82_attr_batch_full as abf  # noqa: E402
import phase82_attr_batch_bench as attr_bench  # noqa: E402

MODEL_DIR = "/root/autodl-tmp/rads/models/Qwen3.5-9B"
TOPIC_ADAPTER = "/root/autodl-tmp/rads/checkpoints/phase82/v3_r16/latest"
ATTR_ADAPTER = "/root/autodl-tmp/rads/checkpoints/phase82/attr_r16/latest"
MODEL_TAX_JSON = "/root/autodl-tmp/rads/datasets/phase81/taxonomy/TAXONOMY_V01.json"
YAML_TAX = Path(P83) / "release" / "configs" / "taxonomy_phase83_v02.yaml"
BENCH_PY = Path(P81) / "bench_infer.py"
PREP_ROOT = Path("/root/autodl-tmp/p93_persistent/phase10_runtime/p10_consumption_prep")
LAB1 = Path("/root/autodl-tmp/p10_offline_work/p10_batch1_labels")


def make_pid(message_id: str) -> str:
    return __import__("hashlib").sha1(("p82:" + str(message_id)).encode("utf-8")).hexdigest()[:16]


def load_yaml_maps():
    doc = yaml.safe_load(YAML_TAX.read_text(encoding="utf-8"))
    l2_to_l1, l2_name = {}, {}
    for lab in doc["labels"]:
        lid = str(lab["label_id"]).split("_", 1)[0]
        for s in (lab.get("secondary") or []):
            l2_to_l1[s["l2_id"]] = s.get("l1_id") or lid
            l2_name[s["l2_id"]] = s["l2_name"]
    assert len(l2_to_l1) == 158
    return l2_to_l1, l2_name


def write_atomic_parquet(df: pd.DataFrame, path: Path):
    tmp = path.with_suffix(".tmp.parquet")
    df.to_parquet(tmp, index=False, compression="zstd")
    tmp.replace(path)


def write_status(obj):
    (WORK / "progress.json").write_text(json.dumps(obj, ensure_ascii=False, indent=2), encoding="utf-8")


def run_topic_shard(inp: Path, tag: str, n_rows: int):
    out_json = WORK / f"{tag}.json"
    out_pred = WORK / f"{tag}.pred.parquet"
    if out_json.exists() and out_pred.exists() and out_pred.stat().st_size > 0:
        return out_pred
    cmd = [
        sys.executable, "-B", str(BENCH_PY),
        "--model-dir", MODEL_DIR, "--adapter-dir", TOPIC_ADAPTER, "--taxonomy", MODEL_TAX_JSON,
        "--data", str(inp), "--out", str(out_json), "--out-pred", str(out_pred),
        "--offset", "0", "--limit", str(n_rows), "--batch-size", "32", "--max-len", "768",
        "--max-text-chars", "900", "--max-new-tokens", "80", "--constrained",
    ]
    env = dict(os.environ, PYTHONPATH=P81)
    with open(WORK / f"{tag}.log", "w", encoding="utf-8") as lf:
        r = subprocess.run(cmd, cwd=P81, env=env, stdout=lf, stderr=subprocess.STDOUT, timeout=3600)
    if r.returncode != 0 or not out_pred.exists():
        raise RuntimeError(f"topic bench failed {tag} rc={r.returncode}")
    return out_pred


def main():
    t_all = time.time()
    l2_to_l1, l2_name = load_yaml_maps()
    active_l2_set = set(l2_to_l1)
    off289_set = set(pd.read_parquet("/root/autodl-tmp/p10_offline_work/p10_release_repro_base/package/statistics/city.parquet", columns=["reporting_city_id"])["reporting_city_id"].astype(str).tolist())
    assert len(off289_set) == 289

    raw_in = pd.read_parquet(WORK / "input_rows.parquet").to_dict("records")
    ok_now, held_now = [], []
    for i in range(0, len(raw_in), 2000):
        res = DS.filter_rows_for_dispatch(raw_in[i:i + 2000], snapshot_root=DS.DEFAULT_SNAPSHOT_ROOT, prep_root=PREP_ROOT, db_path=DS.DEFAULT_ONLINE_DB)
        assert res["scanner_backend"] == "phase2_privacy.scan_text+regex"
        ok_now.extend(res["ok_rows"])
        held_now.extend(res["held_record_ids"])

    prev_rids, prev_nb = set(), set()
    import glob as _glob
    for _p in _glob.glob("/root/autodl-tmp/p10_offline_work/p10_waves/wave_*/*_all_labeled.parquet") + _glob.glob("/root/autodl-tmp/p10_offline_work/p10_waves/wave_*/input_selected.parquet") + [
        str(LAB1 / "batch1_selected_input_rows.parquet"), str(LAB1 / "remaining_ok_pool_for_batch2.parquet"),
        "/root/autodl-tmp/p10_offline_work/p10_batch2_labels/batch2_input_rows.parquet",
        "/root/autodl-tmp/p10_offline_work/p10_batch2_labels/batch2_all_labeled.parquet",
    ]:
        pp = Path(_p)
        if pp.resolve().parent != WORK.resolve() and pp.exists():
            _d = pd.read_parquet(pp, columns=["record_id", "norm_body_hash"])
            prev_rids.update(_d["record_id"]); prev_nb.update(_d["norm_body_hash"])
    batch_rows = [r for r in ok_now if r["record_id"] not in prev_rids and r["norm_body_hash"] not in prev_nb]
    n_excl_overlap = len(ok_now) - len(batch_rows)
    assert len(batch_rows) > 0, "empty batch after re-gate/overlap filter"

    # Persist exact selected input for audit and exclusion ledger
    write_atomic_parquet(pd.DataFrame(batch_rows), WORK / "input_selected.parquet")

    shard_paths = []
    n_shards = (len(batch_rows) + 1999) // 2000
    for si in range(n_shards):
        part = batch_rows[si * 2000:(si + 1) * 2000]
        inp = WORK / f"topic_in_{si}.parquet"
        write_atomic_parquet(pd.DataFrame({"sample_id": [r["record_id"] for r in part],
                                          "text": [((r["title_masked"] + "\n" + r["content_masked"]).strip() if r["title_masked"] else r["content_masked"].strip()) for r in part]}), inp)
        write_status({"stage": "topic_gpu", "shard": si, "total_shards": n_shards, "elapsed_total_s": round(time.time() - t_all, 1)})
        shard_paths.append(run_topic_shard(inp, f"topic_shard_{si}", len(part)))

    topic_df = pd.concat([pd.read_parquet(p) for p in shard_paths], ignore_index=True)
    assert topic_df["sample_id"].nunique() == len(batch_rows)
    topic_by_sid = topic_df.set_index("sample_id")

    b1_summary = json.loads((LAB1 / "BATCH1_LABEL_QC_SUMMARY.json").read_text(encoding="utf-8"))
    hist_p05 = float(b1_summary["mean_logprob_hist_p05_threshold"])

    ck_path = WORK / "attr_checkpoint.parquet"
    parsed_map, raw_map = {}, {}
    if ck_path.exists():
        for r in pd.read_parquet(ck_path).to_dict("records"):
            parsed_map[r["record_id"]] = (r["nature"], r["sentiment"])
            raw_map[r["record_id"]] = r.get("raw")
    todo = [r for r in batch_rows if r["record_id"] not in parsed_map]
    texts_map = {r["record_id"]: ((r["title_masked"] + "\n" + r["content_masked"]).strip() if r["title_masked"] else r["content_masked"].strip()) for r in batch_rows}
    if todo:
        write_status({"stage": "attr_gpu_loading", "remaining": len(todo)})
        tok, model, eos_ids = abf.load_model(MODEL_DIR, ATTR_ADAPTER)
        bs = 16
        done_since_save = 0
        for b0 in range(0, len(todo), bs):
            chunk = todo[b0:b0 + bs]
            raw = abf.generate(tok, model, [attr_bench.PROMPT_HEAD + texts_map[r["record_id"]][:800] for r in chunk], bs, 24, eos_ids)
            for j, r in enumerate(chunk):
                a, s = attr_bench.parse_out(raw[j])
                parsed_map[r["record_id"]] = (a, s)
                raw_map[r["record_id"]] = raw[j]
            done_since_save += len(chunk)
            if done_since_save >= 320 or (b0 + bs) >= len(todo):
                write_atomic_parquet(pd.DataFrame([{"record_id": k, "nature": v[0], "sentiment": v[1], "raw": raw_map.get(k)} for k, v in parsed_map.items()]), ck_path)
                done_since_save = 0
            write_status({"stage": "attr_gpu", "done": len(parsed_map), "total": len(batch_rows)})
        failed_rids = [r["record_id"] for r in batch_rows if (lambda x: x[0] not in attr_bench.NATURE or x[1] not in attr_bench.SENT)(parsed_map.get(r["record_id"], (None, None)))]
        if failed_rids:
            for b0 in range(0, len(failed_rids), 8):
                rids_b = failed_rids[b0:b0 + 8]
                raw = abf.generate(tok, model, [attr_bench.PROMPT_HEAD + texts_map[rid][:800] for rid in rids_b], 8, 24, eos_ids)
                for j, rid in enumerate(rids_b):
                    a, s = attr_bench.parse_out(raw[j])
                    if a in attr_bench.NATURE and s in attr_bench.SENT:
                        parsed_map[rid] = (a, s)
        del model, tok
        gc.collect()
        torch.cuda.empty_cache()

    import phase83_retrieve_social_card as retr
    import phase83_review_social_card as rev_s1
    import phase83_review_social_card_stage2 as rev_s2

    s1_dir = WORK / "review_w0" / "shards"
    s1_dir.mkdir(parents=True, exist_ok=True)
    rev_candidates = []
    for r in batch_rows:
        t = (r["title_masked"] + " " + r["content_masked"]).strip()
        has_front = bool(re.search(retr.BROAD_RE, t[:80]))
        has_service = bool(re.search(retr.SERVICE_RE, t))
        short_card = (len(t) <= 80) and bool(re.search(retr.BROAD_RE, t[:40]))
        if (has_front and has_service) or short_card:
            rev_candidates.append({"pid": make_pid(r["message_id"]), "record_id": r["record_id"], "text": t,
                                   "has_social_card": bool(re.search(r"社保卡|社会保障卡", t)), "has_medical_card": bool(re.search(r"医保卡", t))})

    write_status({"stage": "t161_review", "candidates": len(rev_candidates)})
    rev_s1_out = None
    rev_s2_path = WORK / "review_stage2_results.parquet"
    if rev_candidates:
        from transformers import AutoModelForImageTextToText, AutoTokenizer
        tok2 = AutoTokenizer.from_pretrained(MODEL_DIR, local_files_only=True)
        tok2.padding_side = "left"
        pad = tok2.pad_token_id or tok2.eos_token_id
        eos = [tok2.eos_token_id]
        yes_tid = tok2.encode("YES", add_special_tokens=False)[0]
        no_tid = tok2.encode("NO", add_special_tokens=False)[0]
        m2 = AutoModelForImageTextToText.from_pretrained(MODEL_DIR, dtype=torch.bfloat16, attn_implementation="sdpa", local_files_only=True, low_cpu_mem_usage=True).cuda().eval()

        def official_yn(texts, prompt_const, max_chars, max_new):
            preds, raws, confs, pyes, pnos = [], [], [], [], []
            for b0 in range(0, len(texts), 32):
                bt = [str(x)[:max_chars] for x in texts[b0:b0 + 32]]
                ids = []
                for txt in bt:
                    try:
                        pr = tok2.apply_chat_template([{"role": "user", "content": prompt_const + txt}], tokenize=False, add_generation_prompt=True, enable_thinking=False)
                    except TypeError:
                        pr = tok2.apply_chat_template([{"role": "user", "content": prompt_const + txt}], tokenize=False, add_generation_prompt=True)
                    ids.append(tok2(pr, add_special_tokens=False)["input_ids"])
                ml = max(len(x) for x in ids)
                x = torch.tensor([[pad] * (ml - len(i)) + i for i in ids], dtype=torch.long).cuda()
                att = torch.tensor([[0] * (ml - len(i)) + [1] * len(i) for i in ids], dtype=torch.long).cuda()
                with torch.no_grad():
                    out = m2.generate(x, attention_mask=att, max_new_tokens=max_new, do_sample=False, pad_token_id=pad, eos_token_id=eos, return_dict_in_generate=True, output_scores=True)
                for j in range(len(bt)):
                    raw = tok2.decode(out.sequences[j, ml:], skip_special_tokens=True).strip().upper()
                    pred = "YES" if raw.startswith("Y") else ("NO" if raw.startswith("N") else "UNKNOWN")
                    probs = torch.softmax(out.scores[0][j].float(), dim=-1)
                    preds.append(pred); raws.append(raw[:20]); confs.append(float(probs.max().item()))
                    pyes.append(float(probs[yes_tid].item())); pnos.append(float(probs[no_tid].item()))
            return preds, raws, confs, pyes, pnos

        df_rev = pd.DataFrame(rev_candidates)
        p1, r1, c1, py1, pn1 = official_yn(df_rev["text"].tolist(), rev_s1.PROMPT, 200, 2)
        df_rev["review_pred"] = p1; df_rev["review_raw"] = r1; df_rev["review_confidence"] = c1
        df_rev["p_yes"] = py1; df_rev["p_no"] = pn1
        write_atomic_parquet(df_rev, s1_dir / "shard_000.parquet")
        rev_s1_out = df_rev
        amb = df_rev[(df_rev["p_yes"] >= 0.40) & (df_rev["p_yes"] < 0.65)].copy()
        if len(amb):
            s2p, s2r, s2c, s2py, _ = official_yn(amb["text"].tolist(), rev_s2.PROMPT, 300, 1)
            amb["stage2_pred"] = s2p; amb["stage2_raw"] = s2r; amb["stage2_confidence"] = s2c; amb["stage2_p_yes"] = s2py
            s2_out = amb[["pid", "stage2_pred", "stage2_raw", "stage2_confidence", "stage2_p_yes"]].copy()
        else:
            s2_out = pd.DataFrame({"pid": pd.Series([], dtype="object"), "stage2_pred": pd.Series([], dtype="object"), "stage2_raw": pd.Series([], dtype="object"),
                                   "stage2_confidence": pd.Series([], dtype="float64"), "stage2_p_yes": pd.Series([], dtype="float64")})
        write_atomic_parquet(s2_out, rev_s2_path)
        del m2, tok2
        gc.collect()
        torch.cuda.empty_cache()

    base_rows = []
    for r in batch_rows:
        pr = topic_by_sid.loc[r["record_id"]]
        base_rows.append({"pid": make_pid(r["message_id"]), "l1_id": pr["primary_l1"], "l2_id": pr["primary_l2"], "l2_name": pr["primary_name"],
                          "v3_status": "ok" if (bool(pr["parse_ok"]) and bool(pr["legal_l2"])) else "flagged",
                          "parse_ok": bool(pr["parse_ok"]), "legal_l2": bool(pr["legal_l2"]), "mean_logprob": float(pr["mean_logprob"]), "release_id": "p10-online-wave-v3_r16"})
    base_path = WORK / "base_labels_v3_r16.parquet"
    write_atomic_parquet(pd.DataFrame(base_rows), base_path)
    empty_dec = WORK / "empty_decisions.json"
    empty_dec.write_text('{"decisions": []}', encoding="utf-8")
    empty_lookup = WORK / "empty_lookup.csv"
    empty_lookup.write_text("sample_id,pid\n", encoding="utf-8")
    upd_out_dir = WORK / "labels_updated"

    write_status({"stage": "official_apply_label_updates"})
    if rev_candidates and rev_s1_out is not None and len(rev_s1_out):
        ap_py = Path(P83) / "scripts" / "phase83_apply_label_updates.py"
        cmd = [sys.executable, "-B", str(ap_py), "--base", str(base_path), "--taxonomy", str(YAML_TAX),
               "--decisions", str(empty_dec), "--lookup", str(empty_lookup), "--review-dir", str(WORK / "review_w0"), "--stage2", str(rev_s2_path), "--out-dir", str(upd_out_dir)]
        r = subprocess.run(cmd, capture_output=True, text=True, timeout=600)
        if r.returncode != 0:
            raise RuntimeError("apply_label_updates failed: " + (r.stderr or r.stdout)[-1000:])
        lab_up = pd.read_parquet(upd_out_dir / "candidate_labels_v3_r17.parquet")
    else:
        lab_up = pd.DataFrame(base_rows)
        m149 = lab_up["l2_id"] == "T149"
        lab_up.loc[m149, "l2_id"] = "T150"
        lab_up["phase83_change_reason"] = ""
        lab_up.loc[m149, "phase83_change_reason"] = "T149_merged_into_T150"
        lab_up["l2_name"] = lab_up["l2_id"].map(l2_name).fillna(lab_up["l2_name"])
        lab_up["label_version"] = "v3_r17"

    lab_by_pid = lab_up.set_index("pid")
    out_rows = []
    for r in batch_rows:
        pid = make_pid(r["message_id"])
        lu = lab_by_pid.loc[pid]
        pr = topic_by_sid.loc[r["record_id"]]
        a, s = parsed_map.get(r["record_id"], (None, None))
        l1, l2 = lu["l1_id"], lu["l2_id"]
        reasons = []
        if not bool(pr["parse_ok"]): reasons.append("topic_parse_fail")
        if not l2 or l2 not in active_l2_set or l2_to_l1[l2] != l1: reasons.append("active_158_or_l1_mismatch")
        if a not in attr_bench.NATURE or s not in attr_bench.SENT: reasons.append("attr_nature_or_sentiment_parse_fail")
        mlp = float(lu["mean_logprob"])
        if mlp < hist_p05: reasons.append("low_model_mean_logprob_below_hist_p05")
        rec_out = dict(r)
        rec_out.update({"pid": pid, "l1_id": l1, "l2_id": l2, "l2_name": l2_name.get(l2) or lu.get("l2_name"),
                        "parse_ok": bool(pr["parse_ok"]), "legal_l2": bool(pr["legal_l2"]), "mean_logprob": mlp,
                        "nature": a, "sentiment": s, "label_version": "v3_r17" if lu.get("label_version") else "v3_r16",
                        "label_source": "AI_REFERENCE_NOT_HUMAN_GOLD", "qc_pass": len(reasons) == 0, "qc_fail_reasons": "|".join(reasons)})
        out_rows.append(rec_out)

    all_labeled = pd.DataFrame(out_rows)
    write_atomic_parquet(all_labeled, WORK / "wave_all_labeled.parquet")
    qc_all = all_labeled[all_labeled["qc_pass"]].copy()
    pub_df = qc_all[qc_all["city_id"].astype(str).isin(off289_set)].copy()
    non_off = qc_all[~qc_all["city_id"].astype(str).isin(off289_set)].copy()
    write_atomic_parquet(pub_df, WORK / "wave_published_rows.parquet")
    write_atomic_parquet(non_off, WORK / "wave_quarantined_non_off289.parquet")
    write_atomic_parquet(all_labeled[~all_labeled["qc_pass"]], WORK / "wave_quarantined_qc_fail.parquet")

    label_pub_rows = [{"pid": r["pid"], "l1_id": r["l1_id"], "l2_id": r["l2_id"], "l2_name": r["l2_name"],
                       "v3_status": "ok", "parse_ok": True, "legal_l2": True, "mean_logprob": float(r["mean_logprob"])} for r in pub_df.to_dict("records")]
    write_atomic_parquet(pd.DataFrame(label_pub_rows), WORK / "wave_labels_published.parquet")

    summary = {
        "completed_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "elapsed_s": round(time.time() - t_all, 1),
        "initial_input_count": len(raw_in), "ds_recheck_held_count": len(held_now), "excluded_overlap_with_prior_waves_count": n_excl_overlap,
        "batch_n_selected": len(batch_rows), "labeled_all_count": len(all_labeled),
        "label_qc_pass_all_count": int(len(qc_all)), "label_qc_fail_quarantined_count": int((~all_labeled["qc_pass"]).sum()),
        "quarantined_city_not_official_289_count": len(non_off), "pre_label_candidate_published_count": len(pub_df),
        "mean_logprob_hist_p05_threshold": hist_p05, "label_source": "AI_REFERENCE_NOT_HUMAN_GOLD",
    }
    (WORK / "WAVE_LABEL_QC_SUMMARY.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
    write_status({"stage": "ALL_DONE"})
    print("WAVE_LABELS_DONE", json.dumps(summary, ensure_ascii=False), flush=True)


if __name__ == "__main__":
    main()
