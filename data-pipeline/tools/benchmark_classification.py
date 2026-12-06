"""Gate 6.1: real throughput benchmark of the candidate classification model.

Runs the production inference path (same checkpoint, masking and tokenizer
settings as batch_classify_national.py) on deterministic prefixes of usable
overlay rows, at 1k / 10k / 100k scale.

Records per size: inputs, unique model inputs, cache hits (none enabled),
GPU inference throughput, end-to-end throughput (infer + parquet write),
read and gate seconds, peak VRAM / working set, rejection rate, low-confidence
ratio, projected national time and LLM recheck volume, local cost estimate.

Outputs (benchmarks/):
  classification_throughput.json
  CLASSIFICATION_THROUGHPUT_REPORT.md
"""

from __future__ import annotations

import os

import argparse
import ctypes
import ctypes.wintypes as wt
import hashlib
import json
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

ROOT = Path(os.environ.get("RADS_PROJECT_ROOT",
                    str(Path(__file__).resolve().parents[4])))
REPO = Path(os.environ.get("RADS_PIPELINE_ROOT",
                    str(Path(__file__).resolve().parents[1])))
DELIV = ROOT / "_phase4_semantic_delivery"
OVERLAY = ROOT / "_phase26_recovery_v2" / "overlay" / "rads_phase2_overlay_v2"
QUARANTINE = DELIV / "privacy" / "privacy_case_registry_quarantine_ids.json"
OUT = DELIV / "benchmarks"
MAXLEN = 256
LOW_CONF = 0.5
NATIONAL_ROWS = 4582432


class ProcessMemoryCounters(ctypes.Structure):
    _fields_ = [
        ("cb", wt.DWORD), ("PageFaultCount", wt.DWORD),
        ("PeakWorkingSetSize", ctypes.c_size_t), ("WorkingSetSize", ctypes.c_size_t),
        ("QuotaPeakPagedPoolUsage", ctypes.c_size_t), ("QuotaPagedPoolUsage", ctypes.c_size_t),
        ("QuotaPeakNonPagedPoolUsage", ctypes.c_size_t), ("QuotaNonPagedPoolUsage", ctypes.c_size_t),
        ("PagefileUsage", ctypes.c_size_t), ("PeakPagefileUsage", ctypes.c_size_t),
    ]


def peak_working_set_mb() -> float:
    counters = ProcessMemoryCounters()
    counters.cb = ctypes.sizeof(ProcessMemoryCounters)
    ctypes.windll.psapi.GetProcessMemoryInfo(
        ctypes.windll.kernel32.GetCurrentProcess(), ctypes.byref(counters), counters.cb)
    return round(counters.PeakWorkingSetSize / 1024 ** 2, 1)


def utcnow() -> str:
    return datetime.now(timezone.utc).isoformat()


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--model-dir", default=str(DELIV / "model_training" / "best"))
    parser.add_argument("--sizes", default="1000,10000,100000")
    parser.add_argument("--batch", type=int, default=128)
    args = parser.parse_args()

    sys.path.insert(0, str(DELIV / "tools"))
    sys.path.insert(0, str(REPO / "src"))
    from national_agent.phase4.safe_input import build_safe_model_input, load_quarantine_registry
    from national_model import load_checkpoint

    import torch
    sizes = sorted({int(s) for s in args.sizes.split(",") if s.strip()})
    max_size = max(sizes)
    OUT.mkdir(parents=True, exist_ok=True)

    model, tokenizer, config = load_checkpoint(Path(args.model_dir))
    l1_labels, l2_labels = config["l1_labels"], config["l2_labels"]
    l2_by_l1: dict[str, list[int]] = {l1: [] for l1 in l1_labels}
    for idx, label in enumerate(l2_labels):
        l2_by_l1[label.partition("::")[0]].append(idx)
    mask = torch.full((len(l1_labels), len(l2_labels)), float("-inf"))
    for i, l1 in enumerate(l1_labels):
        for j in l2_by_l1[l1]:
            mask[i, j] = 0.0
    mask = mask.cuda()

    quarantine = load_quarantine_registry(QUARANTINE) if QUARANTINE.exists() else frozenset()

    # --- deterministic pool: usable rows in overlay part order ---
    pool_texts: list[str] = []
    pool_hashes: set[str] = set()
    seen = 0
    rejected: dict[str, int] = {}
    read_seconds = 0.0
    gate_seconds = 0.0
    parts_scanned = 0
    for part in sorted(OVERLAY.glob("part-*.parquet")):
        parts_scanned += 1
        t0 = time.time()
        table = pq.read_table(part, columns=["message_id", "title_masked", "content_masked"])
        rows = table.to_pylist()
        read_seconds += time.time() - t0
        t1 = time.time()
        for row in rows:
            seen += 1
            safe = build_safe_model_input(
                message_id=str(row.get("message_id") or ""),
                row={"title_masked": row.get("title_masked") or "",
                     "content_masked": row.get("content_masked") or ""},
                purpose="classification", quarantine_ids=quarantine)
            if not safe.usable:
                rejected[safe.status] = rejected.get(safe.status, 0) + 1
                continue
            if not safe.text.strip():
                rejected["empty_text"] = rejected.get("empty_text", 0) + 1
                continue
            pool_texts.append(safe.text)
            pool_hashes.add(hashlib.sha256(safe.text.encode("utf-8")).hexdigest())
            if len(pool_texts) >= max_size:
                break
        gate_seconds += time.time() - t1
        if len(pool_texts) >= max_size:
            break

    if len(pool_texts) < max_size:
        print(json.dumps({"status": "NOT_READY",
                          "reason": f"only {len(pool_texts)} usable rows scanned vs {max_size}"}))
        return 2

    def infer(texts: list[str]):
        enc = tokenizer(texts, padding=True, truncation=True, max_length=MAXLEN,
                        return_tensors="pt").to("cuda")
        with torch.inference_mode():
            with torch.autocast("cuda", dtype=torch.float16):
                logits1, logits2 = model(**enc)
        probs1 = logits1.float().softmax(dim=-1)
        conf1, idx1 = probs1.max(dim=-1)
        logits2 = logits2.float() + mask[idx1]
        probs2 = logits2.softmax(dim=-1)
        conf2, idx2 = probs2.max(dim=-1)
        return idx1, conf1, idx2, conf2

    # warm-up
    infer(pool_texts[:min(32, max_size)])
    torch.cuda.synchronize()

    results = []
    for size in sizes:
        texts = pool_texts[:size]
        torch.cuda.empty_cache()
        torch.cuda.reset_peak_memory_stats()
        torch.cuda.synchronize()
        t0 = time.time()
        low_conf = 0
        preds = []
        for start in range(0, size, args.batch):
            idx1, conf1, idx2, conf2 = infer(texts[start:start + args.batch])
            low_conf += int((conf1 < LOW_CONF).sum())
            preds.extend(zip(idx1.cpu().tolist(), conf1.cpu().tolist(),
                             idx2.cpu().tolist(), conf2.cpu().tolist()))
        torch.cuda.synchronize()
        infer_seconds = time.time() - t0
        peak_vram = round(torch.cuda.max_memory_allocated() / 1024 ** 2, 1)

        records = [{
            "l1_id": l1_labels[i1], "l1_confidence": round(float(c1), 4),
            "l2_id": l2_labels[i2], "l2_confidence": round(float(c2), 4), "status": "ok",
        } for i1, c1, i2, c2 in preds]
        tmp = OUT / "_bench_tmp.parquet"
        t1 = time.time()
        pq.write_table(pa.Table.from_pylist(records), tmp)
        write_seconds = time.time() - t1
        tmp.unlink()

        unique = len({hashlib.sha256(t.encode("utf-8")).hexdigest() for t in texts})
        e2e_seconds = infer_seconds + write_seconds
        e2e_rate = size / e2e_seconds
        result = {
            "inputs": size,
            "unique_model_inputs": unique,
            "duplicate_inputs": size - unique,
            "cache_enabled": False,
            "cache_hits": 0,
            "gpu_inference_seconds": round(infer_seconds, 2),
            "gpu_rows_per_second": round(size / infer_seconds, 1),
            "write_seconds": round(write_seconds, 2),
            "end_to_end_seconds": round(e2e_seconds, 2),
            "end_to_end_rows_per_second": round(e2e_rate, 1),
            "peak_vram_mb": peak_vram,
            "peak_working_set_mb": peak_working_set_mb(),
            "low_confidence_rows": low_conf,
            "low_confidence_ratio": round(low_conf / size, 4),
            "projected_national_seconds": round(NATIONAL_ROWS / e2e_rate, 0),
            "projected_national_hours": round(NATIONAL_ROWS / e2e_rate / 3600, 2),
            "projected_low_confidence_national": int(round(low_conf / size * NATIONAL_ROWS)),
        }
        results.append(result)
        print(json.dumps(result, ensure_ascii=False), flush=True)

    rejection_rate = sum(rejected.values()) / max(seen, 1)
    final = results[-1]
    within_budget = final["projected_national_hours"] <= 36
    report = {
        "benchmark_version": "classification-throughput-1.0.0",
        "generated_at_utc": utcnow(),
        "model_version": json.loads((DELIV / "model_training" / "model_training_manifest.json")
                                    .read_text(encoding="utf-8")).get("model_version")
        if (DELIV / "model_training" / "model_training_manifest.json").exists() else None,
        "encoder": config["encoder_dir"],
        "batch_size": args.batch,
        "sampling": "first usable rows in overlay part order (deterministic)",
        "parts_scanned": parts_scanned,
        "rows_scanned": seen,
        "usable_rows": len(pool_texts),
        "unique_usable_hashes": len(pool_hashes),
        "rejection_rate_scanned_window": round(rejection_rate, 4),
        "rejection_status_counts": rejected,
        "read_seconds": round(read_seconds, 2),
        "gate_seconds": round(gate_seconds, 2),
        "sizes": results,
        "national_rows": NATIONAL_ROWS,
        "cost_estimate_cny": 0,
        "cost_note": "local RTX 4060 Laptop; no rental, no data upload",
        "local_4060_sufficient": within_budget,
        "suitability_note": ("projected end-to-end within 36h on local GPU"
                             if within_budget else
                             "projected beyond 36h; escalated compute requires explicit approval"),
    }
    (OUT / "classification_throughput.json").write_text(
        json.dumps(report, ensure_ascii=False, indent=1), encoding="utf-8")

    table_rows = "\n".join(
        f"| {r['inputs']:,} | {r['unique_model_inputs']:,} | {r['gpu_rows_per_second']:,} | "
        f"{r['end_to_end_rows_per_second']:,} | {r['peak_vram_mb']:,} | {r['low_confidence_ratio']:.2%} | "
        f"{r['projected_national_hours']} |"
        for r in results)
    md = f"""# CLASSIFICATION_THROUGHPUT_REPORT（Gate 6.1）

- 生成时间（UTC）：{report['generated_at_utc']}
- 候选模型：`{report['model_version']}`（encoder `{config['encoder_dir']}`）
- 批大小：{args.batch}；采样：Overlay 分区顺序前缀（确定性），共扫描 {parts_scanned} 个分区、{seen:,} 行
- 扫描窗口拒识率：{rejection_rate:.2%}（隐私门控/空文本，见 JSON）

| 输入 | 唯一模型输入 | GPU 行/秒 | 端到端行/秒 | 峰值显存 MiB | 低置信度占比 | 全国预计小时 |
| --- | --- | --- | --- | --- | --- | --- |
{table_rows}

- 全国预计时间：{final['projected_national_hours']} 小时（{NATIONAL_ROWS:,} 行，端到端含写出）
- 预计大模型复核量（低置信度 < {LOW_CONF}）：约 {final['projected_low_confidence_national']:,} 行/全国
- 本地 4060 是否满足：{'是' if within_budget else '否（需另行审批算力，不擅自租用/上传）'}
- 成本：本方案为本地推理，费用按 0 元计；未使用云端算力。
- 说明：基准与生产推理共用同一 checkpoint、分词、掩码与批处理路径；缓存未启用（cache_hits=0）。
"""
    (OUT / "CLASSIFICATION_THROUGHPUT_REPORT.md").write_text(md, encoding="utf-8")
    print(json.dumps({"benchmark_done": True,
                      "local_4060_sufficient": within_budget,
                      "projected_hours": final["projected_national_hours"]}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
