"""Gate 3: LLM-assisted annotation of the 6,250-row release (three passes).

Pass A  Qwen2.5-3B-Instruct   main annotator
Pass B  Qwen2.5-1.5B-Instruct independent reviewer (different model)
Pass C  rule-based arbitration; disagreements go to a third Qwen-3B call
        with both candidate labels supplied as context.

Every row is re-gated through build_safe_model_input(purpose=llm_annotation)
with the Gate 1 quarantine registry and registered remediations.  Each pass
appends to its own JSONL with per-batch flush, so an interrupted run resumes
from the last completed batch (``--pass a|b|c|all``).

Final outputs (llm_annotations/):
  annotation_pass_a.jsonl / _b.jsonl / _arbitration.jsonl
  annotation_llm_final.parquet         message_id -> l1/l2/agreement/status
  annotation_llm_manifest.json         agreement stats, provenance, caveats

Status vocabulary: these are TEACHER labels (LLM-assisted candidates), not
human gold; no row claims manual approval.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import yaml

ROOT = Path(os.environ.get("RADS_PROJECT_ROOT",
                    str(Path(__file__).resolve().parents[4])))
REPO = Path(os.environ.get("RADS_PIPELINE_ROOT",
                    str(Path(__file__).resolve().parents[1])))
DELIV = ROOT / "_phase4_semantic_delivery"
OUT_DIR = DELIV / "llm_annotations"
SRC_PARQUET = ROOT / "_phase3_classification_statistics" / "annotation_release" / "annotation_all.parquet"
TAXONOMY = REPO / "configs" / "taxonomy_v1_frozen.yaml"
QUARANTINE = DELIV / "privacy" / "privacy_case_registry_quarantine_ids.json"
REMEDIATIONS = DELIV / "privacy" / "registry" / "annotation_remediations.json"
MODEL_A = DELIV / "model_cache" / "Qwen--Qwen2.5-3B-Instruct"
MODEL_B = DELIV / "model_cache" / "Qwen--Qwen2.5-1.5B-Instruct"

sys.path.insert(0, str(REPO / "src"))
from national_agent.phase4.safe_input import (  # noqa: E402
    build_safe_model_input,
    load_quarantine_registry,
)

ADDRESS_UNIT_RE = re.compile(r"\d{2,}(?=(?:号|栋|室|层|单元|弄))")
MAX_INPUT_CHARS = 300
BATCH = int(os.environ.get("ANNOT_BATCH", "1"))  # 8GB 4060: batch 2 OOM'd after ~3.4k rows
MAX_NEW = 48
MAX_PROMPT_TOKENS = 1536      # 768 cut the assistant header for normal rows (66% invalid run)

SYSTEM = (
    "你是政务热线诉求分类专家。依据给定标签体系，为每条诉求选择唯一的一级主题编号和二级议题名称。"
    "l2 必须是所选 l1 冒号后列表中的一项，原样照抄，不得改写或组合。"
    "只输出JSON：{\"l1\":\"<编号，如 c01>\",\"l2\":\"<二级议题名>\",\"confidence\":<0到1的小数>}"
)


def _norm_name(name: str) -> str:
    return (name.strip().replace("（", "(").replace("）", ")")
            .replace(" ", "").replace("　", ""))


def parse_answer(answer: str, l2_map: dict[str, list[str]]) -> dict:
    payload = {}
    decoder = json.JSONDecoder()
    start = answer.find("{")
    while start >= 0:
        try:
            payload, _ = decoder.raw_decode(answer, start)
            break
        except json.JSONDecodeError:
            start = answer.find("{", start + 1)
            payload = {}
    l1 = _norm_name(str(payload.get("l1") or "")).lower()
    l2 = _norm_name(str(payload.get("l2") or ""))
    try:
        confidence = float(payload.get("confidence"))
    except (TypeError, ValueError):
        confidence = None
    if l1 not in l2_map:
        return {"l1": None, "l2": None, "confidence": confidence, "valid": False}
    canonical = {_norm_name(n): n for n in l2_map[l1]}
    if l2 not in canonical:
        matched = [canonical[n] for n in canonical if n and (n in l2 or l2 in n)]
        l2 = matched[0] if matched else None
    else:
        l2 = canonical[l2]
    return {"l1": l1, "l2": l2, "confidence": confidence, "valid": l2 is not None}


def taxonomy_prompt() -> tuple[str, dict[str, list[str]]]:
    doc = yaml.safe_load(TAXONOMY.read_text(encoding="utf-8"))
    lines = []
    l2_map: dict[str, list[str]] = {}
    for label in doc["labels"]:
        l1 = label["label_id"].split("_")[0]
        names = [entry["l2_name"] for entry in label["secondary"]]
        l2_map[l1] = names
        lines.append(f"{l1} {label['name']}：{'、'.join(names)}")
    return "\n".join(lines), l2_map


def load_remediations() -> dict[str, str]:
    if not REMEDIATIONS.exists():
        return {}
    doc = json.loads(REMEDIATIONS.read_text(encoding="utf-8"))
    rule = doc.get("rule") or "mask_digit_runs_before_address_unit_suffix"
    return {str(row["message_id"]): rule for row in doc.get("rows", []) if row.get("message_id")}


def load_rows() -> list[dict]:
    table = pq.read_table(SRC_PARQUET, columns=[
        "message_id", "dataset_split", "sample_roles", "title_masked", "content_masked"])
    quarantine = load_quarantine_registry(QUARANTINE) if QUARANTINE.exists() else frozenset()
    remediations = load_remediations()
    rows = []
    dropped = 0
    for row in table.to_pylist():
        message_id = str(row["message_id"])
        title = str(row.get("title_masked") or "")
        content = str(row.get("content_masked") or "")
        rule = remediations.get(message_id)
        if rule:
            content = ADDRESS_UNIT_RE.sub("***", content)
        safe = build_safe_model_input(
            message_id=message_id,
            row={"title_masked": title, "content_masked": content},
            purpose="llm_annotation",
            quarantine_ids=quarantine,
        )
        if not safe.usable:
            dropped += 1
            continue
        rows.append({
            "message_id": message_id,
            "dataset_split": row.get("dataset_split") or "",
            "sample_roles": row.get("sample_roles") or "",
            "text": safe.text[:MAX_INPUT_CHARS],
            "input_hash": safe.input_hash,
        })
    print(json.dumps({"rows": len(rows), "dropped_by_gate": dropped}), flush=True)
    return rows


def user_prompt(taxonomy_text: str, text: str) -> str:
    return f"标签体系：\n{taxonomy_text}\n\n诉求文本：\n{text}\n\n输出JSON。"


def _free_cuda() -> None:
    import gc
    gc.collect()
    try:
        import torch
        torch.cuda.empty_cache()
    except Exception:
        pass


class Engine:
    def __init__(self, model_dir: Path):
        import torch
        from transformers import AutoModelForCausalLM, AutoTokenizer
        self.torch = torch
        self.tokenizer = AutoTokenizer.from_pretrained(model_dir, local_files_only=True)
        self.tokenizer.padding_side = "left"
        if self.tokenizer.pad_token is None:
            self.tokenizer.pad_token = self.tokenizer.eos_token
        torch.cuda.empty_cache()
        self.model = AutoModelForCausalLM.from_pretrained(
            model_dir, torch_dtype=torch.bfloat16, device_map="cuda", local_files_only=True)
        self.model.eval()

    def generate(self, prompts: list[str]) -> list[str]:
        chats = [self.tokenizer.apply_chat_template(
            [{"role": "system", "content": SYSTEM}, {"role": "user", "content": prompt}],
            tokenize=False, add_generation_prompt=True) for prompt in prompts]
        inputs = self.tokenizer(chats, return_tensors="pt", padding=True,
                                truncation=True, max_length=MAX_PROMPT_TOKENS).to(self.model.device)
        self.last_max_prompt = int(inputs["attention_mask"].sum(dim=1).max())
        if self.last_max_prompt >= MAX_PROMPT_TOKENS:
            print(json.dumps({"warning": "prompt_at_cap", "tokens": self.last_max_prompt}), flush=True)
        with self.torch.inference_mode():
            out = self.model.generate(**inputs, max_new_tokens=MAX_NEW, do_sample=False,
                                      pad_token_id=self.tokenizer.eos_token_id)
        prompt_len = inputs["input_ids"].shape[1]
        return self.tokenizer.batch_decode(out[:, prompt_len:], skip_special_tokens=True)


def generate_resilient(engine: "Engine", prompts: list[str]) -> list[str]:
    try:
        return engine.generate(prompts)
    except RuntimeError as exc:
        if "out of memory" not in str(exc).lower():
            raise
        # after a CUDA OOM the context is unusable; fail fast and resume from JSONL
        print(json.dumps({"fatal": "cuda_oom", "n": len(prompts)}), flush=True)
        raise


def run_pass(tag: str, model_dir: Path, rows: list[dict], taxonomy_text: str,
             l2_map: dict[str, list[str]]) -> None:
    out_path = OUT_DIR / f"annotation_pass_{tag}.jsonl"
    done: set[str] = set()
    if out_path.exists():
        for line in out_path.read_text(encoding="utf-8").splitlines():
            if line.strip():
                done.add(json.loads(line)["message_id"])
    todo = [row for row in rows if row["message_id"] not in done]
    print(json.dumps({"pass": tag, "todo": len(todo), "resume_done": len(done)}), flush=True)
    if not todo:
        return
    engine = Engine(model_dir)
    t0 = time.time()
    written = 0
    valid_count = 0
    with out_path.open("a", encoding="utf-8") as handle:
        for start in range(0, len(todo), BATCH):
            batch = todo[start:start + BATCH]
            answers = generate_resilient(engine, [user_prompt(taxonomy_text, row["text"]) for row in batch])
            for row, answer in zip(batch, answers):
                parsed = parse_answer(answer, l2_map)
                written += 1
                valid_count += 1 if parsed["valid"] else 0
                handle.write(json.dumps({
                    "message_id": row["message_id"],
                    "l1": parsed["l1"],
                    "l2": parsed["l2"],
                    "confidence": parsed["confidence"],
                    "valid": parsed["valid"],
                    "model": model_dir.name,
                }, ensure_ascii=False) + "\n")
            handle.flush()
            if (start // BATCH + 1) % 10 == 0:
                engine.torch.cuda.empty_cache()
            if (start // BATCH + 1) % 20 == 0:
                rate = written / max(time.time() - t0, 1e-9)
                print(json.dumps({"pass": tag, "done": written,
                                  "rate": round(rate, 2),
                                  "valid_rate": round(valid_count / max(written, 1), 3),
                                  "max_prompt_tokens": getattr(engine, "last_max_prompt", None)}), flush=True)
    print(json.dumps({"pass": tag, "finished": True,
                      "elapsed": round(time.time() - t0, 1)}), flush=True)
    del engine
    _free_cuda()


def load_jsonl_map(path: Path) -> dict[str, dict]:
    out: dict[str, dict] = {}
    if path.exists():
        for line in path.read_text(encoding="utf-8").splitlines():
            if line.strip():
                row = json.loads(line)
                out[row["message_id"]] = row
    return out


def l2_only_prompt(l1: str, l2_map: dict[str, list[str]], text: str) -> str:
    options = "\n".join(f"- {name}" for name in l2_map[l1])
    return (f"一级主题已确定为 {l1}。请从下列二级议题中选出最贴合诉求文本的一项：\n{options}\n\n"
            f"诉求文本：\n{text}\n\n只输出JSON：{{\"l2\":\"<二级议题名>\",\"confidence\":<0到1的小数>}}")


def parse_l2_only(answer: str, l1: str, l2_map: dict[str, list[str]]) -> str | None:
    payload = {}
    decoder = json.JSONDecoder()
    start = answer.find("{")
    while start >= 0:
        try:
            payload, _ = decoder.raw_decode(answer, start)
            break
        except json.JSONDecodeError:
            start = answer.find("{", start + 1)
            payload = {}
    l2 = _norm_name(str(payload.get("l2") or ""))
    canonical = {_norm_name(n): n for n in l2_map[l1]}
    if l2 in canonical:
        return canonical[l2]
    matched = [canonical[n] for n in canonical if n and (n in l2 or l2 in n)]
    return matched[0] if matched else None


def run_arbitration(rows: list[dict], taxonomy_text: str, l2_map: dict[str, list[str]]) -> None:
    pass_a = load_jsonl_map(OUT_DIR / "annotation_pass_a.jsonl")
    pass_b = load_jsonl_map(OUT_DIR / "annotation_pass_b.jsonl")
    out_path = OUT_DIR / "annotation_pass_arbitration.jsonl"
    done = load_jsonl_map(out_path)
    need_third: list[dict] = []
    rule_decisions: list[dict] = []
    for row in rows:
        mid = row["message_id"]
        if mid in done:
            continue
        a, b = pass_a.get(mid), pass_b.get(mid)
        if a is None or b is None:
            continue
        a_ok = a["l1"] is not None
        b_ok = b["l1"] is not None
        if a_ok and b_ok and a["l1"] == b["l1"]:
            if a["l2"] and a["l2"] == b["l2"]:
                rule_decisions.append({"message_id": mid, "l1": a["l1"], "l2": a["l2"],
                                       "agreement": "l1_l2_agree", "arbiter": "none"})
            else:
                l2 = a["l2"] or b["l2"]
                rule_decisions.append({"message_id": mid, "l1": a["l1"], "l2": l2,
                                       "agreement": "l1_agree_l2_conflict",
                                       "arbiter": "pass_a_l2"})
        elif a_ok and not b_ok:
            rule_decisions.append({"message_id": mid, "l1": a["l1"], "l2": a["l2"],
                                   "agreement": "reviewer_invalid", "arbiter": "pass_a"})
        elif b_ok and not a_ok:
            rule_decisions.append({"message_id": mid, "l1": b["l1"], "l2": b["l2"],
                                   "agreement": "annotator_invalid", "arbiter": "pass_b"})
        else:
            need_third.append({"row": row, "a": a, "b": b})

    print(json.dumps({"rule_decisions": len(rule_decisions), "third_pass": len(need_third),
                      "resume_done": len(done)}), flush=True)

    text_by_id = {row["message_id"]: row["text"] for row in rows}
    engine = None
    written = 0
    unresolved = 0
    oom_reloads = 0
    oom_fallbacks = 0

    def safe_generate(prompt: str) -> tuple[str, str]:
        nonlocal engine, oom_reloads, oom_fallbacks
        try:
            if engine is None:
                engine = Engine(MODEL_A)
            return engine.generate([prompt])[0], "3b"
        except RuntimeError as exc:
            if "out of memory" not in str(exc).lower():
                raise
            oom_reloads += 1
            print(json.dumps({"oom": "reload_3b", "n": oom_reloads}), flush=True)
            engine = None
            _free_cuda()
            engine = Engine(MODEL_A)
            try:
                return engine.generate([prompt])[0], "3b"
            except RuntimeError as exc2:
                if "out of memory" not in str(exc2).lower():
                    raise
                oom_fallbacks += 1
                print(json.dumps({"oom": "fallback_1p5b", "n": oom_fallbacks}), flush=True)
                engine = None
                _free_cuda()
                engine = Engine(MODEL_B)
                return engine.generate([prompt])[0], "1p5b"

    def l2_repair(decision: dict) -> dict:
        nonlocal unresolved
        if decision.get("l1") and not decision.get("l2"):
            prompt = l2_only_prompt(
                decision["l1"], l2_map,
                text_by_id.get(decision["message_id"], "")[:MAX_INPUT_CHARS])
            answer, _model = safe_generate(prompt)
            resolved = parse_l2_only(answer, decision["l1"], l2_map)
            if resolved:
                decision["l2"] = resolved
                decision["arbiter"] = str(decision.get("arbiter") or "none") + "+l2_pass"
        if decision.get("l1") and not decision.get("l2"):
            unresolved += 1
        return decision

    def flush(decision: dict) -> None:
        nonlocal written
        handle.write(json.dumps(decision, ensure_ascii=False) + "\n")
        handle.flush()
        written += 1

    out_path.parent.mkdir(parents=True, exist_ok=True)
    with out_path.open("a", encoding="utf-8") as handle:
        for decision in rule_decisions:
            flush(l2_repair(decision))
        print(json.dumps({"rule_flushed": len(rule_decisions)}), flush=True)
        if need_third:
            if engine is None:
                engine = Engine(MODEL_A)
            for start in range(0, len(need_third), BATCH):
                batch = need_third[start:start + BATCH]
                prompts = []
                for item in batch:
                    prompts.append(
                        user_prompt(taxonomy_text, item["row"]["text"]) +
                        f"\n\n两名标注员给出了不同答案：A={item['a']['l1']}/{item['a']['l2']}，"
                        f"B={item['b']['l1']}/{item['b']['l2']}。请裁决并输出最终JSON。")
                answers = []
                for prompt in prompts:
                    answer, model_tag = safe_generate(prompt)
                    answers.append((answer, model_tag))
                for item, (answer, model_tag) in zip(batch, answers):
                    parsed = parse_answer(answer, l2_map)
                    if parsed["l1"]:
                        arbiter = "third_pass" if model_tag == "3b" else "third_pass_1p5b"
                        l1, l2 = parsed["l1"], parsed["l2"]
                    elif item["a"]["l1"]:
                        l1, l2, arbiter = item["a"]["l1"], item["a"]["l2"], "fallback_a"
                    elif item["b"]["l1"]:
                        l1, l2, arbiter = item["b"]["l1"], item["b"]["l2"], "fallback_b"
                    else:
                        l1, l2, arbiter = None, None, "unresolved"
                    flush(l2_repair({"message_id": item["row"]["message_id"], "l1": l1,
                                     "l2": l2, "agreement": "l1_disagree",
                                     "arbiter": arbiter}))
                if (start // BATCH + 1) % 100 == 0:
                    print(json.dumps({"third_pass_done": start + len(batch),
                                      "written_total": written,
                                      "oom_reloads": oom_reloads,
                                      "oom_fallbacks": oom_fallbacks}), flush=True)
                if (start // BATCH + 1) % 200 == 0:
                    _free_cuda()
    print(json.dumps({"l2_unresolved": unresolved, "arbitration_written": written,
                      "oom_reloads": oom_reloads, "oom_fallbacks": oom_fallbacks}), flush=True)
    if engine is not None:
        del engine
        _free_cuda()


def finalize(rows: list[dict]) -> int:
    arb = load_jsonl_map(OUT_DIR / "annotation_pass_arbitration.jsonl")
    pass_a = load_jsonl_map(OUT_DIR / "annotation_pass_a.jsonl")
    pass_b = load_jsonl_map(OUT_DIR / "annotation_pass_b.jsonl")
    records = []
    stats = {"rows": 0, "l1_l2_agree": 0, "l1_agree_l2_conflict": 0, "l1_disagree": 0,
             "reviewer_invalid": 0, "annotator_invalid": 0, "unresolved": 0}
    for row in rows:
        mid = row["message_id"]
        decision = arb.get(mid)
        a, b = pass_a.get(mid), pass_b.get(mid)
        if decision is None:
            stats["unresolved"] += 1
            fallback = a if (a and a.get("l1")) else (b if (b and b.get("l1")) else None)
            records.append({
                "message_id": mid,
                "dataset_split": row["dataset_split"],
                "sample_roles": row["sample_roles"],
                "input_hash": row["input_hash"],
                "l1_id": fallback["l1"] if fallback else None,
                "l2_name": fallback["l2"] if fallback else None,
                "agreement": "unresolved",
                "arbiter": "missing_decision",
                "annotator_l1": a["l1"] if a else None,
                "annotator_l2": a["l2"] if a else None,
                "reviewer_l1": b["l1"] if b else None,
                "reviewer_l2": b["l2"] if b else None,
                "annotation_label_status": "llm_teacher_candidate",
                "is_gold": False,
                "manual_approval_claimed": False,
            })
            continue
        stats["rows"] += 1
        stats[decision["agreement"]] = stats.get(decision["agreement"], 0) + 1
        l1_value = decision["l1"]
        l2_value = decision["l2"]
        row_status = "ok" if (l1_value and l2_value) else ("missing_l2" if l1_value else "unresolved")
        records.append({
            "message_id": mid,
            "dataset_split": row["dataset_split"],
            "sample_roles": row["sample_roles"],
            "input_hash": row["input_hash"],
            "l1_id": l1_value,
            "l2_name": l2_value,
            "row_status": row_status,
            "agreement": decision["agreement"],
            "arbiter": decision["arbiter"],
            "annotator_l1": a["l1"] if a else None,
            "annotator_l2": a["l2"] if a else None,
            "reviewer_l1": b["l1"] if b else None,
            "reviewer_l2": b["l2"] if b else None,
            "annotation_label_status": "llm_teacher_candidate",
            "is_gold": False,
            "manual_approval_claimed": False,
        })
    table = pa.Table.from_pylist(records)
    pq.write_table(table, OUT_DIR / "annotation_llm_final.parquet")
    l1_dist: dict[str, int] = {}
    status_counts = {"ok": 0, "missing_l2": 0, "unresolved": 0}
    for record in records:
        status_counts[record.get("row_status", "unresolved")] = \
            status_counts.get(record.get("row_status", "unresolved"), 0) + 1
        if record["l1_id"]:
            l1_dist[record["l1_id"]] = l1_dist.get(record["l1_id"], 0) + 1
    unresolved_l1 = sum(1 for r in records if r["l1_id"] is None)
    missing_l2 = sum(1 for r in records if r["l1_id"] is not None and not r["l2_name"])
    agreement_rate = {
        "l1_agreement": round((stats["rows"] - stats["l1_disagree"]) / max(stats["rows"], 1), 4),
        "l1_l2_agreement": round(stats["l1_l2_agree"] / max(stats["rows"], 1), 4),
    }
    manifest = {
        "annotation_version": "phase4-llm-annotation-1.0.0",
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "taxonomy_version": "phase4-taxonomy-1.0.0",
        "annotator_model": MODEL_A.name,
        "reviewer_model": MODEL_B.name,
        "arbiter_model": MODEL_A.name,
        "rows_total": len(rows),
        "rows_final": len(records),
        "stats": stats,
        "row_status_counts": status_counts,
        "agreement_rate": agreement_rate,
        "l1_distribution": dict(sorted(l1_dist.items(), key=lambda kv: -kv[1])),
        "unresolved_l1_rows": unresolved_l1,
        "missing_l2_rows": missing_l2,
        "status_vocabulary": "TEACHER_LABEL_AGREEMENT_NOT_HUMAN_ACCURACY",
        "is_gold": False,
        "manual_approval_claimed": False,
        "privacy_gate": "build_safe_model_input purpose=llm_annotation (quarantine + remediations)",
        "raw_text_logged": False,
    }
    (OUT_DIR / "annotation_llm_manifest.json").write_text(
        json.dumps(manifest, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps(manifest, ensure_ascii=False)[:800], flush=True)
    return 0


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--pass", dest="passes", default="all",
                        choices=["a", "b", "c", "all", "final"])
    args = parser.parse_args()
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    taxonomy_text, l2_map = taxonomy_prompt()
    rows = load_rows()
    if args.passes in ("a", "all"):
        run_pass("a", MODEL_A, rows, taxonomy_text, l2_map)
    if args.passes in ("b", "all"):
        run_pass("b", MODEL_B, rows, taxonomy_text, l2_map)
    if args.passes in ("c", "all"):
        run_arbitration(rows, taxonomy_text, l2_map)
    if args.passes in ("final", "all"):
        return finalize(rows)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
