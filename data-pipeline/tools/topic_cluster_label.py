"""Gate 2: label BGE clusters with local Qwen2.5-3B-Instruct.

Each cluster's TF-IDF terms are presented to the local model together with
the frozen 18 L1 labels; the model returns strict JSON with an L1 id, a
proposed L2 name and a short justification cue.  All 80 prompts run
sequentially on the local GPU (no external endpoints, no raw text - only
aggregated term lists leave the cache).

Outputs (taxonomy/):
  cluster_labeling.jsonl   one row per cluster
  cluster_l1_weights.json  size-weighted L1 distribution
"""

from __future__ import annotations

import os

import json
import time
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(os.environ.get("RADS_PROJECT_ROOT",
                    str(Path(__file__).resolve().parents[4])))
OUT_DIR = ROOT / "_phase4_semantic_delivery" / "taxonomy"
MODEL_DIR = ROOT / "_phase4_semantic_delivery" / "model_cache" / "Qwen--Qwen2.5-3B-Instruct"
TERMS = OUT_DIR / "cluster_terms.jsonl"

L1 = [
    ("c01_housing", "住房"),
    ("c02_urban_planning_construction_renewal", "城市规划建设与更新"),
    ("c03_urban_management", "城市管理"),
    ("c04_public_utilities", "公用事业"),
    ("c05_transport", "交通出行"),
    ("c06_education", "教育"),
    ("c07_healthcare", "医疗"),
    ("c08_social_security_assistance", "社会保障与社会救助"),
    ("c09_labor_employment_income", "劳动就业收入"),
    ("c10_environmental_pollution", "环境污染"),
    ("c11_public_safety", "公共安全"),
    ("c12_market_regulation_consumer", "市场监管与消费维权"),
    ("c13_finance", "金融理财"),
    ("c14_culture_sports_tourism", "文体旅游"),
    ("c15_agriculture_rural", "农业农村"),
    ("c16_civil_affairs", "民政与社会事务"),
    ("c17_government_services", "政务服务"),
    ("c18_other_comprehensive", "其他/综合"),
]

SYSTEM = (
    "你是政务热线主题分类专家。给定一个语料簇的关键词列表，判断该簇属于哪个一级主题，"
    "并给出一个不超过10字的二级议题名称。只输出JSON，不要解释。"
)

USER_TMPL = """一级主题（编号与名称）：
{l1lines}

簇关键词：
{terms}

输出JSON：{{"l1_id": "<编号>", "l2_name": "<二级议题名称>", "note": "<归类依据，10字内>"}}"""


def main() -> int:
    import torch
    from transformers import AutoModelForCausalLM, AutoTokenizer

    clusters = [json.loads(line) for line in TERMS.read_text(encoding="utf-8").splitlines() if line.strip()]
    l1lines = "\n".join(f"{cid}: {name}" for cid, name in L1)
    tokenizer = AutoTokenizer.from_pretrained(MODEL_DIR, local_files_only=True)
    model = AutoModelForCausalLM.from_pretrained(
        MODEL_DIR, torch_dtype=torch.bfloat16, device_map="cuda", local_files_only=True)
    model.eval()

    out_path = OUT_DIR / "cluster_labeling.jsonl"
    weights: dict[str, float] = {}
    t0 = time.time()
    with out_path.open("w", encoding="utf-8") as handle:
        for item in clusters:
            terms = "、".join(item["terms"][:20])
            messages = [
                {"role": "system", "content": SYSTEM},
                {"role": "user", "content": USER_TMPL.format(l1lines=l1lines, terms=terms)},
            ]
            text = tokenizer.apply_chat_template(messages, tokenize=False, add_generation_prompt=True)
            inputs = tokenizer([text], return_tensors="pt").to(model.device)
            with torch.inference_mode():
                out = model.generate(**inputs, max_new_tokens=96, do_sample=False,
                                     pad_token_id=tokenizer.eos_token_id)
            answer = tokenizer.decode(out[0][inputs["input_ids"].shape[1]:], skip_special_tokens=True)
            parsed = {"l1_id": None, "l2_name": None, "note": ""}
            start, end = answer.find("{"), answer.rfind("}")
            if start >= 0 and end > start:
                try:
                    parsed = json.loads(answer[start:end + 1])
                except json.JSONDecodeError:
                    pass
            l1_id = str(parsed.get("l1_id") or "")
            valid = {cid for cid, _ in L1}
            if l1_id not in valid:
                l1_id = "c18_other_comprehensive"
            l2_name = str(parsed.get("l2_name") or "").strip()[:20]
            weights[l1_id] = weights.get(l1_id, 0.0) + item["size"]
            handle.write(json.dumps({
                "cluster": item["cluster"],
                "size": item["size"],
                "l1_id": l1_id,
                "l2_name": l2_name,
                "note": str(parsed.get("note") or ""),
                "raw_answer_digest_free": True,
            }, ensure_ascii=False) + "\n")
            print(json.dumps({"cluster": item["cluster"], "l1": l1_id, "l2": l2_name},
                             ensure_ascii=False), flush=True)
    total = sum(weights.values()) or 1.0
    summary = {
        "labeling_version": "cluster-labeling-1.0.0",
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "model": str(MODEL_DIR),
        "clusters": len(clusters),
        "elapsed_seconds": round(time.time() - t0, 1),
        "l1_weights": {k: round(v, 1) for k, v in sorted(weights.items(), key=lambda kv: -kv[1])},
        "l1_share": {k: round(v / total, 4) for k, v in sorted(weights.items(), key=lambda kv: -kv[1])},
    }
    (OUT_DIR / "cluster_l1_weights.json").write_text(
        json.dumps(summary, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps({"done": True, "elapsed": summary["elapsed_seconds"]}, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
