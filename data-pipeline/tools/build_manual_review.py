"""Gate 4: build the 200-row manual review workbook (xlsxwriter).

Selection (deterministic):
  representative 150 rows - stratified by final L1 x L2 (proportional
      allocation, lowest message_id wins within a stratum)
  hard 50 rows - prioritised classes: l1_disagree arbitration outcomes,
      low annotator confidence, and reviewer-invalid rows, then lowest
      message_id tie-break.

Workbook: 审核包 sheet + hidden 字典 sheet; 人工L1 dropdown lists the 18 L1
ids+names; 人工L2 validation uses INDIRECT("L2_"&<L1 code>) so the dropdown
follows the chosen L1.  Text cells carry masked (and remediated) content
only: the workbook never contains raw unmasked text.

Outputs (manual_review/):
  人工审核200条.xlsx
  manual_review_manifest.json
"""

from __future__ import annotations

import os

import json
import re
import sys
from datetime import datetime, timezone
from pathlib import Path

import pyarrow.parquet as pq
import yaml

ROOT = Path(os.environ.get("RADS_PROJECT_ROOT",
                    str(Path(__file__).resolve().parents[4])))
REPO = Path(os.environ.get("RADS_PIPELINE_ROOT",
                    str(Path(__file__).resolve().parents[1])))
DELIV = ROOT / "_phase4_semantic_delivery"
OUT_DIR = DELIV / "manual_review"
ANNOT = DELIV / "llm_annotations" / "annotation_executor_reviewed.parquet"
PASS_A = DELIV / "llm_annotations" / "annotation_pass_a.jsonl"
TAXONOMY = REPO / "configs" / "taxonomy_v1_frozen.yaml"
SRC_PARQUET = ROOT / "_phase3_classification_statistics" / "annotation_release" / "annotation_all.parquet"
QUARANTINE = DELIV / "privacy" / "privacy_case_registry_quarantine_ids.json"

sys.path.insert(0, str(REPO / "src"))
from national_agent.phase4.safe_input import build_safe_model_input, load_quarantine_registry  # noqa: E402

ADDRESS_UNIT_RE = re.compile(r"\d{2,}(?=(?:号|栋|室|层|单元|弄))")
REMEDIATIONS = DELIV / "privacy" / "registry" / "annotation_remediations.json"


def load_remediations() -> dict[str, str]:
    if not REMEDIATIONS.exists():
        return {}
    doc = json.loads(REMEDIATIONS.read_text(encoding="utf-8"))
    rule = doc.get("rule") or "mask_digit_runs_before_address_unit_suffix"
    return {str(r["message_id"]): rule for r in doc.get("rows", []) if r.get("message_id")}


def main() -> int:
    import xlsxwriter
    from xlsxwriter.utility import xl_col_to_name

    OUT_DIR.mkdir(parents=True, exist_ok=True)
    taxonomy = yaml.safe_load(TAXONOMY.read_text(encoding="utf-8"))
    l1_rows = [(lab["label_id"].split("_")[0], lab["name"],
                [e["l2_name"] for e in lab["secondary"]]) for lab in taxonomy["labels"]]
    l1_label = {code: f"{code} {name}" for code, name, _ in l1_rows}
    l2_of = {code: names for code, _, names in l1_rows}

    final = pq.read_table(ANNOT).to_pylist()
    conf = {}
    if PASS_A.exists():
        for line in PASS_A.read_text(encoding="utf-8").splitlines():
            if line.strip():
                row = json.loads(line)
                conf[row["message_id"]] = row.get("confidence")
    texts = {r["message_id"]: r for r in pq.read_table(SRC_PARQUET, columns=[
        "message_id", "title_masked", "content_masked", "city_code", "quarter"]).to_pylist()}
    remediations = load_remediations()
    quarantine = load_quarantine_registry(QUARANTINE) if QUARANTINE.exists() else frozenset()

    def masked_text(mid: str) -> tuple[str, str]:
        row = texts.get(mid, {})
        title = str(row.get("title_masked") or "")
        content = str(row.get("content_masked") or "")
        if mid in remediations:
            content = ADDRESS_UNIT_RE.sub("***", content)
        return title, content

    def safe_for_review(mid: str) -> bool:
        title, content = masked_text(mid)
        result = build_safe_model_input(
            message_id=mid,
            row={"title_masked": title, "content_masked": content},
            purpose="manual_review", quarantine_ids=quarantine)
        return result.usable

    # Representative: proportional per (l1,l2) stratum; only fully labelled,
    # safety-gated rows enter the workbook.
    strata: dict[tuple[str, str], list[dict]] = {}
    for row in final:
        if not row.get("l1_id") or not row.get("l2_name"):
            continue
        if not safe_for_review(row["message_id"]):
            continue
        strata.setdefault((row["l1_id"], row["l2_name"]), []).append(row)
    for bucket in strata.values():
        bucket.sort(key=lambda r: r["message_id"])
    total = len(final)
    quota = {key: max(1, round(150 * len(bucket) / total)) for key, bucket in strata.items()}
    chosen: list[dict] = []
    while sum(quota.values()) > 150:
        key = max(quota, key=lambda k: quota[k])
        if quota[key] > 1:
            quota[key] -= 1
        else:
            break
    for key in sorted(quota):
        chosen.extend(strata[key][:quota[key]])
    chosen = chosen[:150]

    taken = {row["message_id"] for row in chosen}
    hard_pool = [row for row in final
                 if row["message_id"] not in taken and safe_for_review(row["message_id"])]
    def hard_key(row: dict) -> tuple:
        low_conf = conf.get(row["message_id"])
        low_conf = low_conf if isinstance(low_conf, (int, float)) else 1.0
        return (0 if row["agreement"] == "l1_disagree" else 1, low_conf, row["message_id"])
    hard_pool.sort(key=hard_key)
    hard = hard_pool[:50]

    workbook = xlsxwriter.Workbook(str(OUT_DIR / "人工审核200条.xlsx"))
    header = workbook.add_format({"bold": True, "bg_color": "#DDEBF7", "border": 1})
    wrap = workbook.add_format({"text_wrap": True, "valign": "top", "border": 1})

    sheet = workbook.add_worksheet("审核包")
    columns = ["序号", "分组", "message_id", "城市", "季度", "标题（脱敏）", "内容（脱敏）",
               "模型L1", "模型L2", "模型一致性", "人工L1（下拉）", "人工L2（下拉）",
               "是否同意模型标签", "修改理由/备注"]
    for col, name in enumerate(columns):
        sheet.write(0, col, name, header)
    widths = [6, 10, 34, 8, 8, 32, 52, 8, 18, 14, 16, 22, 14, 30]
    for col, width in enumerate(widths):
        sheet.set_column(col, col, width)

    dict_sheet = workbook.add_worksheet("字典")
    dict_sheet.hide()
    dict_sheet.write(0, 0, "L1下拉")
    for idx, (code, name, _) in enumerate(l1_rows, start=1):
        dict_sheet.write(idx, 0, l1_label[code])
    for col_idx, (code, _name, names) in enumerate(l1_rows, start=1):
        dict_sheet.write(0, col_idx, code)
        for row_idx, name in enumerate(names, start=1):
            dict_sheet.write(row_idx, col_idx, name)
        # Excel rejects defined names that look like cell refs (c01..c18),
        # so L2 ranges are prefixed; INDIRECT below resolves the same prefix.
        col = xl_col_to_name(col_idx)
        workbook.define_name(f"L2_{code}", f"=字典!${col}$2:${col}${len(names) + 1}")

    rows = [{**row, "_group": "代表性"} for row in chosen] + \
           [{**row, "_group": "疑难"} for row in hard]
    for idx, row in enumerate(rows, start=1):
        mid = row["message_id"]
        title, content = masked_text(mid)
        sheet.write(idx, 0, idx)
        sheet.write(idx, 1, row["_group"])
        sheet.write(idx, 2, mid)
        sheet.write(idx, 3, str(texts.get(mid, {}).get("city_code") or ""))
        sheet.write(idx, 4, str(texts.get(mid, {}).get("quarter") or ""))
        sheet.write(idx, 5, title, wrap)
        sheet.write(idx, 6, content, wrap)
        sheet.write(idx, 7, str(row["l1_id"] or "").split("_")[0])
        sheet.write(idx, 8, str(row["l2_name"] or ""))
        sheet.write(idx, 9, row["agreement"])
        sheet.data_validation(idx, 10, idx, 10, {
            "validate": "list",
            "source": "=字典!$A$2:$A$19",
        })
        sheet.data_validation(idx, 11, idx, 11, {
            "validate": "list",
            "source": f'=INDIRECT("L2_"&LEFT($K{idx + 1},3))',
        })
        sheet.data_validation(idx, 12, idx, 12, {
            "validate": "list",
            "source": ["同意", "不同意", "部分同意"],
        })
        sheet.write(idx, 13, "")
    workbook.close()

    manifest = {
        "review_version": "manual-review-package-1.0.0",
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "taxonomy_version": "phase4-taxonomy-1.0.0",
        "annotation_version": "phase4-llm-annotation-1.0.0",
        "rows": {"representative": len(chosen), "hard": len(hard), "total": len(chosen) + len(hard)},
        "hard_priority": {
            "l1_disagree": sum(1 for r in hard if r["agreement"] == "l1_disagree"),
            "other": sum(1 for r in hard if r["agreement"] != "l1_disagree"),
        },
        "workbook": "manual_review/人工审核200条.xlsx",
        "privacy": "masked fields + registered remediations only; no raw text",
        "instructions": "人工L1从下拉选择；人工L2下拉随人工L1联动（INDIRECT 命名区域）；逐行给出同意/不同意/部分同意",
    }
    (OUT_DIR / "manual_review_manifest.json").write_text(
        json.dumps(manifest, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps(manifest, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
