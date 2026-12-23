"""Pure stdlib writeback record validator for Phase 10 (zero third-party dependencies, ZERO network I/O).

Validates a single writeback JSON object against taxonomy rads-taxonomy-v0.2-l2-confirmed (18 L1, active 158 L2).
Does NOT write classification_status='OK' (only AI_LABELED_PENDING_QC allowed before quality sampling acceptance).
"""
from __future__ import annotations

import re
from typing import Any

TAXONOMY_VERSION = "rads-taxonomy-v0.2-l2-confirmed"
L1_IDS = [f"L{i:02d}" for i in range(1, 19)]
L1_RE = re.compile(r"^L(0[1-9]|1[0-8])$")
L2_RE = re.compile(r"^T\d{3}$")
FORBIDDEN_L2 = {"T149", "T022", "T028"}  # T149 merged into T150; T022/T028 unused in source Excel
NATURE_ALLOWED = {"投诉", "咨询", "建议", "举报", "求助", "表扬", "其他", "未知"}
SENTIMENT_ALLOWED = {"负面", "中性", "正面", "混合", "未知"}
CLASSIFICATION_STATUS_ALLOWED = {"AI_LABELED_PENDING_QC"}  # never 'OK' before human/stratified QC acceptance
REQUIRED_KEYS = (
    "record_id", "input_content_hash", "prompt_version", "model_name", "taxonomy_version",
    "primary_l1_id", "primary_l2_id", "secondary_l2", "nature", "sentiment",
    "classification_status", "labeled_at_utc",
)


def load_l2_to_l1_map(taxonomy_json_path: str) -> dict[str, str]:
    import json
    data = json.loads(open(taxonomy_json_path, encoding="utf-8").read())
    m = data.get("l2_to_l1")
    if not isinstance(m, dict) or len(m) != 158:
        raise ValueError(f"expected active l2_to_l1 size 158, got {None if m is None else len(m)}")
    return m


def validate_record(rec: dict[str, Any], l2_to_l1: dict[str, str], expected_record_id: str | None = None,
                    expected_input_content_hash: str | None = None) -> tuple[bool, list[str]]:
    errs: list[str] = []
    if not isinstance(rec, dict):
        return False, ["record_not_object"]
    for k in REQUIRED_KEYS:
        if k not in rec:
            errs.append(f"missing_required:{k}")
    if errs:
        return False, errs
    rid = rec["record_id"]
    if not isinstance(rid, str) or not rid:
        errs.append("record_id_not_nonempty_string")
    if expected_record_id is not None and rid != expected_record_id:
        errs.append("record_id_mismatch_batch_member")
    ich = rec["input_content_hash"]
    if not isinstance(ich, str) or len(ich) != 64:
        errs.append("input_content_hash_not_sha256_hex64")
    if expected_input_content_hash is not None and ich != expected_input_content_hash:
        errs.append("input_content_hash_mismatch")
    if rec["taxonomy_version"] != TAXONOMY_VERSION:
        errs.append("taxonomy_version_mismatch")
    for k in ("prompt_version", "model_name", "labeled_at_utc"):
        if not isinstance(rec[k], str) or not rec[k]:
            errs.append(f"{k}_not_nonempty_string")

    l1 = rec["primary_l1_id"]
    if not isinstance(l1, str) or not L1_RE.match(l1):
        errs.append("primary_l1_id_invalid_must_be_L01_to_L18")

    l2 = rec["primary_l2_id"]
    if l2 is not None:
        if not isinstance(l2, str) or not L2_RE.match(l2):
            errs.append("primary_l2_id_invalid_format")
        elif l2 in FORBIDDEN_L2 or l2 not in l2_to_l1:
            errs.append(f"primary_l2_id_inactive_or_forbidden:{l2}")
        elif isinstance(l1, str) and l2_to_l1.get(l2) != l1:
            errs.append(f"primary_l2_l1_hierarchy_mismatch:l2_parent={l2_to_l1.get(l2)}!=primary_l1={l1}")

    sec = rec["secondary_l2"]
    if not isinstance(sec, list):
        errs.append("secondary_l2_must_be_list")
    else:
        seen_sec = set()
        for item in sec:
            if not isinstance(item, dict) or "l2_id" not in item or "score" not in item:
                errs.append("secondary_l2_item_needs_l2_id_and_score")
                continue
            sid = item["l2_id"]
            if not isinstance(sid, str) or sid in FORBIDDEN_L2 or sid not in l2_to_l1:
                errs.append(f"secondary_l2_invalid_id:{sid}")
            if sid in seen_sec:
                errs.append(f"secondary_l2_duplicate:{sid}")
            seen_sec.add(sid)
            sc = item["score"]
            if isinstance(sc, bool) or not isinstance(sc, (int, float)) or not (0.0 <= float(sc) <= 1.0):
                errs.append("secondary_l2_score_out_of_0_1")

    if rec["nature"] not in NATURE_ALLOWED:
        errs.append("nature_out_of_allowed_values")
    if rec["sentiment"] not in SENTIMENT_ALLOWED:
        errs.append("sentiment_out_of_allowed_values")
    if rec["classification_status"] not in CLASSIFICATION_STATUS_ALLOWED:
        errs.append("classification_status_must_remain_AI_LABELED_PENDING_QC_until_QC")

    # response_mode is NOT in default writeback schema (sample research only, disabled by default)
    if "response_mode" in rec:
        errs.append("response_mode_not_allowed_in_default_writeback")
    return len(errs) == 0, errs
