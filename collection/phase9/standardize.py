"""Bronze whitelisted public fields -> raw layer record and masked research layer row."""
from __future__ import annotations

import datetime as dt
import hashlib
import json
from typing import Any

from .admin_map import BoardAdminMapper
from .hashes import (
    canonical_people_url,
    clean_text,
    content_date_hash_v2,
    content_hash_phase1,
    identity_from_link,
    normalized_body_hash,
)
from .privacy_guard import redact_and_check, rules_version

SCHEMA_VERSION = "rads-phase9-standard-message-1.0.0"
TAXONOMY_VERSION = "rads-taxonomy-v0.2-l2-confirmed"
SOURCE_ID = "people_cn_leader_board"
PLATFORM_ID = "liuyan.people.com.cn"
PLATFORM_KEY = "liuyan_people_com_cn"
CST = dt.timezone(dt.timedelta(hours=8), "Asia/Shanghai")


def epoch_to_iso(ts: Any) -> tuple[str | None, str | None]:
    """Return (YYYY-MM-DD date, YYYY-MM-DD HH:MM:SS local datetime) in Asia/Shanghai (+8)."""
    if ts in (None, "", 0, "0"):
        return None, None
    try:
        sec = int(ts)
        if sec > 10_000_000_000:  # milliseconds guard
            sec = sec // 1000
        d = dt.datetime.fromtimestamp(sec, tz=CST)
        return d.date().isoformat(), d.strftime("%Y-%m-%d %H:%M:%S")
    except (ValueError, OverflowError, OSError):
        return None, None




_MAPPER = None


def _get_mapper() -> BoardAdminMapper:
    global _MAPPER
    if _MAPPER is None:
        _MAPPER = BoardAdminMapper()
    return _MAPPER


def _valid_date(s: str | None) -> str | None:
    if not s:
        return None
    try:
        return dt.date.fromisoformat(str(s)[:10]).isoformat()
    except ValueError:
        return None


def version_signature(detail: dict[str, Any]) -> str:
    parts = [
        clean_text(detail.get("subject")) or "",
        clean_text(detail.get("content")) or "",
        json.dumps([
            (r.get("reply_id"), r.get("reply_time") or r.get("reply_dateline"), r.get("reply_edited_time") or r.get("reply_lastupdate"), r.get("reply_organization"), r.get("reply_content"))
            for r in (detail.get("replies") or [])
        ], ensure_ascii=False, sort_keys=True, separators=(",", ":")),
    ]
    return hashlib.sha256("\u0001".join(parts).encode("utf-8")).hexdigest()


def build_records(
    detail: dict[str, Any],
    *,
    list_hint: dict[str, Any] | None = None,
    batch_id: str,
    run_id: str,
    bronze_locator: str | None = None,
    now: dt.datetime | None = None,
) -> tuple[dict[str, Any] | None, dict[str, Any] | None, list[str]]:
    """Return (bronze_raw_public_row, silver_masked_row, quarantine_reason_codes).

    Bronze contains clean pre-redaction PUBLIC displayed fields only (non-public fields
    such as IP/place/nickname were already dropped in browser memory) and is stored only
    on the restricted server. Silver stores masked text in BOTH generic (title/content/
    reply) and *_masked columns so external annotation/export never leaks unredacted text.
    """
    hint = list_hint or {}
    now = now or dt.datetime.now(dt.timezone.utc)
    now_iso = now.astimezone(dt.timezone.utc).isoformat()
    today_sh = now.astimezone(CST).date()
    reasons: list[str] = []
    flags: list[str] = []

    tid = str(detail.get("tid") or "").strip()
    if not tid or not tid.isdigit():
        reasons.append("MISSING_OR_INVALID_TID")
        tid = str(detail.get("tid") or "unknown")

    subject = clean_text(detail.get("subject"))
    body = clean_text(detail.get("content"))
    if not body or len(body) < 2:
        reasons.append("EMPTY_BODY")

    post_date_dom = _valid_date(detail.get("post_date"))
    ep_post_date, ep_post_time = epoch_to_iso(detail.get("create_dateline"))
    post_date = post_date_dom or ep_post_date
    post_time = detail.get("post_time") or ep_post_time
    post_time_precision = "minute" if detail.get("input_format") == "public_dom" and post_time and len(str(post_time)) == 16 else "second"
    if not post_date:
        reasons.append("MISSING_OR_INVALID_POST_DATELINE")
        flags.append("missing_message_date")
    else:
        pd = dt.date.fromisoformat(post_date)
        if pd > today_sh + dt.timedelta(days=1):
            flags.append("future_message_date")

    replies = detail.get("replies") or []
    def _r_fields(r):
        if not r:
            return None, None, None
        rd = _valid_date(r.get("reply_date")) or (_valid_date(str(r.get("reply_time"))[:10]) if r.get("reply_time") else None)
        rtime = r.get("reply_time")
        if not rd and r.get("reply_dateline"):
            rd, ep_rt = epoch_to_iso(r.get("reply_dateline"))
            rtime = rtime or ep_rt
        redit = r.get("reply_edited_time")
        if not redit and r.get("reply_lastupdate"):
            _, redit = epoch_to_iso(r.get("reply_lastupdate"))
        body = clean_text(r.get("reply_content"))
        org = clean_text(r.get("reply_organization"))
        return rd, rtime, (redit, org, body)
    first_reply = _r_fields(replies[0]) if replies else (None, None, None)
    last_reply = _r_fields(replies[-1]) if replies else (None, None, None)
    first_reply_date, first_reply_time = first_reply[0], first_reply[1]
    reply_date, reply_time = last_reply[0], last_reply[1]
    reply_edited_time = last_reply[2][0] if last_reply[2] else None
    reply_body_raw = last_reply[2][2] if last_reply[2] else None
    first_reply_body_raw = first_reply[2][2] if first_reply[2] else None
    dept_raw = (last_reply[2][1] if last_reply[2] else None) or clean_text(detail.get("dept"))
    ctype_raw = clean_text(detail.get("type_name") or hint.get("type_name"))
    domain_raw = clean_text(detail.get("domain_name") or hint.get("domain_name"))
    state_raw = detail.get("state_info") or hint.get("state_info") or None
    if detail.get("state_info") is None and hint.get("state_info"):
        flags.append("status_from_list_fallback")

    # Redact text and check residual PII.
    title_m, t_chk = redact_and_check(subject or "")
    body_m, b_chk = redact_and_check(body or "")
    reply_m, r_chk = redact_and_check(reply_body_raw or "") if reply_body_raw else ("", {"pass": True})
    first_reply_m = redact_and_check(first_reply_body_raw)[0] if first_reply_body_raw else None
    dept_m = redact_and_check(dept_raw)[0] if dept_raw else None
    if not (t_chk["pass"] and b_chk["pass"] and r_chk["pass"]):
        reasons.append("RESIDUAL_PII_AFTER_REDACTION")

    if post_date and reply_date and reply_date < post_date:
        flags.append("reply_before_message")
        eff_status = "NEGATIVE_INTERVAL"
        eff_days = None
    elif post_date and reply_date:
        try:
            delta = (dt.date.fromisoformat(reply_date) - dt.date.fromisoformat(post_date)).days
            if delta >= 0:
                eff_days = delta
                eff_status = "OK"
            else:
                eff_days, eff_status = None, "NEGATIVE_INTERVAL"
        except ValueError:
            eff_days, eff_status = None, "MISSING_POST_DATE"
    elif post_date and not reply_date:
        eff_days, eff_status = None, "NO_RECORDED_REPLY_DATE"
    else:
        eff_days, eff_status = None, "MISSING_POST_DATE"

    first_eff_days = None
    if first_reply_date and post_date and first_reply_date >= post_date:
        first_eff_days = (dt.date.fromisoformat(first_reply_date) - dt.date.fromisoformat(post_date)).days

    # Bronze identity is stable canonical URL.
    url = canonical_people_url(tid)
    identity_key, identity_type, record_id, message_id = identity_from_link(url)

    cd_hash = content_date_hash_v2(subject, body, post_date) if post_date and body else None
    ch_p1 = content_hash_phase1(
        title=subject, body=body, reply_body=reply_body_raw, department_raw=dept_raw,
        message_date=post_date, reply_date=reply_date, raw_category=ctype_raw,
    ) if body and post_date else None
    nb_hash = normalized_body_hash(body)
    raw_public = {
        "external_id": tid,
        "source_url": url,
        "board_fid": detail.get("board_fid") or hint.get("leaf_fid"),
        "query_fid": str(hint.get("query_fid")) if hint.get("query_fid") is not None else None,
        "board_name": detail.get("forum_name"),
        "forum_path_name": detail.get("forum_path_name"),
        "p_forum_names": detail.get("p_forum_names") or hint.get("p_forum_names") or [],
        "title": subject,
        "content": body,
        "message_time": post_time,
        "post_date": post_date,
        "reply_time": reply_time,
        "reply_date": reply_date,
        "reply_body": reply_body_raw,
        "first_reply_time": first_reply_time,
        "first_reply_date": first_reply_date,
        "first_reply_body": first_reply_body_raw,
        "reply_edited_time": reply_edited_time,
        "dept": dept_raw,
        "ctype_raw": ctype_raw,
        "platform_domain_raw": domain_raw,
        "platform_status_raw": state_raw,
        "reply_count": len(replies),
        "collected_at": now_iso,
        "raw_hash": None,
    }
    raw_hash = hashlib.sha256(json.dumps(raw_public, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")).hexdigest()
    raw_public["raw_hash"] = raw_hash

    p_forum_names = detail.get("p_forum_names") or hint.get("p_forum_names") or []
    adm = _get_mapper().resolve([], detail.get("forum_name") or hint.get("forum_name"), p_forum_names, crumb_text=detail.get("crumb_text") or detail.get("forum_path_name"))
    for qf in adm.get("quality_flags") or []:
        if qf not in flags:
            flags.append(qf)

    if not subject:
        flags.append("missing_title")
    if body and len(body) < 20:
        flags.append("short_body")
    if not reply_body_raw:
        flags.append("no_official_reply")
    if post_time is None and post_date:
        flags.append("missing_post_time")

    quarter_effective = None
    if post_date and "invalid_message_date" not in flags and "future_message_date" not in flags:
        y, m = int(post_date[:4]), int(post_date[5:7])
        quarter_effective = f"{y}-Q{(m - 1) // 3 + 1}"

    valid_for_time = bool(post_date and "future_message_date" not in flags and "invalid_message_date" not in flags)
    valid_for_city = bool(adm["reporting_city_id"])
    valid_for_text = bool(body and not reasons)

    bronze_row = {
        "batch_id": batch_id,
        "run_id": run_id,
        "source_file_locator": bronze_locator,
        "source_id": SOURCE_ID,
        "platform_id": PLATFORM_ID,
        "platform_key": PLATFORM_KEY,
        "external_id": tid,
        "source_url": url,
        "board_fid": raw_public["board_fid"],
        "query_fid": raw_public["query_fid"],
        "board_name": detail.get("forum_name"),
        "forum_path_name": detail.get("forum_path_name"),
        "p_forum_names_json": json.dumps(raw_public["p_forum_names"], ensure_ascii=False),
        "title": subject,
        "content": body,
        "post_date": post_date,
        "post_time": post_time,
        "time_precision": post_time_precision,
        "reply_date": reply_date,
        "reply_time": reply_time,
        "reply_body": reply_body_raw,
        "first_reply_date": first_reply_date,
        "first_reply_time": first_reply_time,
        "reply_edited_time": reply_edited_time,
        "dept": dept_raw,
        "ctype_raw": ctype_raw,
        "platform_domain_raw": domain_raw,
        "platform_status_raw": state_raw,
        "reply_count": len(replies),
        "collected_at": now_iso,
        "raw_hash": raw_hash,
        "content_hash": ch_p1,
        "content_date_hash": cd_hash,
        "norm_body_hash": nb_hash,
        "identity_key": identity_key,
        "identity_key_type": identity_type,
        "record_id": record_id,
        "message_id": message_id,
        "version_signature": version_signature(detail),
        "version_no": 1,
        "synthetic": False,
        "schema_version": SCHEMA_VERSION,
    }

    silver_row = {
        "schema_version": SCHEMA_VERSION,
        "batch_id": batch_id,
        "run_id": run_id,
        "source_file_locator": bronze_locator,
        "source_id": SOURCE_ID,
        "platform_id": PLATFORM_ID,
        "platform_key": PLATFORM_KEY,
        "external_id": tid,
        "source_url": url,
        "board_fid": raw_public["board_fid"],
        "board_name": detail.get("forum_name"),
        "forum_path_name": detail.get("forum_path_name"),
        "p_forum_names_json": json.dumps(raw_public["p_forum_names"], ensure_ascii=False),
        "province": adm["province"],
        "city": adm["city"],
        "district": adm.get("district"),
        "city_code": adm["city_code"],
        "reporting_city_id": adm["reporting_city_id"],
        "reporting_province": adm.get("reporting_province"),
        "mapping_status": adm["mapping_status"],
        "mapping_method": adm["mapping_method"],
        "mapping_confidence": adm["mapping_confidence"],
        "post_date": post_date,
        "post_time": post_time,
        "time_precision": post_time_precision,
        "reply_date": reply_date,
        "reply_time": reply_time,
        "first_reply_date": first_reply_date,
        "first_reply_time": first_reply_time,
        "reply_edited_time": reply_edited_time,
        "quarter_effective": quarter_effective,
        # Masked-only text in BOTH generic and masked columns (raw text only in restricted bronze).
        "title": title_m or None,
        "content": body_m or None,
        "reply": reply_m or None,
        "first_reply_masked": first_reply_m,
        "dept": dept_m,
        "title_masked": title_m or None,
        "content_masked": body_m or None,
        "reply_masked": reply_m or None,
        "department_masked": dept_m,
        "dept_basis": "platform_reply_organization" if dept_m else None,
        "text_values_are_masked": True,
        "masked_text_rule_version": rules_version(),
        "reply_time_basis": "LATEST_OFFICIAL_REPLY" if reply_date else None,
        "ctype_raw": ctype_raw,
        "platform_domain_raw": domain_raw,
        "platform_status_raw": state_raw,
        "reply_count": len(replies),
        "topic_l1": None,
        "topic_l2": None,
        "topic_l1_id": None,
        "topic_l1_name": None,
        "topic_l2_id": None,
        "topic_l2_name": None,
        "topic_l2_secondary": None,
        "topic_l2_scores": None,
        "classification_status": "PENDING_ANNOTATION",
        "label_source": "unlabeled_pending_deepseek_batch",
        "taxonomy_version": TAXONOMY_VERSION,
        "nature": None,
        "nature_label_status": "PENDING_ANNOTATION",
        "sentiment": None,
        "sentiment_label_status": "PENDING_ANNOTATION",
        "response_efficiency_days": eff_days,
        "response_efficiency_status": eff_status,
        "first_reply_interval_days": first_eff_days,
        "response_efficiency_basis": "calendar_days_latest_official_reply_minus_post_date" if reply_date else "not_available_without_reply",
        "response_mode": None,
        "response_mode_label_status": "SAMPLE_RESEARCH_ONLY_NOT_ANNOTATED",
        "attribute_model_version": None,
        "attribute_label_source": "pending_batch_annotation",
        "collected_at": now_iso,
        "record_id": record_id,
        "message_id": message_id,
        "record_key": identity_key,
        "identity_key": identity_key,
        "identity_key_type": identity_type,
        "content_hash": ch_p1,
        "content_date_hash": cd_hash,
        "norm_body_hash": nb_hash,
        "raw_hash": raw_hash,
        "version_signature": bronze_row["version_signature"],
        "version_no": 1,
        "is_current": True,
        "valid_for_text_analysis": valid_for_text,
        "valid_for_time": valid_for_time,
        "valid_for_city": valid_for_city,
        "valid_for_reply": bool(reply_date and eff_status == "OK"),
        "statistics_eligible": bool(not reasons and valid_for_time),
        "quality_flags": sorted(set(flags)),
        "dataset_origin": "new_people_cn",
        "in_new_people": True,
        "in_historical": False,
        "historical_content_date_match": None,
        "historical_content_hash_match": None,
        "historical_identity_match": None,
        "is_canonical_in_unified": None,
        "duplicate_of_canonical_id": None,
        "duplicate_match_rule": None,
        "synthetic": False,
    }

    if reasons:
        return bronze_row, None, reasons
    return bronze_row, silver_row, []
