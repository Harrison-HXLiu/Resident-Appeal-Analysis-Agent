"""Safe model input assembly (Phase 4 Gate 1).

Every model-facing text flow — LLM annotation, embedding encoding, manual
review rows, public case display — must assemble its text through
:func:`build_safe_model_input`.  The pipeline is:

    RC2 masked fields -> purpose field selection -> assembled model text
    -> secondary privacy scan (assembled text *and* serialised payload)
    -> risk isolation -> usable input + hashes

The secondary scan re-runs high-confidence detectors on the assembled input,
not only on the individual fields, so values that become detectable only after
field concatenation (for example a phone split across a title/content
boundary) are caught before anything leaves the process.
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Iterable, Mapping, Sequence

from national_agent.phase25.privacy_review import _independent_findings

PRIVACY_VERSION = "phase2-privacy-v0.2.2-candidate"

PURPOSE_FIELDS: dict[str, tuple[str, ...]] = {
    "llm_annotation": ("title", "content"),
    "embedding": ("title", "content"),
    "classification": ("title", "content"),
    "manual_review": ("title", "content"),
    "case_display": ("title", "content"),
    "report_text": ("title", "content"),
}

FIELD_ALIASES: dict[str, tuple[str, ...]] = {
    "title": ("title_masked", "title"),
    "content": ("content_masked", "content"),
    "reply": ("reply_masked", "reply"),
}

STATUS_OK = "ok"
STATUS_FLAGGED = "flagged"
STATUS_QUARANTINED = "quarantined"


@dataclass(frozen=True)
class SafeModelInput:
    message_id: str
    purpose: str
    fields: tuple[str, ...]
    status: str
    text: str
    input_hash: str
    privacy_version: str
    flags: tuple[str, ...] = field(default_factory=tuple)

    @property
    def usable(self) -> bool:
        return self.status == STATUS_OK


def _field_value(row: Mapping[str, Any], name: str) -> str:
    for alias in FIELD_ALIASES[name]:
        value = row.get(alias)
        if value is not None:
            return str(value)
    return ""


def _scan_payload(assembled: str, serialised: str) -> list[str]:
    flags: list[str] = []
    for text in (assembled, serialised):
        if not text:
            continue
        for category, _value in _independent_findings(text):
            if category not in flags:
                flags.append(category)
    return flags


def build_safe_model_input(
    message_id: str,
    row: Mapping[str, Any],
    purpose: str,
    quarantine_ids: frozenset[str] | set[str] = frozenset(),
    requested_fields: Sequence[str] | None = None,
    privacy_version: str = PRIVACY_VERSION,
) -> SafeModelInput:
    """Assemble, scan and gate one model input row.

    ``row`` carries masked field values keyed by ``title_masked`` /
    ``content_masked`` / ``reply_masked`` (plain ``title``/``content`` aliases
    are accepted for synthetic fixtures).  When the row is quarantined or the
    assembled payload still triggers a detector, the text is withheld and the
    status fails closed.
    """
    if purpose not in PURPOSE_FIELDS:
        raise ValueError(f"unknown purpose {purpose!r}")
    fields = tuple(requested_fields or PURPOSE_FIELDS[purpose])
    for name in fields:
        if name not in FIELD_ALIASES:
            raise ValueError(f"unknown field {name!r}")
    parts = [_field_value(row, name) for name in fields]
    assembled = "\n".join(part for part in parts if part)
    serialised = json.dumps(
        {"purpose": purpose, "fields": dict(zip(fields, parts))},
        ensure_ascii=False,
        sort_keys=True,
    )
    input_hash = hashlib.sha256(
        "\x1f".join([privacy_version, purpose, ",".join(fields), assembled]).encode("utf-8")
    ).hexdigest()
    if message_id in quarantine_ids:
        return SafeModelInput(
            message_id=message_id,
            purpose=purpose,
            fields=fields,
            status=STATUS_QUARANTINED,
            text="",
            input_hash=input_hash,
            privacy_version=privacy_version,
            flags=("quarantine_registry",),
        )
    flags = _scan_payload(assembled, serialised)
    if flags:
        return SafeModelInput(
            message_id=message_id,
            purpose=purpose,
            fields=fields,
            status=STATUS_FLAGGED,
            text="",
            input_hash=input_hash,
            privacy_version=privacy_version,
            flags=tuple(flags),
        )
    return SafeModelInput(
        message_id=message_id,
        purpose=purpose,
        fields=fields,
        status=STATUS_OK,
        text=assembled,
        input_hash=input_hash,
        privacy_version=privacy_version,
        flags=(),
    )


def load_quarantine_registry(path: str | Path) -> frozenset[str]:
    """Load message ids that must never enter external model input.

    Accepts the registry product's JSON id array, a JSONL stream of
    ``{"message_id": ...}`` objects, or a single object.
    """
    registry_path = Path(path)
    if not registry_path.exists():
        return frozenset()
    text = registry_path.read_text(encoding="utf-8").strip()
    if not text:
        return frozenset()
    try:
        payload = json.loads(text)
    except json.JSONDecodeError:
        payload = None
    if isinstance(payload, list):
        return frozenset(
            str(item) if isinstance(item, str) else str(item["message_id"])
            for item in payload
            if (isinstance(item, str) and item) or (isinstance(item, Mapping) and item.get("message_id"))
        )
    if isinstance(payload, Mapping):
        message_id = payload.get("message_id")
        return frozenset([str(message_id)]) if message_id else frozenset()
    ids: set[str] = set()
    for line in text.splitlines():
        line = line.strip()
        if not line:
            continue
        entry = json.loads(line)
        message_id = entry.get("message_id") if isinstance(entry, Mapping) else None
        if message_id:
            ids.add(str(message_id))
    return frozenset(ids)


def scan_rows(
    rows: Iterable[Mapping[str, Any]],
    purpose: str,
    quarantine_ids: frozenset[str] | set[str] = frozenset(),
) -> dict[str, Any]:
    """Scan a batch of masked rows and summarise gate outcomes (no text kept)."""
    total = 0
    ok = 0
    flagged: list[dict[str, Any]] = []
    quarantined: list[str] = []
    for row in rows:
        total += 1
        message_id = str(row.get("message_id") or "")
        result = build_safe_model_input(message_id, row, purpose, quarantine_ids)
        if result.status == STATUS_OK:
            ok += 1
        elif result.status == STATUS_QUARANTINED:
            quarantined.append(message_id)
        else:
            flagged.append({"message_id": message_id, "flags": list(result.flags)})
    return {
        "purpose": purpose,
        "total": total,
        "ok": ok,
        "flagged": flagged,
        "flagged_count": len(flagged),
        "quarantined": quarantined,
        "quarantined_count": len(quarantined),
        "privacy_version": PRIVACY_VERSION,
    }
