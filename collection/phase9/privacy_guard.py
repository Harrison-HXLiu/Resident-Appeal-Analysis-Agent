"""Privacy redaction bridge to project Phase-2 rules (v0.2.2) plus residual scan."""
from __future__ import annotations

import os
import re
import sys
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[2]
_SRC = REPO_ROOT / "data-pipeline" / "src"
if str(_SRC) not in sys.path:
    sys.path.insert(0, str(_SRC))

_RULES = REPO_ROOT / "data-pipeline" / "configs" / "privacy_rules.yaml"
if _RULES.exists():
    os.environ.setdefault("NATIONAL_PRIVACY_RULES", str(_RULES))

from national_agent.phase2.privacy import redact_text, scan_text, rules_version  # noqa: E402

_RESIDUAL_PATTERNS = {
    "mobile": re.compile(r"(?<!\d)1[3-9]\d{9}(?!\d)"),
    "id_card": re.compile(r"(?<!\d)\d{17}[\dXx](?!\d)"),
    "landline": re.compile(r"(?<!\d)0\d{2,3}[-\s]\d{7,8}(?!\d)"),
    "email": re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}"),
}


def redact(value: Any) -> str:
    return redact_text(value)


def residual_pii_counts(text: str | None) -> dict[str, int]:
    s = text or ""
    return {name: len(p.findall(s)) for name, p in _RESIDUAL_PATTERNS.items()}


def total_residual_pii(text: str | None) -> int:
    return sum(residual_pii_counts(text).values())


def redact_and_check(text: str | None) -> tuple[str, dict[str, Any]]:
    masked = redact_text(text or "")
    rule_hits = scan_text(masked)
    residual = residual_pii_counts(masked)
    return masked, {
        "rules_version": rules_version(),
        "scan_rule_flags_after_redaction": rule_hits,
        "residual_regex_hits": residual,
        "pass": sum(residual.values()) == 0,
    }
