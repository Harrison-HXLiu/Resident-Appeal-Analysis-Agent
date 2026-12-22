"""Phase-compatible hashes and read-only historical hash indexes.

Rules verified against real Phase-1 silver shards (50/50 exact content_hash match,
50/50 positive and 0/50 negative content_date lookups in historical_index_v2):
- content_hash_phase1: sha256 of compact sorted 7-key dict (title, body, reply_body,
  department, message_date ISO, reply_date ISO, raw_category) computed on clean
  pre-redaction public values, matching data-pipeline pipeline/normalization.py.
- content_date_hash_v2: sha256 hex of compact JSON [title, body, message_date[:10]];
  historical_index_v2 stores the first 16 bytes (dtype S16) sorted for binary search.
- identity_key for People.cn uses stable canonical URL ("link|" + normalize_link(url)),
  so identity never changes when administrative mapping or batch id changes.
"""
from __future__ import annotations

import hashlib
import json
import sys
from pathlib import Path
from typing import Iterable

import numpy as np

REPO_ROOT = Path(__file__).resolve().parents[2]
_SRC = REPO_ROOT / "data-pipeline" / "src"
if str(_SRC) not in sys.path:
    sys.path.insert(0, str(_SRC))

from national_agent.pipeline.normalization import clean_text, normalize_link, is_stable_link  # noqa: E402


def sha256_hex(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def canonical_people_url(tid: str | int) -> str:
    return f"https://liuyan.people.com.cn/threads/content?tid={str(tid).strip()}"


def identity_from_link(url: str) -> tuple[str, str, str, str]:
    link = normalize_link(url)
    if not link or not is_stable_link(link):
        raise ValueError("source link is not a stable canonical link")
    identity_key = sha256_hex("link|" + link)
    identity_type = "original_link"
    record_id = "rec_" + sha256_hex("record|" + identity_key)[:32]
    message_id = "msg_" + sha256_hex("message|" + identity_key)[:32]
    return identity_key, identity_type, record_id, message_id


def content_hash_phase1(
    *, title: str | None, body: str | None, reply_body: str | None,
    department_raw: str | None, message_date: str | None,
    reply_date: str | None, raw_category: str | None,
) -> str:
    import re
    department = re.sub(r"\s+", "", department_raw) if department_raw else None
    payload = {
        "title": clean_text(title),
        "body": clean_text(body),
        "reply_body": clean_text(reply_body),
        "department": department,
        "message_date": message_date[:10] if message_date else None,
        "reply_date": reply_date[:10] if reply_date else None,
        "raw_category": clean_text(raw_category),
    }
    return sha256_hex(json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":")))


def content_date_hash_v2(title: str | None, body: str | None, message_date: str) -> str:
    payload = json.dumps([clean_text(title), clean_text(body), str(message_date)[:10]],
                         ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return sha256_hex(payload)


def normalized_body_hash(body: str | None) -> str | None:
    """Cross-platform same-text fingerprint ignoring whitespace/punctuation.

    Only produced for normalized length >= 40 chars; callers must never auto-merge
    on short generic texts. Used as a review/dedupe key with date-window check.
    """
    import re
    import unicodedata
    text = unicodedata.normalize("NFKC", body or "")
    text = re.sub(r"[\W_]+", "", text, flags=re.UNICODE).lower()
    if len(text) < 40:
        return None
    return sha256_hex(text)


class HistoricalHashIndex:
    """Memory-mapped S16 binary-search membership over Phase 8.0 hash indexes."""

    def __init__(self, root: Path):
        self.root = Path(root)
        self.identity = self._load("identity_hashes.npy")
        self.content = self._load("content_hashes.npy")
        self.content_date = self._load("content_date_hashes.npy")

    def _load(self, name: str):
        p = self.root / name
        return np.load(p, mmap_mode="r") if p.exists() else None

    @staticmethod
    def _contains(arr, hexes: Iterable[str]) -> np.ndarray:
        values = list(hexes)
        if not values:
            return np.zeros(0, dtype=bool)
        if arr is None or arr.size == 0:
            return np.zeros(len(values), dtype=bool)
        probe = np.array([bytes.fromhex(h)[:16] for h in values], dtype="S16")
        pos = np.searchsorted(arr, probe)
        return (pos < arr.size) & (arr[np.minimum(pos, arr.size - 1)] == probe)

    def contains_content_date(self, hexes: Iterable[str]) -> np.ndarray:
        return self._contains(self.content_date, hexes)

    def contains_content_hash(self, hexes: Iterable[str]) -> np.ndarray:
        return self._contains(self.content, hexes)

    def contains_identity(self, hexes: Iterable[str]) -> np.ndarray:
        return self._contains(self.identity, hexes)
