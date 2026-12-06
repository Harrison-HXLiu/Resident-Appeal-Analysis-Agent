"""Date and reply-interval policy for the Phase 4.2 products.

Raw date columns are never overwritten. This module derives status codes and
"effective" columns, and adds the corrected interval validity rule required by
the Phase 4.2-B statistics policy:

* a zero-day interval is a valid *0 calendar days apart* observation and belongs
  in the default reply-interval statistics;
* it must not be described as an immediate reply or as an administrative
  completion time;
* negative intervals, placeholder dates, future dates and intervals beyond the
  configured maximum are excluded and keep their quality status;
* an interval is only usable when both the post date and the reply date are
  themselves effective.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date

import numpy as np
import pyarrow as pa

POST_MISSING = 0
POST_TOO_EARLY = 1
POST_AFTER_CUTOFF = 2
POST_VALID = 3

REPLY_MISSING = 0
REPLY_PLACEHOLDER = 1
REPLY_AFTER_CUTOFF = 2
REPLY_VALID = 3

INTERVAL_MISSING = 0
INTERVAL_NEGATIVE = 1
INTERVAL_ZERO = 2
INTERVAL_VALID = 3
INTERVAL_OVER_MAX = 4

POST_STATUS_LABELS = {
    POST_MISSING: "missing",
    POST_TOO_EARLY: "before_min_date",
    POST_AFTER_CUTOFF: "after_cutoff",
    POST_VALID: "valid",
}
REPLY_STATUS_LABELS = {
    REPLY_MISSING: "missing",
    REPLY_PLACEHOLDER: "placeholder",
    REPLY_AFTER_CUTOFF: "after_cutoff",
    REPLY_VALID: "valid",
}
INTERVAL_STATUS_LABELS = {
    INTERVAL_MISSING: "missing",
    INTERVAL_NEGATIVE: "negative",
    INTERVAL_ZERO: "zero",
    INTERVAL_VALID: "valid",
    INTERVAL_OVER_MAX: "over_max",
}


def _days(value: str) -> int:
    y, m, d = (int(part) for part in value.split("-"))
    return (date(y, m, d) - date(1970, 1, 1)).days


@dataclass(frozen=True)
class DatePolicy:
    cutoff: str
    min_date: str
    placeholder: str
    max_interval_days: int
    zero_interval_is_valid: bool = True

    @classmethod
    def from_config(cls, policy: dict) -> "DatePolicy":
        return cls(
            cutoff=str(policy["date_cutoff"]),
            min_date=str(policy["date_min"]),
            placeholder=str(policy["reply_placeholder_date"]),
            max_interval_days=int(policy["max_interval_days"]),
            zero_interval_is_valid=bool(policy.get("zero_interval_is_valid", True)),
        )

    @property
    def cutoff_days(self) -> int:
        return _days(self.cutoff)

    @property
    def min_days(self) -> int:
        return _days(self.min_date)

    @property
    def placeholder_days(self) -> int:
        return _days(self.placeholder)


def _date32_to_numpy(col: pa.ChunkedArray | pa.Array) -> tuple[np.ndarray, np.ndarray]:
    """Return (values as int32 days, is_null mask)."""
    if isinstance(col, pa.ChunkedArray):
        col = col.combine_chunks()
    values = col.cast(pa.date32()).to_numpy(zero_copy_only=False)
    null_mask = col.is_null().to_numpy(zero_copy_only=False)
    out = np.asarray(values, dtype="float64")
    out[null_mask] = np.nan
    return out, null_mask


def compute_statuses(
    post_date: pa.Array,
    reply_date: pa.Array,
    interval_days: pa.Array,
    policy: DatePolicy,
) -> dict[str, np.ndarray]:
    post_vals, post_null = _date32_to_numpy(post_date)
    reply_vals, reply_null = _date32_to_numpy(reply_date)

    post_status = np.full(post_vals.shape, POST_VALID, dtype=np.int8)
    post_status[post_null] = POST_MISSING
    post_status[~post_null & (post_vals < policy.min_days)] = POST_TOO_EARLY
    post_status[~post_null & (post_vals > policy.cutoff_days)] = POST_AFTER_CUTOFF

    reply_status = np.full(reply_vals.shape, REPLY_VALID, dtype=np.int8)
    reply_status[reply_null] = REPLY_MISSING
    reply_status[~reply_null & (reply_vals == policy.placeholder_days)] = REPLY_PLACEHOLDER
    reply_status[~reply_null & (reply_vals > policy.cutoff_days)] = REPLY_AFTER_CUTOFF

    if isinstance(interval_days, pa.ChunkedArray):
        interval_days = interval_days.combine_chunks()
    iv = interval_days.cast(pa.int64()).to_numpy(zero_copy_only=False)
    iv_null = interval_days.is_null().to_numpy(zero_copy_only=False)
    iv_vals = np.asarray(iv, dtype="float64")
    iv_vals[iv_null] = np.nan

    interval_status = np.full(iv_vals.shape, INTERVAL_VALID, dtype=np.int8)
    interval_status[iv_null] = INTERVAL_MISSING
    interval_status[~iv_null & (iv_vals < 0)] = INTERVAL_NEGATIVE
    interval_status[~iv_null & (iv_vals == 0)] = INTERVAL_ZERO
    interval_status[~iv_null & (iv_vals > policy.max_interval_days)] = INTERVAL_OVER_MAX

    return {
        "post_status": post_status,
        "reply_status": reply_status,
        "interval_status": interval_status,
        "post_days": post_vals,
        "reply_days": reply_vals,
        "interval_days": iv_vals,
    }


def interval_valid_v2(
    post_status: np.ndarray,
    reply_status: np.ndarray,
    interval_status: np.ndarray,
    policy: DatePolicy,
) -> np.ndarray:
    """Corrected interval validity: both dates effective and interval usable."""
    usable = {INTERVAL_VALID}
    if policy.zero_interval_is_valid:
        usable.add(INTERVAL_ZERO)
    allowed = np.isin(interval_status, list(usable))
    return (post_status == POST_VALID) & (reply_status == REPLY_VALID) & allowed


def interval_positive_only(interval_status: np.ndarray) -> np.ndarray:
    return interval_status == INTERVAL_VALID


def effective_interval_values(
    interval_days: np.ndarray, valid_mask: np.ndarray
) -> np.ndarray:
    out = interval_days.astype("float64", copy=True)
    out[~valid_mask] = np.nan
    return out


def interval_consistency_mask(
    post_days: np.ndarray,
    reply_days: np.ndarray,
    interval_days: np.ndarray,
) -> np.ndarray:
    """True where the stored interval equals reply_date - post_date in days."""
    both = ~np.isnan(post_days) & ~np.isnan(reply_days) & ~np.isnan(interval_days)
    out = np.zeros(post_days.shape, dtype=bool)
    out[both] = (reply_days[both] - post_days[both]) == interval_days[both]
    return out
