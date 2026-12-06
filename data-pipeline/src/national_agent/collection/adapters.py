"""Ten statically-bound candidate adapters with an offline transport boundary.

There is deliberately NO default HTTP implementation in Phase 1. A transport
is injected only after written authorization and a separate reviewed live
integration. Offline fixtures never contact the network.
"""
from __future__ import annotations

from datetime import datetime
from typing import Any, Callable, Iterable, Protocol

from .checkpoints import needs_refresh
from .models import (AuthorizationError, CollectionResult, JobStatus, JobWindow,
                     RawRecord, SourceSpec)
from .normalize import normalize_record


class Transport(Protocol):
    def fetch_page(self, spec: SourceSpec, page: int, window: JobWindow,
                   *, year: int | None = None) -> dict[str, Any]: ...


class NoNetworkTransport:
    def fetch_page(self, *args: Any, **kwargs: Any) -> dict[str, Any]:
        raise AuthorizationError("No live transport is registered in Phase 1")


class FixtureTransport:
    """Offline test double. Keys are f'{source_id}:{year}:{page}'."""
    def __init__(self, pages: dict[str, dict[str, Any]]):
        self.pages = pages

    def fetch_page(self, spec: SourceSpec, page: int, window: JobWindow,
                   *, year: int | None = None) -> dict[str, Any]:
        key = f"{spec.source_id}:{year}:{page}"
        if key not in self.pages:
            raise KeyError(key)
        return self.pages[key]


def _at_path(payload: dict[str, Any], path: str) -> Any:
    value: Any = payload
    for part in path.split("."):
        if not part:
            continue
        if isinstance(value, list):
            value = value[int(part)]
        else:
            value = value[part]
    return value


def _value(row: dict[str, Any], key: str) -> Any:
    if "." not in key:
        return row.get(key)
    head, tail = key.split(".", 1)
    return _value(row.get(head) or {}, tail)


def _record(spec: SourceSpec, row: dict[str, Any], year: int) -> dict[str, Any]:
    fields = spec.field_map
    external_id = str(_value(row, fields["external_id"]) or "").strip()
    if not external_id:
        raise ValueError("record lacks stable external ID")
    url = str(_value(row, fields.get("source_url", "source_url")) or spec.source_url)
    return normalize_record(RawRecord(
        source_id=spec.source_id, external_id=external_id,
        published_at=str(_value(row, fields["published_at"]) or ""),
        replied_at=str(_value(row, fields.get("replied_at", "replied_at")) or "") or None,
        title=str(_value(row, fields.get("title", "title")) or ""),
        content=str(_value(row, fields.get("content", "content")) or ""),
        reply_content=str(_value(row, fields.get("reply_content", "reply_content")) or "") or None,
        reply_unit=str(_value(row, fields.get("reply_unit", "reply_unit")) or "") or None,
        category=str(_value(row, fields.get("category", "category")) or "") or None,
        source_url=url, raw=row,
    ))


class CandidateAdapter:
    """Common implementation; each config selects a different wire structure.

    Interface: discover/validate_access/fetch_incremental/refresh_existing/
    normalize/checkpoint. ``normalize`` is the pure record normalizer;
    ``checkpoint`` is the atomic checkpoint merger.
    """
    def __init__(self, spec: SourceSpec, transport: Transport | None = None,
                 page_wait: Callable[[], None] | None = None):
        self.spec = spec
        self.transport = transport or NoNetworkTransport()
        # Scheduler injects a per-page limiter; direct fixture use needs no sleep.
        self.page_wait = page_wait or (lambda: None)

    def discover(self, project_root: Any = None) -> dict[str, Any]:
        return {"source_id": self.spec.source_id, "structure": self.spec.structure,
                "source_url": self.spec.source_url, "legacy_code": self.spec.legacy_code,
                "legacy_functions": list(self.spec.legacy_functions),
                "evidence": self.spec.discovery_evidence, "network_used": False}

    def validate_access(self) -> None:
        if not self.spec.authorized:
            raise AuthorizationError(f"{self.spec.source_id}: {self.spec.blocker_code}; "
                                     "written authorization required before any transport call")

    def normalize(self, row: dict[str, Any], year: int) -> dict[str, Any]:
        return _record(self.spec, row, year)

    def _fetch(self, window: JobWindow, mode: str, max_pages: int = 100,
               existing_ids: Iterable[str] = (), checkpoint_streams: dict[str, Any] | None = None) -> CollectionResult:
        # Gate before constructing even the first fixture/live page request.
        self.validate_access()
        if max_pages < 1:
            raise ValueError("max_pages must be positive")
        existing = set(existing_ids)
        records: dict[str, dict[str, Any]] = {}
        errors: list[dict[str, str]] = []
        changed_existing = 0
        pages = 0
        skipped_years = []
        incomplete: list[dict[str, str]] = []
        year_states: dict[str, Any] = {}
        for year in range(window.start.year, window.end.year + 1):
            # Current-year completeness is a window, never a cached year blob.
            if mode == "incremental" and checkpoint_streams:
                stream = checkpoint_streams.get(f"year:{year}", {})
                if not needs_refresh(stream, year, window.end, window.refresh_existing):
                    skipped_years.append(year)
                    year_states[str(year)] = {**stream, "status": "COMPLETE", "skipped": True}
                    continue
            rows_seen = 0
            last_page = 0
            total: int | None = None
            year_complete = False
            for page in range(1, max_pages + 1):
                last_page = page
                try:
                    self.page_wait()
                    payload = self.transport.fetch_page(self.spec, page, window, year=year)
                    rows = _at_path(payload, self.spec.response_paths.get("rows", "rows"))
                    if not isinstance(rows, list):
                        raise ValueError("rows path must resolve to a list")
                except AuthorizationError:
                    # Authorization can be revoked mid-run. Never treat it as a
                    # retryable page error or continue into another year.
                    raise
                except Exception as exc:
                    errors.append({"year": str(year), "page": str(page), "error": str(exc)})
                    incomplete.append({"year": str(year), "page": str(page), "code": "TRANSPORT_ERROR",
                                       "reason": str(exc)})
                    break
                pages += 1
                rows_seen += len(rows)
                for row in rows:
                    record = self.normalize(row, year)
                    rid = record["record_id"]
                    if mode == "refresh_existing" and rid not in existing:
                        continue
                    if mode == "incremental" and rid in existing:
                        continue
                    if rid in records and records[rid] != record:
                        changed_existing += 1
                    records[rid] = record
                try:
                    raw_total = _at_path(payload, self.spec.response_paths.get("total", "total"))
                except (KeyError, IndexError, TypeError, ValueError):
                    raw_total = None
                if raw_total is None:
                    incomplete.append({"year": str(year), "page": str(page), "code": "TOTAL_UNKNOWN",
                                       "reason": "response did not expose a total; completion cannot be established"})
                    break
                try:
                    total = int(raw_total)
                except (TypeError, ValueError):
                    incomplete.append({"year": str(year), "page": str(page), "code": "TOTAL_INVALID",
                                       "reason": f"invalid total: {raw_total!r}"})
                    break
                if total < 0:
                    incomplete.append({"year": str(year), "page": str(page), "code": "TOTAL_INVALID",
                                       "reason": f"negative total: {total}"})
                    break
                if rows_seen >= total:
                    year_complete = True
                    break
                if not rows:
                    incomplete.append({"year": str(year), "page": str(page), "code": "EMPTY_BEFORE_TOTAL",
                                       "reason": f"empty page after {rows_seen} rows, expected total {total}"})
                    break
            else:
                # max_pages was exhausted without proving rows_seen >= total.
                incomplete.append({"year": str(year), "page": str(max_pages), "code": "MAX_PAGES_TRUNCATED",
                                   "reason": f"max_pages={max_pages} reached; rows_seen={rows_seen}, total={total}"})
            year_states[str(year)] = {
                "status": "COMPLETE" if year_complete else "PARTIAL",
                "last_page": last_page, "next_page": None if year_complete else last_page + 1,
                "rows_seen": rows_seen, "total": total, "window_start": window.start.isoformat(),
                "window_end": window.end.isoformat(), "mode": mode,
            }
        # Incremental mode deliberately does not mark historical reply refresh done.
        is_incomplete = bool(incomplete)
        checkpoint = {"status": "PARTIAL" if errors or is_incomplete else "COMPLETE",
                      "window_start": window.start.isoformat(), "window_end": window.end.isoformat(),
                      "last_page": pages, "record_count": len(records), "skipped_years": skipped_years,
                      "years": year_states, "incomplete_reasons": incomplete,
                      "reply_refresh_required": mode == "incremental" and self.spec.historical_refresh_required}
        return CollectionResult(
            source_id=self.spec.source_id,
            status=(JobStatus.FAILED if errors and not records else
                    JobStatus.PARTIAL if errors or is_incomplete else JobStatus.SUCCEEDED),
            records=list(records.values()), checkpoint=checkpoint,
            metrics={"pages": pages, "new_records": len(records) if mode == "incremental" else 0,
                     "refreshed_records": len(records) if mode == "refresh_existing" else 0,
                     "changed_existing_records": changed_existing,
                     "retryable_page_errors": len(errors), "incomplete_years": len(incomplete)},
            coverage={"mode": mode, "complete_coverage_claimed": False, "complete": not is_incomplete,
                      "reason": "page completion does not prove complete historical coverage"},
            blockers=errors + incomplete,
            message="offline fixture execution" if isinstance(self.transport, FixtureTransport) else "authorized transport execution",
        )

    def fetch_incremental(self, window: JobWindow, existing_ids: Iterable[str] = (),
                          max_pages: int = 100,
                          checkpoint_streams: dict[str, Any] | None = None) -> CollectionResult:
        return self._fetch(window, "incremental", max_pages, existing_ids, checkpoint_streams)

    def refresh_existing(self, window: JobWindow, existing_ids: Iterable[str],
                         max_pages: int = 100) -> CollectionResult:
        if not window.refresh_existing:
            return CollectionResult(self.spec.source_id, JobStatus.SUCCEEDED,
                                    message="refresh disabled by job policy")
        return self._fetch(window, "refresh_existing", max_pages, existing_ids)

    def checkpoint(self, stream: str, state: dict[str, Any], store: Any) -> dict[str, Any]:
        return store.merge_stream(self.spec.source_id, stream, state)


# Explicit classes make the ten wire structures reviewable in code as well as YAML.
class YearScopedJsonAdapter(CandidateAdapter):
    """Nanjing: year/pageNum JSON list; current year always refetched."""

class PostJsonHtmlDetailAdapter(CandidateAdapter):
    """Guangzhou: POST form list plus HTML table detail."""

class HtmlCookieAdapter(CandidateAdapter):
    """Chengdu: server-rendered list/detail with cookie-protected transport."""

class SignedJsonAdapter(CandidateAdapter):
    """Hangzhou: POST JSON list plus GET detail and JSON-encoded replies."""

class HtmlListingAdapter(CandidateAdapter):
    """Wuhan: server-rendered listing and detail links."""

class BrowserRenderedAdapter(CandidateAdapter):
    """Shenzhen: dynamic browser-rendered publication pages."""

class JpaasGatewayAdapter(CandidateAdapter):
    """Jinan: JPAAS-JACT gateway list/detail JSON."""

class OAuthEncryptedGatewayAdapter(CandidateAdapter):
    """Xiamen: OAuth token + AES/signed encrypted gateway + reply stream."""

class MailboxRestAdapter(CandidateAdapter):
    """Urumqi: REST mailbox list/detail JSON."""

class CnsRestAdapter(CandidateAdapter):
    """Yinchuan: CNS-BMFW REST list/detail with user-context dependency."""


ADAPTER_CLASSES = {
    "year_scoped_json": YearScopedJsonAdapter,
    "post_json_html_detail": PostJsonHtmlDetailAdapter,
    "html_cookie": HtmlCookieAdapter,
    "signed_json": SignedJsonAdapter,
    "html_listing": HtmlListingAdapter,
    "browser_rendered": BrowserRenderedAdapter,
    "jpaas_gateway": JpaasGatewayAdapter,
    "oauth_encrypted_gateway": OAuthEncryptedGatewayAdapter,
    "mailbox_rest": MailboxRestAdapter,
    "cns_rest": CnsRestAdapter,
}


def make_adapter(spec: SourceSpec, transport: Transport | None = None) -> CandidateAdapter:
    try:
        cls = ADAPTER_CLASSES[spec.structure]
    except KeyError as exc:
        raise ValueError(f"unsupported structure {spec.structure}") from exc
    return cls(spec, transport)
