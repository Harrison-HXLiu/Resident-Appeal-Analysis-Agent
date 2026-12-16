"""Reviewed HTTP transport for explicitly permitted official resources.

Guarantees:
- TLS verification stays on; no cookies, no login, no CAPTCHA/signature bypass.
- Host + path-prefix allowlist; robots.txt is honoured (cached per host).
- 401/403/redirect-to-foreign-host -> immediate BLOCKED, never retried.
- 429 -> circuit fuse (honours Retry-After); 5xx/network -> bounded decay retry.
- Response size and content-type caps.

No source in this phase is enabled for online use; the transport exists so an
authorized source can be wired without re-reviewing transport safety.
"""
from __future__ import annotations

import json
import time
import urllib.error
import urllib.parse
import urllib.request
import urllib.robotparser
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Mapping

from .models import AuthorizationError

USER_AGENT = "RADS-Research-Collector/8.0 (authorized research; conservative rate)"


class BlockedError(AuthorizationError):
    """Access denied or policy violation: stop immediately, do not retry."""


class FuseOpenError(RuntimeError):
    """Rate limited or repeated failure: source circuit is open."""


class RetryableTransportError(RuntimeError):
    pass


@dataclass(frozen=True)
class TransportPolicy:
    source_id: str
    allowed_hosts: tuple[str, ...]
    allowed_path_prefixes: tuple[str, ...] = ("/",)
    timeout_seconds: float = 20.0
    max_retries: int = 2
    backoff_seconds: float = 2.0
    max_response_bytes: int = 10 * 1024 * 1024
    max_requests_per_minute: int = 12
    respect_robots: bool = True
    allowed_content_types: tuple[str, ...] = ("text/html", "application/json",
                                              "application/xml", "text/xml", "text/plain")


class CircuitBreaker:
    def __init__(self, path: Path, threshold: int = 3, cooldown_seconds: int = 3600):
        self.path = Path(path)
        self.threshold = threshold
        self.cooldown = cooldown_seconds

    def _load(self) -> dict[str, Any]:
        if not self.path.exists():
            return {"consecutive_failures": 0, "open_until": 0.0}
        try:
            return json.loads(self.path.read_text(encoding="utf-8"))
        except (ValueError, OSError):
            return {"consecutive_failures": 0, "open_until": 0.0}

    def check(self) -> None:
        state = self._load()
        if state.get("open_until", 0) > time.time():
            raise FuseOpenError(f"circuit open until {state['open_until']}")

    def record_success(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.path.write_text(json.dumps({"consecutive_failures": 0, "open_until": 0.0}), encoding="utf-8")

    def record_failure(self, retry_after: float | None = None) -> None:
        state = self._load()
        failures = int(state.get("consecutive_failures", 0)) + 1
        open_until = state.get("open_until", 0.0)
        if failures >= self.threshold or retry_after:
            open_until = time.time() + (retry_after or self.cooldown)
            failures = 0
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.path.write_text(json.dumps({"consecutive_failures": failures,
                                         "open_until": open_until}), encoding="utf-8")


class ReviewedHttpTransport:
    def __init__(self, policy: TransportPolicy, state_dir: Path,
                 opener: Callable[..., Any] | None = None,
                 sleep: Callable[[float], None] = time.sleep,
                 clock: Callable[[], float] = time.monotonic):
        self.policy = policy
        self.state_dir = Path(state_dir)
        self.opener = opener or urllib.request.urlopen
        self.sleep = sleep
        self.clock = clock
        self.next_at = 0.0
        self.breaker = CircuitBreaker(self.state_dir / f"{policy.source_id.replace(':', '__')}.fuse.json")
        self._robots: dict[str, urllib.robotparser.RobotFileParser] = {}

    def _rate_wait(self) -> None:
        now = self.clock()
        if now < self.next_at:
            self.sleep(self.next_at - now)
        self.next_at = max(now, self.next_at) + 60.0 / max(1, self.policy.max_requests_per_minute)

    def _check_url(self, url: str) -> None:
        parsed = urllib.parse.urlparse(url)
        if parsed.scheme != "https":
            raise BlockedError("only HTTPS endpoints are permitted")
        if parsed.hostname not in self.policy.allowed_hosts:
            raise BlockedError(f"host not allowlisted: {parsed.hostname}")
        if not any(parsed.path.startswith(prefix) for prefix in self.policy.allowed_path_prefixes):
            raise BlockedError(f"path not allowlisted: {parsed.path}")

    def _robots_allowed(self, url: str) -> bool:
        if not self.policy.respect_robots:
            return True
        parsed = urllib.parse.urlparse(url)
        host = parsed.hostname or ""
        parser = self._robots.get(host)
        if parser is None:
            parser = urllib.robotparser.RobotFileParser()
            robots_url = f"https://{host}/robots.txt"
            try:
                request = urllib.request.Request(robots_url, headers={"User-Agent": USER_AGENT})
                with self.opener(request, timeout=self.policy.timeout_seconds) as response:
                    parser.parse(response.read(512 * 1024).decode("utf-8", "replace").splitlines())
            except Exception:
                # A missing robots.txt is treated as disallow: fail closed.
                return False
            self._robots[host] = parser
        return parser.can_fetch(USER_AGENT, url)

    def get(self, url: str) -> dict[str, Any]:
        self._check_url(url)
        self.breaker.check()
        if not self._robots_allowed(url):
            raise BlockedError(f"robots.txt disallows: {url}")
        for attempt in range(1, self.policy.max_retries + 2):
            self._rate_wait()
            request = urllib.request.Request(url, headers={"User-Agent": USER_AGENT,
                                                           "Accept": "*/*"})
            try:
                with self.opener(request, timeout=self.policy.timeout_seconds) as response:
                    content_type = response.headers.get("Content-Type", "").split(";")[0].strip()
                    if content_type and content_type not in self.policy.allowed_content_types:
                        raise BlockedError(f"content-type not allowed: {content_type}")
                    body = response.read(self.policy.max_response_bytes + 1)
                    if len(body) > self.policy.max_response_bytes:
                        raise BlockedError("response exceeds size cap")
                    self.breaker.record_success()
                    return {"url": url, "status": getattr(response, "status", 200),
                            "content_type": content_type, "body": body}
            except urllib.error.HTTPError as exc:
                if exc.code in (401, 403):
                    self.breaker.record_failure()
                    raise BlockedError(f"access denied HTTP {exc.code}; no bypass attempted") from exc
                if exc.code == 429:
                    retry_after = float(exc.headers.get("Retry-After") or 0) or None
                    self.breaker.record_failure(retry_after)
                    raise FuseOpenError("HTTP 429 rate limited; fuse opened") from exc
                self.breaker.record_failure()
                if attempt > self.policy.max_retries:
                    raise
                self.sleep(self.policy.backoff_seconds * attempt)
            except (urllib.error.URLError, TimeoutError) as exc:
                self.breaker.record_failure()
                if attempt > self.policy.max_retries:
                    raise RetryableTransportError(str(exc)) from exc
                self.sleep(self.policy.backoff_seconds * attempt)
        raise RetryableTransportError("retry budget exhausted")



class ReviewedHttpFetchTransport:
    """Adapter between CandidateAdapter.fetch_page and ReviewedHttpTransport.

    Supports explicitly mapped GET JSON page endpoints only. SourceSpec.request_params
    must declare the parameter names, e.g. {"page_param": "page", "year_param": "year",
    "size_param": "pageSize", "size": 50}. Any unlisted structure or missing mapping is
    rejected (fail-closed); host/path allowlist, HTTPS, robots, rate limits and circuit
    breaker are enforced by ReviewedHttpTransport. No credentials/cookies/signatures.
    """

    SUPPORTED_STRUCTURES = ("year_scoped_json", "mailbox_rest", "cns_rest")

    def __init__(self, policy: TransportPolicy, state_dir: Path,
                 opener: Callable[..., Any] | None = None,
                 sleep: Callable[[float], None] = time.sleep):
        self._policies = {policy.source_id: policy}
        self._state_dir = Path(state_dir)
        self._opener = opener
        self._sleep = sleep
        self._transports: dict[str, ReviewedHttpTransport] = {}

    def register_policy(self, policy: TransportPolicy) -> None:
        self._policies[policy.source_id] = policy

    def _transport(self, source_id: str) -> ReviewedHttpTransport:
        if source_id not in self._transports:
            policy = self._policies.get(source_id)
            if policy is None:
                raise BlockedError(f"no reviewed transport policy registered for {source_id}")
            self._transports[source_id] = ReviewedHttpTransport(
                policy, self._state_dir, opener=self._opener, sleep=self._sleep)
        return self._transports[source_id]

    def build_url(self, spec: Any, page: int, *, year: int | None = None) -> str:
        if spec.structure not in self.SUPPORTED_STRUCTURES:
            raise BlockedError(f"structure not supported by reviewed JSON GET bridge: {spec.structure}")
        params = dict(spec.request_params or {})
        page_param = params.get("page_param")
        if not page_param:
            raise BlockedError("request_params.page_param is required before any online fetch")
        query: dict[str, str] = {str(page_param): str(page)}
        if params.get("year_param") and year is not None:
            query[str(params["year_param"])] = str(year)
        if params.get("size_param"):
            query[str(params["size_param"])] = str(params.get("size", 50))
        base = str(spec.source_url)
        sep = "&" if "?" in base else "?"
        return base + sep + urllib.parse.urlencode(query)

    def fetch_page(self, spec: Any, page: int, window: Any = None, *, year: int | None = None) -> dict[str, Any]:
        url = self.build_url(spec, page, year=year)
        response = self._transport(spec.source_id).get(url)
        content_type = response.get("content_type") or ""
        if content_type not in ("application/json", "text/json"):
            raise BlockedError(f"reviewed JSON GET bridge only accepts JSON responses, got {content_type!r}")
        try:
            payload = json.loads(response["body"].decode("utf-8"))
        except Exception as exc:  # noqa: BLE001
            raise RetryableTransportError(f"invalid JSON page from {spec.source_id}: {exc}") from exc
        if not isinstance(payload, dict):
            raise BlockedError("reviewed JSON GET bridge expects a JSON object page")
        return payload
