"""Thin read-only client for the data service.

The backend never computes statistics; it forwards the frozen data service
responses. Uses the standard library so no HTTP client dependency is required.
"""
from __future__ import annotations

import json
import urllib.error
import urllib.parse
import urllib.request


class DataServiceError(RuntimeError):
    def __init__(self, status: int, detail: str) -> None:
        super().__init__(detail)
        self.status = status
        self.detail = detail


class DataServiceClient:
    def __init__(self, base_url: str, timeout: float = 30.0) -> None:
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout

    def get(self, path: str, params: dict | None = None) -> dict:
        url = self.base_url + path
        if params:
            clean = {k: v for k, v in params.items() if v is not None}
            if clean:
                url += "?" + urllib.parse.urlencode(clean)
        request = urllib.request.Request(url, method="GET")
        try:
            with urllib.request.urlopen(request, timeout=self.timeout) as response:
                return json.loads(response.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            body = exc.read().decode("utf-8", errors="replace")
            try:
                detail = (json.loads(body).get("error") or {}).get("detail") or body
            except json.JSONDecodeError:
                detail = body
            raise DataServiceError(exc.code, detail) from exc
        except urllib.error.URLError as exc:
            raise DataServiceError(503, f"data service unreachable: {exc.reason}") from exc

    def post(self, path: str, payload: dict) -> dict:
        body = json.dumps(payload).encode("utf-8")
        request = urllib.request.Request(
            self.base_url + path, data=body, method="POST",
            headers={"Content-Type": "application/json"},
        )
        try:
            with urllib.request.urlopen(request, timeout=self.timeout) as response:
                return json.loads(response.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            body_text = exc.read().decode("utf-8", errors="replace")
            try:
                detail = (json.loads(body_text).get("error") or {}).get("detail") or body_text
            except json.JSONDecodeError:
                detail = body_text
            raise DataServiceError(exc.code, detail) from exc
        except urllib.error.URLError as exc:
            raise DataServiceError(503, f"data service unreachable: {exc.reason}") from exc

    def get_raw_with_headers(self, path: str, params: dict | None = None) -> tuple[int, dict[str, str], bytes]:
        """Fetch binary/text artifact from data service preserving content type and filename."""
        url = self.base_url + path
        if params:
            clean = {k: v for k, v in params.items() if v is not None}
            if clean:
                url += "?" + urllib.parse.urlencode(clean)
        request = urllib.request.Request(url, method="GET")
        try:
            with urllib.request.urlopen(request, timeout=max(float(self.timeout), 60.0)) as response:
                headers = {k.lower(): v for k, v in response.headers.items()}
                return int(response.status), headers, response.read()
        except urllib.error.HTTPError as exc:
            body = exc.read()
            detail: object = f"HTTP {exc.code}"
            try:
                parsed = json.loads(body.decode("utf-8", errors="replace"))
                if isinstance(parsed, dict):
                    detail = (parsed.get("error") or {}).get("detail") or parsed.get("detail") or detail
            except (ValueError, AttributeError):
                pass
            raise DataServiceError(exc.code, str(detail)) from exc
        except (urllib.error.URLError, TimeoutError, OSError) as exc:
            raise DataServiceError(503, "data service unreachable") from exc

    def health(self) -> dict:
        return self.get("/health")

    def ready(self) -> dict:
        return self.get("/ready")

    def versions(self) -> dict:
        return self.get("/api/v1/data/versions")

    def report(self, city_id: str, quarter: str, fmt: str) -> dict:
        return self.get(f"/api/v1/reports/city/{city_id}/{quarter}?format={fmt}")

    def report_raw(self, city_id: str, quarter: str, fmt: str) -> bytes:
        url = (
            f"{self.base_url}/api/v1/reports/city/{city_id}/{quarter}"
            f"?format={urllib.parse.quote(fmt)}"
        )
        try:
            with urllib.request.urlopen(url, timeout=self.timeout) as response:
                return response.read()
        except urllib.error.HTTPError as exc:
            raise DataServiceError(exc.code, exc.read().decode("utf-8", errors="replace")) from exc
        except urllib.error.URLError as exc:
            raise DataServiceError(503, f"data service unreachable: {exc.reason}") from exc
