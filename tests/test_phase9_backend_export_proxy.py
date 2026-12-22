from __future__ import annotations

import json
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

import pytest
from fastapi.testclient import TestClient

REPO = Path(__file__).resolve().parents[1]
BACKEND_DIR = REPO / "backend"
if str(BACKEND_DIR) not in sys.path:
    sys.path.insert(0, str(BACKEND_DIR))

from app import config as backend_config  # noqa: E402
from app.api import app as backend_app  # noqa: E402


class _MockDataHandler(BaseHTTPRequestHandler):
    pdf_payload = b"%PDF-1.4\n" + b"7" * 2048
    seen_paths: list[str] = []

    def log_message(self, *args):  # noqa: D401
        return

    def do_GET(self):
        u = urlparse(self.path)
        type(self).seen_paths.append(self.path)
        if u.path == "/api/v1/data/versions":
            body = json.dumps({"release_id": "rads-product-8.3.0-candidate"}).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(body)
            return
        if u.path == "/api/v1/reports/national-v9/export":
            q = parse_qs(u.query)
            fmt = (q.get("format") or [""])[0]
            if fmt == "pdf":
                self.send_response(200)
                self.send_header("Content-Type", "application/pdf")
                self.send_header("Content-Disposition", "attachment; filename*=UTF-8''%E6%8A%A5%E5%91%8A.pdf")
                self.end_headers()
                self.wfile.write(self.pdf_payload)
                return
            if fmt == "markdown":
                body = "# 全国报告\n".encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "text/markdown; charset=utf-8")
                self.send_header("Content-Disposition", "attachment; filename*=UTF-8''r.md")
                self.end_headers()
                self.wfile.write(body)
                return
            self.send_response(404)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(json.dumps({"error": {"detail": "docx artifact missing on disk path /srv/private/secret"}}).encode("utf-8"))
            return
        if u.path == "/api/v1/reports/city/370200/2025-Q4":
            q = parse_qs(u.query)
            if (q.get("format") or ["json"])[0] == "markdown":
                body = "# 青岛市居民政策诉求季度简报\n\n真实正文\n".encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "text/markdown; charset=utf-8")
                self.end_headers()
                self.wfile.write(body)
                return
        if u.path == "/api/v1/map/badjson":
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(b"THIS_IS_NOT_JSON")
            return
        if u.path.startswith("/api/v1/reports/national-v9") or u.path.startswith("/api/v1/city-profile/"):
            body = json.dumps({"release_id": "rads-product-8.3.0-candidate", "data": {"ok": True, "path": u.path}}).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(body)
            return
        self.send_response(404)
        self.end_headers()


@pytest.fixture()
def backend_client(tmp_path, monkeypatch):
    server = ThreadingHTTPServer(("127.0.0.1", 0), _MockDataHandler)
    th = threading.Thread(target=server.serve_forever, daemon=True)
    th.start()
    base_url = f"http://127.0.0.1:{server.server_address[1]}"
    settings = backend_config.Settings(
        data_service_url=base_url,
        state_db_driver="sqlite",
        database_url="",
        state_root=tmp_path / "state",
        state_db=tmp_path / "state" / "rads.sqlite3",
        artifact_store="local",
        exports_dir=tmp_path / "exports",
        release_root=tmp_path / "release",
    )
    monkeypatch.setattr(backend_app, "get_settings", lambda: settings)
    monkeypatch.setattr(backend_app, "build_artifact_store", lambda s: SimpleStore())
    app = backend_app.create_app()
    with TestClient(app, raise_server_exceptions=False) as c:
        yield c
    server.shutdown()
    server.server_close()


class SimpleStore:
    def put(self, key: str, content: bytes, content_type: str = "application/octet-stream") -> dict:
        return {"key": key, "bytes": len(content)}

    def get(self, key: str) -> bytes:
        return b""

    def delete(self, key: str) -> None:
        return


def test_backend_export_binary_proxy_and_json_proxies(backend_client):
    r = backend_client.get("/api/v1/reports/national-v9/export", params={"period": "2025-ALL", "format": "pdf"})
    assert r.status_code == 200
    assert r.content == _MockDataHandler.pdf_payload
    assert r.content.startswith(b"%PDF")
    assert r.headers["content-type"].startswith("application/pdf")
    assert "filename*=UTF-8''" in r.headers["content-disposition"]
    assert "\r" not in r.headers["content-disposition"]

    assert backend_client.get("/api/v1/reports/national-v9/export", params={"format": "markdown"}).status_code == 200

    miss = backend_client.get("/api/v1/reports/national-v9/export", params={"format": "docx"})
    assert miss.status_code == 404

    r_json = backend_client.get("/api/v1/reports/national-v9")
    assert r_json.status_code == 200 and r_json.json()["data"]["ok"] is True

    r_cp = backend_client.get("/api/v1/city-profile/cities", params={"region": "东部", "limit": 10})
    assert r_cp.status_code == 200 and r_cp.json()["data"]["path"] == "/api/v1/city-profile/cities"


def test_generic_proxy_passthrough_non_json_and_invalid_json_guard(backend_client):
    r = backend_client.get("/api/v1/reports/city/370200/2025-Q4", params={"format": "markdown"})
    assert r.status_code == 200
    assert r.headers["content-type"].startswith("text/markdown")
    assert r.content.decode("utf-8").startswith("# 青岛市居民政策诉求季度简报")

    bad = backend_client.get("/api/v1/map/badjson")
    assert bad.status_code == 502


def test_backend_check_release_still_enforced_on_export(backend_client):
    r = backend_client.get(
        "/api/v1/reports/national-v9/export",
        params={"format": "pdf", "release_id": "wrong-release-id-999"},
    )
    assert r.status_code in (409, 422)
