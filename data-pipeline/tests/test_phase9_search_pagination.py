from __future__ import annotations

from types import SimpleNamespace

from fastapi import FastAPI
from fastapi.testclient import TestClient

from national_agent.phase42 import search_api


class FakeCursor:
    def __init__(self, rows):
        self._rows = rows
        self.executed: list[tuple[str, tuple]] = []

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

    def execute(self, sql, params=()):
        self.executed.append((sql, tuple(params)))

    def fetchone(self):
        if "count(*)" in self.executed[-1][0]:
            return (57,)
        if "search_documents" in self.executed[-1][0]:
            return (3_258_230, 3_258_230, 3_270_000, 4_558_403)
        return None

    def fetchall(self):
        return self._rows


class FakeConn:
    def __init__(self, cursor):
        self._cursor = cursor

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

    def cursor(self):
        return self._cursor


def make_client(monkeypatch, cursor):
    monkeypatch.setenv("RADS_RESEARCH_DSN", "postgresql://fake:fake@127.0.0.1:1/fake")
    for k in ("RADS_SEARCH_IDENTITY_TABLE", "RADS_SEARCH_LABELS_TABLE", "RADS_SEARCH_INDEX_TABLE",
              "RADS_SEARCH_DOCUMENT_TABLE", "RADS_SEARCH_COVERAGE_TABLE"):
        monkeypatch.delenv(k, raising=False)
    search_api._coverage_cache.update({"at": 0.0, "value": None})
    app = FastAPI()
    cfg = SimpleNamespace(release_id="r-test", statistics_version="s", taxonomy_version="t",
                          raw={"release": {"approval_status": "candidate", "manual_validation": "pending"}})
    svc = SimpleNamespace(ensure=lambda: SimpleNamespace(cfg=cfg, store=None))
    monkeypatch.setattr(search_api.SearchBackend, "connect", lambda self: FakeConn(cursor))
    search_api.register_search(app, svc, lambda request: None)
    return TestClient(app)


def test_structured_offset_applied_in_sql_and_response(monkeypatch):
    cur = FakeCursor([("key-21", "370200", "2025-Q4", "L01", "T150", None, 0.0)])
    client = make_client(monkeypatch, cur)
    r = client.post("/api/v1/search/query", json={"mode": "structured", "limit": 5, "offset": 20})
    assert r.status_code == 200
    payload = r.json()
    assert payload["pagination"]["offset"] == 20
    assert payload["pagination"]["limit"] == 5
    assert payload["pagination"]["total"] == 57
    select_sql, select_params = cur.executed[0]
    assert "ORDER BY r.message_id LIMIT %s OFFSET %s" in select_sql
    assert select_params[-2:] == (5, 20)
    assert "research_identity_labels_phase83" in select_sql
    assert "99.66%" not in r.json()["limitations"][1]


def test_structured_invalid_offset_rejected(monkeypatch):
    client = make_client(monkeypatch, FakeCursor([]))
    assert client.post("/api/v1/search/query", json={"mode": "structured", "offset": -1}).status_code == 422
    assert client.post("/api/v1/search/query", json={"mode": "structured", "offset": 2_000_000}).status_code == 422


def test_fulltext_record_key_is_opaque_id_not_null(monkeypatch):
    cur = FakeCursor([("m-uniq-1", "370200", "2025-Q4", "L01", "T150", "投诉", "标题", "正文", 1.5)])
    client = make_client(monkeypatch, cur)
    r = client.post("/api/v1/search/query", json={"mode": "fulltext", "keyword": "物业", "limit": 10, "offset": 0})
    assert r.status_code == 200
    row = r.json()["data"]["results"][0]
    assert row["record_key"] == "m-uniq-1" and row["record_key"] is not None
    assert row["message_id"] == "m-uniq-1" and row["snippet"]


def test_fulltext_fixed_window_and_deep_page_guard(monkeypatch):
    cur = FakeCursor([("m2", "370200", "2025-Q4", "L01", "T150", None, "标题", "正文", 1.5)])
    client = make_client(monkeypatch, cur)
    r1 = client.post("/api/v1/search/query", json={"mode": "fulltext", "keyword": "物业", "limit": 10, "offset": 0, "filters": {"reporting_city_id": "370200"}})
    assert r1.status_code == 200
    assert r1.json()["pagination"]["offset"] == 0
    cur2 = FakeCursor([("m2b", "370200", "2025-Q4", "L01", "T150", None, "标题2", "正文2", 1.2)])
    client2 = make_client(monkeypatch, cur2)
    r2 = client2.post("/api/v1/search/query", json={"mode": "fulltext", "keyword": "物业", "limit": 10, "offset": 10, "filters": {"reporting_city_id": "370200"}})
    assert r2.status_code == 200
    assert r2.json()["pagination"]["offset"] == 10
    _, p1 = cur.executed[0]
    _, p2 = cur2.executed[0]
    assert p1 == ("物业", "370200", search_api.MAX_FULLTEXT_WINDOW, "物业", 10, 0)
    assert p2 == ("物业", "370200", search_api.MAX_FULLTEXT_WINDOW, "物业", 10, 10)
    r3 = client.post("/api/v1/search/query", json={"mode": "fulltext", "keyword": "物业", "offset": search_api.MAX_FULLTEXT_WINDOW})
    assert r3.status_code == 422


def test_table_config_env_validated(monkeypatch):
    cur = FakeCursor([])
    client = make_client(monkeypatch, cur)
    monkeypatch.setenv("RADS_SEARCH_LABELS_TABLE", "rads_research.labels_next")
    r = client.post("/api/v1/search/query", json={"mode": "structured"})
    assert r.status_code == 200
    assert "rads_research.labels_next l" in cur.executed[0][0]
    monkeypatch.setenv("RADS_SEARCH_LABELS_TABLE", "bad; DROP TABLE x")
    assert client.post("/api/v1/search/query", json={"mode": "structured"}).status_code == 503
