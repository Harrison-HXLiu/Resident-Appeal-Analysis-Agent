"""Offline positive+negative unit tests for WAF challenge guards on lab (temp SQLite, fake session, zero network)."""
from __future__ import annotations

import sys
import tempfile
import time
from pathlib import Path

sys.path.insert(0, "/ssd/rads_phase91/deep_code")
import importlib.util

spec = importlib.util.spec_from_file_location("coll", "/ssd/rads_phase91/deep_code/official_global_collector_lab_p92.py")
C = importlib.util.module_from_spec(spec)
sys.argv = ["coll"]
spec.loader.exec_module(C)


class FakeResp:
    def __init__(self, status, body=b"ok", headers=None):
        self.status_code = status
        self._body = body
        self.headers = headers or {"Content-Type": "text/plain"}

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def iter_content(self, chunk_size=65536):
        yield self._body


class FakeSession:
    def __init__(self, queue_resps):
        self.q = list(queue_resps)
        self.calls = []
        self.cookies = type("C", (), {"clear": lambda self: None})()

    def request(self, method, url, **kw):
        self.calls.append((method, url))
        if not self.q:
            raise AssertionError("unexpected extra HTTP call after expected stop")
        return self.q.pop(0)


def make_gc(tmpdir: Path, queue_resps) -> C.GlobalCollector:
    tmpdir.mkdir(parents=True, exist_ok=True)
    db = C.StateDB(tmpdir / "state.sqlite")
    gc = C.GlobalCollector.__new__(C.GlobalCollector)
    gc.db = db
    gc.min_interval_s = 0.0  # speed up unit test (rate gate separately proven on real runs)
    gc.last_wire_mono = None
    gc.last_wire_wall = None
    gc.stop_file = tmpdir / "NO_STOP"
    gc.http_total = 0
    gc.min_observed_gap = None
    gc.session = FakeSession(queue_resps)
    gc.graceful_stop = False
    gc.https_hosts = set()
    return gc


def main():
    with tempfile.TemporaryDirectory() as td:
        tdp = Path(td)
        # Test 1: redirect to COLLCC challenge must NOT follow (1 request total, host blocked)
        gc1 = make_gc(tdp / "a", [FakeResp(302, b"", {"Location": "http://waf1.test.gov.cn/page?COLLCC=123&x=1"}), FakeResp(200, b"should never fetch")])
        # url_allowed requires .gov.cn host — waf1.test.gov.cn ends with .gov.cn ✓
        try:
            gc1.get_with_redirects("http://waf1.test.gov.cn/page", is_robots=False)
            raise AssertionError("expected HostBlockedNow for COLLCC redirect")
        except C.HostBlockedNow:
            pass
        assert len(gc1.session.calls) == 1, f"followed WAF challenge redirect! calls={gc1.session.calls}"
        assert gc1.is_host_blocked("waf1.test.gov.cn") is not None, "host not blocked after COLLCC"
        gc1.db.con.close()
        print("TEST 1 PASS: COLLCC redirect not followed, 0 extra HTTP, host blocked 24h")

        # Test 2: robots.txt returning COLLCC HTML script must fail-closed and block host
        robots_html = b'<html><head><script>var x="?COLLCC=abc"; document.cookie="COLLCC=1";</script></head><body></body></html>'
        gc2 = make_gc(tdp / "b", [FakeResp(200, robots_html, {"Content-Type": "text/html"})])
        ok, note = gc2.check_robots_allowed("http://waf2.test.gov.cn/page")
        assert ok is False, f"COLLCC robots HTML wrongly allowed! note={note}"
        assert gc2.is_host_blocked("waf2.test.gov.cn") is not None, "waf2 host not blocked"
        gc2.db.con.close()
        print("TEST 2 PASS: COLLCC robots HTML rejected fail-closed, host blocked")

        # Test 3: normal robots.txt rules parsed properly (allow /public, disallow /private)
        robots_ok = b"User-agent: *\nDisallow: /private\nAllow: /\n"
        gc3 = make_gc(tdp / "c", [FakeResp(200, robots_ok, {"Content-Type": "text/plain"})])
        ok_pub, n1 = gc3.check_robots_allowed("https://normal.test.gov.cn/public/a.html")
        ok_priv, n2 = gc3.check_robots_allowed("https://normal.test.gov.cn/private/x.html")
        assert ok_pub is True and ok_priv is False, (ok_pub, ok_priv, n1, n2)
        assert len(gc3.session.calls) == 1, "robots cache refetched unnecessarily"
        gc3.db.con.close()
        print("TEST 3 PASS: normal robots rules positive & negative match and cache works")

    print("ALL WAF GUARD OFFLINE TESTS PASSED")


if __name__ == "__main__":
    main()
