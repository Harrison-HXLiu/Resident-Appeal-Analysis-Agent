"""Gate 11: HTTP benchmark for the read-only backend interface layer.

Starts backend_api.py serve on a local port, measures sequential latency for
the contract endpoints plus an 8-thread concurrency probe, and records real
numbers (no fabricated production concurrency claims).

Outputs: TEAM_HANDOFF_PHASE4/api_performance.json
"""

from __future__ import annotations

import os

import json
import socket
import statistics
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(os.environ.get("RADS_PROJECT_ROOT",
                    str(Path(__file__).resolve().parents[4])))
DELIV = ROOT / "_phase4_semantic_delivery"
TOOLS = DELIV / "tools"
OUT = DELIV / "TEAM_HANDOFF_PHASE4"
PYTHON = os.environ.get("RADS_PYTHON", sys.executable)


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def wait_ready(port: int, timeout: float = 20.0) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{port}/data/versions", timeout=1) as resp:
                if resp.status == 200:
                    return True
        except Exception:
            time.sleep(0.25)
    return False


def get(port: int, path: str) -> tuple[int, float, dict | None]:
    started = time.perf_counter()
    try:
        with urllib.request.urlopen(f"http://127.0.0.1:{port}{path}", timeout=10) as resp:
            body = resp.read()
            elapsed = (time.perf_counter() - started) * 1000
            return resp.status, elapsed, json.loads(body)
    except urllib.error.HTTPError as exc:
        elapsed = (time.perf_counter() - started) * 1000
        try:
            payload = json.loads(exc.read())
        except Exception:
            payload = None
        return exc.code, elapsed, payload
    except Exception:
        elapsed = (time.perf_counter() - started) * 1000
        return 0, elapsed, None


def summarize(latencies: list[float]) -> dict:
    ordered = sorted(latencies)
    def pick(p):
        return ordered[min(len(ordered) - 1, int(round(p * (len(ordered) - 1))))]
    return {
        "n": len(ordered),
        "p50_ms": round(pick(0.50), 2),
        "p95_ms": round(pick(0.95), 2),
        "max_ms": round(ordered[-1], 2),
        "mean_ms": round(statistics.fmean(ordered), 2),
    }


def run_probe(port: int, path: str, iterations: int) -> dict:
    statuses, latencies = [], []
    last = None
    for _ in range(iterations):
        status, elapsed, payload = get(port, path)
        statuses.append(status)
        latencies.append(elapsed)
        last = payload
    return {
        "path": path,
        "http_statuses": sorted(set(statuses)),
        "app_status": last.get("status") if last else None,
        "error_code": last.get("error_code") if last else None,
        "latency": summarize(latencies),
    }


def concurrency_probe(port: int, path: str, threads: int, per_thread: int) -> dict:
    latencies: list[float] = []
    errors = 0
    lock = threading.Lock()

    def worker():
        nonlocal errors
        local = []
        local_errors = 0
        for _ in range(per_thread):
            status, elapsed, payload = get(port, path)
            local.append(elapsed)
            if status != 200 or (payload or {}).get("status") != "OK":
                local_errors += 1
        with lock:
            latencies.extend(local)
            errors += local_errors

    workers = [threading.Thread(target=worker) for _ in range(threads)]
    started = time.perf_counter()
    for worker_thread in workers:
        worker_thread.start()
    for worker_thread in workers:
        worker_thread.join()
    wall = time.perf_counter() - started
    return {
        "threads": threads,
        "requests": threads * per_thread,
        "errors": errors,
        "wall_seconds": round(wall, 3),
        "throughput_rps": round(threads * per_thread / wall, 1),
        "latency": summarize(latencies),
    }


def main() -> int:
    OUT.mkdir(parents=True, exist_ok=True)
    port = free_port()
    proc = subprocess.Popen(
        [PYTHON, "-s", "-X", "utf8", str(TOOLS / "backend_api.py"), "serve", "--port", str(port)],
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        env={**__import__("os").environ, "PYTHONNOUSERSITE": "1", "POLARS_MAX_THREADS": "2"})
    try:
        if not wait_ready(port):
            print(json.dumps({"error": "server not ready"}), flush=True)
            return 1
        probes = [
            ("national_overview", "/statistics/national"),
            ("map_city_list", "/map/cities?limit=100"),
            ("city_topics_single", "/statistics/city/370200/topics"),
            ("city_quarter_filter", "/statistics/city/370200/quarters"),
            ("report_index", "/reports/index?limit=50"),
            ("invalid_city", "/statistics/city/000000"),
            ("invalid_route", "/no/such/route"),
        ]
        results = {name: run_probe(port, path, 30) for name, path in probes}
        payload_too_large = get(port, "/statistics/cities?limit=99999")
        results["invalid_pagination"] = {
            "path": "/statistics/cities?limit=99999",
            "http_statuses": [payload_too_large[0]],
            "app_status": (payload_too_large[2] or {}).get("status"),
            "error_code": (payload_too_large[2] or {}).get("error_code"),
            "latency": summarize([payload_too_large[1]]),
        }
        results["concurrency_8x20"] = concurrency_probe(port, "/statistics/national", 8, 20)
        report = {
            "benchmark_version": "api-benchmark-1.0.0",
            "generated_at_utc": datetime.now(timezone.utc).isoformat(),
            "environment": {
                "host": "local Windows workstation",
                "serving": "single Python process, ThreadingHTTPServer, pre-aggregated files, POLARS_MAX_THREADS=2",
                "note": "local measurements only; not production capacity claims",
            },
            "api_version": "phase4-api-1.0.0",
            "results": results,
            "caveat": "map/report endpoints return NOT_READY until Gate 6/8/9 artifacts exist; rerun after artifacts land",
        }
        (OUT / "api_performance.json").write_text(
            json.dumps(report, ensure_ascii=False, indent=1), encoding="utf-8")
        print(json.dumps({k: (v.get("app_status"), v.get("error_code"),
                              v.get("latency", {}).get("p95_ms") if "latency" in v else None)
                          for k, v in results.items()}, ensure_ascii=False, indent=1), flush=True)
        return 0
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()


if __name__ == "__main__":
    raise SystemExit(main())
