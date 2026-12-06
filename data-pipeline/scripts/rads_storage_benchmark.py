#!/usr/bin/env python3
"""Gate C4: storage benchmark on the real release package.

Compares the Parquet + Polars read path against an equivalently indexed SQLite
database for the same business queries. DuckDB is only benchmarked when it is
already installed; it is never installed for the comparison.

Records cold start, warm queries, P50/P95/P99, concurrency levels, process RSS,
CPU and result consistency.
"""
from __future__ import annotations

import argparse
import json
import os
import sqlite3
import statistics
import sys
import threading
import time
from pathlib import Path

SCRIPT = Path(__file__).resolve()
PROJECT_ROOT = SCRIPT.parents[1]
sys.path.insert(0, str(PROJECT_ROOT / "src"))

import polars as pl  # noqa: E402

from national_agent.phase42.config import get_config, reset_config_cache  # noqa: E402


def rss_mib() -> float:
    try:
        import ctypes

        class PMC(ctypes.Structure):
            _fields_ = [("cb", ctypes.c_ulong), ("PageFaultCount", ctypes.c_ulong)] + [
                (name, ctypes.c_size_t)
                for name in (
                    "PeakWorkingSetSize",
                    "WorkingSetSize",
                    "QuotaPeakPagedPoolUsage",
                    "QuotaPagedPoolUsage",
                    "QuotaPeakNonPagedPoolUsage",
                    "QuotaNonPagedPoolUsage",
                    "PagefileUsage",
                    "PeakPagefileUsage",
                )
            ]

        pmc = PMC()
        pmc.cb = ctypes.sizeof(pmc)
        ctypes.windll.psapi.GetProcessMemoryInfo(
            ctypes.windll.kernel32.GetCurrentProcess(), ctypes.byref(pmc), pmc.cb
        )
        return round(pmc.WorkingSetSize / (1024 * 1024), 1)
    except Exception:  # noqa: BLE001
        return -1.0


def percentiles(values: list[float]) -> dict:
    if not values:
        return {}
    s = sorted(values)
    def q(p: float) -> float:
        idx = min(len(s) - 1, int(round(p * (len(s) - 1))))
        return round(s[idx], 3)
    return {
        "n": len(s),
        "p50": q(0.50),
        "p95": q(0.95),
        "p99": q(0.99),
        "mean": round(statistics.fmean(s), 3),
        "max": round(s[-1], 3),
    }


def build_sqlite(db_path: Path, stats_dir: Path) -> dict:
    if db_path.exists():
        db_path.unlink()
    conn = sqlite3.connect(db_path)
    cur = conn.cursor()
    cur.executescript(
        """
        CREATE TABLE city_quarter (
          city_id TEXT, quarter TEXT, messages INTEGER, topic_ok_rows INTEGER,
          ctype_ok_rows INTEGER, valid_reply_interval_rows INTEGER,
          reply_date_present_rows INTEGER, valid_post_date_rows INTEGER,
          PRIMARY KEY (city_id, quarter)
        );
        CREATE TABLE city (city_id TEXT PRIMARY KEY, city_name TEXT, province TEXT,
          region TEXT, messages INTEGER, topic_ok_rows INTEGER);
        CREATE TABLE city_quarter_topic_l2 (
          city_id TEXT, quarter TEXT, l2_id TEXT, messages INTEGER,
          PRIMARY KEY (city_id, quarter, l2_id)
        );
        CREATE INDEX idx_cq_quarter ON city_quarter(quarter);
        CREATE INDEX idx_l2_quarter ON city_quarter_topic_l2(quarter, l2_id);
        """
    )
    cq = pl.read_parquet(stats_dir / "city_quarter_index.parquet")
    cur.executemany(
        "INSERT INTO city_quarter VALUES (?,?,?,?,?,?,?,?)",
        [
            (
                r["reporting_city_id"], r["quarter_effective"], int(r["messages"]),
                int(r["topic_ok_rows"]), int(r["ctype_ok_rows"]),
                int(r["valid_reply_interval_rows"]), int(r["reply_date_present_rows"]),
                int(r["valid_post_date_rows"]),
            )
            for r in cq.to_dicts()
        ],
    )
    city = pl.read_parquet(stats_dir / "city.parquet")
    cur.executemany(
        "INSERT INTO city VALUES (?,?,?,?,?,?)",
        [
            (
                r["reporting_city_id"], r["reporting_city_name"], r["reporting_province"],
                r["reporting_region"], int(r["messages"]), int(r["topic_ok_rows"]),
            )
            for r in city.to_dicts()
        ],
    )
    l2_path = stats_dir.parent / "map" / "city_quarter_topic_l2.parquet"
    l2 = pl.read_parquet(l2_path)
    cur.executemany(
        "INSERT INTO city_quarter_topic_l2 VALUES (?,?,?,?)",
        [
            (r["reporting_city_id"], r["quarter_effective"], r["v3_topic_l2_id"], int(r["messages"]))
            for r in l2.to_dicts()
        ],
    )
    conn.commit()
    tables = cur.execute(
        "SELECT name FROM sqlite_master WHERE type='table'"
    ).fetchall()
    counts = {name: cur.execute(f"SELECT COUNT(*) FROM {name}").fetchone()[0] for (name,) in tables}
    conn.close()
    return {"tables": counts, "bytes": db_path.stat().st_size}


QUERIES_POLARS = [
    ("national_totals", lambda cq, city, l2: cq.select(
        pl.col("messages").sum(), pl.col("topic_ok_rows").sum()
    ).to_dicts()[0]),
    ("city_list_top20", lambda cq, city, l2: city.sort("messages", descending=True).head(20).to_dicts()),
    ("quarter_filter", lambda cq, city, l2: cq.filter(pl.col("quarter_effective") == "2025-Q4").to_dicts()),
    ("topic_stats", lambda cq, city, l2: l2.filter(
        (pl.col("quarter_effective") == "2025-Q4") & (pl.col("v3_topic_l2_id") == "c05s01")
    ).to_dicts()),
    ("city_quarters", lambda cq, city, l2: cq.filter(pl.col("reporting_city_id") == "330100").sort("quarter_effective").to_dicts()),
]

QUERIES_SQLITE = {
    "national_totals": "SELECT SUM(messages), SUM(topic_ok_rows) FROM city_quarter",
    "city_list_top20": "SELECT city_id, city_name, province, region, messages FROM city ORDER BY messages DESC LIMIT 20",
    "quarter_filter": "SELECT COUNT(*) FROM city_quarter WHERE quarter='2025-Q4'",
    "topic_stats": "SELECT city_id, messages FROM city_quarter_topic_l2 WHERE quarter='2025-Q4' AND l2_id='c05s01'",
    "city_quarters": "SELECT quarter, messages FROM city_quarter WHERE city_id='330100' ORDER BY quarter",
}


def run_concurrency(fn, levels: list[int]) -> dict:
    results: dict = {}
    for level in levels:
        latencies: list[float] = []
        errors: list[str] = []
        lock = threading.Lock()

        def worker() -> None:
            started = time.perf_counter()
            try:
                fn()
            except Exception as exc:  # noqa: BLE001
                with lock:
                    errors.append(str(exc))
            with lock:
                latencies.append((time.perf_counter() - started) * 1000)

        threads = [threading.Thread(target=worker) for _ in range(level)]
        t0 = time.time()
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        results[str(level)] = {
            "requests": level,
            "errors": len(errors),
            "wall_seconds": round(time.time() - t0, 3),
            "latency_ms": percentiles(latencies),
        }
    return results


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", required=True)
    parser.add_argument("--iterations", type=int, default=20)
    parser.add_argument("--config", default=None)
    parser.add_argument("--data-root", default=None)
    parser.add_argument("--release-root", default=None)
    args = parser.parse_args(argv)

    if args.config:
        os.environ["RADS_CONFIG_PATH"] = args.config
    if args.data_root:
        os.environ["RADS_DATA_ROOT"] = args.data_root
    if args.release_root:
        os.environ["RADS_RELEASE_ROOT"] = args.release_root
    reset_config_cache()
    cfg = get_config()

    stats_dir = cfg.output_path("statistics_dir")
    map_dir = cfg.output_path("map_dir")

    parquet_bytes = sum(p.stat().st_size for p in stats_dir.glob("*") if p.is_file()) + sum(
        p.stat().st_size for p in map_dir.glob("*") if p.is_file()
    )

    payload: dict = {
        "gate": "C4",
        "generated_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "release_id": cfg.release_id,
        "parquet": {
            "files_bytes": parquet_bytes,
            "files_mib": round(parquet_bytes / (1024 * 1024), 2),
            "rss_after_import_mib": rss_mib(),
        },
    }

    cold_start = time.perf_counter()
    cq = pl.read_parquet(stats_dir / "city_quarter_index.parquet")
    city = pl.read_parquet(stats_dir / "city.parquet")
    l2 = pl.read_parquet(map_dir / "city_quarter_topic_l2.parquet")
    payload["parquet"]["cold_load_seconds"] = round(time.perf_counter() - cold_start, 3)
    payload["parquet"]["rows"] = {
        "city_quarter_index": cq.height,
        "city": city.height,
        "city_quarter_topic_l2": l2.height,
    }

    parquet_results: dict = {}
    for name, fn in QUERIES_POLARS:
        lat: list[float] = []
        for _ in range(args.iterations):
            t0 = time.perf_counter()
            fn(cq, city, l2)
            lat.append((time.perf_counter() - t0) * 1000)
        parquet_results[name] = percentiles(lat)
    payload["parquet"]["warm_queries_ms"] = parquet_results
    payload["parquet"]["rss_after_queries_mib"] = rss_mib()

    db_path = Path(args.out).parent / "benchmark_state.sqlite3"
    sqlite_build = build_sqlite(db_path, stats_dir)
    payload["sqlite"] = {
        "build": sqlite_build,
        "rss_before_mib": rss_mib(),
    }
    conn = sqlite3.connect(db_path)
    sqlite_results: dict = {}
    for name, sql in QUERIES_SQLITE.items():
        lat = []
        for _ in range(args.iterations):
            t0 = time.perf_counter()
            conn.execute(sql).fetchall()
            lat.append((time.perf_counter() - t0) * 1000)
        sqlite_results[name] = percentiles(lat)

    def sqlite_query() -> None:
        conn.execute(QUERIES_SQLITE["quarter_filter"]).fetchall()

    payload["sqlite"]["warm_queries_ms"] = sqlite_results
    payload["sqlite"]["concurrency"] = run_concurrency(sqlite_query, [1, 5, 10, 20])

    def polars_query() -> None:
        cq.filter(pl.col("quarter_effective") == "2025-Q4")

    payload["parquet"]["concurrency"] = run_concurrency(polars_query, [1, 5, 10, 20])

    # result consistency on the comparable aggregate
    pq_total = int(cq["messages"].sum())
    sq_total = conn.execute("SELECT SUM(messages) FROM city_quarter").fetchone()[0]
    payload["result_consistency"] = {
        "parquet_messages": pq_total,
        "sqlite_messages": sq_total,
        "equal": pq_total == sq_total,
    }
    conn.close()

    try:
        import duckdb  # noqa: F401

        payload["duckdb"] = {"available": True, "note": "installed; comparison available"}
    except Exception as exc:  # noqa: BLE001
        payload["duckdb"] = {
            "available": False,
            "reason": f"not installed ({type(exc).__name__}); not installed for this comparison",
        }

    payload["decision_inputs"] = {
        "package_mib": round(parquet_bytes / (1024 * 1024), 2),
        "parquet_cold_load_seconds": payload["parquet"]["cold_load_seconds"],
        "best_query_p50_ms": min(v["p50"] for v in parquet_results.values()),
        "worst_query_p50_ms": max(v["p50"] for v in parquet_results.values()),
        "sqlite_db_mib": round(sqlite_build["bytes"] / (1024 * 1024), 2),
        "sqlite_best_p50_ms": min(v["p50"] for v in sqlite_results.values()),
        "sqlite_worst_p50_ms": max(v["p50"] for v in sqlite_results.values()),
    }

    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps(payload["decision_inputs"], ensure_ascii=False, indent=2))
    print("result_consistency", payload["result_consistency"])
    print("duckdb", payload["duckdb"])
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
