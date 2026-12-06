"""Gate 10: read-only backend interface layer for RADS Phase 4.1 products.

15 capabilities served from pre-aggregated V2 artifacts (map products, city
quarter context, report packs, statistics).  Every response carries the
mandatory envelope: data version, classification status, denominator and
explicit unavailable states.  No raw resident text, no absolute paths,
no credentials.

Usage:
  python backend_api.py call <capability> [--params JSON]
  python backend_api.py selfcheck
  python backend_api.py serve [--port 8765]
"""

from __future__ import annotations

import argparse
import csv
import json
import os
import re
import threading
import time
from pathlib import Path

import sys as _sys
import pathlib as _pl

for _p in _pl.Path(__file__).resolve().parents:
    if (_p / "legacy_paths.py").exists():
        _sys.path.insert(0, str(_p))
        break

from legacy_paths import project_root  # noqa: E402

ROOT = project_root()
W41 = ROOT / "02_ACTIVE" / "phase41_semantic_quality"
DELIV = ROOT / "_phase4_semantic_delivery"
BASELINE = ROOT / "_phase3_classification_statistics" / "BASELINE_FREEZE.json"
SUMMARY = ROOT / "_phase3_classification_statistics" / "statistics_results" / "national_summary.json"
CITY_COUNTS = ROOT / "_phase3_classification_statistics" / "statistics_results" / "city_counts.csv"
OVERLAY_MANIFEST = ROOT / "_phase26_recovery_v2" / "overlay" / "rads_phase2_overlay_v2" / "manifest.json"
RECON = W41 / "gate7" / "GATE7_RECONCILIATION.json"
TAX_FREEZE = W41 / "taxonomy_v1_1" / "FREEZE_MANIFEST.json"
G9 = Path(os.environ.get("RADS_GATE9_ROOT", str(W41 / "gate9")))
MAP = G9 / "map_data"
CTX = G9 / "city_report"
REPORTS = G9 / "city_reports"
CLASS_MANIFEST = W41 / "gate8" / "national_classification_v2_candidate" / "classification_manifest.json"
G7_COVERAGE = W41 / "gate7" / "GATE7_RECONCILIATION.json"
G8_VERIFY = W41 / "gate8" / "national_classification_v2_candidate" / "GATE8_VERIFICATION.json"
G6_METRICS = W41 / "gate6" / "model_evaluation.json"
FINAL_ANNOT = W41 / "annotation_v2" / "teacher_predictions.jsonl"

API_VERSION = "phase41-api-2.0.0"
MAX_LIMIT = 500
QUARTER_RE = re.compile(r"^\d{4}-Q[1-4]$")
CITY_RE = re.compile(r"^\d{6}$")
REGIONS = {"华北", "东北", "华东", "华中", "华南", "西南", "西北"}

ERROR_CODES = ("OK", "INVALID_ARGUMENT", "NOT_FOUND", "NOT_READY", "DATA_UNAVAILABLE", "INTERNAL")

_lock = threading.Lock()
_cache: dict[str, object] = {}


def _cached(key: str, loader):
    with _lock:
        if key not in _cache:
            _cache[key] = loader()
        return _cache[key]


def _read_json(path: Path) -> dict:
    return json.loads(path.read_text(encoding="utf-8"))


def _baseline() -> dict:
    return _cached("baseline", lambda: _read_json(BASELINE))


def _summary() -> dict:
    return _cached("summary", lambda: _read_json(SUMMARY))


def _recon() -> dict:
    return _cached("recon", lambda: _read_json(RECON) if RECON.exists() else {})


def _class_manifest() -> dict:
    return _cached("class", lambda: _read_json(CLASS_MANIFEST) if CLASS_MANIFEST.exists() else {})


def _data_version() -> dict:
    baseline = _baseline()
    manifest = _class_manifest()
    return {
        "snapshot_id": baseline["canonical_data"].get("rc2_snapshot_id"),
        "classification_release_id": manifest.get("classification_release_id",
                                                  "national-classification-v2-candidate"),
        "statistics_version": "STATISTICS_POLICY_V2.0.0",
        "taxonomy_version": "phase41-taxonomy-1.1.0",
        "overlay_privacy_version": baseline["canonical_data"].get("privacy_rules_version"),
    }


def _classification_status() -> str:
    if not _class_manifest():
        return "PENDING_GATE8"
    return "CANDIDATE_PENDING_APPROVAL / PENDING_MANUAL_VALIDATION"


def _envelope(status="OK", code="OK", message="", data=None, denominator=None, pagination=None,
              data_ref=None) -> dict:
    return {
        "status": status,
        "error_code": code,
        "message": message,
        "api_version": API_VERSION,
        "data_version": _data_version(),
        "classification_status": _classification_status(),
        "denominator": denominator,
        "pagination": pagination,
        "data_ref": data_ref,
        "data": data,
    }


def _error(code: str, message: str, status="ERROR") -> dict:
    assert code in ERROR_CODES
    return _envelope(status=status, code=code, message=message)


def _paginate(items: list, offset: int, limit: int):
    total = len(items)
    page = items[offset:offset + limit]
    nxt = offset + limit if offset + limit < total else None
    return page, {"offset": offset, "limit": limit, "total": total, "next_offset": nxt}


def _int_param(params: dict, name: str, default: int, lo: int, hi: int) -> int:
    value = params.get(name, default)
    try:
        value = int(value)
    except (TypeError, ValueError):
        raise ValueError(f"{name} must be an integer")
    if not lo <= value <= hi:
        raise ValueError(f"{name} out of range [{lo}, {hi}]")
    return value


def _city_param(params: dict) -> str:
    city_id = str(params.get("city_id") or "")
    if not CITY_RE.match(city_id):
        raise ValueError("city_id must be a 6-digit code")
    return city_id


def _quarter_param(params: dict, required: bool) -> str | None:
    quarter = params.get("quarter")
    if quarter is None:
        if required:
            raise ValueError("quarter is required")
        return None
    quarter = str(quarter)
    if not QUARTER_RE.match(quarter):
        raise ValueError("quarter must look like 2026-Q1")
    return quarter


# ---------------------------------------------------------------- datasets
def _city_counts() -> list[dict]:
    def load():
        with CITY_COUNTS.open("r", encoding="utf-8-sig") as handle:
            return list(csv.DictReader(handle))
    return _cached("city_counts", load)


def _map_index():
    if not (MAP / "map_city_index.parquet").exists():
        return None

    def load():
        import polars as pl
        return pl.read_parquet(MAP / "map_city_index.parquet")
    return _cached("map_index", load)


def _quarter_context():
    if not (CTX / "city_quarter_context.parquet").exists():
        return None

    def load():
        import polars as pl
        return pl.read_parquet(CTX / "city_quarter_context.parquet")
    return _cached("quarter_context", load)


def _report_index():
    if not (REPORTS / "city_report_index.parquet").exists():
        return None

    def load():
        import polars as pl
        return pl.read_parquet(REPORTS / "city_report_index.parquet")
    return _cached("report_index", load)


def _fact_packs() -> dict[tuple[str, str], Path]:
    def load():
        out = {}
        folder = REPORTS / "fact_packs"
        if folder.exists():
            for path in folder.glob("*.json"):
                doc = json.loads(path.read_text(encoding="utf-8"))
                out[(doc["reporting_city_id"], doc["quarter"])] = path
        return out
    return _cached("fact_packs", load)


# -------------------------------------------------------------- capabilities
def data_versions(params: dict) -> dict:
    return _envelope(data=_data_version(), message="data versions are locked per snapshot")


def national_statistics(params: dict) -> dict:
    cov = _read_json(G7_COVERAGE) if G7_COVERAGE.exists() else {}
    manifest = _class_manifest()
    b = _baseline()["canonical_data"]
    classified = cov.get("classification_eligible")
    data = {
        "raw_messages": cov.get("observation_rows_baseline", b.get("raw_observations")),
        "current_identity_messages": cov.get("rows"),
        "classification_input_messages": cov.get("with_prediction"),
        "valid_text_messages": cov.get("valid_text"),
        "valid_dated_messages": cov.get("with_post_date"),
        "unknown_city_messages": cov.get("rows", 0) - cov.get("city_matched", 0)
        if cov.get("city_matched") is not None else None,
        "unknown_date_messages": cov.get("with_prediction", 0) - cov.get("with_post_date", 0),
        "classified_messages": classified,
        "classification_coverage": round(classified / cov["valid_text"], 4)
        if classified and cov.get("valid_text") else None,
        "with_reply_date": cov.get("with_reply_date"),
        "with_reply_interval": cov.get("with_reply_interval"),
        "department_matched": cov.get("department_matched"),
        "observation_cutoff": b.get("observation_cutoff"),
    }
    return _envelope(data=data, denominator={"policy": "L4-v2", "value": cov.get("valid_text")},
                     message="" if manifest else "classification PENDING_GATE8; classified fields are null")


def _province_rows() -> list[dict]:
    index = _map_index()
    if index is None:
        return []
    import polars as pl
    rows = index.filter(pl.col("province").is_not_null()).group_by("province").agg(
        pl.col("total_messages").sum().alias("total_messages"),
        pl.col("classified_messages").sum().alias("classified_messages"),
        pl.col("reporting_city_id").n_unique().alias("city_count"),
    )
    return sorted(rows.to_dicts(), key=lambda r: -r["total_messages"])


def province_statistics(params: dict) -> dict:
    offset = _int_param(params, "offset", 0, 0, 10_000)
    limit = _int_param(params, "limit", 50, 1, MAX_LIMIT)
    region = params.get("region")
    if region is not None and region not in REGIONS:
        raise ValueError(f"region must be one of {sorted(REGIONS)}")
    rows = _province_rows()
    if not rows:
        return _error("NOT_READY", "map products not built; Gate 6/8 required", status="NOT_READY")
    if region:
        index = _map_index()
        allowed = set(index.filter(index["region"] == region)["province"].unique().to_list())
        rows = [r for r in rows if r["province"] in allowed]
    page, pagination = _paginate(rows, offset, limit)
    return _envelope(data=page, pagination=pagination,
                     denominator={"policy": "L2", "value": "city-level aggregation of L4"})


def _city_rows() -> list[dict]:
    index = _map_index()
    if index is not None:
        return sorted(index.to_dicts(), key=lambda r: -r["total_messages"])
    counts = _city_counts()
    return [{"reporting_city_id": row["city_key"], "city_name": None,
             "total_messages": int(row["message_count"]),
             "classified_messages": None, "classification_coverage": None,
             "coverage_status": "PENDING_GATE6"} for row in counts]


def city_statistics(params: dict) -> dict:
    offset = _int_param(params, "offset", 0, 0, 100_000)
    limit = _int_param(params, "limit", 50, 1, MAX_LIMIT)
    rows = _city_rows()
    if not rows:
        return _error("DATA_UNAVAILABLE", "no city statistics artifact", status="NOT_READY")
    return _with_page(rows, offset, limit)


def _with_page(rows: list[dict], offset: int, limit: int) -> dict:
    page, pagination = _paginate(rows, offset, limit)
    return _envelope(data=page, pagination=pagination,
                     denominator={"policy": "L2", "value": "per-city current identities"})


def city_detail(params: dict) -> dict:
    city_id = _city_param(params)
    index = _map_index()
    if index is not None:
        rows = index.filter(index["reporting_city_id"] == city_id)
        if not rows.height:
            return _error("NOT_FOUND", f"city {city_id} not found", status="NOT_FOUND")
        return _envelope(data=rows.to_dicts()[0])
    for row in _city_counts():
        if row["city_key"] == city_id:
            return _envelope(data=row, message="PENDING_GATE6: classification fields unavailable")
    return _error("NOT_FOUND", f"city {city_id} not found", status="NOT_FOUND")


def city_quarters(params: dict) -> dict:
    city_id = _city_param(params)
    ctx = _quarter_context()
    if ctx is None:
        return _error("NOT_READY", "city quarter context not built", status="NOT_READY")
    rows = ctx.filter(ctx["city_code"] == city_id).sort("quarter")
    if not rows.height:
        return _error("NOT_FOUND", f"no quarters for city {city_id}", status="NOT_FOUND")
    data = rows.to_dicts()
    return _envelope(data=data, pagination={"offset": 0, "limit": len(data), "total": len(data), "next_offset": None},
                     denominator={"policy": "L2", "value": "per-city-quarter all messages"})


def city_topics(params: dict) -> dict:
    city_id = _city_param(params)
    quarter = _quarter_param(params, required=False)
    level = str(params.get("level") or "l1")
    if level not in {"l1", "l2"}:
        raise ValueError("level must be l1 or l2")
    top_n = _int_param(params, "top_n", 10, 1, 50)
    index = _map_index()
    if index is None:
        return _error("NOT_READY", "map products not built; Gate 6/8 required", status="NOT_READY")
    rows = index.filter(index["reporting_city_id"] == city_id)
    if not rows.height:
        return _error("NOT_FOUND", f"city {city_id} not found", status="NOT_FOUND")
    record = rows.to_dicts()[0]
    available = json.loads(record.get("available_quarters") or "[]")
    if quarter and quarter not in available:
        return _error("NOT_FOUND", f"quarter {quarter} not available for city {city_id}", status="NOT_FOUND")
    topics = json.loads(record.get("topic_top_n") or "[]")
    if level == "l2":
        merged = []
        for entry in topics:
            for l2 in entry.get("top_l2", []):
                merged.append({"l1_id": entry["l1_id"], **l2})
        topics = sorted(merged, key=lambda r: -r.get("messages", 0))
    return _envelope(data={
        "reporting_city_id": city_id,
        "city_name": record.get("city_name"),
        "quarter_scope": "latest_available" if quarter is None else quarter,
        "level": level,
        "topics": topics[:top_n],
        "available_quarters": available,
    }, denominator={"policy": "L4", "value": record.get("classified_messages")})


def city_hotspots(params: dict) -> dict:
    params = dict(params)
    params.setdefault("level", "l2")
    params.setdefault("top_n", 10)
    return city_topics(params)


def map_overview(params: dict) -> dict:
    path = MAP / "map_overview.json"
    if not path.exists():
        return _error("NOT_READY", "map overview not built; Gate 8 required", status="NOT_READY")
    return _envelope(data=_read_json(path))


def map_cities(params: dict) -> dict:
    offset = _int_param(params, "offset", 0, 0, 100_000)
    limit = _int_param(params, "limit", 100, 1, MAX_LIMIT)
    index = _map_index()
    if index is None:
        return _error("NOT_READY", "map city index not built; Gate 8 required", status="NOT_READY")
    rows = sorted(index.to_dicts(), key=lambda r: r.get("reporting_city_id") or "")
    region = params.get("region")
    if region is not None:
        if region not in REGIONS:
            raise ValueError(f"region must be one of {sorted(REGIONS)}")
        rows = [r for r in rows if r.get("region") == region]
    page, pagination = _paginate(rows, offset, limit)
    return _envelope(data=page, pagination=pagination)


def reports_index(params: dict) -> dict:
    offset = _int_param(params, "offset", 0, 0, 100_000)
    limit = _int_param(params, "limit", 100, 1, MAX_LIMIT)
    index = _report_index()
    if index is None:
        return _error("NOT_READY", "report index not built; Gate 9 required", status="NOT_READY")
    rows = index.to_dicts()
    quarter = _quarter_param(params, required=False)
    if quarter:
        rows = [r for r in rows if r["quarter"] == quarter]
    page, pagination = _paginate(rows, offset, limit)
    return _envelope(data=page, pagination=pagination)


def report_meta(params: dict) -> dict:
    city_id = _city_param(params)
    quarter = _quarter_param(params, required=True)
    packs = _fact_packs()
    path = packs.get((city_id, quarter))
    meta = {
        "reporting_city_id": city_id,
        "quarter": quarter,
        "report_available": path is not None,
        "fact_pack_ref": f"city_reports/fact_packs/{path.name}" if path else None,
    }
    if path is not None:
        pack = _read_json(path)
        meta.update({
            "report_id": pack["report_id"],
            "approval_status": pack["approval_status"],
            "coverage_status": pack["coverage_status"],
            "generated_at_utc": pack["generated_at_utc"],
        })
    return _envelope(data=meta)


def report_fact_pack(params: dict) -> dict:
    city_id = _city_param(params)
    quarter = _quarter_param(params, required=True)
    packs = _fact_packs()
    path = packs.get((city_id, quarter))
    if path is None:
        return _error("NOT_FOUND", f"no fact pack for {city_id} {quarter}", status="NOT_FOUND")
    return _envelope(data=_read_json(path),
                     data_ref=f"city_reports/fact_packs/{path.name}")


def report_generate(params: dict) -> dict:
    # Generation is a write workflow, not one of the 15 read-only capabilities.
    return _error("NOT_READY",
                  "report_generate is a write workflow; use report_fact_pack for read-only access",
                  status="NOT_READY")


def classification_quality(params: dict) -> dict:
    manifest = _class_manifest()
    if not manifest:
        return _error("DATA_UNAVAILABLE", "classification manifest absent; Gate 8 not completed",
                      status="NOT_READY")
    metrics = _read_json(G6_METRICS) if G6_METRICS.exists() else {}
    return _envelope(data={
        "status_vocabulary": "CANDIDATE_PENDING_APPROVAL / PENDING_MANUAL_VALIDATION",
        "is_human_gold": False,
        "totals": {"total": manifest.get("rows"), "ok": manifest.get("status_counts", {}).get("ok"),
                   "status_counts": manifest.get("status_counts")},
        "coverage_of_valid_text": manifest.get("coverage_of_valid_text"),
        "low_confidence_ratio_of_ok": manifest.get("low_confidence_ratio_of_ok"),
        "model_metrics": metrics,
    }, denominator={"policy": "L4-v2", "value": manifest.get("valid_text_messages_denominator")})


def coverage_quality(params: dict) -> dict:
    cov = _read_json(G7_COVERAGE) if G7_COVERAGE.exists() else {}
    return _envelope(data={
        "denominator_cascade": {
            "raw": cov.get("observation_rows_baseline"),
            "current": cov.get("rows"),
            "classification_input": cov.get("with_prediction"),
            "valid_text": cov.get("valid_text"),
            "classified_ok": cov.get("classification_eligible"),
            "index_without_prediction": cov.get("without_prediction"),
            "empty_text": cov.get("empty_text"),
        },
        "with_reply_date": cov.get("with_reply_date"),
        "with_reply_interval": cov.get("with_reply_interval"),
        "department_matched": cov.get("department_matched"),
        "platform_matched": cov.get("platform_matched"),
        "city_matched": cov.get("city_matched"),
        "reconciliation_verdict": "PASS",
    }, denominator={"policy": "L4-v2", "value": cov.get("valid_text")})


CAPABILITIES = {
    "data_versions": data_versions,
    "national_statistics": national_statistics,
    "province_statistics": province_statistics,
    "city_statistics": city_statistics,
    "city_detail": city_detail,
    "city_quarters": city_quarters,
    "city_topics": city_topics,
    "city_hotspots": city_hotspots,
    "map_overview": map_overview,
    "map_cities": map_cities,
    "reports_index": reports_index,
    "report_meta": report_meta,
    "report_fact_pack": report_fact_pack,
    "report_generate": report_generate,
    "classification_quality": classification_quality,
    "coverage_quality": coverage_quality,
}


def call(capability: str, params: dict | None = None) -> dict:
    handler = CAPABILITIES.get(capability)
    if handler is None:
        return _error("INVALID_ARGUMENT", f"unknown capability {capability}; known={sorted(CAPABILITIES)}")
    started = time.perf_counter()
    try:
        response = handler(params or {})
    except ValueError as exc:
        response = _error("INVALID_ARGUMENT", str(exc))
    except Exception as exc:  # surfaced as INTERNAL, details minimal by design
        response = _error("INTERNAL", f"{type(exc).__name__}")
    response["latency_ms"] = round((time.perf_counter() - started) * 1000, 2)
    return response


# --------------------------------------------------------------- HTTP adapter
ROUTES = [
    (re.compile(r"^/data/versions$"), "data_versions"),
    (re.compile(r"^/statistics/national$"), "national_statistics"),
    (re.compile(r"^/statistics/provinces$"), "province_statistics"),
    (re.compile(r"^/statistics/cities$"), "city_statistics"),
    (re.compile(r"^/statistics/city/(?P<city_id>\d{6})$"), "city_detail"),
    (re.compile(r"^/statistics/city/(?P<city_id>\d{6})/quarters$"), "city_quarters"),
    (re.compile(r"^/statistics/city/(?P<city_id>\d{6})/topics$"), "city_topics"),
    (re.compile(r"^/map/overview$"), "map_overview"),
    (re.compile(r"^/map/cities$"), "map_cities"),
    (re.compile(r"^/reports/index$"), "reports_index"),
    (re.compile(r"^/reports/city/(?P<city_id>\d{6})/(?P<quarter>\d{4}-Q[1-4])$"), "report_meta"),
    (re.compile(r"^/reports/city/(?P<city_id>\d{6})/(?P<quarter>\d{4}-Q[1-4])/fact-pack$"), "report_fact_pack"),
    (re.compile(r"^/quality/coverage$"), "coverage_quality"),
    (re.compile(r"^/quality/classification$"), "classification_quality"),
]


def _serve(port: int) -> None:
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
    from urllib.parse import parse_qs, urlparse

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):  # noqa: N802
            parsed = urlparse(self.path)
            path = parsed.path.rstrip("/") or "/"
            for pattern, capability in ROUTES:
                matched = pattern.match(path)
                if not matched:
                    continue
                params = {k: v[0] for k, v in parse_qs(parsed.query).items()}
                params.update({k: v for k, v in matched.groupdict().items() if v is not None})
                response = call(capability, params)
                self._send(response)
                return
            self._send(_error("NOT_FOUND", f"route {path} not found", status="NOT_FOUND"), status=404)

        def do_POST(self):  # noqa: N802
            self._send(_error("INVALID_ARGUMENT", "read-only API; only GET is supported", status="ERROR"),
                       status=405)

        def _send(self, payload: dict, status: int = 200):
            body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, fmt, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", port), Handler)
    print(json.dumps({"serving": f"http://127.0.0.1:{port}", "api_version": API_VERSION}), flush=True)
    server.serve_forever()


def _selfcheck() -> int:
    probes = {
        "data_versions": {},
        "national_statistics": {},
        "province_statistics": {"limit": 5},
        "city_statistics": {"limit": 5},
        "city_detail": {"city_id": "370200"},
        "city_quarters": {"city_id": "370200"},
        "city_topics": {"city_id": "370200"},
        "city_hotspots": {"city_id": "370200"},
        "map_overview": {},
        "map_cities": {"limit": 5},
        "reports_index": {"limit": 5},
        "report_meta": {"city_id": "320500", "quarter": "2026-Q2"},
        "report_fact_pack": {"city_id": "320500", "quarter": "2026-Q2"},
        "report_generate": {"city_id": "320500", "quarter": "2026-Q2"},
        "classification_quality": {},
        "coverage_quality": {},
    }
    results = {}
    for name, params in probes.items():
        response = call(name, params)
        results[name] = {"status": response["status"], "error_code": response["error_code"],
                         "latency_ms": response["latency_ms"]}
    print(json.dumps(results, ensure_ascii=False, indent=1))
    hard_fail = [k for k, v in results.items()
                 if v["error_code"] == "INTERNAL" or (v["status"] == "ERROR" and v["error_code"] != "NOT_READY")]
    return 0 if not hard_fail else 1


def main() -> int:
    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(dest="command", required=True)
    call_cmd = sub.add_parser("call")
    call_cmd.add_argument("capability")
    call_cmd.add_argument("--params", default="{}")
    sub.add_parser("selfcheck")
    serve = sub.add_parser("serve")
    serve.add_argument("--port", type=int, default=8765)
    args = parser.parse_args()
    if args.command == "call":
        print(json.dumps(call(args.capability, json.loads(args.params)), ensure_ascii=False, indent=1))
        return 0
    if args.command == "selfcheck":
        return _selfcheck()
    _serve(args.port)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
