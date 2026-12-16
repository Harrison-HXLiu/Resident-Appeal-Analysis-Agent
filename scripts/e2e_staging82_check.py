#!/usr/bin/env python3
"""Phase 8.2 staging/candidate E2E checker (stdlib only, no external deps).

Checks a running isolated staging stack (backend API + web UI) against expected
Phase 8.2 contract: release/taxonomy/attributes metadata, four-dim attributes
endpoint, topic dictionaries, national/cities/report index, web SPA asset with
the four-dimension panel and web-proxied versions. Never mutates data.
"""
from __future__ import annotations

import argparse
import json
import re
import sys
import time
import urllib.error
import urllib.request


def get(url: str, timeout: float = 10.0) -> tuple[int, str, dict]:
    req = urllib.request.Request(url, headers={"Accept": "*/*"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            body = r.read().decode("utf-8", "replace")
            return r.status, body, dict(r.headers)
    except urllib.error.HTTPError as e:
        try:
            body = e.read().decode("utf-8", "replace")
        except Exception:
            body = ""
        return e.code, body, dict(e.headers or {})


def get_json(url: str) -> tuple[int, dict]:
    code, body, _ = get(url)
    try:
        return code, json.loads(body)
    except Exception:
        return code, {"_raw": body[:300]}


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--api-base", required=True, help="e.g. http://127.0.0.1:18081 (backend)")
    ap.add_argument("--web-url", required=True, help="e.g. http://127.0.0.1:18082 (web)")
    ap.add_argument("--expected-release", default="rads-product-8.2.0-candidate")
    ap.add_argument("--expect-l1", type=int, default=18)
    ap.add_argument("--expect-l2", type=int, default=158)
    ap.add_argument("--out", default=None)
    args = ap.parse_args(argv)
    api = args.api_base.rstrip("/")
    web = args.web_url.rstrip("/")
    checks: dict[str, bool] = {}
    details: dict = {}

    c, h = get_json(api + "/health")
    checks["health_200_ok"] = c == 200 and h.get("status") == "ok"
    details["health"] = {"http": c, "status": h.get("status")}
    c, r = get_json(api + "/ready")
    checks["ready_200_expected_release"] = c == 200 and r.get("status") == "ready" and r.get("release_id") == args.expected_release
    details["ready"] = {"http": c, "status": r.get("status"), "release_id": r.get("release_id")}

    c, v = get_json(api + "/api/v1/data/versions")
    vd = v.get("data") or {}
    checks["versions_release"] = c == 200 and vd.get("release_id") == args.expected_release
    checks["versions_taxonomy_v01"] = vd.get("taxonomy_version") == "rads-taxonomy-v0.1-l1-confirmed"
    checks["versions_attributes"] = vd.get("attributes_version") == "phase82-four-dim-v1" and bool(vd.get("attribute_model_version"))
    checks["versions_retired_ctype"] = "ctype" in (vd.get("retired_attributes") or [])
    checks["versions_release_generated_at"] = bool(vd.get("release_generated_at"))
    details["versions"] = {k: vd.get(k) for k in ("release_id", "taxonomy_version", "template_version", "attributes_version", "attribute_model_version", "active_attributes", "retired_attributes", "release_generated_at", "data_updated_at")}

    c, cap = get_json(api + "/api/v1/capabilities")
    rf = (cap.get("data") or {}).get("release_features") or {}
    checks["capabilities_four_dim"] = c == 200 and rf.get("four_dim_attributes") is True and rf.get("attributes_endpoint") == "/api/v1/attributes/overview"
    details["capabilities"] = rf

    c, tp = get_json(api + "/api/v1/dictionaries/topics")
    tv = (tp.get("data") or {}).get("values") or {}
    l1, l2 = tv.get("l1") or [], tv.get("l2") or []
    checks["topics_counts"] = c == 200 and len(l1) == args.expect_l1 and len(l2) == args.expect_l2
    checks["topics_l01_renamed"] = any(x.get("id") == "L01" and x.get("name") == "住房及服务" for x in l1)
    details["topics"] = {"http": c, "l1": len(l1), "l2": len(l2), "l1_first": l1[0] if l1 else None}

    c, a = get_json(api + "/api/v1/attributes/overview")
    dims = ((a.get("data") or {}).get("dimensions") or {}) if isinstance(a, dict) else {}
    checks["attributes_200_four_dims"] = c == 200 and sorted(dims) == sorted(["nature", "sentiment", "response_efficiency", "response_mode"])
    checks["attributes_limitations_present"] = isinstance(a.get("limitations"), list) and len(a.get("limitations") or []) >= 1
    details["attributes"] = {"http": c, "dims": list(dims), "limitations": len(a.get("limitations") or [])}

    c, nat = get_json(api + "/api/v1/statistics/national")
    nd = nat.get("data") or {}
    checks["national_l1_l2_counts"] = c == 200 and len(nd.get("l1") or []) == args.expect_l1 and len(nd.get("l2") or []) == args.expect_l2
    details["national"] = {"http": c, "l1": len(nd.get("l1") or []), "l2": len(nd.get("l2") or [])}

    c, cities = get_json(api + "/api/v1/statistics/cities?limit=5")
    checks["cities_200"] = c == 200 and isinstance(cities.get("data"), list) and len(cities.get("data") or []) >= 1
    c, reports = get_json(api + "/api/v1/reports/index?limit=5")
    checks["reports_index_200"] = c == 200 and isinstance(reports.get("data"), list)
    details["cities"] = {"http": c}
    details["reports_index"] = {"http": c, "rows_sample": len((reports or {}).get("data") or [])}

    # web UI: index + JS asset contains four-dimension panel; web-proxied versions
    c, html, _ = get(web + "/")
    checks["web_index_200"] = c == 200 and "<div id=\"app\"" in html or ("<html" in html.lower() and c == 200)
    m = re.search(r"assets/index-[A-Za-z0-9_-]+\.js", html)
    asset_ok = False
    if m:
        cj, js, _ = get(web + "/" + m.group(0))
        asset_ok = cj == 200 and ("四维研究属性" in js) and ("data_updated_at" in js)
    checks["web_asset_four_dim_and_time"] = asset_ok
    details["web"] = {"index_http": c, "asset": m.group(0) if m else None}
    c, wv = get_json(web + "/api/v1/data/versions")
    checks["web_proxy_versions_expected_release"] = c == 200 and (wv.get("data") or {}).get("release_id") == args.expected_release
    c, wa = get_json(web + "/api/v1/attributes/overview")
    checks["web_proxy_attributes_200"] = c == 200 and sorted(((wa.get("data") or {}).get("dimensions") or {})) == sorted(["nature", "sentiment", "response_efficiency", "response_mode"])
    details["web_proxy"] = {"versions_http": c, "attributes_http": c}

    result = {
        "schema": "rads-phase82-staging-e2e-check-v1",
        "generated_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
        "api_base": api,
        "web_url": web,
        "expected_release": args.expected_release,
        "expected_counts": {"l1": args.expect_l1, "l2": args.expect_l2},
        "status": "PASS" if all(checks.values()) else "FAIL",
        "checks": checks,
        "details": details,
    }
    if args.out:
        with open(args.out, "w", encoding="utf-8") as f:
            json.dump(result, f, ensure_ascii=False, indent=2)
    print(json.dumps({"status": result["status"], "checks": checks}, ensure_ascii=False))
    return 0 if result["status"] == "PASS" else 1


if __name__ == "__main__":
    raise SystemExit(main())
