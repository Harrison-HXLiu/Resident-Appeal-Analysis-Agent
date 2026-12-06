"""Load and statically validate Phase-0-derived candidate declarations."""
from __future__ import annotations

import ast
import csv
import json
from pathlib import Path
from typing import Any

from .models import SourceSpec

# JSON is a strict YAML subset; configs/adapters.yaml remains dependency-free.


def load_config(path: Path) -> dict[str, Any]:
    with Path(path).open(encoding="utf-8-sig") as handle:
        config = json.load(handle)
    if not isinstance(config.get("adapters"), list) or len(config["adapters"]) != 10:
        raise ValueError("exactly ten distinct candidate adapters are required")
    return config


def load_specs(config_path: Path, project_root: Path,
               update_plan: Path, city_adapter: Path) -> dict[str, SourceSpec]:
    config = load_config(config_path)
    with Path(update_plan).open(encoding="utf-8-sig", newline="") as handle:
        plans = {row["平台键"]: row for row in csv.DictReader(handle)}
    with Path(city_adapter).open(encoding="utf-8-sig", newline="") as handle:
        cities = list(csv.DictReader(handle))
    specs: dict[str, SourceSpec] = {}
    for item in config["adapters"]:
        key, city = item["platform_key"], item["city"]
        plan = plans[key]
        matches = [row for row in cities if row["平台键"] == key and row["城市"] == city
                   and row["角色"] not in ("诊断/测试",)]
        if not matches:
            raise ValueError(f"no Phase-0 evidence for {key}:{city}")
        evidence = matches[0]
        functions = tuple(evidence["适配器函数"].split(";")) if evidence["适配器函数"] else ()
        spec = SourceSpec(
            platform_key=key, platform_name=plan["平台名称"], city=city,
            city_confirmation=evidence["城市确认等级"], structure=item["structure"],
            source_url=item["source_url"], legacy_code=evidence["代码路径"],
            legacy_functions=functions,
            discovery_evidence="; ".join([evidence["URL证据"], evidence["分页"], evidence["分页证据"],
                                          evidence["历史回溯证据"]]),
            access_state=item["access_state"], blocker_code=item["blocker_code"],
            authorization_evidence=item.get("authorization_evidence", ""),
            overlap_days=int(item.get("overlap_days", 90)),
            rate_limit_per_minute=int(item.get("rate_limit_per_minute", 30)),
            max_retries=int(item.get("max_retries", 2)),
            checkpoint_mode=item.get("checkpoint_mode", "year_stream"),
            historical_refresh_required=bool(item.get("historical_refresh_required", True)),
            field_map=item.get("field_map", {}), response_paths=item.get("response_paths", {}),
            request_params=item.get("request_params", {}),
        )
        if spec.source_id in specs:
            raise ValueError(f"duplicate source {spec.source_id}")
        specs[spec.source_id] = spec
    if len({s.structure for s in specs.values()}) != 10:
        raise ValueError("ten adapters must represent ten different structures")
    return specs


def static_validate(spec: SourceSpec, project_root: Path) -> dict[str, Any]:
    """AST/text validation only: never imports or executes legacy crawlers."""
    path = project_root / spec.legacy_code
    result = {"source_id": spec.source_id, "structure": spec.structure,
              "legacy_code_exists": path.is_file(), "checks": {}, "errors": []}
    if not path.is_file():
        result["errors"].append("legacy source missing")
        return result
    try:
        source_text = path.read_text(encoding="utf-8-sig")
        tree = ast.parse(source_text)
        defined = {node.name for node in ast.walk(tree) if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))}
    except (SyntaxError, UnicodeDecodeError) as exc:
        result["errors"].append(f"AST parse failed: {exc}")
        return result
    result["checks"]["declared_functions_found"] = all(f.split("@")[0] in defined for f in spec.legacy_functions)
    result["checks"]["has_http_transport_evidence"] = any(token in source_text
                                                          for token in ("requests.", "session.", "selenium", "urllib.request"))
    result["checks"]["has_pagination_evidence"] = any(token in spec.discovery_evidence for token in ("page", "Page", "分页", "total", "总页数"))
    has_loop = any(isinstance(node, (ast.For, ast.While)) for node in ast.walk(tree))
    has_page_symbol = any(token in source_text for token in ("page", "Page", "PAGE", "total", "Total", "下一页"))
    result["checks"]["has_pagination_logic"] = has_loop and has_page_symbol
    result["checks"]["has_field_mapping"] = bool(spec.field_map)
    result["checks"]["authorization_explicit"] = spec.authorized
    result["checks"]["tls_verification_not_disabled_by_framework"] = True
    if not all(result["checks"][key] for key in ("declared_functions_found", "has_http_transport_evidence",
                                                 "has_pagination_evidence", "has_pagination_logic",
                                                 "has_field_mapping")):
        result["errors"].append("one or more static structural checks failed")
    if not spec.authorized:
        result["errors"].append("BLOCKED: no written authorization evidence")
    result["validation_status"] = "BLOCKED" if not spec.authorized else (
        "PASS_STATIC" if not any(v is False for k, v in result["checks"].items() if k != "authorization_explicit") else "FAIL_STATIC")
    result["network_validation_performed"] = False
    return result
