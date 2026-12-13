"""Registry loaders and the national source/authorization register."""
from __future__ import annotations

import ast
import csv
import json
from pathlib import Path
from typing import Any

from .models import AggregateSourceSpec, ImportSourceSpec, SourceSpec

# JSON is a strict YAML subset; configs/adapters.yaml remains dependency-free.


def _read_json(path: Path) -> dict[str, Any]:
    with Path(path).open(encoding="utf-8-sig") as handle:
        return json.load(handle)


def load_config(path: Path) -> dict[str, Any]:
    config = _read_json(path)
    if not isinstance(config.get("adapters"), list) or len(config["adapters"]) != 10:
        raise ValueError("exactly ten distinct candidate adapters are required")
    return config


def load_specs(config_path: Path, evidence_dir: Path | None = None) -> dict[str, SourceSpec]:
    config = load_config(config_path)
    plans: dict[str, dict[str, str]] = {}
    evidence_rows: dict[tuple[str, str], dict[str, str]] = {}
    if evidence_dir and (Path(evidence_dir) / "platform_update_plan.csv").exists():
        with (Path(evidence_dir) / "platform_update_plan.csv").open(encoding="utf-8-sig", newline="") as handle:
            plans = {row["平台键"]: row for row in csv.DictReader(handle)}
    if evidence_dir and (Path(evidence_dir) / "platform_city_adapter.csv").exists():
        with (Path(evidence_dir) / "platform_city_adapter.csv").open(encoding="utf-8-sig", newline="") as handle:
            for row in csv.DictReader(handle):
                if row.get("角色") not in ("诊断/测试",):
                    evidence_rows.setdefault((row["平台键"], row["城市"]), row)
    specs: dict[str, SourceSpec] = {}
    for item in config["adapters"]:
        key, city = item["platform_key"], item["city"]
        plan = plans.get(key, {})
        evidence = evidence_rows.get((key, city), {})
        functions = tuple(evidence["适配器函数"].split(";")) if evidence.get("适配器函数") else ()
        discovery = "; ".join(filter(None, [
            evidence.get("URL证据", ""), evidence.get("分页", ""),
            evidence.get("分页证据", ""), evidence.get("历史回溯证据", "")])) or "phase8 config"
        spec = SourceSpec(
            platform_key=key, platform_name=plan.get("平台名称") or f"{city} 12345/信箱",
            city=city, city_confirmation=evidence.get("城市确认等级") or "phase8-config",
            structure=item["structure"], source_url=item["source_url"],
            legacy_code=evidence.get("代码路径", ""), legacy_functions=functions,
            discovery_evidence=discovery,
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
    result = {"source_id": spec.source_id, "structure": spec.structure,
              "legacy_code_exists": False, "checks": {}, "errors": []}
    if not spec.legacy_code:
        result["errors"].append("no legacy code reference in config")
        result["validation_status"] = "BLOCKED"
        result["network_validation_performed"] = False
        return result
    path = Path(project_root) / spec.legacy_code
    result["legacy_code_exists"] = path.is_file()
    if not path.is_file():
        result["errors"].append("legacy source missing")
        result["validation_status"] = "BLOCKED"
        result["network_validation_performed"] = False
        return result
    try:
        source_text = path.read_text(encoding="utf-8-sig")
        tree = ast.parse(source_text)
        defined = {node.name for node in ast.walk(tree) if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))}
    except (SyntaxError, UnicodeDecodeError) as exc:
        result["errors"].append(f"AST parse failed: {exc}")
        result["validation_status"] = "FAIL_STATIC"
        result["network_validation_performed"] = False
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


def _load_source_list(path: Path, cls: type) -> dict[str, Any]:
    payload = _read_json(path)
    specs: dict[str, Any] = {}
    for item in payload.get("sources", []):
        known = {field for field in cls.__dataclass_fields__}  # type: ignore[attr-defined]
        spec = cls(**{key: value for key, value in item.items() if key in known})
        if spec.source_id in specs:
            raise ValueError(f"duplicate source {spec.source_id}")
        specs[spec.source_id] = spec
    return specs


def load_import_sources(path: Path) -> dict[str, ImportSourceSpec]:
    return _load_source_list(path, ImportSourceSpec)


def load_aggregate_sources(path: Path) -> dict[str, AggregateSourceSpec]:
    return _load_source_list(path, AggregateSourceSpec)


def load_sources_registry(path: Path) -> dict[str, Any]:
    return _read_json(path)


def audit_authorization_evidence(workspace_root: Path, config_path: Path) -> dict[str, Any]:
    """Search for written authorization artifacts; absence is the default state."""
    workspace = Path(workspace_root)
    keywords = ("授权", "同意", "合同", "协议", "authorization", "consent", "license")
    hits = []
    for path in workspace.rglob("*"):
        if not path.is_file() or any(part in (".git", "node_modules", "__pycache__") for part in path.parts):
            continue
        name = path.name.lower()
        if any(keyword in name for keyword in keywords) and path.suffix.lower() in (
                ".pdf", ".docx", ".doc", ".txt", ".md", ".json", ".yaml", ".yml", ".eml", ".msg"):
            hits.append(str(path.relative_to(workspace)))
        if len(hits) >= 50:
            break
    config = load_config(config_path)
    configured = {item["platform_key"]: item.get("authorization_evidence", "") for item in config["adapters"]}
    return {
        "workspace": str(workspace),
        "authorization_keyword_files": hits,
        "adapter_authorization_evidence_nonempty": {k: v for k, v in configured.items() if v},
        "verdict": "NO_WRITTEN_AUTHORIZATION_FOUND" if not hits and not any(configured.values())
                   else "MANUAL_REVIEW_REQUIRED",
        "checked_at": __import__("datetime").datetime.now().astimezone().isoformat(),
        "note": "文件出现不等于有效授权；需人工核验授权主体、端点、频率、字段、留存与刷新范围。",
    }


CATEGORY_A = "A_AUTHORIZED_MESSAGE_LEVEL"
CATEGORY_B = "B_OPEN_DATASET_LICENSED"
CATEGORY_C = "C_OFFICIAL_AGGREGATE"
CATEGORY_D = "D_UPDATABLE_HISTORICAL"
CATEGORY_E = "E_CANDIDATE_AUTH_REQUIRED"
CATEGORY_F = "F_BLOCKED_INACCESSIBLE"


def build_source_registry(inventory_csv: Path, config_path: Path, output_dir: Path) -> dict[str, Any]:
    output_dir = Path(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)
    config = load_config(config_path)
    adapter_by_key = {item["platform_key"]: item for item in config["adapters"]}
    entries: list[dict[str, Any]] = []

    entries.extend([
        {
            "source_id": "client-corpus-delivery",
            "name": "甲方交付全国脱敏留言语料（Phase 5.1/5.2 已验收入库）",
            "category": CATEGORY_A, "data_type": "message_level_desensitized",
            "admin_scope": "全国 289 城", "time_coverage": "以交付批次为准（至 2026-05）",
            "update_frequency": "按甲方新批次", "authorization_basis": "项目数据交付与验收记录（甲方提供语料，用于本项目研究）",
            "allowed_fields": "标题/正文/回复/部门/时间/平台/城市元数据；无联系方式",
            "retention": "项目研究期，候选仓库隔离", "access_status": "AVAILABLE_LOCAL_READONLY",
            "historical_duplicate_risk": "identity_key 近似（历史哈希），需内容哈希二次比对",
            "note": "4,582,548 行身份事实，只读；Phase 8 以独立候选仓库接入新批次，不改正式表。",
        },
        {
            "source_id": "legacy-crawl-history",
            "name": "团队历史爬虫汇总文件（已有本地资产）",
            "category": CATEGORY_A, "data_type": "message_level_historical_files",
            "admin_scope": "约 300 平台", "time_coverage": "2018–2026-06（以文件为准）",
            "update_frequency": "不再在线更新", "authorization_basis": "历史内部研究成果，本地既有资产；仅作历史导入与对账",
            "allowed_fields": "标题/正文/回复/部门/时间",
            "retention": "研究期", "access_status": "AVAILABLE_LOCAL_HISTORICAL_ONLY",
            "historical_duplicate_risk": "高：与甲方语料可能重叠；必须按内容哈希与身份键双去重",
            "note": "禁止据此重新联网采集；在线刷新须逐平台书面授权。",
        },
    ])

    open_platforms = [
        ("北京市公共数据开放平台", "https://data.beijing.gov.cn", "北京市"),
        ("上海市公共数据开放平台", "https://data.sh.gov.cn", "上海市"),
        ("浙江省公共数据开放平台", "https://data.zjzwfw.gov.cn", "浙江省"),
        ("广东省公共数据开放平台", "https://gddata.gd.gov.cn", "广东省"),
        ("深圳市 Open Data", "https://opendata.sz.gov.cn", "深圳市"),
        ("贵州省数据开放平台", "https://data.guizhou.gov.cn", "贵州省"),
    ]
    for name, url, scope in open_platforms:
        entries.append({
            "source_id": f"open-data:{url.split('//')[1].split('/')[0]}",
            "name": name, "category": CATEGORY_B, "data_type": "open_dataset_candidate",
            "admin_scope": scope, "time_coverage": "以数据集为准", "update_frequency": "以数据集为准",
            "authorization_basis": "平台开放许可待逐数据集核验（公开可见≠允许批量采集）",
            "allowed_fields": "仅限数据集许可列明的字段", "retention": "按平台许可",
            "access_status": "LICENSE_REVIEW_PENDING", "historical_duplicate_risk": "未知",
            "url": url, "note": "未完成许可核验前不采集。",
        })

    aggregate_sources = [
        ("北京 12345 月度分析/年度报告", "北京市政务服务局", "北京市"),
        ("上海 12345 市民热线月度报告", "上海市民服务热线", "上海市"),
        ("广州 12345 月度/年度报告", "广州市政务服务数据管理局", "广州市"),
        ("成都 网络理政年度报告", "成都市网络理政办", "成都市"),
        ("武汉 12345 年度报告", "武汉市政务服务和大数据管理局", "武汉市"),
    ]
    for name, publisher, scope in aggregate_sources:
        entries.append({
            "source_id": f"official-aggregate:{publisher}",
            "name": name, "category": CATEGORY_C, "data_type": "official_aggregate_report",
            "admin_scope": scope, "time_coverage": "以公开报告为准", "update_frequency": "月度/年度",
            "authorization_basis": "官方公开发布，按引用规范使用；自动抓取前需核对 robots 与转载政策",
            "allowed_fields": "汇总指标（受理量/办结率/分类统计等），不含个案身份",
            "retention": "研究期", "access_status": "MANUAL_DOWNLOAD_PENDING",
            "historical_duplicate_risk": "低（独立聚合表）",
            "note": "仅进入 official_aggregate 独立表，不混入留言计数。",
        })

    missing_domains = {
        "秦皇岛": ("政府公报列表 JS 外壳", "https://www.qinhuangdao.gov.cn"),
        "保定": ("仅报纸/二次转载文本", "https://www.baoding.gov.cn"),
        "克州": ("公报页面为图片", "https://www.xinjiang.gov.cn"),
        "果洛": ("站点索引 JS 外壳", "https://www.guoluo.gov.cn"),
        "玉树": ("州站止于 2023；省统计信息网反爬", "https://www.yushu.gov.cn"),
        "汉中": ("统计频道 JS/反爬", "https://www.hanzhong.gov.cn"),
        "三沙": ("无统计公报", "https://www.sansha.gov.cn"),
        "绵阳": ("公报为图片", "https://www.mianyang.gov.cn"),
        "遵义": ("公报为图片", "https://www.zunyi.gov.cn"),
    }
    for city, (reason, url) in missing_domains.items():
        entries.append({
            "source_id": f"blocked-stat:{city}", "name": f"{city} 官方统计公报（城市属性补全）",
            "category": CATEGORY_F, "data_type": "official_statistics", "admin_scope": city,
            "time_coverage": "缺口", "update_frequency": "年度",
            "authorization_basis": "官方公开，但当前无文本载体或存在访问控制",
            "allowed_fields": "GDP/人口/收入等汇总指标", "retention": "研究期",
            "access_status": "BLOCKED_NO_TEXT_OR_ACCESS_CONTROL",
            "historical_duplicate_risk": "低", "url": url, "note": reason,
        })

    with Path(inventory_csv).open(encoding="utf-8-sig", newline="") as handle:
        for row in csv.DictReader(handle):
            key = row.get("平台键", "")
            adapter = adapter_by_key.get(key)
            initial = row.get("分类", "")
            if adapter:
                category = CATEGORY_E
                status = "AUTHORIZATION_REQUIRED"
                basis = "候选适配器；无书面授权证据"
            elif initial == "已有数据且可复用":
                category = CATEGORY_D
                status = "HISTORICAL_ONLY_REFRESH_REQUIRES_AUTHORIZATION"
                basis = "历史数据可复用；在线增量/回复刷新的授权未取得"
            elif initial == "已有数据的轻微修复":
                category = CATEGORY_D
                status = "HISTORICAL_ONLY_REFRESH_REQUIRES_AUTHORIZATION"
                basis = "历史数据轻微修复；在线授权未取得"
            else:
                category = CATEGORY_E
                status = "AUTHORIZATION_REQUIRED"
                basis = "需甲方提供接口/权限"
            risk = "高" if "已有数据" in initial else "未知"
            entries.append({
                "source_id": f"platform:{key}",
                "name": row.get("平台名称", ""), "category": category, "data_type": "message_level_platform",
                "admin_scope": row.get("已覆盖城市", ""), "time_coverage": row.get("最晚历史数据时间（原始，未校时区）", ""),
                "update_frequency": "增量/历史刷新（需授权）", "authorization_basis": basis,
                "allowed_fields": "标题/正文/回复/部门/时间（授权后按书面范围）",
                "retention": "按授权", "access_status": status,
                "historical_duplicate_risk": risk,
                "platform_key": key, "legacy_code": row.get("已有代码", ""),
                "latest_message_time": row.get("最晚来信/受理时间", ""),
                "latest_reply_time": row.get("最晚回复时间", ""),
                "update_readiness": row.get("更新就绪度", ""),
                "needs_client_interface": row.get("是否需甲方提供接口/权限", ""),
                "risk": row.get("风险", ""),
            })

    categories: dict[str, list[dict[str, Any]]] = {}
    for entry in entries:
        categories.setdefault(entry["category"], []).append(entry)
    registry = {
        "schema_version": 1,
        "generated_at": __import__("datetime").datetime.now().astimezone().isoformat(),
        "policy": {
            "public_visibility_is_not_bulk_collection_permission": True,
            "no_bypass_of_captcha_login_signature_403_or_rate_limits": True,
            "no_proxy_rotation": True,
            "no_personal_profiling_or_risk_scoring": True,
        },
        "counts": {name: len(items) for name, items in categories.items()},
        "categories": categories,
    }
    (output_dir / "sources_registry.json").write_text(
        json.dumps(registry, ensure_ascii=False, indent=2, sort_keys=True), encoding="utf-8")
    columns = ["source_id", "name", "category", "data_type", "admin_scope", "time_coverage",
               "update_frequency", "authorization_basis", "allowed_fields", "retention",
               "access_status", "historical_duplicate_risk", "platform_key", "legacy_code"]
    with (output_dir / "SOURCE_REGISTRY.csv").open("w", encoding="utf-8-sig", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=columns, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(entries)
    return registry
