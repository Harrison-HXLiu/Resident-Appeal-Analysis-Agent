#!/usr/bin/env python3
"""Phase-1 collection CLI. Default command is offline static validation only."""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
import sys
from dataclasses import asdict
from datetime import datetime
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
WORKSPACE_ROOT = PROJECT_ROOT.parent
sys.path.insert(0, str(PROJECT_ROOT / "src"))

from national_agent.collection.adapters import make_adapter  # noqa: E402
from national_agent.collection.models import JobStatus, JobWindow  # noqa: E402
from national_agent.collection.registry import load_specs, static_validate  # noqa: E402
from national_agent.collection.scheduler import Scheduler  # noqa: E402

COLLECTION_DIR = WORKSPACE_ROOT / "_phase1_evidence" / "collection"


def write_csv(path: Path, rows: list[dict], fields: list[str] | None = None) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    if fields is None:
        fields = list(rows[0]) if rows else []
    with path.open("w", encoding="utf-8-sig", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)


def source_fingerprint(spec: object) -> str:
    payload = json.dumps(asdict(spec), ensure_ascii=False, sort_keys=True, default=str)
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def validate(config: Path, tests_passed: bool = False) -> int:
    inventory = WORKSPACE_ROOT / "_phase0_audit" / "inventories"
    specs = load_specs(config, PROJECT_ROOT, inventory / "platform_update_plan.csv",
                       inventory / "platform_city_adapter.csv")
    COLLECTION_DIR.mkdir(parents=True, exist_ok=True)
    validation = [static_validate(spec, WORKSPACE_ROOT) for spec in specs.values()]
    registry_rows, jobs, blockers, results = [], [], [], []
    for spec, check in zip(specs.values(), validation):
        registry_rows.append({
            "source_id": spec.source_id, "platform_key": spec.platform_key,
            "platform_name": spec.platform_name, "city": spec.city,
            "city_confirmation": spec.city_confirmation, "structure": spec.structure,
            "legacy_code": spec.legacy_code, "legacy_functions": ";".join(spec.legacy_functions),
            "source_url": spec.source_url, "discovery_evidence": spec.discovery_evidence,
            "access_state": spec.access_state, "authorization_evidence": spec.authorization_evidence,
            "checkpoint_mode": spec.checkpoint_mode, "overlap_days": spec.overlap_days,
            "rate_limit_per_minute": spec.rate_limit_per_minute, "max_retries": spec.max_retries,
            "historical_refresh_required": spec.historical_refresh_required,
            "source_fingerprint": source_fingerprint(spec),
        })
        start_text = next((r["候选采集起始时间"] for r in csv.DictReader(
            (inventory / "platform_update_plan.csv").open(encoding="utf-8-sig", newline=""))
            if r["平台键"] == spec.platform_key), "")
        # Manifest windows are proposals only; not executed by this command.
        jobs.append({
            "job_id": f"update-{spec.source_id}", "source_id": spec.source_id,
            "platform_key": spec.platform_key, "city": spec.city, "structure": spec.structure,
            "candidate_start": start_text, "window_policy": "explicit timezone-aware start/end; 90-day overlap",
            "incremental_mode": "all window years + current-year refetch + stable-ID dedupe",
            "historical_reply_refresh": "REQUIRED_AFTER_AUTHORIZATION",
            "checkpoint_policy": "per-source/year stream; current year never skipped",
            "rate_limit_per_minute": spec.rate_limit_per_minute, "max_retries": spec.max_retries,
            "status": JobStatus.BLOCKED.value, "online_execution": "NOT_PERFORMED",
            "authorization_requirement": spec.blocker_code,
        })
        blockers.append({
            "source_id": spec.source_id, "blocker_code": spec.blocker_code,
            "status": JobStatus.BLOCKED.value,
            "reason": "Phase-0 inventory does not constitute written collection authorization",
            "required_evidence": "甲方/平台书面授权、允许端点、频率、字段、留存与历史回复刷新范围",
            "safe_next_step": "authorized single-city reviewed transport; retain TLS verification; no bypass",
            "network_validation_performed": False,
        })
        results.append({
            "source_id": spec.source_id, "structure": spec.structure,
            "static_status": "PASS_STATIC" if not any(
                v is False for k, v in check["checks"].items() if k != "authorization_explicit") else "FAIL_STATIC",
            "access_status": JobStatus.BLOCKED.value,
            "checks": json.dumps(check["checks"], ensure_ascii=False, sort_keys=True),
            "errors": "; ".join(check["errors"]),
            "fixture_contract_test": "PASS_OFFLINE" if tests_passed else "NOT_RUN_BY_VALIDATE",
            "network_validation_performed": False,
            "legacy_source_sha256": hashlib.sha256(
                (WORKSPACE_ROOT / spec.legacy_code).read_bytes()).hexdigest()
                if check["legacy_code_exists"] else "",
        })
    write_csv(COLLECTION_DIR / "adapter_registry.csv", registry_rows)
    write_csv(COLLECTION_DIR / "update_job_manifest.csv", jobs)
    write_csv(COLLECTION_DIR / "access_blockers.csv", blockers)
    write_csv(COLLECTION_DIR / "adapter_validation_results.csv", results)
    static_pass = sum(row["static_status"] == "PASS_STATIC" for row in results)
    test_summary = "**PASS**（本次 validate 紧邻测试后执行，使用 --tests-passed 标记）" if tests_passed else "本次 validate 未执行；请单独运行 pytest"
    report = f"""# Phase-1 增量采集框架静态验证报告

生成时间：{datetime.now().astimezone().isoformat()}

## 结论

- 候选适配器：10/10，结构互不相同；静态结构检查通过：{static_pass}/10。
- 授权状态：**10/10 BLOCKED**。未进行任何联网验证、在线采集、TLS 绕过或限制绕过。
- `PASS_STATIC` 与 `BLOCKED` 是独立状态：前者仅证明代码/分页/字段证据存在，不表示访问被授权或接口可用。
- Phase-0 清单只作为发现/字段/代码证据，不视为授权。所有执行在 transport 调用前 fail-closed。
- 当前交付为框架 + 候选适配器 + 离线 fixture 契约；不是可运行的全国采集器。

## 复用证据

只读引用 `_phase0_audit/inventories/platform_update_plan.csv` 与 `platform_city_adapter.csv`。
`adapter_registry.csv` 保留平台键、城市确认等级、旧代码路径、函数与 URL 证据、来源指纹。
`update_job_manifest.csv` 仅生成候选任务，不启动任务。

## 统一调度与安全门禁

1. `SourceSpec` 固定来源标识、结构、字段映射、限速、重试、重叠窗口、授权证据。
2. `validate_access` 要求 `AUTHORIZED` 且非空书面证据；否则在 transport 前抛 `AuthorizationError`。运行中 incremental/refresh 返回 BLOCKED 时立即停止，不写输出/checkpoint，并保留 blocker 证据。
3. 串行单城单任务执行；每页限速；重试次数有界；事件写入 JSONL；结果以同目录 tmp + flush/fsync + os.replace 原子写入，成功后更新 checkpoint；FAILED 且无记录时保留旧输出。
4. checkpoint 原子替换，按来源/年份流记录；**当前年永远重采**，历史回复按明确重叠窗口刷新。达到 max_pages、total 未知/非法或空页早于 total 均判 PARTIAL，保留 next_page 等可恢复状态，绝不判 COMPLETE。
5. 南京旧问题被隔离：不再使用 `year:<year>` 缓存直接跳过当前年；既有 ID 只用于去重，回复变更仍由 refresh_existing 输出。
6. 覆盖检查只报告窗口内记录数、解析错误与 latest，**不宣称完整覆盖**；窗口外/future 记录保留为证据，但任务至少 PARTIAL、checkpoint 不得写 COMPLETE。
7. 默认无 HTTP transport；禁止导入旧爬虫执行，禁止复用其关闭 TLS 校验设置。

## Silver JSONL 契约

正式字段：`record_id, message_id, source_observation_id, source_file_id, platform_key,
source_city_code, source_city_name, message_date, reply_date, title, body, reply_body,
department, raw_category, content_hash, identity_key, version_no, dedupe_reason,
mapping_version, pipeline_version, quality_flags`。`message_date/reply_date` 为 date32（YYYY-MM-DD）；未知城市代码保留 `unknown`。
`source_id/source_url/published_at/replied_at/external_id/ingested_at` 等仅写入 `raw_extension`。
`normalize_record()` 直接输出与 pipeline silver 对齐的消息；下游可直接读取 JSONL 或导入该函数做 envelope 适配。
无时区时间按 Asia/Shanghai 明确解释，不猜测机器时区。

## 十个候选结构

year_scoped_json（南京）、post_json_html_detail（广州）、html_cookie（成都）、signed_json（杭州）、
html_listing（武汉）、browser_rendered（深圳）、jpaas_gateway（济南）、oauth_encrypted_gateway（厦门）、
mailbox_rest（乌鲁木齐）、cns_rest（银川）。各适配器均实现
`discover/validate_access/fetch_incremental/refresh_existing/normalize/checkpoint` 接口。

## 验证与限制

- 静态 AST 验证：检查旧代码存在、声明函数、HTTP 证据、分页证据、分页循环逻辑、字段映射；不导入/执行旧代码。分页证据同时读取 Phase-0 的“分页”结论和“分页证据”代码定位，避免只匹配 URL/英文 page 而误判；缺证据仍 FAIL_STATIC。
- 离线单元测试：`national-agent/tests/test_collection.py` {test_summary}，使用 fixture transport，覆盖 BLOCKED、
  当前年 checkpoint、历史回复刷新、去重、限速、有界重试与覆盖不妄断。
- 字段映射为基于 Phase-0 静态证据的候选映射；未在线核验响应结构，授权后须先做单城小样本确认。
- 后续授权后仍需单城小样本、端点合法性、响应结构、频率与字段留存审查。
"""
    (COLLECTION_DIR / "UPDATE_PIPELINE_REPORT.md").write_text(report, encoding="utf-8")
    print(json.dumps({"adapters": len(specs), "static_pass": static_pass,
                      "blocked": len(blockers), "output_dir": str(COLLECTION_DIR)}, ensure_ascii=False))
    return 0 if static_pass == 10 else 1


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("validate", "run-one"), nargs="?", default="validate")
    parser.add_argument("--config", type=Path, default=PROJECT_ROOT / "configs" / "adapters.yaml")
    parser.add_argument("--source", help="single registered source id for run-one")
    parser.add_argument("--start", help="ISO-8601 timezone-aware start")
    parser.add_argument("--end", help="ISO-8601 timezone-aware end")
    parser.add_argument("--offline-fixture", type=Path, help="offline fixture JSON for run-one")
    parser.add_argument("--tests-passed", action="store_true",
                        help="record that the offline pytest suite passed immediately before validation")
    args = parser.parse_args()
    if args.command == "validate":
        return validate(args.config, args.tests_passed)
    if not all((args.source, args.start, args.end)):
        parser.error("run-one requires --source --start --end")
    inventory = WORKSPACE_ROOT / "_phase0_audit" / "inventories"
    specs = load_specs(args.config, PROJECT_ROOT, inventory / "platform_update_plan.csv",
                       inventory / "platform_city_adapter.csv")
    if args.source not in specs:
        parser.error("unknown source")
    from national_agent.collection.adapters import FixtureTransport
    fixture = json.loads(args.offline_fixture.read_text(encoding="utf-8")) if args.offline_fixture else None
    # Even a fixture cannot execute a production source declared BLOCKED.
    spec = specs[args.source]
    if not fixture or not spec.authorized:
        print(json.dumps({"status": "BLOCKED", "source_id": args.source,
                          "reason": "offline fixture plus authorized declaration required"}, ensure_ascii=False))
        return 2
    adapter = make_adapter(spec, FixtureTransport(fixture))
    scheduler = Scheduler({args.source: adapter}, COLLECTION_DIR / "checkpoints",
                          COLLECTION_DIR / "output", COLLECTION_DIR / "logs", offline=True)
    window = JobWindow(args.source, datetime.fromisoformat(args.start), datetime.fromisoformat(args.end))
    result = scheduler.run_job(window)
    print(json.dumps({"status": result.status.value, "records": len(result.records),
                      "coverage": result.coverage}, ensure_ascii=False))
    return 0 if result.status == JobStatus.SUCCEEDED else 1


if __name__ == "__main__":
    raise SystemExit(main())
