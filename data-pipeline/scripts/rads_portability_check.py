#!/usr/bin/env python3
"""Portability acceptance: verify the repo works from a clean directory.

Copies the working tree (without .git, caches or built products) to a temporary
directory and checks that imports, the API, report rendering and the migrated
tools behave correctly without any implicit dependency on the development
machine.
"""
from __future__ import annotations

import argparse
import json
import os
import shutil
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

SCRIPT = Path(__file__).resolve()
PROJECT_ROOT = SCRIPT.parents[1]

EXCLUDE_DIRS = {".git", "__pycache__", ".pytest_cache", "release", ".cache", "logs", "node_modules"}
EXCLUDE_FILES = {".env"}

SCANNER_FILES = {
    "scripts/migrate_legacy_tools.py",
    "scripts/rads_api_http_check.py",
    "scripts/rads_portability_check.py",
}

# Files outside the Phase 4.2 delivered path that legitimately contain a
# drive-letter literal. Each entry records why it is not a portability defect.
KNOWN_NON_BLOCKING = {
    "tests/test_classification.py": (
        "合成测试夹具路径，用于断言 input_scope_for_path 的分类行为，不读取真实目录"
    ),
    "tools/build_rc2_delivery.py": (
        "Phase 2.6 工具；盘符仅出现在内嵌使用说明字符串与生成的验证命令文本中，"
        "不属于本期交付的运行路径"
    ),
}


def strip_docstrings(source: str) -> str:
    """Return the source with module/class/function docstrings removed."""
    import ast

    try:
        tree = ast.parse(source)
    except SyntaxError:
        return source
    for node in ast.walk(tree):
        if not isinstance(node, (ast.Module, ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            continue
        body = getattr(node, "body", None)
        if not body:
            continue
        first = body[0]
        if isinstance(first, ast.Expr) and isinstance(first.value, ast.Constant) and isinstance(
            first.value.value, str
        ):
            body[0] = ast.Expr(value=ast.Constant(value=""))
    try:
        return ast.unparse(tree)
    except Exception:  # noqa: BLE001
        return source


def copy_tree(src: Path, dest: Path) -> int:
    copied = 0
    for path in src.rglob("*"):
        rel = path.relative_to(src)
        if any(part in EXCLUDE_DIRS for part in rel.parts):
            continue
        if path.is_dir():
            continue
        if path.name in EXCLUDE_FILES:
            continue
        target = dest / rel
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(path, target)
        copied += 1
    return copied


def run(cmd: list[str], env: dict, cwd: Path, timeout: int = 600) -> dict:
    started = time.time()
    proc = subprocess.run(
        cmd, cwd=str(cwd), env=env, capture_output=True, text=True, timeout=timeout
    )
    return {
        "cmd": " ".join(cmd),
        "returncode": proc.returncode,
        "stdout_tail": proc.stdout[-2000:],
        "stderr_tail": proc.stderr[-2000:],
        "seconds": round(time.time() - started, 2),
    }


def http_get(url: str, timeout: float = 30.0) -> tuple[int, str]:
    try:
        with urllib.request.urlopen(url, timeout=timeout) as resp:
            return resp.status, resp.read().decode("utf-8", errors="replace")
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read().decode("utf-8", errors="replace")
    except Exception as exc:  # noqa: BLE001
        return 0, str(exc)


def wait_ready(base: str, attempts: int = 40, delay: float = 2.0) -> tuple[int, str]:
    for _ in range(attempts):
        status, body = http_get(f"{base}/health")
        if status == 200:
            return status, body
        time.sleep(delay)
    return status, body


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--clean-dir", required=True)
    parser.add_argument("--release-root", required=True)
    parser.add_argument("--data-root", required=True)
    parser.add_argument("--python", default=sys.executable)
    parser.add_argument("--port", type=int, default=8081)
    parser.add_argument("--out", required=True)
    args = parser.parse_args(argv)

    clean = Path(args.clean_dir).resolve()
    if clean.exists():
        shutil.rmtree(clean)
    clean.mkdir(parents=True, exist_ok=True)
    copied = copy_tree(PROJECT_ROOT, clean)

    base_env = dict(os.environ)
    base_env["PYTHONNOUSERSITE"] = "1"
    base_env["PYTHONDONTWRITEBYTECODE"] = "1"

    results: dict = {"clean_dir": str(clean), "files_copied": copied, "checks": {}}

    drive_literals = []
    scanned = 0
    for path in clean.rglob("*.py"):
        rel = str(path.relative_to(clean)).replace(os.sep, "/")
        if rel in SCANNER_FILES:
            continue
        scanned += 1
        text = strip_docstrings(path.read_text(encoding="utf-8", errors="replace"))
        for marker in ('"E:\\', "'E:\\", '"E:/', "'E:/", '"D:\\', "'D:\\", '"D:/', "'D:/"):
            if marker in text:
                drive_literals.append(rel)
                break
    results["checks"]["no_drive_letter_literals"] = {
        "ok": not [f for f in drive_literals if f not in KNOWN_NON_BLOCKING],
        "files": drive_literals[:20],
        "count": len(drive_literals),
        "files_scanned": scanned,
        "excluded_scanners": sorted(SCANNER_FILES),
        "known_non_blocking": {
            f: KNOWN_NON_BLOCKING[f] for f in drive_literals if f in KNOWN_NON_BLOCKING
        },
        "note": "文档字符串中的示例路径不计入；检测脚本自身包含检测模式字面量，单独排除。",
    }

    env_import = dict(base_env)
    env_import["PYTHONPATH"] = str(clean / "src")
    import_run = run(
        [
            args.python,
            "-s",
            "-X",
            "utf8",
            "-c",
            "import national_agent.phase42.api, national_agent.phase42.facts, "
            "national_agent.phase42.statistics, national_agent.phase42.factpack, "
            "national_agent.phase42.report, national_agent.phase42.cases, "
            "national_agent.phase42.release; print('IMPORT_OK')",
        ],
        env_import,
        clean,
    )
    results["checks"]["product_package_imports"] = {
        "ok": import_run["returncode"] == 0 and "IMPORT_OK" in import_run["stdout_tail"],
        "detail": import_run,
    }

    env_missing = dict(base_env)
    env_missing.pop("RADS_DATA_ROOT", None)
    legacy_run = run(
        [
            args.python,
            "-s",
            "-X",
            "utf8",
            "-c",
            "import sys; sys.path.insert(0, 'tools'); "
            "from legacy_paths import project_root; project_root()",
        ],
        env_missing,
        clean,
    )
    results["checks"]["migrated_tools_fail_clearly_without_data_root"] = {
        "ok": legacy_run["returncode"] != 0 and "RADS_DATA_ROOT" in legacy_run["stderr_tail"],
        "detail": legacy_run,
    }

    empty_release = clean / "empty_release"
    empty_release.mkdir(parents=True, exist_ok=True)
    env_empty = dict(base_env)
    env_empty.update(
        {
            "RADS_DATA_ROOT": args.data_root,
            "RADS_RELEASE_ROOT": str(empty_release),
            "RADS_CACHE_ROOT": str(clean / "cache"),
            "RADS_CONFIG_PATH": str(clean / "configs" / "rads_v3.yaml"),
        }
    )
    server_empty = subprocess.Popen(
        [
            args.python,
            "-s",
            "-X",
            "utf8",
            str(clean / "scripts" / "rads_serve_api.py"),
            "--host",
            "127.0.0.1",
            "--port",
            str(args.port),
            "--workers",
            "1",
        ],
        cwd=str(clean),
        env=env_empty,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    try:
        wait_ready(f"http://127.0.0.1:{args.port}")
        status, body = http_get(f"http://127.0.0.1:{args.port}/ready")
        results["checks"]["ready_reports_503_without_products"] = {
            "ok": status == 503,
            "status": status,
            "body": body[:500],
        }
    finally:
        server_empty.terminate()
        server_empty.wait(timeout=30)

    env_real = dict(base_env)
    env_real.update(
        {
            "RADS_DATA_ROOT": args.data_root,
            "RADS_RELEASE_ROOT": args.release_root,
            "RADS_CACHE_ROOT": str(clean / "cache"),
            "RADS_CONFIG_PATH": str(clean / "configs" / "rads_v3.yaml"),
        }
    )
    server = subprocess.Popen(
        [
            args.python,
            "-s",
            "-X",
            "utf8",
            str(clean / "scripts" / "rads_serve_api.py"),
            "--host",
            "127.0.0.1",
            "--port",
            str(args.port),
            "--workers",
            "1",
        ],
        cwd=str(clean),
        env=env_real,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    try:
        wait_ready(f"http://127.0.0.1:{args.port}")
        ready_status, ready_body = http_get(f"http://127.0.0.1:{args.port}/ready")
        report_status, report_body = http_get(
            f"http://127.0.0.1:{args.port}/api/v1/reports/city/330100/2025-Q4?format=markdown"
        )
        versions_status, versions_body = http_get(
            f"http://127.0.0.1:{args.port}/api/v1/data/versions"
        )
        results["checks"]["clean_clone_serves_products"] = {
            "ok": ready_status == 200,
            "ready_status": ready_status,
            "ready_body": ready_body[:300],
        }
        results["checks"]["clean_clone_renders_report"] = {
            "ok": report_status == 200 and "城市诉求简报" in report_body,
            "status": report_status,
            "bytes": len(report_body),
        }
        results["checks"]["clean_clone_loads_versions"] = {
            "ok": versions_status == 200,
            "status": versions_status,
        }
    finally:
        server.terminate()
        server.wait(timeout=30)

    results["all_passed"] = all(v["ok"] for v in results["checks"].values())

    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(results, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({k: v["ok"] for k, v in results["checks"].items()}, ensure_ascii=False, indent=2))
    print("all_passed", results["all_passed"])
    return 0 if results["all_passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
