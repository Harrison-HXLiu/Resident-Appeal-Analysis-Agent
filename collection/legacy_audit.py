"""Static audit of legacy crawler code. Nothing is imported or executed."""
from __future__ import annotations

import ast
import csv
import json
import re
from collections import Counter
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

SECURITY_PATTERNS = {
    "tls_verification_disabled": re.compile(r"verify\s*=\s*False|CERT_NONE|_create_unverified_context|ssl\._create"),
    "proxy_rotation_reference": re.compile(r"proxies\s*=|proxy_pool|PROXY_|proxy_pool|换ip", re.IGNORECASE),
    "credential_literal": re.compile(r"(password|passwd|token|cookie|secret)\s*=\s*['\"][^'\"]{6,}['\"]", re.IGNORECASE),
    "captcha_reference": re.compile(r"captcha|验证码|打码|chaojiying|2captcha", re.IGNORECASE),
    "login_reference": re.compile(r"login|signin|签名|sign\s*=", re.IGNORECASE),
    "retry_logic": re.compile(r"retry|重试|max_attempts", re.IGNORECASE),
    "rate_limit_logic": re.compile(r"sleep\(|rate_limit|限速", re.IGNORECASE),
    "checkpoint_logic": re.compile(r"checkpoint|断点|resume|已采集|existing", re.IGNORECASE),
    "excel_output": re.compile(r"to_excel|openpyxl|xlsxwriter", re.IGNORECASE),
    "jsonl_output": re.compile(r"jsonl|to_json", re.IGNORECASE),
    "pii_columns": re.compile(r"手机|电话|身份证|姓名|住址|address|phone|idcard", re.IGNORECASE),
    "browser_render": re.compile(r"selenium|playwright|pyppeteer|webdriver", re.IGNORECASE),
    "encrypted_gateway": re.compile(r"aes|encrypt|sm2|sm4|rsa", re.IGNORECASE),
}
IMPORT_MODULES = ("requests", "urllib", "selenium", "playwright", "pyppeteer", "bs4",
                  "pandas", "openpyxl", "lxml", "httpx", "aiohttp")


@dataclass
class FileAudit:
    path: str
    lines: int = 0
    imports: list[str] = field(default_factory=list)
    functions: int = 0
    flags: dict[str, int] = field(default_factory=dict)
    syntax_ok: bool = True

    def as_dict(self) -> dict[str, Any]:
        return {"path": self.path, "lines": self.lines, "imports": self.imports,
                "functions": self.functions, "flags": self.flags, "syntax_ok": self.syntax_ok}


def audit_file(path: Path, workspace: Path) -> FileAudit:
    result = FileAudit(path=str(path.relative_to(workspace)))
    try:
        text = path.read_text(encoding="utf-8-sig")
    except UnicodeDecodeError:
        text = path.read_text(encoding="gbk", errors="replace")
    result.lines = len(text.splitlines())
    try:
        tree = ast.parse(text)
        result.functions = sum(isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
                               for node in ast.walk(tree))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                result.imports.extend(alias.name.split(".")[0] for alias in node.names)
            elif isinstance(node, ast.ImportFrom) and node.module:
                result.imports.append(node.module.split(".")[0])
    except SyntaxError:
        result.syntax_ok = False
    result.imports = sorted(set(name for name in result.imports if name in IMPORT_MODULES))
    for name, pattern in SECURITY_PATTERNS.items():
        matches = len(pattern.findall(text))
        if matches:
            result.flags[name] = matches
    return result


def audit_legacy_tree(workspace: Path, legacy_root: str,
                      phase0_adapter_csv: Path | None = None,
                      output_dir: Path | None = None) -> dict[str, Any]:
    workspace = Path(workspace)
    root = workspace / legacy_root
    files = sorted(root.rglob("*.py")) if root.exists() else []
    audits = [audit_file(path, workspace) for path in files]
    flag_files: dict[str, list[str]] = {}
    for audit in audits:
        for flag in audit.flags:
            flag_files.setdefault(flag, []).append(audit.path)
    total_lines = sum(audit.lines for audit in audits)
    imports = Counter(name for audit in audits for name in audit.imports)
    d = lambda: 0  # noqa: E731 - keep dict construction explicit

    ten_city_matrix = []
    if phase0_adapter_csv and Path(phase0_adapter_csv).exists():
        with Path(phase0_adapter_csv).open(encoding="utf-8-sig", newline="") as handle:
            for row in csv.DictReader(handle):
                if row.get("平台键") in ("szxx.nanjing.gov.cn", "www.gz.gov.cn", "www.chengdu.gov.cn",
                                          "zxts.zjzwfw.gov.cn", "www.wuhan.gov.cn", "www.sz.gov.cn",
                                          "www.jinan.gov.cn", "xm12345.xm.gov.cn", "www.wlmq.gov.cn",
                                          "app.12345.nx.gov.cn"):
                    code = row.get("代码路径", "")
                    file_audit = next((a for a in audits if a.path.replace("\\", "/") == code.replace("\\", "/")), None)
                    ten_city_matrix.append({
                        "city": row.get("城市"), "platform_key": row.get("平台键"),
                        "legacy_code": code, "found": bool(file_audit),
                        "lines": file_audit.lines if file_audit else 0,
                        "flags": file_audit.flags if file_audit else {},
                        "reuse_decision": "reuse_field_map_and_pagination_semantics_only" if file_audit else "missing",
                    })

    summary = {
        "legacy_root": str(root),
        "files": len(audits),
        "total_lines": total_lines,
        "syntax_errors": [audit.path for audit in audits if not audit.syntax_ok],
        "imports": dict(imports.most_common()),
        "flag_counts": {flag: len(paths) for flag, paths in sorted(flag_files.items())},
        "flag_examples": {flag: paths[:8] for flag, paths in sorted(flag_files.items())},
        "security_findings": {
            "tls_verification_disabled_files": len(flag_files.get("tls_verification_disabled", [])),
            "proxy_rotation_files": len(flag_files.get("proxy_rotation_reference", [])),
            "credential_literal_files": len(flag_files.get("credential_literal", [])),
            "captcha_reference_files": len(flag_files.get("captcha_reference", [])),
            "checkpoint_files": len(flag_files.get("checkpoint_logic", [])),
            "rate_limit_files": len(flag_files.get("rate_limit_logic", [])),
        },
        "verdict": {
            "executed": False,
            "network_touched": False,
            "reuse_policy": "仅复用字段映射、分页语义与证据；不导入、不执行旧脚本；不沿用其 TLS/代理/验证码行为。",
        },
        "ten_city_matrix": ten_city_matrix,
    }
    if output_dir:
        output_dir = Path(output_dir)
        output_dir.mkdir(parents=True, exist_ok=True)
        (output_dir / "legacy_crawler_audit.json").write_text(
            json.dumps({"summary": summary, "files": [audit.as_dict() for audit in audits]},
                       ensure_ascii=False, indent=2, sort_keys=True), encoding="utf-8")
        columns = ["path", "lines", "functions", "imports", "flags", "syntax_ok"]
        with (output_dir / "legacy_crawler_files.csv").open("w", encoding="utf-8-sig", newline="") as handle:
            writer = csv.DictWriter(handle, fieldnames=columns, extrasaction="ignore")
            writer.writeheader()
            for audit in audits:
                row = audit.as_dict()
                row["imports"] = ";".join(row["imports"])
                row["flags"] = ";".join(f"{k}:{v}" for k, v in sorted(row["flags"].items()))
                writer.writerow(row)
    return summary
