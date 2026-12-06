"""Phase 2 privacy helpers.

The module reuses :mod:`national_agent.privacy.redaction` without modifying it and
adds broader account/name/address handling.  Public functions return flags only;
they never return matched raw values or include input text in exceptions.
"""

from __future__ import annotations

import json
import os
import re
import unicodedata
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Mapping

from national_agent.privacy.redaction import redact_text as phase1_redact_text


class PrivacyConfigurationError(RuntimeError):
    """Raised when privacy rules cannot be loaded or compiled."""


@dataclass(frozen=True)
class _CompiledRule:
    category: str
    mask: str
    patterns: tuple[re.Pattern[str], ...]
    require_detail: bool = False
    detail_pattern: re.Pattern[str] | None = None


_RULES: tuple[_CompiledRule, ...] | None = None
_ALIASES: dict[str, tuple[str, ...]] = {}
_STANDARD_KEYS: dict[str, str] = {}
_VERSION = "unloaded"
_PROTECTED_LABELS: tuple[str, ...] = ()
_NAME_PROPAGATION_EXCLUSIONS: frozenset[str] = frozenset()
# A short explicit name followed by a common surname character is treated as a
# probable longer name (for example ``张三丰``), not as the exact value ``张三``.
_NAME_SUFFIX_SURNAME_CHARS = "丰李王张刘陈杨赵黄周吴徐孙胡朱高林何郭马罗梁宋郑谢韩唐冯于董萧程曹袁邓许傅沈曾彭吕苏卢蒋蔡贾丁魏薛叶阎余潘杜戴夏钟汪田任姜范方石姚谭廖邹熊金陆郝孔白崔康毛邱秦江史顾侯邵孟龙万段雷钱汤尹黎易常武乔贺赖龚文"


def _default_rules_path() -> Path:
    override = os.getenv("NATIONAL_PRIVACY_RULES")
    if override:
        return Path(override).resolve()
    return Path(__file__).resolve().parents[3] / "configs" / "privacy_rules.yaml"


def _load_config(path: Path) -> dict[str, Any]:
    try:
        raw = path.read_text(encoding="utf-8")
    except OSError as exc:
        raise PrivacyConfigurationError(f"无法读取隐私规则文件: {path}") from exc
    try:
        value = json.loads(raw)
    except json.JSONDecodeError:
        # The shipped file is JSON-compatible YAML.  Accept block YAML only when
        # PyYAML is already available; no package installation is performed.
        try:
            import yaml  # type: ignore
        except ImportError as exc:
            raise PrivacyConfigurationError(
                "隐私规则必须使用 JSON 兼容 YAML，或在已有环境中安装 PyYAML"
            ) from exc
        try:
            value = yaml.safe_load(raw)
        except Exception as exc:
            raise PrivacyConfigurationError("隐私规则 YAML 解析失败") from exc
    if not isinstance(value, dict):
        raise PrivacyConfigurationError("隐私规则根节点必须是对象")
    return value


def _compile_rules(config: dict[str, Any]) -> tuple[_CompiledRule, ...]:
    categories = config.get("categories")
    if not isinstance(categories, dict):
        raise PrivacyConfigurationError("隐私规则缺少 categories 对象")
    required = ("phone", "landline", "id_card", "email", "account", "name", "address")
    missing = [name for name in required if name not in categories]
    if missing:
        raise PrivacyConfigurationError(f"隐私规则缺少类别: {missing}")

    compiled: list[_CompiledRule] = []
    for name in required:
        item = categories[name]
        if not isinstance(item, dict) or not item.get("enabled", True):
            continue
        mask = item.get("mask")
        patterns = item.get("patterns")
        if not isinstance(mask, str) or not isinstance(patterns, list):
            raise PrivacyConfigurationError(f"隐私规则类别配置无效: {name}")
        try:
            regexes = tuple(re.compile(pattern, re.IGNORECASE | re.MULTILINE) for pattern in patterns)
        except re.error as exc:
            raise PrivacyConfigurationError(f"隐私规则正则编译失败: {name}") from exc
        detail = None
        if item.get("require_detail"):
            detail_raw = item.get("detail_pattern")
            if not isinstance(detail_raw, str):
                raise PrivacyConfigurationError(f"地址规则缺少 detail_pattern: {name}")
            try:
                detail = re.compile(detail_raw, re.IGNORECASE)
            except re.error as exc:
                raise PrivacyConfigurationError("地址详项正则编译失败") from exc
        compiled.append(
            _CompiledRule(
                category=name,
                mask=mask,
                patterns=regexes,
                require_detail=bool(item.get("require_detail")),
                detail_pattern=detail,
            )
        )
    return tuple(compiled)


def _ensure_loaded() -> None:
    global _RULES, _ALIASES, _STANDARD_KEYS, _VERSION, _PROTECTED_LABELS, _NAME_PROPAGATION_EXCLUSIONS
    if _RULES is not None:
        return
    config = _load_config(_default_rules_path())
    aliases = config.get("record_aliases")
    standard = config.get("standard_output_keys")
    if not isinstance(aliases, dict) or not isinstance(standard, dict):
        raise PrivacyConfigurationError("隐私规则缺少记录字段别名或标准输出键")
    clean_aliases: dict[str, tuple[str, ...]] = {}
    for name in ("title", "content", "reply"):
        values = aliases.get(name)
        if not isinstance(values, list) or not all(isinstance(value, str) for value in values):
            raise PrivacyConfigurationError(f"记录字段别名无效: {name}")
        clean_aliases[name] = tuple(values)
    clean_standard: dict[str, str] = {}
    for name in ("title", "content", "reply"):
        value = standard.get(name)
        if not isinstance(value, str):
            raise PrivacyConfigurationError(f"标准输出键无效: {name}")
        clean_standard[name] = value
    protected = config.get("phase1_label_protection", [])
    if not isinstance(protected, list) or not all(isinstance(value, str) for value in protected):
        raise PrivacyConfigurationError("phase1_label_protection 必须是字符串列表")
    exclusions = config.get("name_propagation_exclusions", [])
    if not isinstance(exclusions, list) or not all(isinstance(value, str) for value in exclusions):
        raise PrivacyConfigurationError("name_propagation_exclusions 必须是字符串列表")
    _RULES = _compile_rules(config)
    _NAME_PROPAGATION_EXCLUSIONS = frozenset(exclusions)
    _ALIASES = clean_aliases
    _STANDARD_KEYS = clean_standard
    _PROTECTED_LABELS = tuple(protected)
    _VERSION = str(config.get("version") or "unknown")


def _normalize_text(value: Any) -> str:
    text = "" if value is None else str(value)
    normalization = _normalization_options()
    if normalization.get("nfkc", True):
        text = unicodedata.normalize("NFKC", text)
    if normalization.get("remove_zero_width", True):
        text = re.sub(r"[\u200b-\u200f\u202a-\u202e\u2060\ufeff]", "", text)
    return text


def _normalization_options() -> dict[str, Any]:
    # Loaded once with the rules; kept in a separate global to avoid re-reading
    # configuration for every field in a record.
    global _NORMALIZATION
    if _NORMALIZATION is None:
        config = _load_config(_default_rules_path())
        value = config.get("normalization", {})
        _NORMALIZATION = value if isinstance(value, dict) else {}
    return _NORMALIZATION


_NORMALIZATION: dict[str, Any] | None = None


def _replacement(rule: _CompiledRule, match: re.Match[str]) -> str:
    if rule.require_detail:
        value = match.groupdict().get("value")
        if not value or rule.detail_pattern is None or not rule.detail_pattern.search(value):
            return match.group(0)
    prefix = match.groupdict().get("prefix") or ""
    return prefix + rule.mask


def _protect_phase1_labels(text: str) -> tuple[str, dict[str, str]]:
    """Prevent Phase 1 salutation masking from eating structured field labels."""

    if not _PROTECTED_LABELS:
        return text, {}
    labels = "|".join(re.escape(label) for label in sorted(_PROTECTED_LABELS, key=len, reverse=True))
    pattern = re.compile(rf"(?m)^(\s*)(?:{labels})(\s*[:：])")
    saved: dict[str, str] = {}

    def replace(match: re.Match[str]) -> str:
        token = f"\ue000PIILABEL{len(saved):02d}\ue001"
        saved[token] = match.group(0)
        return token

    return pattern.sub(replace, text), saved


def _restore_phase1_labels(text: str, saved: Mapping[str, str]) -> str:
    for token, original in saved.items():
        text = text.replace(token, original)
    return text


def _redact_text_with_flags(value: Any) -> tuple[str, list[str]]:
    _ensure_loaded()
    assert _RULES is not None
    text = _normalize_text(value)
    flags: set[str] = set()

    # Run Phase 2 categories first so labeled numeric accounts are classified as
    # accounts rather than only as generic long numbers.
    for rule in _RULES:
        for pattern in rule.patterns:
            text, count = pattern.subn(lambda match, current=rule: _replacement(current, match), text)
            if count:
                flags.add(rule.category)

    # Reuse Phase 1 for URL, salutation/title names, long numbers and any common
    # identifier forms not already masked above.  Structured labels such as
    # "账号：" are protected so Phase 1 does not misclassify them as names.
    protected_text, saved_labels = _protect_phase1_labels(text)
    phase1 = phase1_redact_text(protected_text)
    text = _restore_phase1_labels(phase1.text, saved_labels)
    flags.update(phase1.counts)
    return text, sorted(flags)


def redact_text(value: Any) -> str:
    """Return masked text; prefer :func:`redact_record` for row-level use."""

    return _redact_text_with_flags(value)[0]


def scan_text(text: Any) -> list[str]:
    """Return sensitive-data category flags without returning matched values."""

    return _redact_text_with_flags(text)[1]


def _walk_value(value: Any, flags: set[str]) -> Any:
    if isinstance(value, str):
        masked, found = _redact_text_with_flags(value)
        flags.update(found)
        return masked
    if isinstance(value, Mapping):
        return {key: _walk_value(item, flags) for key, item in value.items()}
    if isinstance(value, list):
        return [_walk_value(item, flags) for item in value]
    if isinstance(value, tuple):
        return tuple(_walk_value(item, flags) for item in value)
    if isinstance(value, int) and not isinstance(value, bool):
        numeric = str(value)
        masked, found = _redact_text_with_flags(numeric)
        sensitive_number = any(
            category in found for category in ("phone", "landline", "id_card", "account")
        ) or ("long_number" in found and len(numeric) >= 12)
        if sensitive_number:
            flags.update(found)
            return masked
    return value


def _standard_value(masked_row: Mapping[str, Any], name: str) -> str:
    for alias in _ALIASES[name]:
        if alias in masked_row:
            value = masked_row[alias]
            return "" if value is None else str(value)
    standard_key = _STANDARD_KEYS[name]
    if standard_key in masked_row:
        value = masked_row[standard_key]
        return "" if value is None else str(value)
    return ""


def _explicit_name_values(value: Any) -> set[str]:
    """Collect only values captured by configured, explicitly labeled name rules."""

    _ensure_loaded()
    assert _RULES is not None
    names: set[str] = set()
    if isinstance(value, str):
        text = _normalize_text(value)
        for rule in _RULES:
            if rule.category != "name":
                continue
            for pattern in rule.patterns:
                for match in pattern.finditer(text):
                    name = match.groupdict().get("value")
                    if name and name not in _NAME_PROPAGATION_EXCLUSIONS:
                        names.add(name)
    elif isinstance(value, Mapping):
        for item in value.values():
            names.update(_explicit_name_values(item))
    elif isinstance(value, (list, tuple)):
        for item in value:
            names.update(_explicit_name_values(item))
    return names


def _explicit_name_pattern(name: str) -> re.Pattern[str]:
    escaped = re.escape(name)
    if re.search(r"[\u4e00-\u9fff]", name):
        # Propagate the exact explicitly labeled value without relying on an
        # incomplete verb/title allowlist. Preserve one preceding character in
        # the replacement; block alphanumeric joins and probable longer names
        # such as ``张三丰`` via the common-surname continuation guard.
        return re.compile(
            rf"(?P<prefix>^|[^A-Za-z0-9])(?:{escaped})"
            rf"(?![A-Za-z0-9])(?![{_NAME_SUFFIX_SURNAME_CHARS}])",
            re.MULTILINE,
        )
    return re.compile(
        rf"(?P<prefix>^|[^A-Za-z0-9])(?:{escaped})(?=$|[^A-Za-z0-9])",
        re.IGNORECASE | re.MULTILINE,
    )


def _propagate_explicit_names(value: Any, patterns: tuple[re.Pattern[str], ...], mask: str) -> Any:
    """Mask boundary-safe labeled-name occurrences in this record only."""

    if isinstance(value, str):
        for pattern in patterns:
            value = pattern.sub(lambda match: match.group("prefix") + mask, value)
        return value
    if isinstance(value, Mapping):
        return {key: _propagate_explicit_names(item, patterns, mask) for key, item in value.items()}
    if isinstance(value, list):
        return [_propagate_explicit_names(item, patterns, mask) for item in value]
    if isinstance(value, tuple):
        return tuple(_propagate_explicit_names(item, patterns, mask) for item in value)
    return value


def redact_record(row: Mapping[str, Any]) -> tuple[dict[str, Any], list[str]]:
    """Mask a record and return ``(masked_row, flags)``.

    The input mapping is not mutated.  Recognized raw text fields are replaced
    with masked values, and standardized ``title_masked``, ``content_masked``
    and ``reply_masked`` keys are always added. Explicitly labeled name values
    are also masked at their exact repeat occurrences elsewhere in this record.
    """

    if not isinstance(row, Mapping):
        raise TypeError("redact_record 输入必须是映射对象")
    _ensure_loaded()
    flags: set[str] = set()
    masked_row = {key: _walk_value(value, flags) for key, value in row.items()}
    # Gate 4 candidate patch: a value identified by an explicit name label may
    # recur unlabeled in another field. Propagate only that exact value within
    # this record; never keep a cross-record/global name dictionary.
    # Total order (length desc, then code point): the values come from a set, so
    # equal-length ties would otherwise inherit hash-randomized iteration order.
    explicit_names = tuple(sorted(_explicit_name_values(row), key=lambda name: (-len(name), name)))
    if explicit_names:
        name_mask = next((rule.mask for rule in _RULES if rule.category == "name"), "[姓名已脱敏]")
        name_patterns = tuple(_explicit_name_pattern(name) for name in explicit_names)
        # Masking one name can unblock a neighbouring occurrence that the
        # surname-continuation guard rejected (for example ``张三`` directly followed
        # by the surname opening ``李四``).  Repeat passes to a fixed point so the
        # result no longer depends on which name happened to be applied first; the
        # round cap keeps masks that themselves contain a name from looping forever.
        for _ in range(len(explicit_names) + 2):
            propagated = _propagate_explicit_names(masked_row, name_patterns, name_mask)
            if propagated == masked_row:
                break
            masked_row = propagated
        flags.add("name")
    masked_row[_STANDARD_KEYS["title"]] = _standard_value(masked_row, "title")
    masked_row[_STANDARD_KEYS["content"]] = _standard_value(masked_row, "content")
    masked_row[_STANDARD_KEYS["reply"]] = _standard_value(masked_row, "reply")
    return masked_row, sorted(flags)


def rules_version() -> str:
    """Return the loaded privacy-rule version without exposing configuration data."""

    _ensure_loaded()
    return _VERSION


__all__ = [
    "PrivacyConfigurationError",
    "redact_record",
    "redact_text",
    "rules_version",
    "scan_text",
]
