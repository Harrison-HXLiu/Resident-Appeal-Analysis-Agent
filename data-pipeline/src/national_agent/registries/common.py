from __future__ import annotations

import csv
import hashlib
import json
import os
import re
import tempfile
import unicodedata
from pathlib import Path
from typing import Any, Iterable

SUMMARY_DIR = "地方政府留言板块爬虫数据汇总"
CRAWLER_DIR = "地方政府留言项目爬虫程序"
MUNICIPALITIES = {"北京", "上海", "天津", "重庆"}
PROVINCE_GROUP_LABELS = {"副省级省会城市", "副省级省会", "计划单列市", "普通省会", "普通省会城市"}
PROVINCE_CANONICAL = {
    "北京": "北京市",
    "上海": "上海市",
    "天津": "天津市",
    "重庆": "重庆市",
    "广东": "广东省",
    "广西": "广西壮族自治区",
    "宁夏": "宁夏回族自治区",
    "新疆": "新疆维吾尔自治区",
    "内蒙古": "内蒙古自治区",
    "西藏": "西藏自治区",
    "香港": "香港特别行政区",
    "澳门": "澳门特别行政区",
}
GROUP_LABEL_CITY_PROVINCES = {
    "南京": "江苏省",
    "广州": "广东省",
    "成都": "四川省",
    "杭州": "浙江省",
    "武汉": "湖北省",
    "沈阳": "辽宁省",
    "济南": "山东省",
    "西安": "陕西省",
    "长春": "吉林省",
    "厦门": "福建省",
    "大连": "辽宁省",
    "青岛": "山东省",
    "深圳": "广东省",
    "宁波": "浙江省",
}
PLATFORM_KEYS = {
    "12345热线": "hotline_12345",
    "市长信箱": "mayor_mailbox",
    "书记信箱": "secretary_mailbox",
    "地方政府留言/信箱": "local_gov_mailbox",
    "未知平台": "unknown",
}


def read_csv(path: Path) -> list[dict[str, str]]:
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        return list(csv.DictReader(handle))


def write_csv_atomic(path: Path, rows: Iterable[dict[str, Any]], fieldnames: list[str] | None = None) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    rows = list(rows)
    if fieldnames is None:
        fieldnames = list(rows[0]) if rows else []
    fd, tmp_name = tempfile.mkstemp(prefix=path.name + ".", suffix=".tmp", dir=path.parent)
    try:
        with os.fdopen(fd, "w", encoding="utf-8-sig", newline="") as handle:
            writer = csv.DictWriter(handle, fieldnames=fieldnames, extrasaction="ignore")
            writer.writeheader()
            writer.writerows(rows)
        os.replace(tmp_name, path)
    finally:
        if os.path.exists(tmp_name):
            os.unlink(tmp_name)


def write_json_atomic(path: Path, payload: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=path.name + ".", suffix=".tmp", dir=path.parent)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            json.dump(payload, handle, ensure_ascii=False, indent=2, sort_keys=True)
            handle.write("\n")
        os.replace(tmp_name, path)
    finally:
        if os.path.exists(tmp_name):
            os.unlink(tmp_name)


def stable_hash(value: str, length: int = 24) -> str:
    return hashlib.sha256(value.encode("utf-8", errors="replace")).hexdigest()[:length]


def file_sha256(path: Path, chunk_bytes: int = 4 * 1024 * 1024) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        while True:
            chunk = handle.read(chunk_bytes)
            if not chunk:
                break
            digest.update(chunk)
    return digest.hexdigest()


def clean_scalar(value: Any) -> str:
    if value is None:
        return ""
    return unicodedata.normalize("NFKC", str(value)).replace("\r\n", "\n").replace("\r", "\n").strip()


def normalize_city(value: Any) -> str:
    text = clean_scalar(value)
    text = re.sub(r"[_\-\s]+", "", text)
    # Ordered complete suffixes only. Never strip a bare "州" or "区":
    # 苏州/杭州/兰州/广州/郑州 must remain intact, and 阿克苏地区 must not
    # become 阿克苏地. Autonomous regions/prefectures are handled explicitly.
    for suffix in (
        "特别行政区",
        "维吾尔自治区",
        "壮族自治区",
        "回族自治区",
        "自治区",
        "地区",
        "自治州",
        "省",
        "市",
        "县",
        "旗",
        "盟",
    ):
        if text.endswith(suffix) and len(text) > len(suffix):
            return text[: -len(suffix)]
    return text


def normalize_province(value: Any) -> str:
    text = clean_scalar(value)
    text = re.sub(r"[✅\s_]+", "", text)
    key = text
    for suffix in ("特别行政区", "维吾尔自治区", "壮族自治区", "回族自治区", "自治区", "省"):
        if key.endswith(suffix) and len(key) > len(suffix):
            key = key[: -len(suffix)]
            break
    return PROVINCE_CANONICAL.get(key, text)


def slug(value: str, fallback: str = "unknown") -> str:
    text = clean_scalar(value).lower()
    text = re.sub(r"[^a-z0-9]+", "_", text).strip("_")
    return text or fallback


def platform_key_for_name(value: Any) -> str:
    text = clean_scalar(value)
    if text in PLATFORM_KEYS:
        return PLATFORM_KEYS[text]
    if not text:
        return "unknown"
    if re.fullmatch(r"(?:\d{1,3}\.){3}\d{1,3}", text):
        return "ip_" + text.replace(".", "_")
    return slug(text)


def infer_platform_from_filename(relative_path: str) -> str:
    name = Path(relative_path).name
    if "12345" in name:
        return "12345热线"
    if "市长信箱" in name:
        return "市长信箱"
    if "书记信箱" in name:
        return "书记信箱"
    if "留言" in name or "信箱" in name:
        return "地方政府留言/信箱"
    return "未知平台"


def build_city_canonicals(inventory_rows: list[dict[str, str]]) -> dict[str, str]:
    canonicals: dict[str, str] = {}
    for row in inventory_rows:
        rel = row.get("relative_path", "").replace("\\", "/")
        parts = rel.split("/")
        if SUMMARY_DIR not in parts:
            continue
        index = parts.index(SUMMARY_DIR)
        if len(parts) > index + 2:
            city = parts[index + 2]
            canonicals[normalize_city(city)] = city
    return canonicals


def build_city_provinces(inventory_rows: list[dict[str, str]]) -> dict[str, str]:
    provinces: dict[str, str] = {}
    for row in inventory_rows:
        rel = row.get("relative_path", "").replace("\\", "/")
        parts = rel.split("/")
        if SUMMARY_DIR not in parts:
            continue
        index = parts.index(SUMMARY_DIR)
        if len(parts) > index + 2:
            province = normalize_province(parts[index + 1])
            if province in PROVINCE_GROUP_LABELS:
                continue
            provinces[normalize_city(parts[index + 2])] = province
    return provinces


def infer_path_claims(
    relative_path: str,
    inventory_city: str = "",
    canonicals: dict[str, str] | None = None,
    city_provinces: dict[str, str] | None = None,
) -> tuple[str, str]:
    canonicals = canonicals or {}
    city_provinces = city_provinces or {}
    parts = relative_path.replace("\\", "/").split("/")
    province = ""
    city = ""
    if SUMMARY_DIR in parts:
        index = parts.index(SUMMARY_DIR)
        if len(parts) > index + 1:
            province = parts[index + 1]
        if len(parts) > index + 2:
            city = parts[index + 2]
    elif CRAWLER_DIR in parts:
        index = parts.index(CRAWLER_DIR)
        tail = parts[index + 1 :]
        if tail and tail[0] in {"副省级省会", "计划单列市", "普通省会"}:
            city = tail[1] if len(tail) > 1 else ""
        elif len(tail) >= 3:
            province = tail[1]
            city = tail[2]
            if "_" in city:
                city = city.split("_")[-1]
        elif len(tail) >= 2:
            city = tail[1]
    else:
        city = "苏州" if "苏州" in parts[-1] else inventory_city
        province = "江苏省" if city else ""

    city = clean_scalar(city)
    if not city:
        city = clean_scalar(inventory_city)
    normalized = normalize_city(city)
    if normalized in canonicals:
        city = canonicals[normalized]
    if normalized in MUNICIPALITIES:
        province = city
    if (not province or province in PROVINCE_GROUP_LABELS) and normalized in city_provinces:
        province = city_provinces[normalized]
    province = normalize_province(province)
    if province in PROVINCE_GROUP_LABELS:
        province = GROUP_LABEL_CITY_PROVINCES.get(normalized, "")
    if not province and normalized in MUNICIPALITIES:
        province = city
    return province, city


def province_key(value: Any) -> str:
    text = normalize_province(value)
    for suffix in ("特别行政区", "维吾尔自治区", "壮族自治区", "回族自治区", "自治区", "省"):
        if text.endswith(suffix) and len(text) > len(suffix):
            return text[: -len(suffix)]
    return text


def city_code_for(province: str, city: str) -> str:
    normalized = normalize_city(city)
    if not normalized or normalized in {"unknown", "未知"}:
        return "unknown"
    province_part = province_key(province)
    if province_part in {"unknown", "未知"}:
        province_part = ""
    basis = f"{province_part}|{normalized}" if province_part else normalized
    return "city_" + stable_hash(basis, 12)


def city_level_for(city: str) -> str:
    normalized = normalize_city(city)
    if normalized in MUNICIPALITIES:
        return "municipality"
    if any(token in city for token in ("开发区", "新区", "片区", "园区", "示范区", "高新区", "产业园")):
        return "other"
    if any(city.endswith(suffix) for suffix in ("区", "县", "旗")):
        return "county"
    if any(city.endswith(suffix) for suffix in ("市", "州", "盟", "地区")):
        return "prefecture"
    return "unknown"


def normalize_source_role(value: str, relative_path: str) -> str:
    role = clean_scalar(value)
    if role == "jsonl_checkpoint_or_log":
        return "jsonl_checkpoint"
    if role:
        return role
    lower = relative_path.lower()
    if lower.endswith((".jsonl.backup", ".jsonl.bak")) or "/backup/" in lower:
        return "jsonl_backup"
    if lower.endswith(".jsonl"):
        return "jsonl_checkpoint" if "checkpoint" in lower else "jsonl_primary"
    if SUMMARY_DIR in relative_path:
        return "summary_dataset"
    if CRAWLER_DIR in relative_path:
        return "crawler_data"
    return "standalone"


def load_alias_map(schema_mapping_rows: list[dict[str, str]]) -> dict[str, str]:
    aliases: dict[str, str] = {}
    for row in schema_mapping_rows:
        raw = clean_scalar(row.get("raw_field_name"))
        standard = clean_scalar(row.get("standard_field_name"))
        if raw and standard and standard != "other":
            aliases[raw] = standard
    # Stable fallbacks for headers introduced after Phase0.
    aliases.update(
        {
            "message_time": "message_time",
            "reply_time": "reply_time",
            "title": "title",
            "body": "body",
            "reply_body": "reply_body",
            "reply_department": "reply_department",
            "message_id": "message_id",
            "original_link": "original_link",
            "category": "category",
            "city": "city",
            "province": "province",
            "district": "district",
            "platform": "platform",
        }
    )
    return aliases


def load_schema_field_maps(schema_mapping_rows: list[dict[str, str]]) -> dict[str, dict[str, str]]:
    maps: dict[str, dict[str, str]] = {}
    for row in schema_mapping_rows:
        schema = row.get("source_schema", "")
        raw = clean_scalar(row.get("raw_field_name"))
        standard = clean_scalar(row.get("standard_field_name"))
        if schema and raw:
            maps.setdefault(schema, {})[raw] = standard
    return maps


_EVIDENCE_PATH_RE = re.compile(r"data/[^；;（）()#]+?\.(?:xlsx|jsonl)", re.IGNORECASE)


def adapter_evidence_paths(text: str) -> list[str]:
    return [match.group(0).replace("\\", "/") for match in _EVIDENCE_PATH_RE.finditer(text or "")]


def adapter_confirmation_rank(value: str) -> int:
    text = value or ""
    if "代码+数据" in text or "确认" in text:
        return 0
    if "数据" in text:
        return 1
    return 2
