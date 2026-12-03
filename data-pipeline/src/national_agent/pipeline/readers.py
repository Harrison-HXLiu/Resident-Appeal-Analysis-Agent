from __future__ import annotations

import datetime as dt
import json
import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Iterator

from national_agent.registries.common import clean_scalar, read_csv, stable_hash

from .normalization import is_null, raw_scalar


@dataclass
class ReaderEvent:
    kind: str
    schema_id: str = ""
    picked: dict[str, Any] = field(default_factory=dict)
    raw_extension: dict[str, Any] = field(default_factory=dict)
    raw_hash: str = ""
    pointer: str = ""
    sheet: str | None = None
    row_no: int | None = None
    line_no: int | None = None
    json_pointer: str | None = None
    duplicate_header_mapping: bool = False
    unmapped_fields: list[str] = field(default_factory=list)
    error_type: str = ""
    error_message: str = ""
    nonempty: bool = True


class MappingContext:
    def __init__(self, phase0_dir: Path) -> None:
        from national_agent.registries.common import load_alias_map, load_schema_field_maps

        mapping_rows = read_csv(phase0_dir / "inventories" / "schema_mapping.csv")
        self.alias_map = load_alias_map(mapping_rows)
        self.schema_field_maps = load_schema_field_maps(mapping_rows)
        self.xlsx_headers: dict[tuple[str, ...], str] = {}
        header_path = phase0_dir / "inventories" / "xlsx_header_signatures.csv"
        if header_path.is_file():
            for row in read_csv(header_path):
                self.xlsx_headers[tuple(json.loads(row["header_json"]))] = row["schema_id"]
        self.jsonl_top: dict[str, str] = {}
        top_path = phase0_dir / "inventories" / "jsonl_key_signatures.csv"
        if top_path.is_file():
            for row in read_csv(top_path):
                self.jsonl_top[row["keys_json"]] = row["schema_id"]
        self.jsonl_nested: dict[str, str] = {}
        nested_path = phase0_dir / "inventories" / "jsonl_nested_schema_signatures.csv"
        if nested_path.is_file():
            for row in read_csv(nested_path):
                self.jsonl_nested[row["keys_json"]] = row["schema_id"]

    def field_for(self, raw_name: str, schema_id: str = "") -> str:
        raw = clean_scalar(raw_name)
        per_schema = self.schema_field_maps.get(schema_id, {})
        if raw in per_schema:
            return per_schema[raw]
        return self.alias_map.get(raw, "other")


def _raw_hash(values: Any) -> str:
    return stable_hash(json.dumps(values, ensure_ascii=False, sort_keys=True, separators=(",", ":"), default=raw_scalar), 64)


def _trim_row(values: tuple[Any, ...] | list[Any]) -> list[Any]:
    result = list(values)
    while result and is_null(result[-1]):
        result.pop()
    return result


def _pick_mapped(
    raw: dict[str, Any],
    schema_id: str,
    context: MappingContext,
    field_overrides: dict[str, str] | None = None,
) -> tuple[dict[str, Any], dict[str, Any], bool, list[str]]:
    field_overrides = field_overrides or {}
    picked: dict[str, Any] = {}
    extension: dict[str, Any] = {}
    counts: dict[str, int] = {}
    unmapped: list[str] = []
    for key, value in raw.items():
        standard = field_overrides.get(str(key), context.field_for(str(key), schema_id))
        if standard == "other":
            extension[str(key)] = value
            if not is_null(value):
                unmapped.append(str(key))
            continue
        counts[standard] = counts.get(standard, 0) + 1
        if standard not in picked or is_null(picked[standard]):
            picked[standard] = value
    return picked, extension, any(count > 1 for count in counts.values()), sorted(set(unmapped))


def iter_xlsx(
    path: Path,
    context: MappingContext,
    max_records: int | None = None,
) -> Iterator[ReaderEvent]:
    from openpyxl import load_workbook

    workbook = load_workbook(path, read_only=True, data_only=True)
    produced = 0
    try:
        for worksheet in workbook.worksheets:
            rows = worksheet.iter_rows(values_only=True)
            try:
                header_row = next(rows)
            except StopIteration:
                continue
            header = [clean_scalar(value) for value in header_row]
            first_data: list[Any] | None = None
            headerless = bool(header and re.search(r"\d{4}[-年/.]\d{1,2}", header[0]))
            if not headerless and header and not any(context.field_for(name) != "other" for name in header):
                headerless = bool(header and re.search(r"\d{4}[-年/.]\d{1,2}", clean_scalar(header[0])))
            if headerless:
                header = ["message_time", "reply_time", "category", "title", "body", "reply_department", "reply_body"]
                schema_id = "XLSX_NOHEADER_JINGZHOU"
                first_data = list(header_row)
            else:
                schema_id = context.xlsx_headers.get(tuple(header), "XLSX_UNKNOWN")
            columns: list[tuple[int, str]] = [(index, context.field_for(name, schema_id)) for index, name in enumerate(header)]
            mapped_counts: dict[str, int] = {}
            for _index, standard in columns:
                if standard != "other":
                    mapped_counts[standard] = mapped_counts.get(standard, 0) + 1
            duplicate_mapping = any(count > 1 for count in mapped_counts.values())

            def event_for(values: list[Any], row_no: int) -> ReaderEvent | None:
                trimmed = _trim_row(values)
                if not trimmed:
                    return None
                raw: dict[str, Any] = {}
                field_overrides: dict[str, str] = {}
                seen_names: dict[str, int] = {}
                for index, standard in columns:
                    if index >= len(trimmed):
                        continue
                    name = header[index] if index < len(header) and header[index] else f"column_{index + 1}"
                    seen_names[name] = seen_names.get(name, 0) + 1
                    key = name if seen_names[name] == 1 else f"{name}__dup{seen_names[name]}"
                    raw[key] = trimmed[index]
                    field_overrides[key] = standard
                picked, extension, duplicate, unmapped = _pick_mapped(raw, schema_id, context, field_overrides)
                return ReaderEvent(
                    kind="record",
                    schema_id=schema_id,
                    picked=picked,
                    raw_extension=extension,
                    raw_hash=_raw_hash([raw_scalar(value) for value in trimmed]),
                    pointer=f"{worksheet.title}!row:{row_no}",
                    sheet=worksheet.title,
                    row_no=row_no,
                    duplicate_header_mapping=duplicate_mapping or duplicate,
                    unmapped_fields=unmapped,
                )

            if first_data is not None:
                event = event_for(first_data, 1)
                if event is not None:
                    yield event
                    produced += 1
                    if max_records is not None and produced >= max_records:
                        return
            for row_no, values in enumerate(rows, 2):
                try:
                    event = event_for(list(values), row_no)
                except Exception as exc:
                    yield ReaderEvent(
                        kind="error",
                        schema_id=schema_id,
                        pointer=f"{worksheet.title}!row:{row_no}",
                        sheet=worksheet.title,
                        row_no=row_no,
                        error_type=type(exc).__name__,
                        error_message=str(exc)[:500],
                        nonempty=False,
                    )
                    continue
                if event is None:
                    continue
                yield event
                produced += 1
                if max_records is not None and produced >= max_records:
                    return
    finally:
        workbook.close()


def _looks_like_message(obj: Any, context: MappingContext) -> bool:
    if not isinstance(obj, dict):
        return False
    fields = {context.field_for(str(key)) for key in obj}
    return bool(fields & {"message_time", "title", "body"})


def _iter_messages(
    obj: Any,
    context: MappingContext,
    pointer: str = "",
    wrapper_key: Any = None,
) -> Iterator[tuple[dict[str, Any], str, Any]]:
    if not isinstance(obj, dict):
        return
    if _looks_like_message(obj, context):
        yield obj, pointer, wrapper_key
        return
    if set(obj) == {"k", "v"}:
        value = obj.get("v")
        key = obj.get("k")
        if isinstance(value, list):
            for index, item in enumerate(value):
                yield from _iter_messages(item, context, f"{pointer}/v/{index}", key)
        else:
            yield from _iter_messages(value, context, f"{pointer}/v", key)
        return
    if isinstance(obj.get("v"), list):
        for index, item in enumerate(obj["v"]):
            yield from _iter_messages(item, context, f"{pointer}/v/{index}", wrapper_key)
        return
    if isinstance(obj.get("v"), dict):
        yield from _iter_messages(obj["v"], context, f"{pointer}/v", wrapper_key)


def iter_jsonl(
    path: Path,
    context: MappingContext,
    max_records: int | None = None,
) -> Iterator[ReaderEvent]:
    produced = 0
    with path.open("r", encoding="utf-8-sig", errors="replace") as handle:
        for line_no, line in enumerate(handle, 1):
            if not line.strip():
                continue
            try:
                obj = json.loads(line)
            except Exception as exc:
                yield ReaderEvent(
                    kind="error",
                    pointer=f"line:{line_no}",
                    line_no=line_no,
                    error_type="invalid_json",
                    error_message=f"{type(exc).__name__}: {str(exc)[:400]}",
                    raw_hash=stable_hash(line, 64),
                    nonempty=False,
                )
                continue
            top_keys = tuple(sorted(obj.keys())) if isinstance(obj, dict) else (type(obj).__name__,)
            top_signature = json.dumps(top_keys, ensure_ascii=False)
            top_schema = context.jsonl_top.get(top_signature, "JSONL_UNKNOWN")
            for message, json_pointer, _wrapper_key in _iter_messages(obj, context):
                nested_signature = json.dumps(tuple(sorted(message.keys())), ensure_ascii=False)
                schema_id = top_schema if not json_pointer else context.jsonl_nested.get(
                    nested_signature,
                    "JSONL_N_" + stable_hash(nested_signature, 10),
                )
                raw = dict(message)
                # Wrapper keys are container labels, not verified platform identifiers.
                # Only explicit message fields may create strong identities.
                picked, extension, duplicate, unmapped = _pick_mapped(raw, schema_id, context)
                yield ReaderEvent(
                    kind="record",
                    schema_id=schema_id,
                    picked=picked,
                    raw_extension=extension,
                    raw_hash=_raw_hash({str(key): raw_scalar(value) for key, value in sorted(message.items())}),
                    pointer=f"line:{line_no}{json_pointer}",
                    line_no=line_no,
                    json_pointer=json_pointer,
                    duplicate_header_mapping=duplicate,
                    unmapped_fields=unmapped,
                )
                produced += 1
                if max_records is not None and produced >= max_records:
                    return
