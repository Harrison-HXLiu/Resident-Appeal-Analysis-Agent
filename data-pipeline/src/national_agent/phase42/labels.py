"""Consolidate the frozen national V3 topic and ctype candidate parts into a
compact, key-sorted label index.

The two runs wrote their parts in different row orders, so parts must never be
joined positionally. This module builds a single index keyed by ``message_id``
and sorted by the 16-byte binary form of that id, which makes downstream lookups
a binary search instead of a hash join.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

TOPIC_COLUMNS = [
    "message_id",
    "content_hash",
    "topic_l1_id",
    "topic_l2_id",
    "l1_confidence",
    "l2_confidence",
    "model_confidence",
    "status",
    "city_code",
    "ctype_raw",
]

CTYPE_COLUMNS = [
    "message_id",
    "content_hash",
    "observed_type",
    "predicted_type",
    "ctype_confidence",
    "status",
    "city_code",
    "post_date",
]

KEY_DTYPE = "S16"


def message_id_to_key(values: list[str]) -> np.ndarray:
    """Convert ``msg_`` + 32 hex ids to fixed 16-byte keys."""
    buf = bytearray()
    for v in values:
        if v is None or len(v) != 36 or not v.startswith("msg_"):
            raise ValueError(f"unexpected message_id format: {v!r}")
        buf += bytes.fromhex(v[4:])
    return np.frombuffer(bytes(buf), dtype=KEY_DTYPE)


@dataclass
class StringColumn:
    """Dictionary-encoded string column: ``codes`` use -1 for null."""

    dictionary: list[str]
    codes: np.ndarray

    def decode(self, codes: np.ndarray) -> pa.Array:
        lookup = pa.array(self.dictionary, type=pa.string())
        idx = np.asarray(codes, dtype=np.int32).copy()
        mask = idx < 0
        idx[mask] = 0
        indices = pa.array(idx, type=pa.int32(), mask=mask)
        return pa.DictionaryArray.from_arrays(indices, lookup).cast(pa.string())


def encode_string_column(col: pa.Array | pa.ChunkedArray) -> StringColumn:
    if isinstance(col, pa.ChunkedArray):
        col = col.combine_chunks()
    encoded = col.dictionary_encode()
    dictionary = encoded.dictionary.to_pylist()
    indices_arr = encoded.indices
    if indices_arr.null_count:
        indices_arr = indices_arr.fill_null(0)
    indices = indices_arr.to_numpy(zero_copy_only=False)
    codes = np.asarray(indices, dtype=np.int32).copy()
    null_mask = encoded.is_null().to_numpy(zero_copy_only=False)
    codes[null_mask] = -1
    return StringColumn(dictionary=[str(d) for d in dictionary], codes=codes)


def consolidate_parts(
    predictions_dir: Path,
    columns: list[str],
    out_path: Path,
) -> dict:
    """Copy the selected columns of every part into one parquet file."""
    parts = sorted(predictions_dir.glob("part-*.parquet"))
    if not parts:
        raise FileNotFoundError(f"no parts under {predictions_dir}")
    out_path.parent.mkdir(parents=True, exist_ok=True)

    writer = None
    rows = 0
    try:
        for part in parts:
            table = pq.read_table(part, columns=columns)
            rows += table.num_rows
            if writer is None:
                writer = pq.ParquetWriter(out_path, table.schema, compression="zstd")
            writer.write_table(table)
    finally:
        if writer is not None:
            writer.close()

    return {"path": str(out_path), "parts": len(parts), "rows": rows, "columns": columns}


@dataclass
class LabelIndex:
    keys: np.ndarray
    strings: dict[str, StringColumn] = field(default_factory=dict)
    floats: dict[str, np.ndarray] = field(default_factory=dict)

    def lookup(self, keys: np.ndarray) -> np.ndarray:
        """Return positions into ``self.keys`` or -1 where absent."""
        if len(self.keys) == 0:
            return np.full(keys.shape, -1, dtype=np.int64)
        pos = np.searchsorted(self.keys, keys)
        pos = np.clip(pos, 0, len(self.keys) - 1)
        found = self.keys[pos] == keys
        return np.where(found, pos, -1).astype(np.int64)

    def gather_codes(self, name: str, pos: np.ndarray) -> np.ndarray:
        col = self.strings[name]
        out = col.codes[pos].astype(np.int32, copy=True)
        out[pos < 0] = -1
        return out

    def gather_floats(self, name: str, pos: np.ndarray) -> np.ndarray:
        col = self.floats[name]
        out = col[pos].astype("float64", copy=True)
        out[pos < 0] = np.nan
        return out

    def decode(self, name: str, codes: np.ndarray) -> pa.Array:
        return self.strings[name].decode(codes)

    def dictionary(self, name: str) -> list[str]:
        return self.strings[name].dictionary


def build_label_index(
    parquet_path: Path,
    string_columns: list[str],
    float_columns: list[str],
    key_column: str = "message_id",
) -> LabelIndex:
    table = pq.read_table(parquet_path)
    keys = message_id_to_key(table.column(key_column).to_pylist())
    order = np.argsort(keys, kind="stable")
    sorted_keys = np.ascontiguousarray(keys[order])

    strings: dict[str, StringColumn] = {}
    for name in string_columns:
        enc = encode_string_column(table.column(name))
        strings[name] = StringColumn(dictionary=enc.dictionary, codes=enc.codes[order])

    floats: dict[str, np.ndarray] = {}
    for name in float_columns:
        arr = table.column(name).cast(pa.float64()).to_numpy(zero_copy_only=False)
        values = np.asarray(arr, dtype="float64")
        floats[name] = values[order].astype("float32")

    return LabelIndex(keys=sorted_keys, strings=strings, floats=floats)
