"""Atomic, year-aware checkpoints that cannot skip the current year."""
from __future__ import annotations

import copy
import json
import os
from datetime import datetime
from pathlib import Path
from typing import Any


class CheckpointStore:
    def __init__(self, root: Path):
        self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)

    def path(self, source_id: str) -> Path:
        safe = source_id.replace(":", "__").replace("/", "_")
        return self.root / f"{safe}.checkpoint.json"

    def load(self, source_id: str) -> dict[str, Any]:
        path = self.path(source_id)
        if not path.exists():
            return {"schema_version": 1, "source_id": source_id, "streams": {}}
        with path.open(encoding="utf-8") as handle:
            return json.load(handle)

    def save(self, source_id: str, state: dict[str, Any]) -> None:
        path = self.path(source_id)
        path.parent.mkdir(parents=True, exist_ok=True)
        temp = path.with_suffix(".tmp")
        with temp.open("w", encoding="utf-8") as handle:
            json.dump(state, handle, ensure_ascii=False, indent=2, sort_keys=True)
            handle.flush()
            os.fsync(handle.fileno())
        temp.replace(path)

    def merge_stream(self, source_id: str, stream: str, update: dict[str, Any]) -> dict[str, Any]:
        state = self.load(source_id)
        previous = copy.deepcopy(state["streams"].get(stream, {}))
        merged = {**previous, **update, "updated_at": datetime.now().astimezone().isoformat()}
        state["streams"][stream] = merged
        self.save(source_id, state)
        return merged


def needs_refresh(stream: dict[str, Any], year: int, now: datetime,
                  refresh_existing: bool, max_age_hours: int = 24) -> bool:
    """A completed old year may be skipped; the current year never is.

    Refresh cadence applies to historical replies even when there is no new
    letter. Checkpoint values are evidence, not authorization to skip a window.
    """
    if refresh_existing and year <= now.year:
        refreshed = stream.get("reply_refreshed_at")
        if not refreshed:
            return True
        age = now - datetime.fromisoformat(refreshed)
        if age.total_seconds() >= max_age_hours * 3600:
            return True
    if year == now.year:
        return True
    return stream.get("status") != "COMPLETE"
