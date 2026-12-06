"""Taxonomy label names and the 甲方 department mapping.

L1/L2 names come from the frozen ``taxonomy_v1.1.yaml``. The L1 -> responsible
department mapping is transcribed from the client PDF
``1.主题标签与问题清单(1).pdf`` and is kept in config so it can be revised without
touching code.
"""
from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

import yaml


@dataclass(frozen=True)
class L2Label:
    l2_id: str
    l2_name: str
    l1_id: str
    l1_name: str


class Taxonomy:
    def __init__(self, yaml_path: Path, department_map: dict[str, str] | None = None) -> None:
        raw = yaml.safe_load(Path(yaml_path).read_text(encoding="utf-8"))
        self.version = str(raw["taxonomy_version"])
        self.status = str(raw["taxonomy_status"])
        self._l1_names: dict[str, str] = {}
        self._l2: dict[str, L2Label] = {}
        self._l1_children: dict[str, list[str]] = {}
        self._retired = {str(r["retired_id"]): str(r["name"]) for r in raw.get("retired_topics", [])}

        for entry in raw["labels"]:
            l1_id = str(entry["label_id"]).split("_", 1)[0]
            l1_name = str(entry["name"])
            self._l1_names[l1_id] = l1_name
            children: list[str] = []
            for sec in entry["secondary"]:
                l2_id = str(sec["l2_id"])
                children.append(l2_id)
                self._l2[l2_id] = L2Label(
                    l2_id=l2_id, l2_name=str(sec["l2_name"]), l1_id=l1_id, l1_name=l1_name
                )
            self._l1_children[l1_id] = children

        self._department_map = dict(department_map or {})

    @property
    def l1_ids(self) -> list[str]:
        return sorted(self._l1_names)

    @property
    def l2_ids(self) -> list[str]:
        return sorted(self._l2)

    def l1_name(self, l1_id: str | None) -> str:
        if l1_id is None:
            return "未分类"
        return self._l1_names.get(str(l1_id), str(l1_id))

    def l2_name(self, l2_id: str | None) -> str:
        if l2_id is None:
            return "未分类"
        label = self._l2.get(str(l2_id))
        return label.l2_name if label else str(l2_id)

    def l2_parent(self, l2_id: str | None) -> str | None:
        if l2_id is None:
            return None
        label = self._l2.get(str(l2_id))
        return label.l1_id if label else None

    def l1_children(self, l1_id: str) -> list[str]:
        return list(self._l1_children.get(l1_id, []))

    def department_for_l1(self, l1_id: str | None) -> str:
        if l1_id is None:
            return ""
        return self._department_map.get(str(l1_id), "")

    def retired_name(self, l2_id: str) -> str | None:
        return self._retired.get(l2_id)

    def summary(self) -> dict:
        return {
            "taxonomy_version": self.version,
            "taxonomy_status": self.status,
            "l1_count": len(self._l1_names),
            "l2_count": len(self._l2),
            "retired_l2": self._retired,
            "department_map": self._department_map,
        }
