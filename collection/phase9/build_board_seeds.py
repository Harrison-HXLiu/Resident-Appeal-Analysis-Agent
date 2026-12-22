"""Build static board stream seed config from captured public forum directory JSON."""
from __future__ import annotations

import argparse
import json
from pathlib import Path


def build(local_top_forums_json: Path, ministry_top_forums_json: Path) -> dict:
    local_raw = json.loads(local_top_forums_json.read_text(encoding="utf-8"))
    local_list = local_raw["data"]["list"]
    local_streams = []
    for x in local_list:
        local_streams.append({
            "query_fid": str(x["fid"]),
            "name": x["name"],
            "scope": "LOCAL_PROVINCE",
            "endpoint": "/v1/threads/list/df",
            "position": 0,
            "enabled": True,
            "priority": 10,
            "threads_num": x.get("threadsNum"),
            "year_threads_num": x.get("tnumYear"),
        })
    ministry_streams = []
    bw_raw = json.loads(ministry_top_forums_json.read_text(encoding="utf-8"))
    bw_forums = bw_raw["resultData"]["forums"]
    seen_min = set()
    for root in bw_forums:
        # schedule ministry leaf boards and root boards; tid global PK dedupes overlaps
        nodes = [root] + list(root.get("childForums") or [])
        for n in nodes:
            fid = str(n["fid"])
            if fid in seen_min:
                continue
            seen_min.add(fid)
            ministry_streams.append({
                "query_fid": fid,
                "name": n["name"],
                "scope": "MINISTRY",
                "endpoint": "/v1/threads/list/bw",
                "position": 1,
                "enabled": True,
                "priority": 20,
                "threads_num": n.get("threadsNum"),
                "year_threads_num": n.get("tnumYear"),
            })
    return {
        "schema": "rads-phase9-board-seeds-v1",
        "provenance": "Official public directory endpoints /v1/forum/getTopForums and /v1/forum/getTopBwForums responses captured 2026-12-22",
        "note": "Parent aggregate streams return leaf board fid per item; global tid primary key prevents double counting. typeId='' enumerates all message types in one pass.",
        "local_streams": local_streams,
        "ministry_streams": ministry_streams,
    }


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--local", type=Path, required=True)
    ap.add_argument("--ministry", type=Path, required=True)
    ap.add_argument("--out", type=Path, required=True)
    a = ap.parse_args()
    d = build(a.local, a.ministry)
    a.out.parent.mkdir(parents=True, exist_ok=True)
    a.out.write_text(json.dumps(d, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({"local": len(d["local_streams"]), "ministry": len(d["ministry_streams"])}, ensure_ascii=False))


if __name__ == "__main__":
    main()
