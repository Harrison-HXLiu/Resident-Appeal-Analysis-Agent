#!/usr/bin/env python3
"""Phase 8.2 synthetic cross-server task worker (stdlib only; deterministic mock compute, no GPU/model).

Claims synthetic tasks from the isolated task service, verifies shard SHA-256, heartbeats the lease,
runs deterministic synthetic processing, uploads results twice (idempotency check), prints JSON summary.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import threading
import time
import urllib.error
import urllib.request


def canon(obj) -> str:
    return json.dumps(obj, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def sha(obj) -> str:
    return hashlib.sha256(canon(obj).encode("utf-8")).hexdigest()


def http_json(url, token, payload=None, method=None, timeout=15):
    data = json.dumps(payload, ensure_ascii=False).encode("utf-8") if payload is not None else None
    req = urllib.request.Request(url, data=data, method=method or ("POST" if data is not None else "GET"),
                                 headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            raw = r.read().decode("utf-8")
            return r.status, (json.loads(raw) if raw else {})
    except urllib.error.HTTPError as e:
        raw = e.read().decode("utf-8")
        return e.code, (json.loads(raw) if raw else {})


def process_synthetic(rows, compute_sec):
    time.sleep(compute_sec)
    return {"predictions": [{"id": r["id"], "label": "LONG" if len(r["text"]) >= 20 else "SHORT", "chars": len(r["text"]), "marker": r.get("batch")} for r in rows]}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--base", required=True)
    ap.add_argument("--token-file", required=True)
    ap.add_argument("--worker-id", default="autodl-synth-worker")
    ap.add_argument("--max-tasks", type=int, default=20)
    ap.add_argument("--heartbeat-sec", type=float, default=0.5)
    ap.add_argument("--compute-sec", type=float, default=0.8)
    args = ap.parse_args()
    token = open(args.token_file, encoding="utf-8").read().strip()
    base = args.base.rstrip("/")
    summary = {"worker_id": args.worker_id, "tasks_done": 0, "shard_hash_checks": 0, "heartbeats_sent": 0,
               "idempotent_replays": 0, "task_ids": [], "errors": []}
    for _ in range(args.max_tasks):
        code, claim = http_json(f"{base}/v1/tasks/claim", token, {"worker_id": args.worker_id})
        if code == 204:
            break
        if code != 200 or not claim:
            summary["errors"].append({"stage": "claim", "code": code, "body": claim})
            break
        tid, lease = claim["task_id"], claim["lease_token"]
        code, shard = http_json(f"{base}/v1/tasks/{tid}/shard?lease_token={lease}", token)
        if code != 200:
            summary["errors"].append({"stage": "shard", "task_id": tid, "code": code, "body": shard})
            break
        if sha(shard.get("rows")) != claim.get("shard_sha256"):
            summary["errors"].append({"stage": "shard_hash", "task_id": tid})
            break
        summary["shard_hash_checks"] += 1
        stop = threading.Event()
        hb = {"count": 0}

        def hb_loop():
            while not stop.wait(args.heartbeat_sec):
                c, _ = http_json(f"{base}/v1/tasks/{tid}/heartbeat", token, {"lease_token": lease})
                if c == 200:
                    hb["count"] += 1

        th = threading.Thread(target=hb_loop, daemon=True)
        th.start()
        result = process_synthetic(shard["rows"], args.compute_sec)
        idem = sha({"task_id": tid, "shard": claim["shard_sha256"], "worker": "synthetic-v2"})
        payload = {"lease_token": lease, "result": result, "idempotency_key": idem, "shard_sha256": claim["shard_sha256"]}
        c1, r1 = http_json(f"{base}/v1/tasks/{tid}/result", token, payload)
        c2, r2 = http_json(f"{base}/v1/tasks/{tid}/result", token, payload)
        stop.set()
        th.join(timeout=2)
        summary["heartbeats_sent"] += hb["count"]
        ok1 = c1 == 200 and r1.get("status") == "DONE" and r1.get("idempotent") is False
        ok2 = c2 == 200 and r2.get("idempotent") is True
        if ok1 and ok2:
            summary["task_ids"].append(tid)
            summary["tasks_done"] += 1
            summary["idempotent_replays"] += 1
        else:
            summary["errors"].append({"stage": "result", "task_id": tid, "c1": c1, "r1": r1, "c2": c2, "r2": r2})
            break
    print(json.dumps(summary, ensure_ascii=False))


if __name__ == "__main__":
    main()
