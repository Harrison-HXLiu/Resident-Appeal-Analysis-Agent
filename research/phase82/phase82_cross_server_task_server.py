#!/usr/bin/env python3
"""Phase 8.2 isolated synthetic task service (stdlib HTTP, loopback only, ephemeral bearer token from file).

For cross-server task-protocol rehearsal only. Holds synthetic rows in memory; no database, no model,
no production data. NOT the Tencent staging compose and does not touch production containers/APIs.
"""
from __future__ import annotations

import argparse
import collections
import hashlib
import json
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse


def canon(obj) -> str:
    return json.dumps(obj, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def sha(obj) -> str:
    return hashlib.sha256(canon(obj).encode("utf-8")).hexdigest()


class Store:
    def __init__(self, lease_seconds, tasks_spec):
        self.lock = threading.Lock()
        self.lease_seconds = lease_seconds
        self.tasks = {}
        self.events = []
        for tid, rows in tasks_spec:
            self._add_locked(tid, rows)

    def _add_locked(self, tid, rows):
        self.tasks[tid] = {
            "task_id": tid, "rows": rows, "rows_count": len(rows), "shard_sha256": sha(rows),
            "status": "PENDING", "lease_token": None, "lease_expires": 0.0, "lease_count": 0,
            "worker_id": None, "result": None, "result_sha256": None, "idempotency_key": None,
        }
        self.events.append({"t": time.time(), "event": "task_added", "task_id": tid})

    def add_task(self, tid, rows):
        with self.lock:
            if tid in self.tasks:
                return False
            self._add_locked(tid, rows)
            return True

    def _expire_locked(self, now):
        for t in self.tasks.values():
            if t["status"] == "LEASED" and t["lease_expires"] <= now:
                t["status"] = "PENDING"
                t["lease_token"] = None
                t["lease_expires"] = 0.0
                t["worker_id"] = None
                self.events.append({"t": now, "event": "lease_expired", "task_id": t["task_id"], "lease_count": t["lease_count"]})

    def claim(self, worker_id):
        with self.lock:
            now = time.time()
            self._expire_locked(now)
            for tid in sorted(self.tasks):
                t = self.tasks[tid]
                if t["status"] == "PENDING":
                    t["status"] = "LEASED"
                    t["lease_token"] = uuid.uuid4().hex
                    t["lease_expires"] = now + self.lease_seconds
                    t["lease_count"] += 1
                    t["worker_id"] = worker_id
                    self.events.append({"t": now, "event": "claimed", "task_id": tid, "worker_id": worker_id, "lease_count": t["lease_count"]})
                    return {"task_id": tid, "lease_token": t["lease_token"], "lease_expires_in": self.lease_seconds,
                            "shard_sha256": t["shard_sha256"], "rows": t["rows_count"]}
            return None

    def shard(self, tid, token):
        with self.lock:
            now = time.time()
            self._expire_locked(now)
            t = self.tasks.get(tid)
            if not t or t["status"] != "LEASED" or t["lease_token"] != token:
                return None
            return {"task_id": tid, "rows": t["rows"], "shard_sha256": t["shard_sha256"]}

    def heartbeat(self, tid, token):
        with self.lock:
            now = time.time()
            self._expire_locked(now)
            t = self.tasks.get(tid)
            if not t or t["status"] != "LEASED" or t["lease_token"] != token:
                return None
            t["lease_expires"] = now + self.lease_seconds
            self.events.append({"t": now, "event": "heartbeat", "task_id": tid})
            return {"ok": True, "lease_expires_in": self.lease_seconds}

    def result(self, tid, token, result, idem, shard_sha):
        with self.lock:
            now = time.time()
            self._expire_locked(now)
            t = self.tasks.get(tid)
            if not t:
                return 404, {"error": "not_found"}
            if shard_sha != t["shard_sha256"]:
                self.events.append({"t": now, "event": "shard_sha256_mismatch", "task_id": tid})
                return 409, {"error": "shard_sha256_mismatch"}
            rsha = sha(result)
            if t["status"] == "DONE":
                if t["idempotency_key"] == idem and t["result_sha256"] == rsha:
                    self.events.append({"t": now, "event": "idempotent_replay", "task_id": tid})
                    return 200, {"status": "DONE", "idempotent": True, "result_sha256": rsha}
                return 409, {"error": "result_conflict"}
            if t["status"] != "LEASED" or t["lease_token"] != token:
                return 409, {"error": "lease_invalid_or_expired"}
            t["status"] = "DONE"
            t["result"] = result
            t["result_sha256"] = rsha
            t["idempotency_key"] = idem
            self.events.append({"t": now, "event": "done", "task_id": tid, "worker_id": t["worker_id"]})
            return 200, {"status": "DONE", "idempotent": False, "result_sha256": rsha}

    def status(self):
        with self.lock:
            self._expire_locked(time.time())
            tasks = [{k: t[k] for k in ("task_id", "rows_count", "shard_sha256", "status", "lease_count", "worker_id", "result_sha256", "idempotency_key")}
                     for t in self.tasks.values()]
            ev = collections.Counter(e["event"] for e in self.events)
            return {"schema": "rads-synthetic-task-service-status-v1", "lease_seconds": self.lease_seconds,
                    "tasks": tasks, "events": self.events,
                    "summary": {"total": len(tasks), "done": sum(1 for t in tasks if t["status"] == "DONE"), "event_counts": dict(ev)}}


def make_handler(store, token):
    class H(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *a):
            pass

        def _auth(self):
            return self.headers.get("Authorization", "") == f"Bearer {token}"

        def _json(self, code, obj):
            b = json.dumps(obj, ensure_ascii=False).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(b)))
            self.end_headers()
            self.wfile.write(b)

        def _no_content(self):
            self.send_response(204)
            self.send_header("Content-Length", "0")
            self.end_headers()

        def _body(self):
            try:
                n = int(self.headers.get("Content-Length", "0"))
                return json.loads(self.rfile.read(n).decode("utf-8") or "{}")
            except Exception:
                return {}

        def do_GET(self):
            if not self._auth():
                return self._json(401, {"error": "unauthorized"})
            u = urlparse(self.path)
            parts = u.path.strip("/").split("/")
            if u.path == "/v1/status":
                return self._json(200, store.status())
            if len(parts) == 4 and parts[0] == "v1" and parts[1] == "tasks" and parts[3] == "shard":
                q = parse_qs(u.query)
                r = store.shard(parts[2], (q.get("lease_token") or [""])[0])
                return self._json(200, r) if r else self._json(409, {"error": "lease_invalid_or_expired"})
            return self._json(404, {"error": "not_found"})

        def do_POST(self):
            if not self._auth():
                return self._json(401, {"error": "unauthorized"})
            u = urlparse(self.path)
            parts = u.path.strip("/").split("/")
            body = self._body()
            if u.path == "/v1/tasks/claim":
                r = store.claim(str(body.get("worker_id", "unknown")))
                return self._no_content() if r is None else self._json(200, r)
            if u.path == "/v1/tasks":
                ok = store.add_task(str(body["task_id"]), body["rows"])
                return self._json(200, {"added": ok}) if ok else self._json(409, {"error": "exists"})
            if len(parts) == 4 and parts[0] == "v1" and parts[1] == "tasks" and parts[3] == "heartbeat":
                r = store.heartbeat(parts[2], str(body.get("lease_token", "")))
                return self._json(200, r) if r else self._json(409, {"error": "lease_invalid_or_expired"})
            if len(parts) == 4 and parts[0] == "v1" and parts[1] == "tasks" and parts[3] == "result":
                code, obj = store.result(parts[2], str(body.get("lease_token", "")), body.get("result"), str(body.get("idempotency_key", "")), str(body.get("shard_sha256", "")))
                return self._json(code, obj)
            return self._json(404, {"error": "not_found"})
    return H


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--port", type=int, default=18573)
    ap.add_argument("--token-file", required=True)
    ap.add_argument("--tasks", type=int, default=5)
    ap.add_argument("--rows", type=int, default=6)
    ap.add_argument("--lease-seconds", type=float, default=3.0)
    ap.add_argument("--host", default="127.0.0.1")
    args = ap.parse_args()
    token = open(args.token_file, encoding="utf-8").read().strip()
    if len(token) < 16:
        raise SystemExit("token too short")
    tasks = []
    for i in range(args.tasks):
        rows = [{"id": f"T{i:02d}-{j}", "text": f"合成任务 {i}-{j} " + ("内容较长用于测试均值与分片完整性" * (j % 3)), "batch": f"task-{i:02d}"} for j in range(args.rows)]
        tasks.append((f"task-{i:02d}", rows))
    store = Store(args.lease_seconds, tasks)
    srv = ThreadingHTTPServer((args.host, args.port), make_handler(store, token))
    print(f"SYNTH_TASK_SERVICE_READY host={args.host} port={args.port} tasks={len(tasks)} lease_s={args.lease_seconds}", flush=True)
    srv.serve_forever()


if __name__ == "__main__":
    main()
