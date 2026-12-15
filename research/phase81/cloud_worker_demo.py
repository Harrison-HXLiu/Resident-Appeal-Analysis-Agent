#!/usr/bin/env python3
"""Isolated synthetic-data closure between an AutoDL-style worker and a controlled task service.

Stdlib-only reference prototype: HTTPS + bearer auth, claim, lease/heartbeat, shard download,
result upload, lease-expiry recovery and idempotent duplicate upload. No production endpoints,
no real resident data, no credentials embedded (tokens are ephemeral test-only values).
"""
from __future__ import annotations

import hashlib
import json
import os
import ssl
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path


def canon(obj) -> str:
    return json.dumps(obj, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def sha(obj) -> str:
    return hashlib.sha256(canon(obj).encode("utf-8")).hexdigest()


class TaskStore:
    def __init__(self, lease_seconds=30):
        self.lock = threading.Lock()
        self.tasks = {}
        self.lease_seconds = lease_seconds
        self.events = []

    def add_task(self, task_id, rows):
        with self.lock:
            self.tasks[task_id] = {
                "task_id": task_id, "rows": rows, "shard_sha256": sha(rows), "status": "PENDING",
                "lease_token": None, "lease_expires": 0.0, "lease_count": 0,
                "result": None, "idem_key": None, "worker_id": None,
            }
            self.events.append({"t": time.time(), "event": "task_added", "task_id": task_id})

    def _expire_locked(self, now):
        for t in self.tasks.values():
            if t["status"] == "LEASED" and t["lease_expires"] <= now:
                self.events.append({"t": now, "event": "lease_expired", "task_id": t["task_id"], "lease_count": t["lease_count"]})
                t["status"] = "PENDING"; t["lease_token"] = None; t["lease_expires"] = 0.0; t["worker_id"] = None

    def claim(self, worker_id):
        with self.lock:
            now = time.time(); self._expire_locked(now)
            for t in self.tasks.values():
                if t["status"] == "PENDING":
                    t["status"] = "LEASED"; t["lease_token"] = uuid.uuid4().hex
                    t["lease_expires"] = now + self.lease_seconds; t["lease_count"] += 1; t["worker_id"] = worker_id
                    self.events.append({"t": now, "event": "claimed", "task_id": t["task_id"], "worker_id": worker_id, "lease_count": t["lease_count"]})
                    return {"task_id": t["task_id"], "lease_token": t["lease_token"], "lease_expires_in": self.lease_seconds,
                            "shard_sha256": t["shard_sha256"], "rows": len(t["rows"])}
            return None

    def shard(self, task_id, lease_token):
        with self.lock:
            t = self.tasks.get(task_id)
            if not t or t["lease_token"] != lease_token or t["status"] != "LEASED":
                return None
            return {"task_id": task_id, "rows": t["rows"], "shard_sha256": t["shard_sha256"]}

    def heartbeat(self, task_id, lease_token):
        with self.lock:
            now = time.time(); self._expire_locked(now)
            t = self.tasks.get(task_id)
            if not t or t["status"] != "LEASED" or t["lease_token"] != lease_token:
                return None
            t["lease_expires"] = now + self.lease_seconds
            return {"lease_expires_in": self.lease_seconds, "status": "LEASE_ACTIVE"}

    def complete(self, task_id, lease_token, result, idem_key, shard_sha256):
        with self.lock:
            now = time.time()
            t = self.tasks.get(task_id)
            if not t:
                return 404, {"error": "task_not_found"}
            if t["status"] == "DONE":
                if t["idem_key"] == idem_key and t["result"] == result:
                    self.events.append({"t": now, "event": "idempotent_replay", "task_id": task_id})
                    return 200, {"task_id": task_id, "status": "DONE", "idempotent": True}
                return 409, {"error": "task_already_done_different_payload"}
            self._expire_locked(now)
            if t["status"] != "LEASED" or t["lease_token"] != lease_token:
                return 409, {"error": "lease_invalid_or_expired"}
            if shard_sha256 != t["shard_sha256"]:
                return 409, {"error": "shard_sha256_mismatch"}
            # result integrity: must cover every row id exactly once
            row_ids = [r["id"] for r in t["rows"]]
            res_ids = [r.get("id") for r in result.get("predictions", [])]
            if sorted(row_ids) != sorted(res_ids):
                return 422, {"error": "prediction_ids_mismatch"}
            t["status"] = "DONE"; t["result"] = result; t["idem_key"] = idem_key; t["lease_token"] = None
            t["completed_at"] = now
            self.events.append({"t": now, "event": "completed", "task_id": task_id})
            return 200, {"task_id": task_id, "status": "DONE", "idempotent": False, "result_sha256": sha(result)}

    def summary(self):
        return {"tasks": {k: {"status": v["status"], "lease_count": v["lease_count"], "result_sha256": sha(v["result"]) if v["result"] else None} for k, v in self.tasks.items()},
                "events": self.events}


def make_handler(store: TaskStore, auth_token: str):
    class H(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def _auth(self):
            h = self.headers.get("Authorization", "")
            return h == f"Bearer {auth_token}"

        def _json(self, code, obj):
            b = json.dumps(obj, ensure_ascii=False).encode("utf-8")
            self.send_response(code); self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(b))); self.end_headers(); self.wfile.write(b)

        def _body(self):
            n = int(self.headers.get("Content-Length", "0"))
            return json.loads(self.rfile.read(n).decode("utf-8")) if n else {}

        def do_POST(self):
            if not self._auth():
                return self._json(401, {"error": "unauthorized"})
            body = self._body(); path = self.path.split("?")[0].strip("/").split("/")
            if path == ["v1", "tasks", "claim"]:
                r = store.claim(body.get("worker_id", "unknown"))
                return self._json(200, r) if r else self._json(204, {})
            if len(path) == 4 and path[0] == "v1" and path[1] == "tasks" and path[3] == "heartbeat":
                r = store.heartbeat(path[2], body.get("lease_token"))
                return self._json(200, r) if r else self._json(409, {"error": "lease_invalid_or_expired"})
            if len(path) == 4 and path[0] == "v1" and path[1] == "tasks" and path[3] == "result":
                code, r = store.complete(path[2], body.get("lease_token"), body.get("result"), body.get("idempotency_key"), body.get("shard_sha256"))
                return self._json(code, r)
            return self._json(404, {"error": "not_found"})

        def do_GET(self):
            if not self._auth():
                return self._json(401, {"error": "unauthorized"})
            path = self.path.split("?")[0].strip("/").split("/")
            if len(path) == 4 and path[0] == "v1" and path[1] == "tasks" and path[3] == "shard":
                from urllib.parse import parse_qs, urlparse
                q = parse_qs(urlparse(self.path).query)
                r = store.shard(path[2], (q.get("lease_token") or [""])[0])
                return self._json(200, r) if r else self._json(409, {"error": "lease_invalid_or_expired"})
            return self._json(404, {"error": "not_found"})
    return H


def https_json(url, token, payload=None, method=None, timeout=10):
    data = json.dumps(payload, ensure_ascii=False).encode("utf-8") if payload is not None else None
    req = urllib.request.Request(url, data=data, method=method or ("POST" if data is not None else "GET"),
                                 headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"})
    ctx = ssl._create_unverified_context()  # selftest uses an ephemeral self-signed localhost cert
    try:
        with urllib.request.urlopen(req, timeout=timeout, context=ctx) as r:
            raw = r.read().decode("utf-8")
            return r.status, (json.loads(raw) if raw else {})
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read().decode("utf-8") or "{}")


def process_synthetic(rows):
    """Deterministic synthetic compute (no model): mock label by text length."""
    return {"predictions": [{"id": r["id"], "label": "LONG" if len(r["text"]) >= 20 else "SHORT", "chars": len(r["text"])} for r in rows]}


def run_worker(base, token, worker_id, max_tasks=10, heartbeat_sec=0.5):
    done = 0
    for _ in range(max_tasks):
        code, claim = https_json(f"{base}/v1/tasks/claim", token, {"worker_id": worker_id})
        if code == 204 or not claim:
            break
        tid, lease = claim["task_id"], claim["lease_token"]
        code, shard = https_json(f"{base}/v1/tasks/{tid}/shard?lease_token={lease}", token)
        assert code == 200, (code, shard)
        assert sha(shard["rows"]) == claim["shard_sha256"], "shard hash mismatch"
        stop = threading.Event()
        def hb():
            while not stop.wait(heartbeat_sec):
                https_json(f"{base}/v1/tasks/{tid}/heartbeat", token, {"lease_token": lease})
        th = threading.Thread(target=hb, daemon=True); th.start()
        result = process_synthetic(shard["rows"])
        idem = sha({"task_id": tid, "shard": claim["shard_sha256"], "worker": "synthetic-v1"})
        payload = {"lease_token": lease, "result": result, "idempotency_key": idem, "shard_sha256": claim["shard_sha256"]}
        # duplicate upload after first success tests idempotency
        c1, r1 = https_json(f"{base}/v1/tasks/{tid}/result", token, payload)
        c2, r2 = https_json(f"{base}/v1/tasks/{tid}/result", token, payload)
        stop.set(); th.join(timeout=2)
        assert c1 == 200 and r1.get("status") == "DONE", (c1, r1)
        assert c2 == 200 and r2.get("idempotent") is True, (c2, r2)
        done += 1
    return done


def selftest(out_path=None):
    tmp = Path(tempfile.mkdtemp(prefix="rads_worker_demo_"))
    cert, key = tmp / "cert.pem", tmp / "key.pem"
    subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-keyout", str(key), "-out", str(cert), "-days", "1", "-nodes",
                    "-subj", "/CN=localhost", "-addext", "subjectAltName=DNS:localhost,IP:127.0.0.1"],
                   check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    token = "synthetic-test-token-" + uuid.uuid4().hex[:12]
    store = TaskStore(lease_seconds=2.0)
    for i in range(5):
        rows = [{"id": f"T{i}-{j}", "text": f"合成数据样本 {i}-{j} " + ("内容较长用于测试均值与分片" * (j % 3))} for j in range(6)]
        store.add_task(f"task-{i:02d}", rows)
    srv = ThreadingHTTPServer(("127.0.0.1", 0), make_handler(store, token))
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER); ctx.load_cert_chain(str(cert), str(key))
    srv.socket = ctx.wrap_socket(srv.socket, server_side=True)
    port = srv.server_address[1]
    th = threading.Thread(target=srv.serve_forever, daemon=True); th.start()
    base = f"https://127.0.0.1:{port}"
    checks = {}
    # 1) auth required
    c, r = https_json(base + "/v1/tasks/claim", "wrong-token", {"worker_id": "bad"})
    checks["bad_token_rejected_401"] = (c == 401)
    # 2) simulated crash: claim a task, fetch shard, never complete -> lease expires -> another worker recovers
    c, claim = https_json(base + "/v1/tasks/claim", token, {"worker_id": "worker-crash"})
    crashed_tid = claim["task_id"]
    time.sleep(2.3)
    done_a = run_worker(base, token, "worker-recovery-a")
    done_b = run_worker(base, token, "worker-recovery-b")
    total_done = done_a + done_b
    checks["all_tasks_completed_after_crash_recovery"] = (total_done == 5)
    checks["crashed_task_recovered"] = store.tasks[crashed_tid]["status"] == "DONE" and store.tasks[crashed_tid]["lease_count"] >= 2
    # 3) idempotent replay + duplicate completed counts
    s = store.summary()
    checks["idempotent_replays_recorded"] = sum(1 for e in s["events"] if e["event"] == "idempotent_replay") == 5
    checks["lease_expired_once"] = any(e["event"] == "lease_expired" and e["task_id"] == crashed_tid for e in s["events"])
    checks["all_results_hash_present"] = all(v["result_sha256"] for v in s["tasks"].values())
    # 4) tampered shard rejected via wrong hash
    store.add_task("task-tamper", [{"id": "X1", "text": "tamper"}])
    c, claim = https_json(base + "/v1/tasks/claim", token, {"worker_id": "worker-tamper"})
    c, r = https_json(base + f"/v1/tasks/{claim['task_id']}/result", token,
                      {"lease_token": claim["lease_token"], "result": {"predictions": [{"id": "X1"}]},
                       "idempotency_key": "x", "shard_sha256": "0" * 64})
    checks["tampered_shard_rejected_409"] = (c == 409 and r.get("error") == "shard_sha256_mismatch")
    srv.shutdown(); srv.server_close()
    result = {"prototype": "isolated_synthetic_cloud_worker_demo", "tls": "self_signed_localhost_ephemeral",
              "auth": "bearer_token_ephemeral_test_only", "tasks_initial": 5, "tasks_completed": total_done,
              "worker_a_done": done_a, "worker_b_done": done_b, "lease_seconds": 2.0,
              "checks": checks, "all_pass": all(checks.values()), "summary": s}
    text = json.dumps(result, ensure_ascii=False, indent=2)
    if out_path:
        Path(out_path).parent.mkdir(parents=True, exist_ok=True)
        Path(out_path).write_text(text, encoding="utf-8")
    print(text[:4000])
    return result["all_pass"]


if __name__ == "__main__":
    import argparse
    ap = argparse.ArgumentParser(); ap.add_argument("--out", default=""); args = ap.parse_args()
    ok = selftest(args.out or None)
    print("CLOUD_WORKER_SYNTHETIC_CLOSURE", "PASS" if ok else "FAIL")
    sys.exit(0 if ok else 2)
