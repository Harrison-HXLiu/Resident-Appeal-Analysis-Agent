"""Python client for browser_worker.cjs subprocesses with global polite rate limit."""
from __future__ import annotations

import json
import os
import queue
import subprocess
import sys
import threading
import time
from pathlib import Path
from typing import Any


class GlobalRateLimiter:
    """Thread-safe global minimum interval between source data requests (all workers)."""

    def __init__(self, min_interval_s: float = 10.0, jitter_s: float = 0.0):
        # Hard floor >=10s for every source request regardless of caller override (Phase 9.1 compliance policy).
        self.min_interval_s = max(10.0, float(min_interval_s))
        self.jitter_s = max(0.0, float(jitter_s))
        self._lock = threading.Lock()
        self._next_at = 0.0
        import random
        self._rng = random.Random(20261222)

    def acquire(self) -> float:
        import random
        with self._lock:
            now = time.monotonic()
            start = max(now, self._next_at)
            gap = self.min_interval_s + (self._rng.uniform(0, self.jitter_s) if self.jitter_s else 0.0)
            self._next_at = start + gap
        wait = start - now
        if wait > 0:
            time.sleep(wait)
        return time.monotonic()


def detect_chrome_path() -> str | None:
    import shutil
    for name in ("google-chrome", "google-chrome-stable", "chromium", "chromium-browser", "chrome"):
        p = shutil.which(name)
        if p:
            return p
    if os.name == "nt":
        for p in (
            r"C:\Program Files\Google\Chrome\Application\chrome.exe",
            r"C:\Program Files (x86)\Google\Chrome\Application\chrome.exe",
            str(Path(os.environ.get("LOCALAPPDATA", "")) / "Google" / "Chrome" / "Application" / "chrome.exe"),
        ):
            if Path(p).exists():
                return p
    return None


class BrowserWorker:
    def __init__(
        self,
        worker_script: Path | None = None,
        *,
        node_bin: str = "node",
        playwright_module: str | None = None,
        executable_path: str | None = None,
        warm_url: str = "https://liuyan.people.com.cn/threads/list",
        log_dir: Path | None = None,
        call_timeout_s: float = 45.0,
        min_worker_gap_ms: int = 500,
        worker_id: str = "w0",
    ):
        self.worker_script = Path(worker_script) if worker_script else Path(__file__).with_name("browser_worker.cjs")
        self.node_bin = node_bin
        self.playwright_module = playwright_module
        self.executable_path = executable_path or detect_chrome_path()
        self.warm_url = warm_url
        self.log_dir = Path(log_dir) if log_dir else None
        self.call_timeout_s = call_timeout_s
        self.min_worker_gap_ms = min_worker_gap_ms
        self.worker_id = worker_id
        self.proc: subprocess.Popen | None = None
        self._responses: queue.Queue = queue.Queue()
        self._pending: dict[Any, queue.Queue] = {}
        self._pending_lock = threading.Lock()
        self._send_lock = threading.Lock()
        self._next_id = 0
        self._reader_thread: threading.Thread | None = None
        self._log_fh = None

    def _start_proc(self) -> None:
        if self._log_fh:
            try:
                self._log_fh.close()
            except Exception:
                pass
            self._log_fh = None
        if self.log_dir:
            self.log_dir.mkdir(parents=True, exist_ok=True)
            log_path = self.log_dir / f"browser_worker_{self.worker_id}.stderr.log"
            if log_path.exists() and log_path.stat().st_size > 50 * 1024 * 1024:
                log_path.replace(log_path.with_suffix(".stderr.1.log"))
            self._log_fh = open(log_path, "w", encoding="utf-8")
        env = dict(os.environ)
        env["PYTHONIOENCODING"] = "utf-8"
        env["LC_ALL"] = env.get("LC_ALL", "C.UTF-8")
        if self.playwright_module:
            env["RADS_PLAYWRIGHT_MODULE"] = str(self.playwright_module)
        if self.executable_path:
            env["RADS_CHROME_PATH"] = str(self.executable_path)
        kwargs: dict[str, Any] = {}
        if os.name == "nt":
            # Never flash console windows on Windows.
            si = subprocess.STARTUPINFO()
            si.dwFlags |= subprocess.STARTF_USESHOWWINDOW
            si.wShowWindow = 0  # SW_HIDE
            kwargs["startupinfo"] = si
            kwargs["creationflags"] = getattr(subprocess, "CREATE_NO_WINDOW", 0x08000000)
        else:
            kwargs["start_new_session"] = True
        self.proc = subprocess.Popen(
            [self.node_bin, str(self.worker_script)],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=self._log_fh or subprocess.DEVNULL,
            text=True,
            encoding="utf-8",
            errors="replace",
            bufsize=1,
            env=env,
            **kwargs,
        )
        self._responses = queue.Queue()
        self._reader_thread = threading.Thread(target=self._read_loop, name=f"rpc-reader-{self.worker_id}", daemon=True)
        self._reader_thread.start()

    def _read_loop(self) -> None:
        proc = self.proc
        if proc is None or proc.stdout is None:
            return
        try:
            for line in proc.stdout:
                line = line.strip()
                if not line:
                    continue
                try:
                    obj = json.loads(line)
                except Exception:
                    continue
                msg_id = obj.get("id")
                with self._pending_lock:
                    q = self._pending.pop(msg_id, None)
                if q is not None:
                    q.put(obj)
        except Exception:
            pass
        finally:
            with self._pending_lock:
                pending = list(self._pending.values())
                self._pending.clear()
            for q in pending:
                q.put({"ok": False, "error_kind": "WORKER_EXITED"})

    def _raw_call(self, cmd: str, timeout: float | None = None, **payload) -> dict[str, Any]:
        if self.proc is None or self.proc.poll() is not None:
            raise RuntimeError(f"worker {self.worker_id} process not running")
        with self._send_lock:
            self._next_id += 1
            msg_id = f"{self.worker_id}-{self._next_id}"
            q: queue.Queue = queue.Queue(maxsize=1)
            with self._pending_lock:
                self._pending[msg_id] = q
            body = dict(payload)
            body["cmd"] = cmd
            body["id"] = msg_id
            line = json.dumps(body, ensure_ascii=False) + "\n"
            try:
                assert self.proc is not None and self.proc.stdin is not None
                self.proc.stdin.write(line)
                self.proc.stdin.flush()
            except Exception:
                with self._pending_lock:
                    self._pending.pop(msg_id, None)
                raise RuntimeError("worker stdin write failed") from None
        try:
            resp = q.get(timeout=timeout or self.call_timeout_s)
        except queue.Empty:
            with self._pending_lock:
                self._pending.pop(msg_id, None)
            raise TimeoutError(f"worker {self.worker_id} timed out on {cmd}") from None
        if resp.get("error_kind") == "WORKER_EXITED":
            raise RuntimeError(f"worker {self.worker_id} exited unexpectedly") from None
        return resp

    def _restart_once_and_init(self) -> None:
        self.close(graceful=False)
        time.sleep(0.5)
        self.init()

    def call(self, cmd: str, timeout: float | None = None, **payload) -> dict[str, Any]:
        if self.proc is None or self.proc.poll() is not None:
            # Start and initialize once, non-recursively; fail fast if script broken.
            self.init()
        try:
            return self._raw_call(cmd, timeout=timeout, **payload)
        except (TimeoutError, RuntimeError):
            # Best-effort single recovery of worker process for subsequent calls, never recursive.
            try:
                self._restart_once_and_init()
            except Exception:
                pass
            raise

    def init(self) -> dict[str, Any]:
        self.close(graceful=False)
        self._start_proc()
        try:
            r = self._raw_call("init", timeout=max(60.0, self.call_timeout_s), warmUrl=self.warm_url,
                               executablePath=self.executable_path, headless=True)
        except Exception as e:
            self.close(graceful=False)
            raise RuntimeError(f"worker {self.worker_id} init RPC failed: {e}") from e
        if not r.get("ok"):
            self.close(graceful=False)
            raise RuntimeError(f"worker {self.worker_id} init returned not ok: {r.get('error_kind')} {str(r.get('msg'))[:120]}")
        return r

    def restart(self) -> None:
        self.init()

    def close(self, graceful: bool = True) -> None:
        if self.proc is not None:
            if graceful and self.proc.poll() is None:
                try:
                    self._raw_call("close", timeout=3.0)
                except Exception:
                    pass
            if self.proc.poll() is None:
                try:
                    self.proc.terminate()
                    self.proc.wait(timeout=5)
                except Exception:
                    try:
                        self.proc.kill()
                        self.proc.wait(timeout=3)
                    except Exception:
                        pass
            self.proc = None
        if self._log_fh:
            try:
                self._log_fh.close()
            except Exception:
                pass
            self._log_fh = None
