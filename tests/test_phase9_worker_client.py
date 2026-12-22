from __future__ import annotations

import json
import time
from pathlib import Path

import pytest

from collection.phase9.worker_client import BrowserWorker


def test_broken_js_fails_fast_without_recursion(tmp_path):
    bad = tmp_path / "bad.cjs"
    bad.write_text("this is not valid javascript !!! {{{", encoding="utf-8")
    w = BrowserWorker(worker_script=bad, log_dir=tmp_path / "logs", call_timeout_s=5.0)
    t0 = time.time()
    with pytest.raises(RuntimeError):
        w.init()
    dt = time.time() - t0
    assert dt < 10.0, f"broken worker init took too long ({dt:.2f}s) — recursion risk"


def test_echo_worker_rpc_and_crash_recovery(tmp_path):
    script = tmp_path / "echo.cjs"
    script.write_text(
        """
const readline = require('readline');
const rl = readline.createInterface({input: process.stdin, terminal: false});
let n = 0;
rl.on('line', l => {
  const m = JSON.parse(l);
  n++;
  if (m.cmd === 'die') { process.exit(1); }
  const out = { id: m.id, ok: true, echoed: m.value || null, n };
  process.stdout.write(JSON.stringify(out) + '\\n');
  if (m.cmd === 'close') { rl.close(); process.exit(0); }
});
""",
        encoding="utf-8",
    )
    w = BrowserWorker(worker_script=script, log_dir=tmp_path / "logs", call_timeout_s=5.0)
    try:
        r = w.init()
        assert r["ok"]
        r2 = w.call("test", value="hello")
        assert r2["ok"] and r2["echoed"] == "hello"
        # Crash command -> process exits -> call raises bounded error (and may attempt one recovery init on echo script)
        with pytest.raises(RuntimeError):
            w.call("die")
        # After crash, worker_client restored process once via init; ping still works if alive
        w.init()
        r3 = w.call("test", value="after")
        assert r3["ok"] and r3["echoed"] == "after"
    finally:
        w.close()
