from __future__ import annotations

import json
import time
from pathlib import Path

import pytest

from collection.phase9.worker_client import BrowserWorker, GlobalRateLimiter


def test_global_rate_limiter_hard_floor_and_config(monkeypatch):
    # Direct construction with low interval must clamp to >=10s hard floor (not just engine-level clamp)
    rl_low = GlobalRateLimiter(2.2, 0.8)
    assert rl_low.min_interval_s >= 10.0
    assert rl_low.jitter_s >= 0.0

    # Positive timing test with deterministic clock: consecutive acquire() spacing never below 10s
    rl = GlobalRateLimiter(10.0, 0.0)
    fake_now = [1000.0]
    slept = []

    def fake_sleep(s):
        slept.append(s)
        fake_now[0] += s

    monkeypatch.setattr("collection.phase9.worker_client.time.monotonic", lambda: fake_now[0])
    monkeypatch.setattr("collection.phase9.worker_client.time.sleep", fake_sleep)
    starts = []
    for _ in range(4):
        starts.append(rl.acquire())
    gaps = [starts[i + 1] - starts[i] for i in range(len(starts) - 1)]
    assert all(g >= 10.0 - 1e-9 for g in gaps), gaps

    cfg_path = Path(__file__).resolve().parents[1] / "configs" / "collection_phase9" / "people_cn_phase9.json"
    cfg = json.loads(cfg_path.read_text(encoding="utf-8"))
    assert float(cfg["rate_limit"]["min_interval_s"]) >= 10.0
    assert float(cfg["rate_limit"]["jitter_s"]) >= 0.0
    assert int(cfg["workers"]["count"]) == 1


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
