# -*- coding: utf-8 -*-
"""Tests for orchestrator claim_token ownership, stale outcome rejection, formal state machine & yield throttling.

Runs on Linux (requires fcntl for orchestrator module import). On Windows pytest skips cleanly; also runs as plain script on Linux.
"""
from __future__ import annotations

import importlib.util
import json
import time
from pathlib import Path

import pytest

ORCH_MODULE_PATH = "/root/autodl-tmp/p10_offline_work/p10_autonomous_orchestrator.py"


def _load_mod(tmp_path, monkeypatch):
    pytest.importorskip("fcntl")
    spec = importlib.util.spec_from_file_location("orch_under_test_states", ORCH_MODULE_PATH)
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    monkeypatch.setattr(m, "DEFAULT_STATE_DIR", tmp_path / "state")
    c = m.open_db(m.DEFAULT_STATE_DIR)
    m.init_db(c)
    c.close()
    return m


def test_claim_token_stale_rejection_and_idempotent_replay(tmp_path, monkeypatch):
    m = _load_mod(tmp_path, monkeypatch)
    conn = m.open_db(m.DEFAULT_STATE_DIR)
    tid, _ = m.enqueue_task(conn, "TENCENT_PUBLISH_CLOSURE_VERIFY", "tok_test_v1", {}, priority=15)
    conn.close()
    c1 = m.bridge_claim(1111)
    tok1 = c1["claim_token"]
    c = m.open_db(m.DEFAULT_STATE_DIR)
    c.execute("UPDATE tasks SET lease_until_epoch=? WHERE task_id=?", (time.time() - 10, tid))
    c.commit(); c.close()
    assert m.bridge_claim(2222) is None  # 5s anti-storm backoff after lease expiry
    time.sleep(5.3)
    c2 = m.bridge_claim(2222)
    assert c2 and c2["attempts"] == 2 and c2["claim_token"] != tok1
    tok2 = c2["claim_token"]

    assert m.bridge_lease(tid, tok1)["stale"] is True
    c = m.open_db(m.DEFAULT_STATE_DIR)
    r_old = m.apply_bridge_outcome(c, tid, tok1, "SUCCEEDED", True, {"pg_increment_matches_8082": True, "containers_baseline_ok": True}, None, None)
    st_row = c.execute("SELECT state, attempts FROM tasks WHERE task_id=?", (tid,)).fetchone()
    c.close()
    assert r_old["accepted"] is False and r_old.get("stale_rejected") is True and st_row[0] == "RUNNING" and st_row[1] == 2

    c = m.open_db(m.DEFAULT_STATE_DIR)
    r_ok = m.apply_bridge_outcome(c, tid, tok2, "SUCCEEDED", True, {"pg_increment_matches_8082": True, "containers_baseline_ok": True}, None, None)
    r_dup = m.apply_bridge_outcome(c, tid, tok2, "SUCCEEDED", True, {"pg_increment_matches_8082": True, "containers_baseline_ok": True}, None, None)
    c.close()
    assert r_ok["state"] == "SUCCEEDED" and r_dup.get("idempotent_replay") is True


def test_formal_build_and_approval_event_separation(tmp_path, monkeypatch):
    m = _load_mod(tmp_path, monkeypatch)
    conn = m.open_db(m.DEFAULT_STATE_DIR)
    btid, _ = m.enqueue_task(conn, "MILESTONE_1230_FORMAL_REPORT_BUILD", "build_v1", {}, priority=10)
    btok = "a" * 32
    conn.execute("UPDATE tasks SET state='RUNNING', claim_token=? WHERE task_id=?", (btok, btid))
    conn.commit()
    r = m.apply_bridge_outcome(conn, btid, btok, "SUCCEEDED", True, {"all_acceptance_gates_pass": True, "promotion_attempted": False, "promotion_performed": False}, "p", None)
    st = conn.execute("SELECT state FROM tasks WHERE task_id=?", (btid,)).fetchone()[0]
    conn.close()
    assert r["state"] == "WAITING_APPROVAL" and st == "WAITING_APPROVAL"

    # Invalid signal rejected; never auto-created approval
    bad = m.handle_approval_signal(json.dumps({"approved": True, "approver": "", "approved_staging_manifest_sha256": "a"*64, "expected_target_tree_sha256": "b"*64}).encode())
    assert bad.get("ok") is False

    gb = json.dumps({"approved": True, "approver": "test_reviewer", "approved_staging_manifest_sha256": "a"*64, "expected_target_tree_sha256": "b"*64}).encode()
    s1 = m.handle_approval_signal(gb)
    s2 = m.handle_approval_signal(gb)
    assert s1.get("ok") is True and s2.get("already_signaled") is True
    ec = m.bridge_claim(5555)
    assert ec and ec["task_id"] == s1["task_id"] and ec["priority"] == 5
    c = m.open_db(m.DEFAULT_STATE_DIR)
    rp = m.apply_bridge_outcome(c, ec["task_id"], ec["claim_token"], "SUCCEEDED", True,
                                {"promotion_performed": True, "promotion_executed_via_unified_module": True, "post_swap_acceptance_all_pass": True}, "out", None)
    br = c.execute("SELECT state, result_summary_json FROM tasks WHERE task_id=?", (btid,)).fetchone()
    c.close()
    assert rp["state"] == "SUCCEEDED" and br[0] == "SUCCEEDED" and json.loads(br[1]).get("formal_delivery_state") == "PROMOTED_VERIFIED"


def test_zero_yield_throttle_multipliers(tmp_path, monkeypatch):
    m = _load_mod(tmp_path, monkeypatch)
    c = m.open_db(m.DEFAULT_STATE_DIR)
    for i in range(3):
        c.execute("INSERT INTO yield_log VALUES(?,?,?,?,0,1)", (f"z{i}", "T", 100 + i, "m"))
    c.commit()
    assert m.zero_yield_streak_and_mult(c, "T") == (3, 4)
    c.execute("INSERT INTO yield_log VALUES(?,?,?,?,7,1)", ("pos", "T", 200, "m"))
    c.commit()
    assert m.zero_yield_streak_and_mult(c, "T") == (0, 1)
    c.close()


if __name__ == "__main__":
    import tempfile, shutil
    class _MP:
        def __init__(self): self._saved = []
        def setattr(self, obj, name, val):
            self._saved.append((obj, name, getattr(obj, name)))
            setattr(obj, name, val)
        def undo(self):
            for o, n, v in reversed(self._saved): setattr(o, n, v)
            self._saved.clear()
    for fn in (test_claim_token_stale_rejection_and_idempotent_replay, test_formal_build_and_approval_event_separation, test_zero_yield_throttle_multipliers):
        td = Path(tempfile.mkdtemp())
        mp = _MP()
        try:
            fn(td, mp)
            print("PASS", fn.__name__)
        finally:
            mp.undo()
            shutil.rmtree(td, ignore_errors=True)
    print("ALL_ORCH_STATE_SCRIPT_TESTS_PASS")
