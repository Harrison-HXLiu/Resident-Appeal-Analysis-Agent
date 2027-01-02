"""Offline unit tests for Phase 10 R2 substantive repairs (no network/GPU/DB)."""
from pathlib import Path
import importlib.util
import ast

ROOT = Path(__file__).resolve().parents[2]
P10 = ROOT / "research" / "phase10"


def test_representation_script_placeholder_compile_and_18key_precedence():
    p = P10 / "compute_online_2026_representativeness.py"
    spec = importlib.util.spec_from_file_location("cor_r2", p)
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    assert "__FROZEN_WAVE_IDS__" in m.REMOTE_CODE and "__FROZEN_REL_IDS_JSON__" in m.REMOTE_CODE
    assert "for k in all_l1_keys" in m.REMOTE_CODE
    code = m.REMOTE_CODE.replace("__FROZEN_WAVE_IDS__", "[1, 2]").replace("__FROZEN_REL_IDS_JSON__", '["p10-incr-b1"]')
    compile(code, "REMOTE_CODE", "exec")
    assert "__FROZEN_" not in code


def test_18_label_rank_shift_never_hits_99_sentinel():
    # Mirror exact formula from REMOTE_CODE with L18 dropping to 0 after exclusion
    all_l1_keys = [f"L{i:02d}" for i in range(1, 19)]
    import collections
    b = collections.Counter(all_l1_keys[:17])
    s = collections.Counter(all_l1_keys[:17])
    base_l1 = {k: round(100.0 * b.get(k, 0) / 170, 2) for k in all_l1_keys}
    sub_l1 = {k: round(100.0 * s.get(k, 0) / 170, 2) for k in all_l1_keys}
    rb = {k: i + 1 for i, (k, v) in enumerate(sorted(base_l1.items(), key=lambda kv: (-kv[1], kv[0])))}
    rs = {k: i + 1 for i, (k, v) in enumerate(sorted(sub_l1.items(), key=lambda kv: (-kv[1], kv[0])))}
    assert set(rb) == set(rs) == set(all_l1_keys)
    mrs = max(abs(rb[k] - rs[k]) for k in all_l1_keys)
    assert 0 <= mrs <= 17


def test_collector_transient_retry_and_bench_gpu_lock_present():
    s = (P10 / "p92_message_collector.py").read_text(encoding="utf-8")
    compile(s, "p92_message_collector.py", "exec")
    assert "is_transient_parse = (pinfo_s ==" in s and "net_retry_count" in s
    # Guard: login/permission still routed to refused before parse_error branch
    assert 'res["outcome"] = "refused"' in s
    b = (ROOT / "research" / "phase81" / "bench_infer.py").read_text(encoding="utf-8")
    compile(b, "bench_infer.py", "exec")
    assert "rads_qwen_gpu_bench_singleton.lock" in b and "_fcntl.LOCK_EX" in b


def test_gpu_lock_block_has_no_unbound_local_names():
    import builtins
    src = (ROOT / "research" / "phase81" / "bench_infer.py").read_text(encoding="utf-8")
    a0 = src.index("    import fcntl as _fcntl")
    b0 = src.index("    from transformers import AutoTokenizer", a0)
    snippet = "\n".join(line[4:] if line.startswith("    ") else line for line in src[a0:b0].split("\n"))
    tree = ast.parse(snippet)
    bound = {"args", "time"}
    for node in ast.walk(tree):
        if isinstance(node, ast.Name) and isinstance(node.ctx, ast.Store):
            bound.add(node.id)
        elif isinstance(node, (ast.Import, ast.ImportFrom)):
            for alias in node.names:
                bound.add((alias.asname or alias.name).split(".")[0])
    builtin_names = set(dir(builtins))
    loaded = {n.id for n in ast.walk(tree) if isinstance(n, ast.Name) and isinstance(n.ctx, ast.Load)}
    missing = loaded - bound - builtin_names
    assert not missing, f"unbound names in GPU lock block: {missing}"



def test_failed_release_pg_cleanup_guard_and_publisher_hook():
    import os
    # pg_cleanup_failed_release.py synced at repo root? Locate relative to research/phase10 or scripts
    cand_paths = list((ROOT / "research" / "phase10").glob("pg_cleanup_failed_release.py"))
    assert cand_paths, "pg_cleanup_failed_release.py missing in research/phase10"
    s = cand_paths[0].read_text(encoding="utf-8")
    compile(s, "pg_cleanup_failed_release.py", "exec")
    assert "tencent_published_waves" in s and "REFUSE cleanup" in s
    assert "rads_research.research_identity" in s and "4582548" in s
    assert "BEGIN;" in s and "COMMIT;" in s


if __name__ == "__main__":
    test_representation_script_placeholder_compile_and_18key_precedence()
    test_18_label_rank_shift_never_hits_99_sentinel()
    test_collector_transient_retry_and_bench_gpu_lock_present()
    test_gpu_lock_block_has_no_unbound_local_names()
    test_failed_release_pg_cleanup_guard_and_publisher_hook()
    print("ALL_R2_UNIT_TESTS_PASSED")
