# -*- coding: utf-8 -*-
"""Offline tests for multi-worker collector concurrency: atomic claim, shard partition, per-host slot reservation. ZERO network."""
import json
import multiprocessing as mp
import os
import sqlite3
import sys
import tempfile
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
if str(HERE) not in sys.path:
    sys.path.insert(0, str(HERE))

import official_global_collector_lab as GC  # noqa: E402


def _make_test_db(db_path: str, n_tasks: int = 120):
    con = sqlite3.connect(db_path, timeout=60)
    con.execute("PRAGMA journal_mode=WAL")
    con.execute("PRAGMA busy_timeout=60000")
    con.executescript(
        """
        CREATE TABLE queue (
            url TEXT PRIMARY KEY, kind TEXT, depth INTEGER DEFAULT 0, priority REAL DEFAULT 725,
            status TEXT DEFAULT 'PENDING', added_at TEXT, msg_source_key TEXT, req_url TEXT,
            msg_extra TEXT, method TEXT, body_form TEXT, body_is_json INTEGER DEFAULT 0,
            referer TEXT, attempts INTEGER DEFAULT 0, fetched_at TEXT, note TEXT
        );
        CREATE TABLE p94_band_members(queue_url TEXT PRIMARY KEY, band_no INTEGER, category TEXT, assigned_epoch REAL);
        CREATE TABLE meta(k TEXT PRIMARY KEY, v TEXT);
        CREATE TABLE msg_source_cfg(source_key TEXT PRIMARY KEY, status TEXT, config_json TEXT);
        """
    )
    for i in range(n_tasks):
        u = f"https://host{i % 30}.gov.cn/d/{i}"
        con.execute("INSERT INTO queue(url,kind,priority,status,added_at,msg_source_key,req_url) VALUES (?,?,?,?,?,?,?)",
                    (u, "msg_detail", 725.0, "PENDING", f"{i:06d}", f"sk{i % 10}", u))
        con.execute("INSERT INTO p94_band_members VALUES (?,145,'prio_2026_detail',1.0)", (u,))
    con.execute("INSERT INTO msg_source_cfg VALUES ('sk0','PAGINATING','{}')")
    for i in range(1, 10):
        con.execute("INSERT INTO msg_source_cfg VALUES (?,?,?)", (f"sk{i}", "PAGINATING", "{}"))
    con.commit()
    con.close()


def _worker_run_loop(db_path, out_list, max_iters=60):
    # Ensure worker skips blanket reset
    gc_obj = GC.GlobalCollector.__new__(GC.GlobalCollector)
    os.environ["P10_MULTI_WORKER"] = "1"
    os.environ.pop("P10_SHARD_COUNT", None)
    db = GC.StateDB(Path(db_path))
    gc_obj.db = db
    gc_obj.multi_worker = True
    gc_obj.shard_count = 1
    gc_obj.shard_idx = 0
    gc_obj.https_hosts = set()
    gc_obj.done_canon_urls = set()
    gc_obj._last_claim_url = None

    class FakeExt:
        def run_task(self, gc, row):
            u = row["url"]
            time.sleep(0.01)
            out_list.append(u)
            gc.db.con.execute("UPDATE queue SET status='DONE_MSG_DETAIL' WHERE url=?", (u,))
            gc.db.con.commit()
            return True

    gc_obj.msg_ext = FakeExt()
    for _ in range(max_iters):
        has = gc_obj.process_one()
        if not has:
            break
    db.con.close()


def test_multi_worker_atomic_claim_zero_duplicate_and_no_running_reset():
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as td:
        db_p = str(Path(td) / "crawl_state.sqlite")
        _make_test_db(db_p, n_tasks=120)

        # Insert a fake live RUNNING row from "another" worker and verify StateDB under P10_MULTI_WORKER=1 preserves it
        con = sqlite3.connect(db_p)
        con.execute("UPDATE queue SET status='RUNNING' WHERE url='https://host0.gov.cn/d/0'")
        con.commit()
        con.close()
        os.environ["P10_MULTI_WORKER"] = "1"
        sdb2 = GC.StateDB(Path(db_p))
        st_after = sdb2.con.execute("SELECT status FROM queue WHERE url='https://host0.gov.cn/d/0'").fetchone()[0]
        sdb2.con.close()
        assert st_after == "RUNNING", f"multi-worker StateDB must NOT reset peer RUNNING rows, got {st_after}"
        # reset that row back to PENDING for main contention test
        con = sqlite3.connect(db_p)
        con.execute("UPDATE queue SET status='PENDING' WHERE status='RUNNING'")
        con.commit()
        con.close()

        # Also verify legacy mode still resets orphaned RUNNING on open
        con = sqlite3.connect(db_p)
        con.execute("UPDATE queue SET status='RUNNING' WHERE url='https://host1.gov.cn/d/1'")
        con.commit()
        con.close()
        os.environ["P10_MULTI_WORKER"] = "0"
        sdb_legacy = GC.StateDB(Path(db_p))
        st_leg = sdb_legacy.con.execute("SELECT status FROM queue WHERE url='https://host1.gov.cn/d/1'").fetchone()[0]
        sdb_legacy.con.close()
        assert st_leg == "PENDING", "legacy single-worker StateDB must still reset orphan RUNNING"
        os.environ["P10_MULTI_WORKER"] = "1"

        ctx = mp.get_context("fork")
        out_list = ctx.Manager().list()
        procs = [ctx.Process(target=_worker_run_loop, args=(db_p, out_list, 40)) for _ in range(8)]
        for p in procs:
            p.start()
        for p in procs:
            p.join(timeout=90)
        assert all(p.exitcode == 0 for p in procs), [p.exitcode for p in procs]

        got = list(out_list)
        assert len(got) == len(set(got)), f"duplicate URLs claimed across concurrent workers! unique={len(set(got))} total={len(got)}"
        assert len(got) >= 100, f"expected nearly all 120 tasks processed, got {len(got)}"
        con = sqlite3.connect(db_p)
        n_done = con.execute("SELECT COUNT(*) FROM queue WHERE status='DONE_MSG_DETAIL'").fetchone()[0]
        con.close()
        assert n_done == len(got), (n_done, len(got))


def _host_rate_worker(pol_path, host, n_times, out_q, wid):
    GC.CONC_POLICY_PATH = str(pol_path)
    GC._CONC_POLICY_CACHE["val"] = None
    GC._CONC_POLICY_CACHE["checked_at"] = 0.0
    os.environ["P10_MULTI_WORKER"] = "1"
    sdb = GC.StateDB(Path(os.environ["P10_TEST_DBPATH"]))
    gc_obj = GC.GlobalCollector.__new__(GC.GlobalCollector)
    gc_obj.db = sdb
    gc_obj.multi_worker = True
    gc_obj.min_interval_s = 0.05
    gc_obj.last_wire_wall = None
    gc_obj.last_wire_mono = None
    gc_obj.stop_file = Path("/tmp/nonexistent_stop_file_12345")
    gc_obj._sleep_interruptible = lambda s: (time.sleep(max(0.0, s)) or True)
    for _ in range(n_times):
        ok = gc_obj._enforce_global_rate(False, f"https://{host}/p")
        out_q.put((wid, host, time.time(), bool(ok)))
    sdb.con.close()


def test_per_host_reservation_spaces_same_host_but_parallelizes_distinct_hosts():
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as td:
        db_p = str(Path(td) / "crawl_state.sqlite")
        _make_test_db(db_p, n_tasks=5)
        pol_p = Path(td) / "conc_policy.json"
        pol_p.write_text(json.dumps({"min_interval_s": 0.05, "per_host_min_gap_s": 0.8}), encoding="utf-8")
        os.environ["P10_TEST_DBPATH"] = db_p
        ctx = mp.get_context("fork")

        # 4 workers x 2 requests on SAME host -> 8 requests spaced >=0.8s -> total elapsed must be >= 5.0s and pairwise gaps >=0.75s
        q1 = ctx.Queue()
        procs = [ctx.Process(target=_host_rate_worker, args=(str(pol_p), "samehost.gov.cn", 2, q1, i)) for i in range(4)]
        t0 = time.time()
        for p in procs:
            p.start()
        for p in procs:
            p.join(timeout=60)
        dt_same = time.time() - t0
        evs = [q1.get() for _ in range(8)]
        assert all(e[3] for e in evs)
        ts = sorted(e[2] for e in evs)
        gaps = [ts[i + 1] - ts[i] for i in range(len(ts) - 1)]
        assert min(gaps) >= 0.75, f"same-host gaps violated per-host gap: {gaps}"
        assert dt_same >= 5.0, f"8 same-host reservations finished too fast ({dt_same:.2f}s < 5.0s) -> host lock broken"

        # 4 workers x 1 request each on 4 DIFFERENT hosts -> should run in parallel (<1.2s total, not 4*0.8=3.2s)
        q2 = ctx.Queue()
        hosts4 = ["a.gov.cn", "b.gov.cn", "c.gov.cn", "d.gov.cn"]
        procs2 = [ctx.Process(target=_host_rate_worker, args=(str(pol_p), h, 1, q2, i)) for i, h in enumerate(hosts4)]
        t1 = time.time()
        for p in procs2:
            p.start()
        for p in procs2:
            p.join(timeout=30)
        dt_diff = time.time() - t1
        evs2 = [q2.get() for _ in range(4)]
        assert all(e[3] for e in evs2)
        assert dt_diff < 2.5, f"different hosts did not parallelize (elapsed {dt_diff:.2f}s for 4 distinct hosts)"


def test_shard_next_task_row_partitions_disjointly():
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as td:
        db_p = str(Path(td) / "crawl_state.sqlite")
        _make_test_db(db_p, n_tasks=300)
        db = GC.StateDB(Path(db_p))
        seen = {}
        for si in range(4):
            fake = type("FakeGC", (), {})()
            fake.db = db
            fake.shard_count = 4
            fake.shard_idx = si
            fake._sched_turn = 0
            fake._band_last_picked = {}
            fake._recent_pick_hosts = []
            fake._recent_pick_srcs = []
            fake.https_hosts = set()
            # run 40 picks per shard to collect candidates from _next_task_row without executing
            picked_u = []
            orig_choose = GC.choose_band_index
            for _ in range(40):
                row = GC.GlobalCollector._next_task_row(fake)
                if row is not None:
                    u_row = row["url"]
                    picked_u.append(u_row)
                    db.con.execute("UPDATE queue SET status='MARKED_IN_TEST' WHERE url=?", (u_row,))
                    db.con.commit()
            for u in picked_u:
                assert u not in seen, f"URL {u} appeared in two different shards {seen[u]} and {si}"
                seen[u] = si
        db.con.close()
