"""Transactional SQLite task/current state + atomic Parquet bronze observation log.

Commit protocol for detail batches (proves write path before long runs):
1. Write rows to staging/<name>.parquet.tmp and fsync.
2. Atomically rename (.tmp -> bronze/parts/<name>.parquet).
3. In ONE SQLite IMMEDIATE transaction:
   - register bronze_parts(relpath, sha256, row_count, committed=1)
   - upsert thread_state / current_rows / row_history / quarantine with exact
     (bronze_relpath, row_index) locators
   - release leases and advance cursors/next refresh timestamps.
If the process crashes between (2) and (3), ``recover_orphans()`` moves unregistered
files out of bronze/parts into bronze/orphan_quarantine (never mixed into curated raw
dataset, never lost from disk for audit). If SQLite txn rolls back, registry insert
rolls back too, so committed locators always point at registered immutable files.

List pages commit discovered thread_state rows and stream cursor in ONE SQLite
transaction; crash before commit leaves cursor unchanged (idempotent refetch), crash
after commit resumes from committed cursor. tid PRIMARY KEY prevents duplicate state.
"""
from __future__ import annotations

import datetime as dt
import hashlib
import json
import os
import shutil
import sqlite3
import threading
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Iterable

SCHEMA_DDL = """
CREATE TABLE IF NOT EXISTS meta (k TEXT PRIMARY KEY, v TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS streams (
  query_fid TEXT PRIMARY KEY,
  name TEXT NOT NULL,
  scope TEXT NOT NULL,
  endpoint TEXT NOT NULL,
  position INTEGER NOT NULL DEFAULT 0,
  enabled INTEGER NOT NULL DEFAULT 1,
  priority INTEGER NOT NULL DEFAULT 10,
  backfill_cursor TEXT NOT NULL DEFAULT '',
  backfill_done INTEGER NOT NULL DEFAULT 0,
  backfill_pages INTEGER NOT NULL DEFAULT 0,
  backfill_items INTEGER NOT NULL DEFAULT 0,
  backfill_finished_at TEXT,
  inc_cursor TEXT NOT NULL DEFAULT '',
  inc_cutoff_ts INTEGER NOT NULL DEFAULT 0,
  inc_pages INTEGER NOT NULL DEFAULT 0,
  inc_done INTEGER NOT NULL DEFAULT 1,
  last_inc_finished_at TEXT,
  last_served_seq INTEGER NOT NULL DEFAULT 0,
  retry_count INTEGER NOT NULL DEFAULT 0,
  next_run_at TEXT NOT NULL DEFAULT '',
  last_error TEXT,
  updated_at TEXT
);
CREATE INDEX IF NOT EXISTS idx_streams_sched ON streams(enabled, last_served_seq);
CREATE TABLE IF NOT EXISTS thread_state (
  tid TEXT PRIMARY KEY,
  board_fid INTEGER,
  query_fid TEXT,
  type_id INTEGER,
  type_name TEXT,
  domain_id INTEGER,
  domain_name TEXT,
  state_info TEXT,
  create_dateline INTEGER,
  last_answer_time INTEGER,
  p_forum_names_json TEXT,
  forum_name TEXT,
  detail_status TEXT NOT NULL DEFAULT 'PENDING',
  reply_count INTEGER DEFAULT 0,
  version_signature TEXT,
  current_version INTEGER NOT NULL DEFAULT 0,
  first_collected_at TEXT,
  last_collected_at TEXT,
  next_refresh_at TEXT,
  next_attempt_at TEXT NOT NULL DEFAULT '',
  lease_until REAL NOT NULL DEFAULT 0,
  detail_retry INTEGER NOT NULL DEFAULT 0,
  last_error TEXT,
  last_list_seen_at TEXT
);
CREATE INDEX IF NOT EXISTS idx_ts_detail ON thread_state(detail_status, next_attempt_at, lease_until);
CREATE INDEX IF NOT EXISTS idx_ts_refresh ON thread_state(next_refresh_at) WHERE next_refresh_at IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_ts_create ON thread_state(create_dateline);
CREATE TABLE IF NOT EXISTS current_rows (
  tid TEXT PRIMARY KEY,
  version_no INTEGER NOT NULL,
  record_id TEXT,
  message_id TEXT,
  identity_key TEXT,
  content_hash TEXT,
  content_date_hash TEXT,
  norm_body_hash TEXT,
  post_date TEXT,
  reply_date TEXT,
  reporting_city_id TEXT,
  province TEXT,
  city TEXT,
  row_json TEXT NOT NULL,
  updated_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_cr_cd ON current_rows(content_date_hash);
CREATE INDEX IF NOT EXISTS idx_cr_nh ON current_rows(norm_body_hash);
CREATE INDEX IF NOT EXISTS idx_cr_pd ON current_rows(post_date);
CREATE TABLE IF NOT EXISTS row_history (
  tid TEXT NOT NULL,
  version_no INTEGER NOT NULL,
  collected_at TEXT NOT NULL,
  version_signature TEXT,
  bronze_relpath TEXT,
  bronze_row_index INTEGER,
  row_json TEXT NOT NULL,
  PRIMARY KEY (tid, version_no)
);
CREATE TABLE IF NOT EXISTS quarantine (
  qid INTEGER PRIMARY KEY AUTOINCREMENT,
  tid TEXT NOT NULL,
  reason_codes TEXT NOT NULL,
  masked_summary TEXT,
  created_at TEXT NOT NULL,
  batch_id TEXT,
  bronze_relpath TEXT,
  bronze_row_index INTEGER
);
CREATE TABLE IF NOT EXISTS bronze_parts (
  relpath TEXT PRIMARY KEY,
  sha256 TEXT NOT NULL,
  row_count INTEGER NOT NULL,
  kind TEXT NOT NULL DEFAULT 'detail',
  committed_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS runs (
  run_id TEXT PRIMARY KEY,
  started_at TEXT NOT NULL,
  ended_at TEXT,
  status TEXT NOT NULL,
  mode TEXT,
  stats_json TEXT
);
CREATE TABLE IF NOT EXISTS events (
  eid INTEGER PRIMARY KEY AUTOINCREMENT,
  at TEXT NOT NULL,
  kind TEXT NOT NULL,
  detail_json TEXT
);
"""


def utc_now_iso() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat()


def iso_plus(ts_iso: str, seconds: float) -> str:
    d = dt.datetime.fromisoformat(ts_iso)
    return (d + dt.timedelta(seconds=seconds)).isoformat()


class BronzeStore:
    """Atomic Parquet writer for whitelisted public bronze rows (chunked)."""

    def __init__(self, root: Path, batch_rows: int = 200):
        self.root = Path(root)
        self.parts_dir = self.root / "bronze" / "parts"
        self.staging_dir = self.root / "staging"
        self.orphan_dir = self.root / "bronze" / "orphan_quarantine"
        for d in (self.parts_dir, self.staging_dir, self.orphan_dir):
            d.mkdir(parents=True, exist_ok=True)
        self.batch_rows = batch_rows

    def write_part(self, rows: list[dict[str, Any]], kind: str = "detail", tag: str = "") -> tuple[str, str, list[int]]:
        """Write immutable parquet part atomically; return (relpath, sha256, row_indices).

        Does NOT register in SQLite; caller registers in the same DB txn as locator use.
        If caller DB txn fails, ``recover_orphans`` will quarantine the file.
        """
        import pyarrow as pa
        import pyarrow.parquet as pq

        if not rows:
            raise ValueError("refuse to write empty bronze part")
        digest_seed = hashlib.sha256(os.urandom(16) + f"{time_ns()}:{len(rows)}".encode()).hexdigest()[:16]
        stem = f"{kind}_{dt.datetime.now(dt.timezone.utc).strftime('%Y%m%dT%H%M%S')}_{tag}_{digest_seed}"
        tmp_path = self.staging_dir / f"{stem}.parquet.tmp"
        final_path = self.parts_dir / f"{stem}.parquet"
        # Normalize heterogeneous keys to explicit union of schema from all rows (strings/ints)
        keys: list[str] = []
        seen = set()
        for r in rows:
            for k in r.keys():
                if k not in seen:
                    seen.add(k)
                    keys.append(k)
        norm = []
        for r in rows:
            out = {}
            for k in keys:
                v = r.get(k)
                if isinstance(v, (dict, list)):
                    v = json.dumps(v, ensure_ascii=False, sort_keys=True)
                elif isinstance(v, bool):
                    v = int(v)
                elif v is not None and not isinstance(v, (str, int, float)):
                    v = str(v)
                out[k] = v
            norm.append(out)
        # Avoid pyarrow struct<null> issues: all non-None strings/numbers; cast to explicit types
        schema_fields = []
        for k in keys:
            vals = [r[k] for r in norm if r[k] is not None]
            if not vals:
                schema_fields.append(pa.field(k, pa.string()))
            elif all(isinstance(v, int) for v in vals):
                schema_fields.append(pa.field(k, pa.int64()))
            elif all(isinstance(v, (int, float)) for v in vals):
                schema_fields.append(pa.field(k, pa.float64()))
            else:
                for r in norm:
                    if r[k] is not None and not isinstance(r[k], str):
                        r[k] = str(r[k])
                schema_fields.append(pa.field(k, pa.string()))
        table = pa.Table.from_pylist(norm, schema=pa.schema(schema_fields))
        pq.write_table(table, tmp_path)
        with open(tmp_path, "r+b") as fh:
            os.fsync(fh.fileno())
        os.replace(tmp_path, final_path)
        if os.name != "nt":
            dfd = os.open(str(self.parts_dir), os.O_RDONLY)
            try:
                os.fsync(dfd)
            finally:
                os.close(dfd)
        sha = hashlib.sha256(final_path.read_bytes()).hexdigest()
        rel = final_path.relative_to(self.root).as_posix()
        return rel, sha, list(range(len(rows)))

    def recover_orphans(self, conn: sqlite3.Connection) -> dict[str, int]:
        """Quarantine unregistered parquet parts and remove stale .tmp staging files."""
        known = {r[0] for r in conn.execute("SELECT relpath FROM bronze_parts").fetchall()}
        quarantined = 0
        for p in sorted(self.parts_dir.glob("*.parquet")):
            rel = p.relative_to(self.root).as_posix()
            if rel not in known:
                shutil.move(str(p), str(self.orphan_dir / p.name))
                quarantined += 1
        removed_tmp = 0
        for t in sorted(self.staging_dir.glob("*.tmp")):
            t.unlink(missing_ok=True)
            removed_tmp += 1
        return {"orphan_parts_quarantined": quarantined, "staging_tmp_removed": removed_tmp}


def time_ns() -> int:
    return __import__("time").time_ns()


class StateStore:
    def __init__(self, db_path: Path):
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self.conn = sqlite3.connect(str(self.db_path), timeout=60.0, check_same_thread=False)
        self.conn.row_factory = sqlite3.Row
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute("PRAGMA synchronous=FULL")
        self.conn.execute("PRAGMA busy_timeout=60000")
        with self._lock:
            self.conn.executescript(SCHEMA_DDL)
            self.conn.commit()
            self.conn.execute("PRAGMA journal_mode=WAL")

    @contextmanager
    def transaction(self):
        with self._lock:
            try:
                self.conn.execute("BEGIN IMMEDIATE")
                yield self.conn
                self.conn.commit()
            except Exception:
                self.conn.rollback()
                raise

    def close(self) -> None:
        with self._lock:
            self.conn.close()

    def set_meta(self, k: str, v: Any) -> None:
        with self.transaction() as c:
            c.execute("INSERT INTO meta(k,v) VALUES(?,?) ON CONFLICT(k) DO UPDATE SET v=excluded.v",
                      (k, json.dumps(v, ensure_ascii=False) if not isinstance(v, str) else v))

    def get_meta(self, k: str, default: Any = None) -> Any:
        r = self.conn.execute("SELECT v FROM meta WHERE k=?", (k,)).fetchone()
        if not r:
            return default
        try:
            return json.loads(r["v"])
        except Exception:
            return r["v"]

    def log_event(self, kind: str, detail: dict[str, Any]) -> None:
        with self.transaction() as c:
            c.execute("INSERT INTO events(at,kind,detail_json) VALUES(?,?,?)",
                      (utc_now_iso(), kind, json.dumps(detail, ensure_ascii=False)))

    def seed_streams(self, seeds: dict[str, Any]) -> int:
        rows = list(seeds.get("local_streams") or []) + list(seeds.get("ministry_streams") or [])
        n = 0
        with self.transaction() as c:
            for s in rows:
                cur = c.execute(
                    "INSERT OR IGNORE INTO streams(query_fid,name,scope,endpoint,position,enabled,priority,updated_at)"
                    " VALUES(?,?,?,?,?,?,?,?)",
                    (str(s["query_fid"]), s["name"], s["scope"], s["endpoint"], int(s["position"]),
                     1 if s.get("enabled", True) else 0, int(s.get("priority", 10)), utc_now_iso()),
                )
                n += cur.rowcount
        return n

    # ---------------- list scheduling & atomic page commit ----------------

    def next_list_task(self, now_iso: str | None = None, now_ts: float | None = None,
                       incremental_overlap_seconds: int = 7 * 86400) -> dict[str, Any] | None:
        import time
        now_iso = now_iso or utc_now_iso()
        now_ts = time.time() if now_ts is None else now_ts
        with self.transaction() as c:
            r = c.execute(
                "SELECT * FROM streams WHERE enabled=1 AND (next_run_at='' OR next_run_at<=?) "
                "ORDER BY priority ASC, last_served_seq ASC, query_fid ASC LIMIT 1",
                (now_iso,),
            ).fetchone()
            if not r:
                return None
            qf = r["query_fid"]
            seq_row = c.execute("SELECT COALESCE(MAX(last_served_seq),0)+1 AS s FROM streams").fetchone()
            seq = int(seq_row["s"])
            if r["backfill_done"] == 0:
                mode = "backfill"
                last_item = r["backfill_cursor"]
                cutoff_ts = 0
            else:
                if r["inc_done"] == 1:
                    # starting a new incremental cycle from newest with fixed overlap cutoff
                    c.execute("UPDATE streams SET inc_done=0, inc_cursor='', inc_cutoff_ts=?, inc_pages=0, updated_at=? WHERE query_fid=?",
                              (int(now_ts - incremental_overlap_seconds), now_iso, qf))
                    mode = "incremental"
                    last_item = ""
                    cutoff_ts = int(now_ts - incremental_overlap_seconds)
                    pages_so_far = 0
                else:
                    mode = "incremental"
                    last_item = r["inc_cursor"]
                    cutoff_ts = int(r["inc_cutoff_ts"])
                    pages_so_far = int(r["inc_pages"])
            c.execute("UPDATE streams SET last_served_seq=?, updated_at=? WHERE query_fid=?", (seq, now_iso, qf))
            return {
                "query_fid": qf, "name": r["name"], "scope": r["scope"], "endpoint": r["endpoint"],
                "position": int(r["position"]), "mode": mode, "last_item": last_item or "",
                "cutoff_ts": cutoff_ts, "pages_so_far": int(r["backfill_pages"] if mode == "backfill" else r["inc_pages"]),
            }

    def commit_list_page(self, task: dict[str, Any], page: dict[str, Any], *,
                         now_iso: str | None = None, now_ts: float | None = None,
                         next_stream_delay_s: float = 3600.0,
                         max_incremental_pages_per_sweep: int = 80,
                         fail_before_commit: bool = False) -> dict[str, Any]:
        import time
        now_iso = now_iso or utc_now_iso()
        now_ts = time.time() if now_ts is None else now_ts
        qf = task["query_fid"]
        mode = task["mode"]
        items = [x for x in (page.get("items") or []) if x.get("tid")]
        raw_count = int(page.get("raw_count", len(items)))
        cursor_prev = task["last_item"]
        cursor_next = page.get("cursor_next")
        cursor_next_s = str(cursor_next) if cursor_next is not None else None
        finished_flag = False

        new_tids = 0
        refresh_hints = 0
        tids_on_page = []
        oldest_ts = None
        for it in items:
            ts = it.get("create_dateline")
            if ts is not None:
                ts = int(ts)
                oldest_ts = ts if oldest_ts is None else min(oldest_ts, ts)
            tids_on_page.append(str(it["tid"]))

        with self.transaction() as c:
            # lookup existing states in one query
            existing = {}
            if tids_on_page:
                marks = ",".join("?" for _ in tids_on_page)
                for er in c.execute(f"SELECT tid, last_answer_time, state_info, detail_status, next_refresh_at FROM thread_state WHERE tid IN ({marks})", tids_on_page).fetchall():
                    existing[er["tid"]] = dict(er)
            for it in items:
                tid = str(it["tid"])
                ex = existing.get(tid)
                pnames = json.dumps(it.get("p_forum_names") or [], ensure_ascii=False)
                if ex is None:
                    c.execute(
                        "INSERT INTO thread_state(tid,board_fid,query_fid,type_id,type_name,domain_id,domain_name,state_info,"
                        "create_dateline,last_answer_time,p_forum_names_json,forum_name,detail_status,next_attempt_at,last_list_seen_at)"
                        " VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                        (tid, it.get("leaf_fid"), qf, it.get("type_id"), it.get("type_name"), it.get("domain_id"),
                         it.get("domain_name"), it.get("state_info"), it.get("create_dateline"),
                         it.get("last_answer_time"), pnames, it.get("forum_name"), "PENDING", now_iso, now_iso),
                    )
                    new_tids += 1
                else:
                    lat_new = it.get("last_answer_time") or 0
                    lat_old = ex["last_answer_time"] or 0
                    reply_arrived = (ex["detail_status"] == "COLLECTED" and (
                        (lat_new and lat_old and int(lat_new) > int(lat_old)) or
                        (ex["state_info"] not in (None, "已办理") and it.get("state_info") == "已办理")
                    ))
                    c.execute(
                        "UPDATE thread_state SET last_list_seen_at=?, board_fid=COALESCE(?,board_fid), "
                        "state_info=COALESCE(?,state_info), last_answer_time=COALESCE(?,last_answer_time), "
                        "p_forum_names_json=CASE WHEN ?!='[]' THEN ? ELSE p_forum_names_json END"
                        " WHERE tid=?",
                        (now_iso, it.get("leaf_fid"), it.get("state_info"), it.get("last_answer_time"),
                         pnames, pnames, tid),
                    )
                    if reply_arrived:
                        c.execute("UPDATE thread_state SET next_refresh_at=CASE WHEN next_refresh_at IS NULL OR next_refresh_at>? THEN ? ELSE next_refresh_at END WHERE tid=?",
                                  (now_iso, now_iso, tid))
                        refresh_hints += 1

            short_or_empty = (len(items) == 0 or raw_count < 10)
            stalled = (not short_or_empty) and (cursor_next_s is None or cursor_next_s == cursor_prev)
            page_boundary = short_or_empty or stalled

            if mode == "backfill":
                finished = page_boundary
                finished_flag = finished
                c.execute(
                    "UPDATE streams SET backfill_cursor=?, backfill_done=?, backfill_pages=backfill_pages+1, "
                    "backfill_items=backfill_items+?, backfill_finished_at=CASE WHEN ?=1 THEN ? ELSE backfill_finished_at END, "
                    "retry_count=0, next_run_at=?, last_error=NULL, "
                    "inc_done=CASE WHEN ?=1 THEN 0 ELSE inc_done END, "
                    "inc_cursor=CASE WHEN ?=1 THEN '' ELSE inc_cursor END, "
                    "inc_cutoff_ts=CASE WHEN ?=1 THEN ? ELSE inc_cutoff_ts END WHERE query_fid=?",
                    (cursor_next_s if cursor_next_s is not None else cursor_prev, 1 if finished else 0,
                     new_tids, 1 if finished else 0, now_iso, now_iso, 1 if finished else 0,
                     1 if finished else 0, 1 if finished else 0, int(now_ts - 7 * 86400), qf),
                )
                reason = ("EMPTY_PAGE" if len(items) == 0 else "SHORT_PAGE_WINDOW_END" if short_or_empty else "CURSOR_STALLED") if finished else "CONTINUE"
            else:
                cutoff_ts = int(task.get("cutoff_ts") or 0)
                cutoff_reached = bool(oldest_ts is not None and cutoff_ts and oldest_ts < cutoff_ts)
                page_cap_hit = int(task.get("pages_so_far") or 0) + 1 >= max_incremental_pages_per_sweep
                finished = page_boundary or cutoff_reached
                finished_flag = finished
                keep_cursor = cursor_next_s if cursor_next_s is not None else cursor_prev
                # If page cap hit, preserve cursor so next visit continues exactly here.
                c.execute(
                    "UPDATE streams SET inc_cursor=CASE WHEN ?=1 THEN '' ELSE ? END, "
                    "inc_done=?, inc_pages=CASE WHEN ?=1 THEN 0 ELSE inc_pages+1 END, "
                    "last_inc_finished_at=CASE WHEN ?=1 THEN ? ELSE last_inc_finished_at END, "
                    "retry_count=0, next_run_at=?, last_error=NULL WHERE query_fid=?",
                    (1 if finished else 0, keep_cursor, 1 if finished else 0, 1 if finished else 0,
                     1 if finished else 0, now_iso,
                     iso_plus(now_iso, next_stream_delay_s) if finished else now_iso, qf),
                )
                reason = ("EMPTY_PAGE" if len(items) == 0 else "SHORT_PAGE_WINDOW_END" if short_or_empty else "CURSOR_STALLED" if stalled else "OVERLAP_CUTOFF_REACHED" if cutoff_reached else "PAGE_CAP_CONTINUE_NEXT_VISIT" if page_cap_hit else "CONTINUE")
            if fail_before_commit:
                raise RuntimeError("injected fault before commit")
        return {
            "mode": mode, "items": len(items), "new_tids": new_tids, "refresh_hints": refresh_hints,
            "finished_stream_pass": finished_flag,
            "stop_reason": reason, "oldest_ts": oldest_ts,
        }

    def record_list_error(self, query_fid: str, error: str, *, now_iso: str | None = None,
                          next_run_iso: str) -> None:
        now_iso = now_iso or utc_now_iso()
        with self.transaction() as c:
            c.execute("UPDATE streams SET retry_count=retry_count+1, last_error=?, next_run_at=?, updated_at=? WHERE query_fid=?",
                      (str(error)[:200], next_run_iso, now_iso, query_fid))

    # ---------------- detail / refresh claim & atomic commit ----------------

    def claim_details(self, limit: int, *, now_iso: str | None = None, now_ts: float | None = None,
                      lease_seconds: int = 600) -> list[dict[str, Any]]:
        import time
        now_iso = now_iso or utc_now_iso()
        now_ts = time.time() if now_ts is None else now_ts
        with self.transaction() as c:
            rows = c.execute(
                "SELECT * FROM thread_state WHERE detail_status IN ('PENDING','RETRY','FAILED_RETRYABLE') "
                "AND next_attempt_at<=? AND lease_until<? ORDER BY COALESCE(create_dateline,0) DESC, tid DESC LIMIT ?",
                (now_iso, now_ts, limit),
            ).fetchall()
            tids = [r["tid"] for r in rows]
            if tids:
                marks = ",".join("?" for _ in tids)
                c.execute(f"UPDATE thread_state SET lease_until=? WHERE tid IN ({marks})", (now_ts + lease_seconds, *tids))
            return [dict(r) for r in rows]

    def claim_refreshes(self, limit: int, *, now_iso: str | None = None, now_ts: float | None = None,
                       lease_seconds: int = 600) -> list[dict[str, Any]]:
        import time
        now_iso = now_iso or utc_now_iso()
        now_ts = time.time() if now_ts is None else now_ts
        with self.transaction() as c:
            rows = c.execute(
                "SELECT * FROM thread_state WHERE detail_status='COLLECTED' AND next_refresh_at IS NOT NULL "
                "AND next_refresh_at<=? AND lease_until<? ORDER BY next_refresh_at ASC LIMIT ?",
                (now_iso, now_ts, limit),
            ).fetchall()
            tids = [r["tid"] for r in rows]
            if tids:
                marks = ",".join("?" for _ in tids)
                c.execute(f"UPDATE thread_state SET lease_until=? WHERE tid IN ({marks})", (now_ts + lease_seconds, *tids))
            return [dict(r) for r in rows]

    def commit_detail_batch(self, items: list[dict[str, Any]], *, now_iso: str | None = None,
                            bronze_part: tuple[str, str] | None = None,
                            fail_before_commit: bool = False) -> dict[str, int]:
        """Atomically register optional bronze_part and commit all row transitions.

        Each item carries bronze_relpath + bronze_row_index matching rows order in the part.
        """
        now_iso = now_iso or utc_now_iso()
        counts = {"updated_current": 0, "new_versions": 0, "unchanged": 0, "quarantined": 0, "unavailable": 0}
        with self.transaction() as c:
            if bronze_part is not None:
                rel, sha = bronze_part
                self.register_bronze_part(c, rel, sha, len(items), "detail")
            for it in items:
                tid = str(it["tid"])
                part = it.get("bronze_relpath")
                idx = it.get("bronze_row_index")
                reasons = it.get("reasons") or []
                status = it.get("status")
                bronze_row = it.get("bronze_row")
                silver_row = it.get("silver_row")
                if status == "QUARANTINED" or reasons:
                    c.execute(
                        "INSERT INTO quarantine(tid,reason_codes,masked_summary,created_at,batch_id,bronze_relpath,bronze_row_index)"
                        " VALUES(?,?,?,?,?,?,?)",
                        (tid, json.dumps(reasons, ensure_ascii=False),
                         json.dumps({"province": silver_row.get("province") if silver_row else None, "content_len": len(bronze_row.get("content") or "") if bronze_row else 0}, ensure_ascii=False),
                         now_iso, (silver_row or bronze_row or {}).get("batch_id"), part, idx),
                    )
                    c.execute(
                        "UPDATE thread_state SET detail_status='QUARANTINED', last_collected_at=?, next_attempt_at=?, lease_until=0, last_error=? WHERE tid=?",
                        (now_iso, it.get("next_attempt_iso") or "", ",".join(reasons)[:120], tid),
                    )
                    counts["quarantined"] += 1
                    continue
                if status == "UNAVAILABLE" or silver_row is None:
                    c.execute(
                        "UPDATE thread_state SET detail_status='UNAVAILABLE', last_collected_at=?, next_refresh_at=?, next_attempt_at='', lease_until=0, last_error=? WHERE tid=?",
                        (now_iso, it.get("next_refresh_iso"), str(it.get("error_code") or "UNAVAILABLE")[:120], tid),
                    )
                    counts["unavailable"] += 1
                    continue

                sig = it["version_signature"]
                cur = c.execute("SELECT current_version, version_signature FROM thread_state WHERE tid=?", (tid,)).fetchone()
                old_ver = int(cur["current_version"] or 0) if cur else 0
                old_sig = cur["version_signature"] if cur else None
                reply_count = int(silver_row.get("reply_count") or 0)
                if old_ver == 0 or sig != old_sig:
                    new_ver = old_ver + 1
                    silver_row = dict(silver_row)
                    silver_row["version_no"] = new_ver
                    silver_row["source_file_locator"] = f"{part}#{idx}" if part is not None else None
                    c.execute(
                        "INSERT INTO current_rows(tid,version_no,record_id,message_id,identity_key,content_hash,content_date_hash,"
                        "norm_body_hash,post_date,reply_date,reporting_city_id,province,city,row_json,updated_at)"
                        " VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT(tid) DO UPDATE SET"
                        " version_no=excluded.version_no, content_hash=excluded.content_hash, content_date_hash=excluded.content_date_hash,"
                        " norm_body_hash=excluded.norm_body_hash, post_date=excluded.post_date, reply_date=excluded.reply_date,"
                        " reporting_city_id=excluded.reporting_city_id, province=excluded.province, city=excluded.city,"
                        " row_json=excluded.row_json, updated_at=excluded.updated_at",
                        (tid, new_ver, silver_row.get("record_id"), silver_row.get("message_id"), silver_row.get("identity_key"),
                         silver_row.get("content_hash"), silver_row.get("content_date_hash"), silver_row.get("norm_body_hash"),
                         silver_row.get("post_date"), silver_row.get("reply_date"), silver_row.get("reporting_city_id"),
                         silver_row.get("province"), silver_row.get("city"), json.dumps(silver_row, ensure_ascii=False), now_iso),
                    )
                    c.execute(
                        "INSERT INTO row_history(tid,version_no,collected_at,version_signature,bronze_relpath,bronze_row_index,row_json)"
                        " VALUES(?,?,?,?,?,?,?)",
                        (tid, new_ver, now_iso, sig, part, idx, json.dumps(silver_row, ensure_ascii=False)),
                    )
                    c.execute(
                        "UPDATE thread_state SET detail_status='COLLECTED', reply_count=?, version_signature=?, current_version=?,"
                        " first_collected_at=COALESCE(first_collected_at,?), last_collected_at=?, next_refresh_at=?, next_attempt_at='',"
                        " lease_until=0, detail_retry=0, last_error=NULL WHERE tid=?",
                        (reply_count, sig, new_ver, now_iso, now_iso, it.get("next_refresh_iso"), tid),
                    )
                    counts["new_versions"] += 1
                    counts["updated_current"] += 1
                else:
                    c.execute(
                        "UPDATE thread_state SET detail_status='COLLECTED', reply_count=?, last_collected_at=?, next_refresh_at=?,"
                        " next_attempt_at='', lease_until=0, detail_retry=0, last_error=NULL WHERE tid=?",
                        (reply_count, now_iso, it.get("next_refresh_iso"), tid),
                    )
                    counts["unchanged"] += 1
            if fail_before_commit:
                raise RuntimeError("injected fault before detail commit")
        return counts

    def register_bronze_part(self, conn: sqlite3.Connection, rel: str, sha: str, row_count: int, kind: str = "detail") -> None:
        conn.execute(
            "INSERT OR IGNORE INTO bronze_parts(relpath,sha256,row_count,kind,committed_at) VALUES(?,?,?,?,?)",
            (rel, sha, row_count, kind, utc_now_iso()),
        )

    def release_leases(self, tids: list[str]) -> None:
        if not tids:
            return
        marks = ",".join("?" for _ in tids)
        with self.transaction() as c:
            c.execute(f"UPDATE thread_state SET lease_until=0 WHERE tid IN ({marks})", tuple(str(t) for t in tids))

    def record_detail_error(self, tids: list[str], error: str, *,
                           now_iso: str | None = None, base_delay_s: float = 60.0,
                           daily_delay_s: float = 86400.0, max_retries: int = 5) -> None:
        """Per-row exponential backoff up to max_retries, then FAILED_RETRYABLE daily retry."""
        if not tids:
            return
        now_iso = now_iso or utc_now_iso()
        with self.transaction() as c:
            for tid in tids:
                r = c.execute("SELECT detail_retry FROM thread_state WHERE tid=?", (str(tid),)).fetchone()
                if not r:
                    continue
                retries = int(r["detail_retry"] or 0) + 1
                if retries >= max_retries:
                    c.execute(
                        "UPDATE thread_state SET detail_status='FAILED_RETRYABLE', detail_retry=?, lease_until=0, last_error=?, next_attempt_at=? WHERE tid=?",
                        (retries, str(error)[:120], iso_plus(now_iso, daily_delay_s), str(tid)),
                    )
                else:
                    delay = base_delay_s * (2 ** min(retries - 1, 4))
                    c.execute(
                        "UPDATE thread_state SET detail_status='RETRY', detail_retry=?, lease_until=0, last_error=?, next_attempt_at=? WHERE tid=?",
                        (retries, str(error)[:120], iso_plus(now_iso, delay), str(tid)),
                    )

    def counts_summary(self) -> dict[str, Any]:
        c = self.conn
        streams = {}
        for r in c.execute("SELECT backfill_done, COUNT(*) n FROM streams WHERE enabled=1 GROUP BY backfill_done"):
            streams[f"streams_backfill_done_{r[0]}"] = int(r[1])
        ts = {r[0]: int(r[1]) for r in c.execute("SELECT detail_status, COUNT(*) FROM thread_state GROUP BY detail_status")}
        q = c.execute("SELECT COUNT(*) FROM quarantine").fetchone()[0]
        cr = c.execute("SELECT COUNT(*) FROM current_rows").fetchone()[0]
        parts = c.execute("SELECT COUNT(*), COALESCE(SUM(row_count),0) FROM bronze_parts").fetchone()
        return {
            "streams_backfill_done": streams.get("streams_backfill_done_1", 0),
            "streams_backfill_pending": streams.get("streams_backfill_done_0", 0),
            "thread_state_by_status": ts,
            "thread_state_total_unique_tids": sum(ts.values()),
            "current_rows_total": int(cr),
            "quarantine_log_entries": int(q),
            "bronze_parts_registered": int(parts[0]),
            "bronze_observation_rows": int(parts[1]),
        }
