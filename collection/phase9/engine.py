"""Phase 9.0 People.cn sequential page-navigation collection engine.

Design invariants (proven before long runs):
- Single instance lock per runtime dir (acquired before SQLite open/lease reset).
- At most ONE browser worker by default, sequential RPCs, global rate limiter between
  every list/detail request (default >=3.5s + jitter). No concurrent bursts.
- Robots.txt checked (24h cache) before any crawl; HTTP non-200 or Disallow fails closed.
- Every detail group: write Parquet part via tmp->fsync->rename, then ONE SQLite IMMEDIATE
  txn registers part + updates current_rows/history/quarantine/thread_state and releases
  leases. Hard crash mid-group rolls back DB; unregistered part quarantined by
  recover_orphans on next start and all dead leases reset -> group cleanly refetched.
- List pages: items and cursor update in ONE SQLite txn; cursor never advances on failure.
- Circuit breaker: on first HTTP 403/429/WAF HTML/captcha/block text -> flush completed
  groups, stop sending immediately, cooldown >=2h (exponential), never bypass.
- Graceful stop via STOP file or SIGINT/SIGTERM; exports masked-only Parquet snapshots
  with SHA-256 manifest validated by validate_snapshot.py.
"""
from __future__ import annotations

import datetime as dt
import hashlib
import json
import os
import shutil
import signal
import threading
import time
import urllib.request
from pathlib import Path
from typing import Any

from .standardize import build_records
from .store import BronzeStore, StateStore, iso_plus, utc_now_iso
from .worker_client import BrowserWorker, GlobalRateLimiter

try:
    import fcntl
except ImportError:
    fcntl = None


class SingleInstanceLock:
    def __init__(self, path: Path):
        self.path = Path(path)
        self.fh = None

    def acquire(self) -> bool:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.fh = open(self.path, "a+", encoding="utf-8")
        try:
            if fcntl is not None:
                fcntl.flock(self.fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            else:
                import msvcrt
                self.fh.seek(0)
                if self.fh.read(1) == "":
                    self.fh.seek(0)
                    self.fh.write("0")
                    self.fh.flush()
                self.fh.seek(0)
                msvcrt.locking(self.fh.fileno(), msvcrt.LK_NBLCK, 1)
            self.fh.seek(0)
            self.fh.truncate()
            self.fh.write(str(os.getpid()))
            self.fh.flush()
            return True
        except Exception:
            try:
                self.fh.close()
            except Exception:
                pass
            self.fh = None
            return False

    def release(self) -> None:
        if self.fh is None:
            return
        try:
            if fcntl is not None:
                fcntl.flock(self.fh.fileno(), fcntl.LOCK_UN)
            else:
                import msvcrt
                self.fh.seek(0)
                msvcrt.locking(self.fh.fileno(), msvcrt.LK_UNLCK, 1)
        except Exception:
            pass
        try:
            self.fh.close()
        except Exception:
            pass
        self.fh = None


def check_robots(cache_dir: Path, max_age_s: int = 86400) -> dict[str, Any]:
    cache_dir.mkdir(parents=True, exist_ok=True)
    cache_file = cache_dir / "robots_cache.json"
    now = time.time()
    if cache_file.exists():
        try:
            c = json.loads(cache_file.read_text(encoding="utf-8"))
            if now - float(c.get("fetched_epoch", 0)) < max_age_s:
                if not c.get("allowed"):
                    raise RuntimeError(f"ROBOTS_CACHED_DISALLOW: {c.get('reason')}")
                return c
        except RuntimeError:
            raise
        except Exception:
            pass
    url = "https://liuyan.people.com.cn/robots.txt"
    ua = "RADS-Academic-Research/1.0 (academic policy-demand research; rate-limited)"
    req = urllib.request.Request(url, headers={"User-Agent": ua})
    try:
        with urllib.request.urlopen(req, timeout=20) as r:
            status = r.status
            body = r.read(65536).decode("utf-8", errors="replace")
    except Exception as e:
        raise RuntimeError(f"ROBOTS_FETCH_FAILED closed-stop: {type(e).__name__}: {str(e)[:120]}") from e
    if status != 200:
        raise RuntimeError(f"ROBOTS_HTTP_{status} closed-stop")
    # Parse groups minimally: collect Disallow entries applying to '*' or our UA.
    groups: list[tuple[list[str], list[str]]] = []
    agents: list[str] = []
    rules: list[str] = []
    for raw_line in body.splitlines():
        line = raw_line.split("#", 1)[0].strip()
        if not line or ":" not in line:
            continue
        k, v = line.split(":", 1)
        k = k.strip().lower()
        v = v.strip()
        if k == "user-agent":
            if rules:
                groups.append((agents, rules))
                agents, rules = [], []
            agents.append(v.lower())
        elif k in ("allow", "disallow") and agents:
            rules.append((k, v))
    if rules or agents:
        groups.append((agents, rules))
    applicable = [rules for ag, rules in groups if "*" in ag or any("rads" in a for a in ag)]
    allowed = True
    reason = "robots allows public paths"
    for rules in applicable:
        disallows_all = any(k == "disallow" and v == "/" for k, v in rules)
        allows_all = any(k == "allow" and v == "/" for k, v in rules)
        if disallows_all and not allows_all:
            allowed = False
            reason = "robots group has Disallow: / without Allow: /"
    rec = {"fetched_epoch": now, "fetched_at": utc_now_iso(), "status": status, "sha256": hashlib.sha256(body.encode()).hexdigest(),
           "allowed": allowed, "reason": reason, "preview": body[:200]}
    cache_file.write_text(json.dumps(rec, ensure_ascii=False, indent=2), encoding="utf-8")
    if not allowed:
        raise RuntimeError(f"ROBOTS_DISALLOWED: {reason}")
    return rec


class Engine:
    def __init__(self, runtime_dir: Path, config: dict[str, Any], *, config_dir: Path | None = None):
        self.runtime_dir = Path(runtime_dir)
        self.runtime_dir.mkdir(parents=True, exist_ok=True)
        self.lock = SingleInstanceLock(self.runtime_dir / "state" / "DAEMON.lock")
        if not self.lock.acquire():
            raise RuntimeError("another collection daemon holds DAEMON.lock on this runtime")
        try:
            self._init_after_lock(config, config_dir)
        except Exception:
            self.lock.release()
            raise

    def _init_after_lock(self, config: dict[str, Any], config_dir: Path | None) -> None:
        self.config = config
        self.cfg_dir = Path(config_dir) if config_dir else Path(__file__).resolve().parents[2] / "configs" / "collection_phase9"
        self.store = StateStore(self.runtime_dir / "state" / "collection_state.sqlite")
        self.bronze = BronzeStore(self.runtime_dir / "datastore")
        self.seeds = json.loads((self.cfg_dir / "people_board_seeds.json").read_text(encoding="utf-8"))
        self.store.seed_streams(self.seeds)
        with self.store.transaction() as c:
            self.orphan_report = self.bronze.recover_orphans(c)
            # Single-instance lock held => all pre-existing leases belong to dead runs.
            c.execute("UPDATE thread_state SET lease_until=0")
        # Enforce hard minimum 10s pacing floor for online People collection regardless of config override
        rl_cfg = config.get("rate_limit") or {}
        self.rate_limiter = GlobalRateLimiter(max(10.0, float(rl_cfg.get("min_interval_s", 10.0))), float(rl_cfg.get("jitter_s", 2.0)))
        wcfg = config.get("workers") or {}
        self.worker = BrowserWorker(
            node_bin=wcfg.get("node_bin", "node"),
            playwright_module=wcfg.get("playwright_module") or os.getenv("RADS_PLAYWRIGHT_MODULE"),
            executable_path=wcfg.get("chrome_path") or os.getenv("RADS_CHROME_PATH"),
            warm_url=wcfg.get("warm_url", "https://liuyan.people.com.cn/threads/list?fid=3966"),
            log_dir=self.runtime_dir / "logs",
            call_timeout_s=float(wcfg.get("call_timeout_s", 65.0)),
            worker_id="w0",
        )
        self.source_halted_manual_review = bool(self.store.get_meta("source_online_halted_manual_review", None))
        self.stop_event = threading.Event()
        self.stop_file = self.runtime_dir / "STOP"
        self.circuit_open_until = 0.0
        self.block_events = 0
        self.captcha_events = 0
        self.stats = {
            "list_pages": 0, "list_items": 0, "list_new_tids": 0, "list_refresh_hints": 0,
            "detail_calls": 0, "detail_ok": 0, "detail_new_versions": 0, "detail_unchanged": 0,
            "detail_unavailable": 0, "detail_quarantined": 0, "detail_errors": 0,
            "refresh_calls": 0, "circuit_blocks": 0, "circuit_sleep_events": 0,
            "bronze_flushes": 0, "bronze_rows_written": 0,
            "work_steps_completed": 0, "started_at": utc_now_iso(),
        }
        self.quality = {
            "reply_present_rows": 0, "valid_interval_rows": 0, "negative_interval_rows": 0,
            "mapped_289_rows": 0, "reporting_cities": set(), "provinces": set(), "years": {},
        }
        self.run_id = "unstarted"

    def circuit_remaining(self) -> float:
        return max(0.0, self.circuit_open_until - time.time())

    def open_circuit(self, kind: str, seconds: float, detail: dict[str, Any]) -> None:
        self.circuit_open_until = max(self.circuit_open_until, time.time() + seconds)
        self.block_events += 1
        self.store.log_event(f"SOURCE_CIRCUIT_{kind}", {"cooldown_s": seconds, **detail})
        self.store.set_meta("last_protection_pause", {
            "at": utc_now_iso(), "kind": kind, "cooldown_s": seconds,
            "policy": "立即停止全部来源请求并指数退避；不绕过验证码/WAF/封禁，不更换IP",
            **detail,
        })

    def _handle_blocked_response(self, resp: dict[str, Any], cmd_name: str) -> bool:
        ek = resp.get("error_kind")
        if ek == "HTTP_BLOCKED" or resp.get("html_response"):
            # Shared institutional IP safety rule: on ANY source 403/429/WAF HTML, halt online source
            # permanently for manual + authorization review; NEVER auto-resume on a timer.
            ra = resp.get("retry_after")
            self.source_halted_manual_review = True
            self.open_circuit("HTTP_403_429_WAF_MANUAL_HALT", 365 * 24 * 3600, {
                "cmd": cmd_name, "http_status": resp.get("http_status"), "retry_after": ra,
                "stage": resp.get("stage"), "block_text": resp.get("block_text"),
                "manual_resume_required": True,
            })
            self.store.set_meta("source_online_halted_manual_review", {
                "at": utc_now_iso(), "cmd": cmd_name, "http_status": resp.get("http_status"),
                "reason": "People.cn WAF/HTTP 403/429 protection triggered; online halted until operator verifies authorization & explicit manual resume",
            })
            self.stats["circuit_blocks"] += 1
            return True
        if ek in ("CAPTCHA_PRESENT", "CAPTCHA_LATCHED_STOP"):
            self.captcha_events += 1
            cooldown = min(7200.0 * (2 ** max(0, self.captcha_events - 1)), 24 * 3600.0)
            self.open_circuit(ek, cooldown, {"cmd": cmd_name, "captcha_events": self.captcha_events})
            self.stats["circuit_blocks"] += 1
            return True
        return False

    def check_disk_floors(self) -> None:
        floors = self.config.get("disk_floor_gb") or {}
        min_gb = float(floors.get("runtime_min_gb", 20))
        free_gb = shutil.disk_usage(str(self.runtime_dir)).free / (1024 ** 3)
        root_free_gb = shutil.disk_usage("/" if os.name != "nt" else str(self.runtime_dir.anchor)).free / (1024 ** 3)
        if free_gb < min_gb:
            raise RuntimeError(f"RUNTIME_DISK_FLOOR {free_gb:.2f}GB < {min_gb}GB")
        if root_free_gb < 15.0:
            raise RuntimeError(f"ROOT_DISK_FLOOR {root_free_gb:.2f}GB < 15GB (lab rule)")

    def do_list_once(self) -> bool:
        tcfg = self.config.get("schedule") or {}
        task = self.store.next_list_task(incremental_overlap_seconds=int(tcfg.get("incremental_overlap_seconds", 7 * 86400)))
        if not task:
            return False
        self.rate_limiter.acquire()
        try:
            page = self.worker.call("list_page", fid=task["query_fid"], position=task["position"], lastItem=task["last_item"])
        except (TimeoutError, RuntimeError) as e:
            self.store.record_list_error(task["query_fid"], "WORKER_RPC_" + type(e).__name__, next_run_iso=iso_plus(utc_now_iso(), 120))
            return True
        if self._handle_blocked_response(page, "list_page"):
            self.store.record_list_error(task["query_fid"], "SOURCE_CIRCUIT_OPEN",
                                         next_run_iso=iso_plus(utc_now_iso(), int(page.get("cooldown_s") or 7200)))
            return True
        if not page.get("ok"):
            now_iso = utc_now_iso()
            retry_n = min(self.store_retry_count(task["query_fid"]), 3)
            delay = int(120 * (2 ** retry_n))
            self.store.record_list_error(task["query_fid"], f"{page.get('error_kind')}:{page.get('code') or page.get('http_status')}",
                                         next_run_iso=iso_plus(now_iso, delay))
            return True
        r = self.store.commit_list_page(
            task, page,
            next_stream_delay_s=float(tcfg.get("incremental_interval_s", 3600)),
            max_incremental_pages_per_sweep=int(tcfg.get("max_incremental_pages_per_sweep", 80)),
        )
        self.stats["list_pages"] += 1
        self.stats["list_items"] += r["items"]
        self.stats["list_new_tids"] += r["new_tids"]
        self.stats["list_refresh_hints"] += r["refresh_hints"]
        return True

    def store_retry_count(self, qf: str) -> int:
        r = self.store.conn.execute("SELECT retry_count FROM streams WHERE query_fid=?", (qf,)).fetchone()
        return int(r[0]) if r else 0

    def _schedule_refresh(self, silver_row: dict[str, Any], now: dt.datetime) -> str:
        scfg = self.config.get("schedule") or {}
        if not silver_row.get("reply_date"):
            days = float(scfg.get("unreplied_refresh_days", 5))
        else:
            pd = silver_row.get("post_date")
            age_days = 0
            if pd:
                try:
                    age_days = (now.date() - dt.date.fromisoformat(pd)).days
                except ValueError:
                    pass
            days = float(scfg.get("old_replied_refresh_days", 90)) if age_days > 365 else float(scfg.get("replied_refresh_days", 30))
        return (now + dt.timedelta(days=days)).isoformat()

    def _process_detail_group(self, claimed: list[dict[str, Any]], is_refresh: bool) -> None:
        scfg = self.config.get("schedule") or {}
        now_iso = utc_now_iso()
        now_dt = dt.datetime.now(dt.timezone.utc)
        buffered_items: list[dict[str, Any]] = []
        err_tids: list[str] = []
        handled_tids: set[str] = set()
        for rec in claimed:
            if self.stop_event.is_set() or self.stop_file.exists() or self.circuit_remaining() > 0:
                break
            if getattr(self, "deadline_ts", None) is not None and time.time() > self.deadline_ts:
                break
            self.rate_limiter.acquire()
            if is_refresh:
                self.stats["refresh_calls"] += 1
            self.stats["detail_calls"] += 1
            try:
                d = self.worker.call("detail", tid=str(rec["tid"]), leaf_fid=rec.get("board_fid"),
                                     type_id=rec.get("type_id"), domain_id=rec.get("domain_id"))
            except (TimeoutError, RuntimeError):
                err_tids.append(str(rec["tid"]))
                self.stats["detail_errors"] += 1
                handled_tids.add(str(rec["tid"]))
                continue
            if self._handle_blocked_response(d, "detail"):
                # Do not penalize item retry count on global block; lease released at group end.
                break
            if not d.get("ok"):
                ek = d.get("error_kind")
                if ek == "BIZ_CODE":
                    if int(rec.get("detail_retry") or 0) >= 1:
                        buffered_items.append({
                            "tid": str(rec["tid"]), "bronze_row": None, "silver_row": None, "reasons": [],
                            "status": "UNAVAILABLE", "error_code": f"BIZ_CODE:{d.get('code')}",
                            "version_signature": "unavailable",
                            "next_refresh_iso": iso_plus(utc_now_iso(), 30 * 86400), "next_attempt_iso": "",
                        })
                    else:
                        err_tids.append(str(rec["tid"]))
                elif ek in ("DETAIL_UNAVAILABLE_OR_TIMEOUT", "TID_MISMATCH"):
                    # Content removed/private or page mismatch: finite retry once then UNAVAILABLE tombstone
                    if int(rec.get("detail_retry") or 0) >= 1:
                        buffered_items.append({
                            "tid": str(rec["tid"]), "bronze_row": None, "silver_row": None, "reasons": [],
                            "status": "UNAVAILABLE", "error_code": str(ek)[:80],
                            "version_signature": "unavailable",
                            "next_refresh_iso": iso_plus(utc_now_iso(), 30 * 86400), "next_attempt_iso": "",
                        })
                    else:
                        err_tids.append(str(rec["tid"]))
                else:
                    err_tids.append(str(rec["tid"]))
                    self.stats["detail_errors"] += 1
                handled_tids.add(str(rec["tid"]))
                continue
            if d.get("unavailable"):
                buffered_items.append({
                    "tid": str(rec["tid"]), "bronze_row": None, "silver_row": None, "reasons": [],
                    "status": "UNAVAILABLE", "error_code": d.get("reason") or "UNAVAILABLE",
                    "version_signature": "unavailable",
                    "next_refresh_iso": iso_plus(utc_now_iso(), 30 * 86400), "next_attempt_iso": "",
                })
                handled_tids.add(str(rec["tid"]))
                continue

            batch_id = now_dt.strftime("%Y%m%d-%H%M%S")
            b_row, s_row, reasons = build_records(
                d,
                list_hint={
                    "query_fid": rec.get("query_fid"), "type_name": rec.get("type_name"),
                    "domain_name": rec.get("domain_name"), "state_info": rec.get("state_info"),
                    "p_forum_names": json.loads(rec["p_forum_names_json"]) if rec.get("p_forum_names_json") else [],
                    "leaf_fid": rec.get("board_fid"), "forum_name": rec.get("forum_name"),
                },
                batch_id=batch_id, run_id=self.run_id, now=now_dt,
            )
            next_ref = self._schedule_refresh(s_row, now_dt) if s_row is not None else None
            buffered_items.append({
                "tid": str(rec["tid"]), "bronze_row": b_row, "silver_row": s_row,
                "reasons": reasons, "status": "QUARANTINED" if reasons else "OK",
                "version_signature": b_row["version_signature"],
                "next_refresh_iso": next_ref, "next_attempt_iso": now_iso if reasons else "",
            })
            handled_tids.add(str(rec["tid"]))
        self._flush_items_now(buffered_items)
        if err_tids:
            self.store.record_detail_error(
                err_tids, "network_or_retryable", base_delay_s=float(scfg.get("detail_retry_base_seconds", 60)),
                daily_delay_s=86400.0, max_retries=int(scfg.get("detail_max_fast_retries", 5)),
            )
            self.stats["detail_errors"] += 0
        remaining = [str(r["tid"]) for r in claimed if str(r["tid"]) not in handled_tids]
        self.store.release_leases(remaining)

    def _flush_items_now(self, items: list[dict[str, Any]]) -> None:
        if not items:
            return
        self.check_disk_floors()
        bronze_rows = [it["bronze_row"] for it in items if it.get("bronze_row") is not None]
        rel, sha = None, None
        if bronze_rows:
            rel, sha, _ = self.bronze.write_part(bronze_rows, kind="detail")
        bi = 0
        for it in items:
            if it.get("bronze_row") is not None:
                it["bronze_relpath"] = rel
                it["bronze_row_index"] = bi
                bi += 1
        res = self.store.commit_detail_batch(items, bronze_part=(rel, sha) if rel else None)
        self.stats["bronze_flushes"] += 1
        self.stats["bronze_rows_written"] += len(bronze_rows)
        self.stats["detail_new_versions"] += res["new_versions"]
        self.stats["detail_unchanged"] += res["unchanged"]
        self.stats["detail_quarantined"] += res["quarantined"]
        self.stats["detail_unavailable"] += res["unavailable"]
        self.stats["detail_ok"] += res["new_versions"] + res["unchanged"]
        for it in items:
            s = it.get("silver_row")
            if s is None or (it.get("reasons") or []):
                continue
            if s.get("reply_date"):
                self.quality["reply_present_rows"] += 1
            if s.get("response_efficiency_status") == "OK":
                self.quality["valid_interval_rows"] += 1
            elif s.get("response_efficiency_status") == "NEGATIVE_INTERVAL":
                self.quality["negative_interval_rows"] += 1
            if s.get("reporting_city_id"):
                self.quality["mapped_289_rows"] += 1
                self.quality["reporting_cities"].add(s["reporting_city_id"])
            if s.get("province"):
                self.quality["provinces"].add(s["province"])
            if s.get("post_date"):
                y = s["post_date"][:4]
                self.quality["years"][y] = self.quality["years"].get(y, 0) + 1

    def export_snapshot(self, out_dir: Path | None = None) -> dict[str, Any]:
        import pyarrow.parquet as pq

        out = Path(out_dir) if out_dir else self.runtime_dir / "exports" / f"snapshot_{dt.datetime.now(dt.timezone.utc).strftime('%Y%m%dT%H%M%SZ')}"
        shards_dir = out / "shards"
        shards_dir.mkdir(parents=True, exist_ok=True)
        writer = None
        schema = None
        cur_rows = 0
        shard_idx = 0
        shard_cap = int((self.config.get("export") or {}).get("shard_max_rows", 50000))

        def close_writer():
            nonlocal writer, cur_rows, shard_idx
            if writer is not None:
                writer.close()
                writer = None
                cur_rows = 0
                shard_idx += 1

        def feed_rows(rows):
            nonlocal writer, schema, cur_rows
            if not rows:
                return
            tbl = _table_from_rows(rows)
            if schema is None:
                schema = tbl.schema
            # Convert to fixed schema explicitly if column order differs (same sorted keys -> identical order)
            for chunk in _slice_table(tbl, max(1, shard_cap - cur_rows)):
                if writer is None:
                    p = shards_dir / f"standardized_{shard_idx:05d}.parquet"
                    writer = pq.ParquetWriter(str(p), schema, compression="zstd")
                writer.write_table(chunk)
                cur_rows += chunk.num_rows
                if cur_rows >= shard_cap:
                    close_writer()

        cur = self.store.conn.execute("SELECT row_json FROM current_rows ORDER BY tid")
        batch: list[dict[str, Any]] = []
        total_rows = 0
        for r in cur:
            batch.append(json.loads(r["row_json"]))
            if len(batch) >= 2000:
                feed_rows(batch)
                total_rows += len(batch)
                batch.clear()
        if batch:
            feed_rows(batch)
            total_rows += len(batch)
        close_writer()

        files = []
        for p in sorted(shards_dir.glob("*.parquet")):
            files.append({"path": p.relative_to(out).as_posix(), "bytes": p.stat().st_size,
                          "sha256": hashlib.sha256(p.read_bytes()).hexdigest()})
        # DB-backed quality aggregation over whole snapshot (not just current process)
        all_stats = {
            "rows_with_reply": 0, "mapped_289_rows": 0, "cities": set(), "provinces": set(), "years": {},
        }
        for r in self.store.conn.execute("SELECT post_date, reply_date, reporting_city_id, province FROM current_rows"):
            if r["reply_date"]:
                all_stats["rows_with_reply"] += 1
            if r["reporting_city_id"]:
                all_stats["mapped_289_rows"] += 1
                all_stats["cities"].add(r["reporting_city_id"])
            if r["province"]:
                all_stats["provinces"].add(r["province"])
            if r["post_date"]:
                y = r["post_date"][:4]
                all_stats["years"][y] = all_stats["years"].get(y, 0) + 1

        manifest = {
            "schema": "rads-phase9-standardized-snapshot-manifest-v1",
            "generated_at": utc_now_iso(),
            "source_id": "people_cn_leader_board",
            "platform_id": "liuyan.people.com.cn",
            "dataset_origin": "new_people_cn",
            "release_stage": "ISOLATED_CANDIDATE_NOT_FOR_PRODUCTION",
            "taxonomy_version": "rads-taxonomy-v0.2-l2-confirmed",
            "text_values_are_masked": True,
            "total_rows": total_rows,
            "rows_per_shard": shard_cap,
            "files": files,
            "state_counts": self.store.counts_summary(),
            "snapshot_quality": {
                "reply_present_rows": all_stats["rows_with_reply"],
                "mapped_289_rows": all_stats["mapped_289_rows"],
                "distinct_reporting_cities": len(all_stats["cities"]),
                "distinct_provinces": len(all_stats["provinces"]),
                "years": dict(sorted(all_stats["years"].items())),
            },
        }
        (out / "MANIFEST_SHA256.json").write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")
        self.last_export_dir = str(out)
        return manifest

    def write_progress_report(self, extra: dict[str, Any] | None = None) -> Path:
        p = self.runtime_dir / "PROGRESS_STATUS.json"
        summary = self.store.counts_summary() if self.store else {}
        report = {
            "generated_at": utc_now_iso(),
            "run_id": self.run_id,
            "orphan_recovery_at_start": self.orphan_report,
            "session_stats": self.stats,
            "db_state_counts": summary,
            "quality": {
                **{k: v for k, v in self.quality.items() if not isinstance(v, set)},
                "reporting_cities_count": len(self.quality["reporting_cities"]),
                "provinces_count": len(self.quality["provinces"]),
            },
            "protection_boundary": {
                "captcha_events": self.captcha_events, "circuit_blocks": self.stats["circuit_blocks"],
                "bypass_attempted": False,
                "policy": "真实浏览器串行页面导航；遇403/429/验证码即全局熔断≥2小时并指数退避，不绕过登录、验证码或WAF",
            },
            "redistribution_boundary": "内部学术研究候选数据集；Bronze仅限服务器受控目录，公开同步仅脱敏标准化分片与统计",
        }
        if extra:
            report.update(extra)
        tmp = p.with_suffix(".tmp")
        tmp.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
        os.replace(tmp, p)
        return p

    def run(self, max_iterations: int | None = None, max_runtime_s: float | None = None,
            run_mode: str = "daemon", export_at_end: bool = True, skip_robots_check: bool = False) -> dict[str, Any]:
        self.run_id = f"run-{dt.datetime.now(dt.timezone.utc).strftime('%Y%m%dT%H%M%SZ')}-{os.getpid()}"
        robots_info = None
        with self.store.transaction() as c:
            c.execute("INSERT INTO runs(run_id,started_at,status,mode) VALUES(?,?,?,?)",
                      (self.run_id, utc_now_iso(), "RUNNING", run_mode))

        status = "RUNNING"
        try:
            gate = self.config.get("online_authorization_gate") or {}
            auth_file = gate.get("authorization_evidence_file")
            auth_ok = bool(gate.get("online_enabled", False)) and bool(auth_file) and Path(str(auth_file)).is_file() and Path(str(auth_file)).stat().st_size >= 20
            # First-403 halt also sets `skip_robots_check` path unused afterwards
            if self.source_halted_manual_review or not auth_ok:
                status = "STANDBY_BLOCKED_PENDING_AUTHORIZATION_OR_MANUAL_RESUME"
                with self.store.transaction() as c:
                    c.execute("UPDATE runs SET ended_at=?, status=?, stats_json=? WHERE run_id=?",
                              (utc_now_iso(), status, json.dumps({"auth_gate_ok": auth_ok, "manual_halt_active": self.source_halted_manual_review, "network_requests_sent": 0}, ensure_ascii=False), self.run_id))
                self.store.close()
                self.lock.release()
                return {"status": status, "network_requests_sent": 0, "auth_gate_ok": auth_ok, "manual_halt_active": self.source_halted_manual_review}
            if not skip_robots_check:
                robots_info = check_robots(self.runtime_dir / "state")
            self.worker.init()
        except Exception as e:
            status = "INIT_FAILED"
            with self.store.transaction() as c:
                c.execute("UPDATE runs SET ended_at=?, status=?, stats_json=? WHERE run_id=?",
                          (utc_now_iso(), status, json.dumps({"error": str(e)[:300]}), self.run_id))
            self.write_progress_report({"status": status, "init_error": str(e)[:300]})
            self.worker.close()
            self.lock.release()
            self.store.close()
            raise

        def on_sig(signum, frame):
            self.stop_event.set()

        try:
            old_sigint = signal.signal(signal.SIGINT, on_sig)
            old_sigterm = signal.signal(signal.SIGTERM, on_sig)
        except Exception:
            old_sigint = old_sigterm = None

        t_start = time.time()
        self.deadline_ts = (t_start + max_runtime_s) if max_runtime_s is not None else None
        work_it = 0
        widx = 0
        try:
            scfg = self.config.get("schedule") or {}
            seq: list[str] = []
            for k, w in (("detail", int(scfg.get("weight_detail_new", 6))),
                         ("list", int(scfg.get("weight_list", 3))),
                         ("refresh", int(scfg.get("weight_reply_refresh", 2)))):
                seq.extend([k] * max(0, w))
            if not seq:
                seq = ["detail", "list"]

            while not self.stop_event.is_set() and not self.stop_file.exists() and not self.source_halted_manual_review:
                if max_iterations is not None and work_it >= max_iterations:
                    break
                if max_runtime_s is not None and (time.time() - t_start) >= max_runtime_s:
                    break
                if self.circuit_remaining() > 0:
                    self.stats["circuit_sleep_events"] += 1
                    self.write_progress_report({"status": "CIRCUIT_COOLDOWN", "circuit_remaining_s": round(self.circuit_remaining(), 1)})
                    self.stop_event.wait(min(10.0, self.circuit_remaining()))
                    continue

                kind = seq[widx % len(seq)]
                widx += 1
                lease_s = int(scfg.get("lease_seconds", 900))
                did_work = False
                if kind == "detail":
                    claimed = self.store.claim_details(int(scfg.get("detail_claim_size", 16)), lease_seconds=lease_s)
                    if claimed:
                        self._process_detail_group(claimed, False)
                        did_work = True
                elif kind == "refresh":
                    claimed = self.store.claim_refreshes(int(scfg.get("refresh_claim_size", 12)), lease_seconds=lease_s)
                    if claimed:
                        self._process_detail_group(claimed, True)
                        did_work = True
                else:
                    did_work = self.do_list_once()

                if did_work:
                    work_it += 1
                    self.stats["work_steps_completed"] += 1
                    if work_it % 5 == 0:
                        self.write_progress_report({"status": "RUNNING"})
                else:
                    # Queues empty or all scheduled in future: fall back across queues once before sleeping
                    fallback_done = False
                    for k in ("detail", "refresh", "list"):
                        if self.stop_event.is_set() or self.circuit_remaining() > 0:
                            break
                        if k == "detail":
                            claimed = self.store.claim_details(int(scfg.get("detail_claim_size", 16)), lease_seconds=lease_s)
                            if claimed:
                                self._process_detail_group(claimed, False)
                                fallback_done = True
                                break
                        elif k == "refresh":
                            claimed = self.store.claim_refreshes(int(scfg.get("refresh_claim_size", 12)), lease_seconds=lease_s)
                            if claimed:
                                self._process_detail_group(claimed, True)
                                fallback_done = True
                                break
                        else:
                            if self.do_list_once():
                                fallback_done = True
                                break
                    if fallback_done:
                        work_it += 1
                        self.stats["work_steps_completed"] += 1
                    else:
                        # Everything genuinely idle (future scheduled): sleep briefly without burning work_it
                        self.write_progress_report({"status": "IDLE_WAITING_SCHEDULED_QUEUE"})
                        self.stop_event.wait(15.0)
            status = "HALTED_WAF_MANUAL_REVIEW" if self.source_halted_manual_review else ("STOPPED_STOP_FILE" if self.stop_file.exists() else ("STOPPED_SIGNAL" if self.stop_event.is_set() else "COMPLETED"))
        except Exception as e:
            status = "FAILED"
            self.store.log_event("RUN_FAILED", {"error": str(e)[:300]})
            raise
        finally:
            self.worker.close()
            with self.store.transaction() as c:
                c.execute("UPDATE thread_state SET lease_until=0")
            stats_out = dict(self.stats)
            stats_out["state_counts"] = self.store.counts_summary()
            stats_out["status"] = status
            if robots_info:
                stats_out["robots"] = {"status": robots_info.get("status"), "allowed": robots_info.get("allowed"), "sha256": robots_info.get("sha256")}
            with self.store.transaction() as c:
                c.execute("UPDATE runs SET ended_at=?, status=?, stats_json=? WHERE run_id=?",
                          (utc_now_iso(), status, json.dumps(stats_out, ensure_ascii=False), self.run_id))
            self.write_progress_report({"status": status})
            if export_at_end:
                manifest = self.export_snapshot()
                from .validate_snapshot import validate_snapshot
                out_path = Path(self.last_export_dir)
                vres = validate_snapshot(out_path, min_rows=1)
                (out_path / "VALIDATION.json").write_text(json.dumps(vres, ensure_ascii=False, indent=2), encoding="utf-8")
                stats_out["export_dir"] = str(out_path)
                stats_out["snapshot_validation"] = {"status": vres["status"], "exit_code": vres["exit_code"], "problems": vres["problems"][:10]}
            if old_sigint is not None:
                signal.signal(signal.SIGINT, old_sigint)
            if old_sigterm is not None:
                signal.signal(signal.SIGTERM, old_sigterm)
            self.lock.release()
            self.store.close()
        return stats_out

    def close(self) -> None:
        self.worker.close()
        try:
            self.store.close()
        finally:
            self.lock.release()


def _table_from_rows(rows: list[dict[str, Any]]):
    import pyarrow as pa
    keys = sorted({k for r in rows for k in r.keys()})
    int_fields = {"board_fid", "reply_count", "response_efficiency_days", "first_reply_interval_days", "version_no"}
    bool_fields = {
        "text_values_are_masked", "is_current", "valid_for_text_analysis", "valid_for_time",
        "valid_for_city", "valid_for_reply", "statistics_eligible", "in_new_people", "in_historical", "synthetic",
    }
    fields = []
    for k in keys:
        if k in int_fields:
            fields.append(pa.field(k, pa.int64()))
        elif k in bool_fields:
            fields.append(pa.field(k, pa.bool_()))
        else:
            fields.append(pa.field(k, pa.string()))
    norm = []
    for r in rows:
        o = {}
        for k in keys:
            v = r.get(k)
            if isinstance(v, (list, dict)):
                v = json.dumps(v, ensure_ascii=False, sort_keys=True)
            elif k in int_fields and v is not None and v != "":
                v = int(v)
            elif k in int_fields:
                v = None
            elif k in bool_fields and v is not None:
                v = bool(v)
            elif v is not None and not isinstance(v, str):
                v = str(v)
            o[k] = v
        norm.append(o)
    return pa.Table.from_pylist(norm, schema=pa.schema(fields))


def _slice_table(tbl, max_rows: int):
    step = max(1, int(max_rows))
    for i in range(0, tbl.num_rows, step):
        yield tbl.slice(i, min(step, tbl.num_rows - i))
