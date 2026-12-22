"""Server-resident authorized-drop ingestion worker for People.cn offline exports.

Runs continuously on the lab server in standby mode:
- Polls `<drop_dir>` every `poll_seconds` (default 60s).
- ONLY ingests a data file (`*.parquet`, `*.jsonl`, `*.csv`) when a sidecar file
  `<filename>.authorization.json` exists and is valid JSON with `authorized == true`
  and a non-empty non-placeholder `authorization_ref` string (>=8 chars).
- Unverified files are NOT ingested; a `<filename>.rejected.json` marker with reason is
  written so operators see why (data file left untouched for review, not deleted).
- Valid files: SHA-256 idempotency (`ingested_files` table -> identical file returns
  NOOP_ALREADY_INGESTED without duplicate rows), cleaned/standardized through the SAME
  `standardize.build_records` privacy & hash rules, committed via transactional
  `StateStore.commit_detail_batch` with `version_no` incrementing only on content/reply
  signature change (reply refresh supported!). Exports a validated masked snapshot and
  writes an ingest report JSON per batch. Writes atomic heartbeat every cycle.
- Never sends any network requests. Supports `STOP` file graceful exit and `nice` priority.
"""
from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
import os
import time
from pathlib import Path
from typing import Any

from .standardize import build_records
from .store import StateStore, iso_plus, utc_now_iso
from .validate_snapshot import validate_snapshot

REQUIRED_SIDECAR_MIN_REF_LEN = 8


def _sha256_file(p: Path) -> str:
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for b in iter(lambda: f.read(4 * 1024 * 1024), b""):
            h.update(b)
    return h.hexdigest()


def validate_authorization_sidecar(sidecar: Path) -> tuple[bool, str]:
    if not sidecar.is_file():
        return False, "MISSING_AUTHORIZATION_SIDECAR"
    try:
        d = json.loads(sidecar.read_text(encoding="utf-8"))
    except Exception:
        return False, "SIDECAR_INVALID_JSON"
    if d.get("authorized") is not True:
        return False, "SIDECAR_AUTHORIZED_NOT_TRUE"
    ref = str(d.get("authorization_ref") or "").strip()
    if len(ref) < REQUIRED_SIDECAR_MIN_REF_LEN or ref.upper() in ("TODO", "PENDING", "UNKNOWN", "NONE", "PLACEHOLDER"):
        return False, "SIDECAR_MISSING_VALID_AUTHORIZATION_REF"
    return True, "OK"


def iter_drop_records(path: Path) -> list[dict[str, Any]]:
    suffix = path.suffix.lower()
    if suffix == ".parquet":
        import pyarrow.parquet as pq
        return pq.read_table(path).to_pylist()
    if suffix in (".jsonl", ".ndjson"):
        out = []
        for line in path.read_text(encoding="utf-8-sig").splitlines():
            if line.strip():
                out.append(json.loads(line))
        return out
    if suffix == ".csv":
        import csv
        with open(path, "r", encoding="utf-8-sig", newline="") as f:
            return list(csv.DictReader(f))
    raise ValueError(f"unsupported drop file extension {suffix}")


def row_to_detail(r: dict[str, Any]) -> tuple[dict[str, Any], dict[str, Any] | None]:
    """Map an offline authorized export row to our standardizer input (never invent missing fields)."""
    tid = str(r.get("external_id") or r.get("tid") or r.get("platform_message_id") or "").strip()
    if not tid or not tid.isdigit():
        # synthetic/non-digit IDs cannot map to People URL identity without explicit source_url;
        # allow non-digit tid? Canonical People URL uses numeric tid; non-digit external IDs rejected
        return {"tid": tid or "INVALID", "content": None}, {"reason": "NON_NUMERIC_TID_FOR_PEOPLE_URL"}
    reply_text = r.get("reply") or r.get("reply_body") or r.get("reply_content")
    reply_time_s = r.get("reply_time") or r.get("reply_date")
    post_s = r.get("post_time") or r.get("message_time") or r.get("post_date") or r.get("message_date")
    post_s = str(post_s).strip() if post_s else None
    post_date = post_s[:10] if post_s else None
    post_time = post_s
    # Build DOM-compatible detail dict
    replies = []
    if reply_text and str(reply_text).strip():
        rd_s = str(reply_time_s).strip() if reply_time_s else None
        replies.append({
            "reply_organization": r.get("dept") or r.get("reply_department") or r.get("department") or None,
            "reply_time": rd_s,
            "reply_date": rd_s[:10] if rd_s else None,
            "reply_content": str(reply_text),
            "reply_edited_time": None,
        })
    detail = {
        "input_format": "public_dom", "tid": tid, "subject": r.get("title") or "",
        "content": r.get("content") or r.get("body") or "", "post_date": post_date, "post_time": post_time,
        "type_name": r.get("ctype_raw") or r.get("type_name"), "domain_name": r.get("platform_domain_raw") or r.get("domain_name"),
        "state_info": r.get("platform_status_raw") or r.get("state_info"),
        "board_fid": r.get("board_fid"), "forum_name": r.get("forum_name") or r.get("board_name"),
        "p_forum_names": [x for x in (r.get("province"), r.get("city")) if x],
        "replies": replies,
    }
    hint = {"query_fid": r.get("query_fid"), "p_forum_names": detail["p_forum_names"]}
    return detail, hint


class DropWorker:
    def __init__(self, root_dir: Path, batch_limit: int = 500):
        self.root = Path(root_dir)
        self.drop_dir = self.root / "drop" / "people_authorized"
        self.reports_dir = self.root / "drop" / "ingest_reports"
        self.store = StateStore(self.root / "state" / "offline_drop_state.sqlite")
        self.drop_dir.mkdir(parents=True, exist_ok=True)
        self.reports_dir.mkdir(parents=True, exist_ok=True)
        self.batch_limit = batch_limit
        self.stop_file = self.root / "STOP_DROP_WORKER"
        with self.store.transaction() as c:
            c.execute("CREATE TABLE IF NOT EXISTS ingested_files (file_sha256 TEXT PRIMARY KEY, filename TEXT, ingested_at TEXT, rows_seen INT, rows_committed INT, report_json TEXT)")

    def close(self):
        self.store.close()

    def process_one_file(self, path: Path) -> dict[str, Any]:
        sidecar = path.with_name(path.name + ".authorization.json")
        ok_auth, why = validate_authorization_sidecar(sidecar)
        marker = path.with_name(path.name + ".rejected.json")
        if not ok_auth:
            if not marker.exists():
                marker.write_text(json.dumps({"file": path.name, "status": "REJECTED_UNVERIFIED_AUTHORIZATION", "reason": why, "at": utc_now_iso()}, ensure_ascii=False, indent=2), encoding="utf-8")
            return {"file": path.name, "status": "REJECTED", "reason": why, "rows_committed": 0}

        marker.unlink(missing_ok=True)
        fsha = _sha256_file(path)
        existing = self.store.conn.execute("SELECT report_json FROM ingested_files WHERE file_sha256=?", (fsha,)).fetchone()
        if existing:
            rep = json.loads(existing["report_json"])
            rep["noop_replay"] = True
            return rep

        # Parse and validate rows -> build_records; write bronze Parquet part(s) and commit
        try:
            raw_rows = iter_drop_records(path)
        except Exception as e:
            rep = {"file": path.name, "status": "FAILED_PARSE", "reason": type(e).__name__, "at": utc_now_iso()}
            (self.reports_dir / f"{path.name}.{fsha[:12]}.report.json").write_text(json.dumps(rep, ensure_ascii=False, indent=2), encoding="utf-8")
            return rep

        from .store import BronzeStore
        bstore = BronzeStore(self.root / "datastore")

        # Write all bronze rows for this file in chunks, then one transaction for DB state & file receipt
        prepared = []
        for raw in raw_rows:
            detail, hint = row_to_detail(raw)
            if detail.get("tid") == "INVALID":
                b_fake = {"batch_id": path.name, "run_id": "offline_drop", "external_id": str(raw.get("external_id") or "invalid"), "content": "", "version_signature": hashlib.sha256(str(raw).encode()).hexdigest()}
                prepared.append({"tid": b_fake["external_id"], "bronze_row": b_fake, "silver_row": None, "reasons": ["INVALID_EXTERNAL_ID"], "status": "QUARANTINED", "version_signature": b_fake["version_signature"], "next_refresh_iso": None, "next_attempt_iso": ""})
                continue
            b_row, s_row, reasons = build_records(detail, list_hint=hint or {}, batch_id=f"drop_{fsha[:12]}", run_id=f"drop_{fsha[:12]}")
            tid = str(detail["tid"])
            # Check duplicate tid within file: keep highest order last (file order assumed oldest->newest or explicit version handled by signature)
            prepared.append({
                "tid": tid, "bronze_row": b_row, "silver_row": s_row, "reasons": reasons,
                "status": "QUARANTINED" if reasons else ("UNAVAILABLE" if s_row is None else "OK"),
                "version_signature": b_row["version_signature"], "next_refresh_iso": iso_plus(utc_now_iso(), 30 * 86400) if s_row else None,
                "next_attempt_iso": "",
            })

        # Ensure thread_state stub rows exist for new tids so thread_state updates have a target
        now_iso = utc_now_iso()
        total_counts = {"new_versions": 0, "unchanged": 0, "quarantined": 0, "unavailable": 0}
        for i in range(0, len(prepared), self.batch_limit):
            chunk = prepared[i:i + self.batch_limit]
            with self.store.transaction() as c:
                for it in chunk:
                    c.execute("INSERT OR IGNORE INTO thread_state(tid,detail_status,next_attempt_at,last_list_seen_at) VALUES(?,'PENDING','',?)", (it["tid"], now_iso))
            bronze_rows = [it["bronze_row"] for it in chunk if it.get("bronze_row") is not None]
            rel, sha = None, None
            if bronze_rows:
                rel, sha, _ = bstore.write_part(bronze_rows, kind="detail_offline")
            bi = 0
            for it in chunk:
                if it.get("bronze_row") is not None:
                    it["bronze_relpath"], it["bronze_row_index"] = rel, bi
                    bi += 1
            res = self.store.commit_detail_batch(chunk, bronze_part=(rel, sha) if rel else None)
            for k in total_counts:
                total_counts[k] += res.get(k, 0)

        # Export validated masked snapshot of current offline ingested rows
        import pyarrow.parquet as pq
        from .engine import _table_from_rows
        out_snap = self.root / "exports" / f"offline_drop_{fsha[:12]}_{dt.datetime.now(dt.timezone.utc).strftime('%Y%m%dT%H%M%SZ')}"
        (out_snap / "shards").mkdir(parents=True, exist_ok=True)
        cur_rows = [json.loads(r[0]) for r in self.store.conn.execute("SELECT row_json FROM current_rows ORDER BY tid")]
        files = []
        if cur_rows:
            t = _table_from_rows(cur_rows)
            p = out_snap / "shards" / "standardized_00000.parquet"
            pq.write_table(t, p, compression="zstd")
            files.append({"path": "shards/standardized_00000.parquet", "bytes": p.stat().st_size, "sha256": hashlib.sha256(p.read_bytes()).hexdigest()})
        manifest = {"schema": "rads-phase9-standardized-snapshot-manifest-v1", "source_id": "people_cn_leader_board_offline_authorized_drop", "text_values_are_masked": True, "total_rows": len(cur_rows), "files": files}
        (out_snap / "MANIFEST_SHA256.json").write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")
        v = validate_snapshot(out_snap, min_rows=1)

        rep = {
            "file": path.name, "file_sha256": fsha, "status": "INGESTED" if v["status"] == "READY" else "INGESTED_VALIDATION_" + v["status"],
            "rows_in_file": len(raw_rows), "rows_committed": total_counts, "snapshot_validation": v["status"],
            "snapshot_dir": str(out_snap), "at": utc_now_iso(), "network_requests_sent": 0,
        }
        with self.store.transaction() as c:
            c.execute("INSERT OR REPLACE INTO ingested_files(file_sha256,filename,ingested_at,rows_seen,rows_committed,report_json) VALUES(?,?,?,?,?,?)",
                      (fsha, path.name, now_iso, len(raw_rows), total_counts["new_versions"], json.dumps(rep, ensure_ascii=False)))
        (self.reports_dir / f"{path.name}.{fsha[:12]}.report.json").write_text(json.dumps(rep, ensure_ascii=False, indent=2), encoding="utf-8")
        return rep

    def run_once(self) -> list[dict[str, Any]]:
        results = []
        candidates = sorted([p for p in self.drop_dir.iterdir() if p.is_file() and p.suffix.lower() in (".parquet", ".jsonl", ".ndjson", ".csv")])
        for p in candidates:
            if self.stop_file.exists():
                break
            results.append(self.process_one_file(p))
        return results

    def run_daemon(self, poll_seconds: float = 60.0) -> None:
        hb = self.root / "control" / "drop_worker_heartbeat.json"
        hb.parent.mkdir(parents=True, exist_ok=True)
        while not self.stop_file.exists():
            res = self.run_once()
            hb_tmp = hb.with_suffix(".tmp")
            hb_tmp.write_text(json.dumps({"state": "RUNNING", "mode": "AUTHORIZED_OFFLINE_DROP_STANDBY_NETWORK_OFFLINE", "at": utc_now_iso(), "last_cycle_results": res, "total_ingested_files": self.store.conn.execute("SELECT COUNT(*) FROM ingested_files").fetchone()[0]}, ensure_ascii=False, indent=2), encoding="utf-8")
            os.replace(hb_tmp, hb)
            for _ in range(max(1, int(poll_seconds))):
                if self.stop_file.exists():
                    break
                time.sleep(1)
        hb.write_text(json.dumps({"state": "STOPPED", "at": utc_now_iso()}, ensure_ascii=False), encoding="utf-8")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--root", type=Path, required=True)
    ap.add_argument("--once", action="store_true")
    ap.add_argument("--poll-seconds", type=float, default=60.0)
    a = ap.parse_args()
    w = DropWorker(a.root)
    try:
        if a.once:
            print(json.dumps(w.run_once(), ensure_ascii=False, indent=2))
        else:
            w.run_daemon(a.poll_seconds)
    finally:
        w.close()


if __name__ == "__main__":
    main()
