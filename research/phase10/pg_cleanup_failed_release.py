# -*- coding: utf-8 -*-
"""Cleanup PG rows of a failed wave release_id that was ingested into p10_incr but never confirmed published on chain.

Usage: python pg_cleanup_failed_release.py <wave_id>
Safety: refuses if wave_id is in AutoDL chain tencent_published_waves; backs up all 4 tables' rows locally first;
runs single transaction with exact post-delete count assertions (pre_total - n_rel per table) and historical master=4,582,548 check.
"""
from __future__ import annotations

import base64
import hashlib
import json
import subprocess
import sys
import time
from pathlib import Path

TCSH = str(Path.home() / ".rads_ctl" / "tencentssh.sh")
AUTODL = str(Path.home() / ".rads_ctl" / "autodlssh.sh")


def pg_scalar(sql: str, timeout=90) -> str:
    b = base64.b64encode(sql.encode("utf-8")).decode("ascii")
    r = subprocess.run(["bash", TCSH, f"python3 /home/ubuntu/rads/p10_deploy/pg_scalar_stdin.py {b}"], capture_output=True, timeout=timeout)
    if r.returncode != 0:
        raise RuntimeError(f"pg_scalar rc={r.returncode}: {r.stderr.decode('utf-8', 'replace')[-400:]}")
    return r.stdout.decode("utf-8", "replace").rstrip("\n")


def pg_json_lines(table: str, where_sql: str) -> list:
    sql = (
        f"SELECT replace(replace(encode(convert_to(row_to_json(t)::text,'UTF8'),'base64'),chr(10),''),chr(13),'') "
        f"FROM (SELECT * FROM {table} WHERE {where_sql}) t"
    )
    s = pg_scalar(sql, timeout=180)
    out = []
    for ln in s.split("\n"):
        if ln.strip():
            out.append(json.loads(base64.b64decode(ln.strip()).decode("utf-8")))
    return out


def main():
    wave_id = int(sys.argv[1])
    rel_id = f"p10-incr-wave{wave_id}"
    n_rel = int(pg_scalar(f"SELECT count(*) FROM p10_incr.research_identity WHERE release_id='{rel_id}'"))
    if n_rel == 0:
        print(json.dumps({"wave_id": wave_id, "action": "NO_PG_ROWS_TO_CLEAN"}))
        return

    # Hard guard: never touch a wave confirmed on chain published list
    cs_raw = subprocess.run(["bash", AUTODL, "cat /root/autodl-tmp/p10_offline_work/p10_waves/chain_state.json"], capture_output=True, timeout=60)
    cs = json.loads(cs_raw.stdout.decode("utf-8", "replace").replace("\r\n", "\n"))
    pub_ids = [int(w["wave_id"]) for w in (cs.get("tencent_published_waves") or [])]
    if wave_id in pub_ids:
        raise RuntimeError(f"REFUSE cleanup wave {wave_id}: present in chain tencent_published_waves {pub_ids[-10:]}")

    tables = ("research_identity", "research_identity_labels_phase83", "search_document", "search_document_index_phase83")
    pre_counts = {t: int(pg_scalar(f"SELECT count(*) FROM p10_incr.{t}")) for t in tables}

    cond_ri = f"release_id='{rel_id}'"
    cond_sub = f"message_id IN (SELECT message_id FROM p10_incr.research_identity WHERE release_id='{rel_id}')"
    tw = [
        ("research_identity", cond_ri), ("research_identity_labels_phase83", cond_sub),
        ("search_document", cond_sub), ("search_document_index_phase83", cond_sub),
    ]
    backup = {t: pg_json_lines(f"p10_incr.{t}", w) for t, w in tw}
    for t in tables:
        assert len(backup[t]) == n_rel, (t, len(backup[t]), n_rel)

    bdir = Path(__file__).resolve().parent / "round2_0102" / "out" / "failed_release_pg_backups"
    bdir.mkdir(parents=True, exist_ok=True)
    bp = bdir / f"{rel_id}_cleanup_backup_{int(time.time())}.json"
    raw_b = json.dumps(backup, ensure_ascii=False).encode("utf-8")
    bp.write_bytes(raw_b)
    bsha = hashlib.sha256(raw_b).hexdigest()

    sql = f"""\\set ON_ERROR_STOP on
SET statement_timeout = 0;
BEGIN;
CREATE TEMP TABLE tmp_clean_ids (message_id text PRIMARY KEY);
INSERT INTO tmp_clean_ids SELECT message_id FROM p10_incr.research_identity WHERE release_id='{rel_id}';
DO $$ DECLARE n bigint; BEGIN SELECT count(*) INTO n FROM tmp_clean_ids; IF n <> {n_rel} THEN RAISE EXCEPTION 'tmp ids mismatch'; END IF; END $$;
DELETE FROM p10_incr.search_document_index_phase83 WHERE message_id IN (SELECT message_id FROM tmp_clean_ids);
DELETE FROM p10_incr.search_document WHERE message_id IN (SELECT message_id FROM tmp_clean_ids);
DELETE FROM p10_incr.research_identity_labels_phase83 WHERE message_id IN (SELECT message_id FROM tmp_clean_ids);
DELETE FROM p10_incr.research_identity WHERE release_id='{rel_id}';
UPDATE p10_incr.search_coverage_phase83 SET
  search_documents = (SELECT count(*) FROM p10_incr.search_document),
  documents_with_tsv = (SELECT count(*) FROM p10_incr.search_document WHERE tsv IS NOT NULL),
  research_eligible_rows = (SELECT count(*) FROM p10_incr.research_identity r JOIN p10_incr.research_identity_labels_phase83 l ON l.message_id=r.message_id WHERE r.statistics_eligible AND r.privacy_review_status='ok' AND r.data_quality_status='ok'),
  statistical_eligible_rows = (SELECT count(*) FROM p10_incr.research_identity WHERE statistics_eligible),
  computed_at = now() WHERE id = 1;
DO $$ DECLARE a bigint; BEGIN
  SELECT count(*) INTO a FROM p10_incr.research_identity; IF a <> {pre_counts['research_identity'] - n_rel} THEN RAISE EXCEPTION 'RI post mismatch %', a; END IF;
  SELECT count(*) INTO a FROM p10_incr.research_identity_labels_phase83; IF a <> {pre_counts['research_identity_labels_phase83'] - n_rel} THEN RAISE EXCEPTION 'LA post mismatch %', a; END IF;
  SELECT count(*) INTO a FROM p10_incr.search_document; IF a <> {pre_counts['search_document'] - n_rel} THEN RAISE EXCEPTION 'SD post mismatch %', a; END IF;
  SELECT count(*) INTO a FROM p10_incr.search_document_index_phase83; IF a <> {pre_counts['search_document_index_phase83'] - n_rel} THEN RAISE EXCEPTION 'IX post mismatch %', a; END IF;
  IF (SELECT count(*) FROM rads_research.research_identity) <> 4582548 THEN RAISE EXCEPTION 'master changed'; END IF;
END $$;
COMMIT;
"""
    r = subprocess.run(["bash", TCSH, "python3 /home/ubuntu/rads/p10_deploy/pg_exec_stdin.py"], input=sql.encode("utf-8"), capture_output=True, timeout=600)
    out = r.stdout.decode("utf-8", "replace")
    if r.returncode != 0 or not out.startswith("RC=0"):
        raise RuntimeError(f"cleanup transaction failed: {out[-1500:]}")

    for t in tables:
        post_c = int(pg_scalar(f"SELECT count(*) FROM p10_incr.{t}"))
        assert post_c == pre_counts[t] - n_rel, (t, post_c, pre_counts[t] - n_rel)
    print(json.dumps({"wave_id": wave_id, "release_id": rel_id, "cleaned_rows": n_rel, "backup_path": str(bp), "backup_sha256": bsha, "verified_post_counts_ok": True}, ensure_ascii=False))


if __name__ == "__main__":
    main()
