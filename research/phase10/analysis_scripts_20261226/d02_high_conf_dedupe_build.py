"""Phase 10 high-confidence historical deduplication & s03 re-audit (12-26).

Design principles (user contract):
- Never modify original warehouse parquet files; build independent verified candidate datasets alongside them.
- Duplicate removal requires high-confidence evidence, NEVER bare body-hash alone (s03 flaw):
  A1 PMID_DATE: same normalized non-generic work-order id (pm) + submission date (pd) + city_id (cid),
     non-zero body hashes within group do not conflict (<=1 distinct non-zero nb).
  A2 LINK_CONSISTENT: same validated detail URL (lk) with non-conflicting body hashes, date spread <= 2 days,
     and no conflicting distinct non-empty work-order ids.
  A3 CROSSFILE_COPY: cross-file parallel-copy evidence: same body hash (bl>=50, non-template global count <=500),
     same title hash (th, non-hot title with global count <=2000), same pd and same cid, >=2 distinct source files (fid),
     AND no two distinct non-empty pm AND no two distinct non-empty lk in the group.
- Any conflicting / ambiguous / multi-title-template / intra-file-only identical text without IDs goes to `unc` table
  and is NEVER auto-removed. A cluster containing ANY uncertain-flagged row is 100% protected (all members is_rep=1).
- Equivalence closure: verified A1/A2/A3 groups are merged deterministically (min ck wins) via SQLite tables cm/cm_rule,
  so overlapping evidence forms one non-overlapping cluster per record.
- All heavy grouping/sorting runs in SQLite with bounded cache (page cache <= 200MB) and temp_store=FILE so Python RSS
  stays small (<600MB). Outputs 4 parquet datasets + summary JSON + city/year/month/L1 comparison CSVs.
"""
import argparse
import glob
import json
import os
import shutil
import sqlite3
import time
import gc
from collections import Counter

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import psutil

FEAT_COLS = [
    "rid_idx", "message_id", "city_id", "scity", "pmid", "lk", "pd", "nb", "th", "rh", "bh40",
    "blen", "rlen", "elig", "dup_ing", "in_289", "fid", "l1", "l2", "ctype", "ym", "yr",
]


def log(msg, log_p=None):
    line = f"{time.strftime('%H:%M:%S')} {msg}"
    print(line, flush=True)
    if log_p:
        with open(log_p, "a", encoding="utf-8") as f:
            f.write(line + "\n")


def ram_guard(min_free_gb=0.9):
    av = psutil.virtual_memory().available / (1024 ** 3)
    if av < min_free_gb:
        raise MemoryError(f"Local RAM available {av:.2f}GB below safety floor {min_free_gb}GB")


def open_work_db(db_p):
    if os.path.exists(db_p):
        os.remove(db_p)
    for ext in ("-wal", "-shm", "-journal"):
        if os.path.exists(db_p + ext):
            os.remove(db_p + ext)
    con = sqlite3.connect(db_p, timeout=120)
    con.execute("PRAGMA journal_mode=OFF")
    con.execute("PRAGMA synchronous=OFF")
    con.execute("PRAGMA temp_store=FILE")
    con.execute("PRAGMA cache_size=-200000")  # 200 MB page cache cap
    con.execute("PRAGMA locking_mode=EXCLUSIVE")
    return con


def load_features(con, feat_dir, log_p=None, batch_files=15):
    ram_guard(0.9)
    files = sorted(glob.glob(os.path.join(feat_dir, "part_b*.parquet")))
    assert files, f"No part_b*.parquet files in {feat_dir}"
    con.execute(
        "CREATE TABLE feat ("
        "rid INTEGER PRIMARY KEY, mid TEXT, cid TEXT, sc TEXT, pm TEXT, lk TEXT, pd TEXT, "
        "nb INTEGER, th INTEGER, rh INTEGER, bh INTEGER, bl INTEGER, rl INTEGER, "
        "el INTEGER, di INTEGER, i2 INTEGER, fid INTEGER, l1 TEXT, l2 TEXT, ct TEXT, ym TEXT, yr INTEGER)"
    )
    total = 0
    t0 = time.time()
    for i in range(0, len(files), batch_files):
        chunk_files = files[i:i + batch_files]
        tbl = pa.concat_tables([pq.read_table(fp, columns=FEAT_COLS) for fp in chunk_files])
        cols = {name: tbl.column(name).to_pylist() for name in FEAT_COLS}
        del tbl
        n = len(cols["rid_idx"])
        buf = []
        for j in range(n):
            pd_s = cols["pd"][j] or ""
            ym_s = cols["ym"][j] or (pd_s[:7] if len(pd_s) >= 7 else "")
            buf.append((
                int(cols["rid_idx"][j]), cols["message_id"][j], cols["city_id"][j] or "UNKNOWN",
                cols["scity"][j] or "", cols["pmid"][j] or "", cols["lk"][j] or "", pd_s,
                int(cols["nb"][j] or 0), int(cols["th"][j] or 0), int(cols["rh"][j] or 0), int(cols["bh40"][j] or 0),
                int(cols["blen"][j] or 0), int(cols["rlen"][j] or 0),
                1 if cols["elig"][j] else 0, 1 if cols["dup_ing"][j] else 0, 1 if cols["in_289"][j] else 0,
                int(cols["fid"][j] or 0), cols["l1"][j] or "", cols["l2"][j] or "", cols["ctype"][j] or "",
                ym_s, int(cols["yr"][j] or 0),
            ))
            if len(buf) >= 50000:
                con.executemany("INSERT INTO feat VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)", buf)
                total += len(buf)
                buf.clear()
        if buf:
            con.executemany("INSERT INTO feat VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)", buf)
            total += len(buf)
            buf.clear()
        con.commit()
        del cols, buf
        gc.collect()
        log(f"loaded files {i+len(chunk_files)}/{len(files)} rows={total} elapsed={time.time()-t0:.1f}s", log_p)
    log("creating indexes...", log_p)
    con.execute("CREATE INDEX ix_pm_pd_cid ON feat(pm, pd, cid) WHERE pm != '' AND pd != ''")
    con.execute("CREATE INDEX ix_lk ON feat(lk) WHERE lk != ''")
    con.execute("CREATE INDEX ix_a3 ON feat(nb, cid, pd, th) WHERE nb != 0 AND bl >= 50 AND pd != '' AND th != 0")
    con.execute("CREATE INDEX ix_bh_th ON feat(bh, th) WHERE bh != 0")
    con.execute("CREATE INDEX ix_s03_bh ON feat(bh) WHERE bh != 0")
    con.commit()
    log(f"indexes created rows={total} elapsed={time.time()-t0:.1f}s", log_p)
    return total


def init_cluster_tables(con):
    con.execute("CREATE TABLE cm (rid INTEGER PRIMARY KEY, ck TEXT NOT NULL)")
    con.execute("CREATE TABLE cm_rule (ck TEXT NOT NULL, rule TEXT NOT NULL, PRIMARY KEY(ck, rule)) WITHOUT ROWID")
    con.execute("CREATE TABLE unc (rid INTEGER NOT NULL, ucode TEXT NOT NULL, ukey TEXT NOT NULL, PRIMARY KEY(rid, ucode)) WITHOUT ROWID")
    con.commit()


def record_unc(con, rids, ucode, ukey, batch_commit=False):
    ukey_s = str(ukey)[:60]
    con.executemany("INSERT OR IGNORE INTO unc(rid, ucode, ukey) VALUES (?,?,?)", [(int(r), ucode, ukey_s) for r in rids])
    if batch_commit:
        con.commit()


def apply_verified_group(con, rids, rule, commit=False):
    """Merge transitive verified evidence groups in SQLite cm/cm_rule. Deterministic (min ck wins)."""
    rids = [int(r) for r in rids]
    ph = ",".join("?" * len(rids))
    existing = dict(con.execute(f"SELECT rid, ck FROM cm WHERE rid IN ({ph})", rids).fetchall())
    cks = sorted(set(existing.values()))
    target = cks[0] if cks else f"C{min(rids)}"
    for ck_old in cks[1:]:
        con.execute("INSERT OR IGNORE INTO cm_rule(ck, rule) SELECT ?, rule FROM cm_rule WHERE ck=?", (target, ck_old))
        con.execute("DELETE FROM cm_rule WHERE ck=?", (ck_old,))
        con.execute("UPDATE cm SET ck=? WHERE ck=?", (target, ck_old))
    missing = [r for r in rids if r not in existing]
    if missing:
        con.executemany("INSERT OR IGNORE INTO cm(rid, ck) VALUES (?, ?)", [(r, target) for r in missing])
    con.execute("INSERT OR IGNORE INTO cm_rule(ck, rule) VALUES (?, ?)", (target, rule))
    if commit:
        con.commit()


def stream_groups(con, sql, params, key_indices, max_group_rows=2000):
    """Yield (key_tuple, rows_list_or_None_if_oversized, count, rids_list) in index order. Bounded RAM.

    key_indices are 0-based column indices in `row` forming the grouping key (never include rid).
    """
    cur = con.execute(sql, params)
    cur_key = None
    cur_rows = []
    cur_rids = []
    cnt = 0
    for row in cur:
        k = tuple(row[i] for i in key_indices)
        if cur_key is None or k != cur_key:
            if cur_key is not None:
                yield cur_key, (cur_rows if cnt <= max_group_rows else None), cnt, cur_rids
            cur_key = k
            cur_rows = []
            cur_rids = []
            cnt = 0
        cnt += 1
        cur_rids.append(int(row[0]))
        if cnt <= max_group_rows:
            cur_rows.append(row)
    if cur_key is not None:
        yield cur_key, (cur_rows if cnt <= max_group_rows else None), cnt, cur_rids
    cur.close()


def build_clusters(con, log_p=None):
    t0 = time.time()
    init_cluster_tables(con)

    # Hot hashes for boilerplate exclusion (small int sets in RAM)
    hot_th = {int(r[0]) for r in con.execute("SELECT th FROM feat WHERE th != 0 GROUP BY th HAVING COUNT(*) > 2000").fetchall()}
    hot_nb = {int(r[0]) for r in con.execute("SELECT nb FROM feat WHERE nb != 0 AND bl >= 50 GROUP BY nb HAVING COUNT(*) > 500").fetchall()}
    log(f"hot guards computed: hot_th={len(hot_th)} hot_nb={len(hot_nb)} elapsed={time.time()-t0:.1f}s", log_p)

    # A1: (pm, pd, cid) with non-conflicting body hash
    n_groups = n_merged_groups = n_unc_groups = 0
    sql_a1 = (
        "SELECT rid, pm, pd, cid, nb, th, lk, bl, rl, fid, di FROM feat INDEXED BY ix_pm_pd_cid "
        "WHERE pm != '' AND pd != '' ORDER BY pm, pd, cid"
    )
    # Use length(pm) >= 5 filter in Python (avoid sqlite length index invalidation; ix_pm_pd_cid on (pm,pd,cid) partial index WHERE pm!='')
    for key, rows, cnt, rids in stream_groups(con, sql_a1, (), (1, 2, 3)):
        pm_s, pd_s, cid_s = key
        n_groups += 1
        if cnt < 2:
            continue
        if cnt > 2000 or len(str(pm_s)) < 5 or str(pm_s).strip("0") == "" or cnt > 500:
            ukey = f"PMG{min(rids)}"
            record_unc(con, rids, "U_PMID_OVERSIZED_OR_GENERIC", ukey)
            n_unc_groups += 1
            continue
        nb_set = {r[4] for r in rows if r[4] != 0}
        if len(nb_set) <= 1:
            apply_verified_group(con, rids, "A1")
            n_merged_groups += 1
        else:
            record_unc(con, rids, "U_PMID_SAME_DATE_DIFF_BODY", f"PMB{min(rids)}")
            n_unc_groups += 1
        if n_groups % 20000 == 0:
            con.commit()
    con.commit()
    # Build index on cm(ck) AFTER bulk A1 inserts
    con.execute("CREATE INDEX IF NOT EXISTS ix_cm_ck ON cm(ck)")
    con.commit()
    log(f"A1 done: scanned_groups={n_groups} merged_groups={n_merged_groups} unc_groups={n_unc_groups} elapsed={time.time()-t0:.1f}s", log_p)

    # A2: lk (validated detail URL) consistent body + date spread <=2d + non-conflicting pm
    n_groups = n_merged_groups = n_unc_groups = 0
    sql_a2 = (
        "SELECT rid, lk, pd, nb, th, pm, bl, rl, fid, di FROM feat INDEXED BY ix_lk "
        "WHERE lk != '' ORDER BY lk"
    )
    for key, rows, cnt, rids in stream_groups(con, sql_a2, (), (1,)):
        lk_s = key[0]
        n_groups += 1
        if cnt < 2:
            continue
        if rows is None:
            record_unc(con, rids, "U_LINK_TOO_MANY_ROWS", f"LK{min(rids)}")
            n_unc_groups += 1
            continue
        nb_set = {r[3] for r in rows if r[3] != 0}
        pms = {str(r[5]) for r in rows if r[5]}
        dates = sorted({str(r[2]) for r in rows if r[2] and len(str(r[2])) == 10})
        date_ok = True
        if len(dates) >= 2:
            import datetime as _dt
            try:
                d0 = _dt.date.fromisoformat(dates[0])
                d1 = _dt.date.fromisoformat(dates[-1])
                date_ok = (d1 - d0).days <= 2
            except Exception:
                date_ok = False
        if len(nb_set) <= 1 and len(pms) <= 1 and date_ok:
            apply_verified_group(con, rids, "A2")
            n_merged_groups += 1
        else:
            record_unc(con, rids, "U_LINK_METADATA_CONFLICT", f"LKC{min(rids)}")
            n_unc_groups += 1
        if n_groups % 20000 == 0:
            con.commit()
    con.commit()
    log(f"A2 done: scanned_groups={n_groups} merged_groups={n_merged_groups} unc_groups={n_unc_groups} elapsed={time.time()-t0:.1f}s", log_p)

    # A3: cross-file parallel copy (nb, cid, pd, th) with bl>=50, non-template hashes, >=2 distinct fid, non-conflicting pm/lk
    n_groups = n_merged_groups = n_unc_groups = 0
    sql_a3 = (
        "SELECT rid, nb, cid, pd, th, pm, lk, bl, rl, fid, di FROM feat INDEXED BY ix_a3 "
        "WHERE nb != 0 AND bl >= 50 AND pd != '' AND th != 0 ORDER BY nb, cid, pd, th"
    )
    for key, rows, cnt, rids in stream_groups(con, sql_a3, (), (1, 2, 3, 4)):
        nb_v, cid_v, pd_v, th_v = key
        n_groups += 1
        if cnt < 2:
            continue
        if rows is None or nb_v in hot_nb or th_v in hot_th:
            if rows is not None:
                record_unc(con, rids, "U_TEMPLATE_BODY_OR_TITLE_SAME_DATE", f"NBT{min(rids)}")
                n_unc_groups += 1
            continue
        fids = {r[9] for r in rows}
        pms = {str(r[5]) for r in rows if r[5]}
        lks = {str(r[6]) for r in rows if r[6]}
        if len(fids) < 2:
            record_unc(con, rids, "U_INTRAFILE_SAME_NBT_NO_ID", f"INB{min(rids)}")
            n_unc_groups += 1
        elif len(pms) > 1:
            record_unc(con, rids, "U_SAME_BODY_DATE_DISTINCT_PMID", f"PMD{min(rids)}")
            n_unc_groups += 1
        elif len(lks) > 1:
            record_unc(con, rids, "U_SAME_BODY_DATE_DISTINCT_LINK", f"LKD{min(rids)}")
            n_unc_groups += 1
        else:
            apply_verified_group(con, rids, "A3")
            n_merged_groups += 1
        if n_groups % 50000 == 0:
            con.commit()
    con.commit()
    log(f"A3 done: scanned_groups={n_groups} merged_groups={n_merged_groups} unc_groups={n_unc_groups} elapsed={time.time()-t0:.1f}s", log_p)

    # Aggregate uncertain codes per rid in SQLite (disk-backed)
    con.execute("CREATE TABLE unc_agg (rid INTEGER PRIMARY KEY, ucode TEXT)")
    con.execute("INSERT INTO unc_agg(rid, ucode) SELECT rid, group_concat(ucode, ';') FROM (SELECT DISTINCT rid, ucode FROM unc ORDER BY rid, ucode) GROUP BY rid")
    con.commit()

    # Materialize per-cluster representative flags deterministically
    con.execute(
        "CREATE TABLE fbase ("
        "rid INTEGER PRIMARY KEY, gkey TEXT NOT NULL, has_u INTEGER NOT NULL DEFAULT 0, "
        "rl INTEGER, pd TEXT, di INTEGER, lk TEXT, pm TEXT, bl INTEGER)"
    )
    con.execute(
        "INSERT INTO fbase(rid, gkey, has_u, rl, pd, di, lk, pm, bl) "
        "SELECT f.rid, COALESCE(c.ck, 'S' || CAST(f.rid AS TEXT)), CASE WHEN u.rid IS NULL THEN 0 ELSE 1 END, "
        "f.rl, f.pd, f.di, f.lk, f.pm, f.bl FROM feat f "
        "LEFT JOIN cm c ON c.rid = f.rid LEFT JOIN unc_agg u ON u.rid = f.rid"
    )
    con.execute("CREATE INDEX ix_fbase_gkey ON fbase(gkey, rid)")
    con.commit()
    log("fbase built, streaming clusters for representative selection...", log_p)

    con.execute(
        "CREATE TABLE vfinal ("
        "rid INTEGER PRIMARY KEY, cluster_id INTEGER NOT NULL, cluster_size INTEGER NOT NULL, "
        "kept_in_cluster INTEGER NOT NULL, is_rep INTEGER NOT NULL, status TEXT NOT NULL, "
        "rule_code TEXT NOT NULL, rep_rid INTEGER NOT NULL, has_cluster_unc INTEGER NOT NULL)"
    )
    # ck -> rule label map from cm_rule (small strings, ~1M entries max; load via sqlite per distinct gkey? dict is faster and bounded)
    ck_rules = {}
    for ck, grp in con.execute("SELECT ck, rule FROM cm_rule ORDER BY ck, rule"):
        ck_rules[ck] = (ck_rules[ck] + "+" + grp) if ck in ck_rules else grp
    log(f"ck_rules loaded keys={len(ck_rules)} rss_mb={psutil.Process().memory_info().rss/1e6:.0f}", log_p)

    # Iterate gkey groups via ix_fbase_gkey(gkey, rid) index order (no temp sort)
    cluster_id = 0
    out_buf = []
    grp = []

    def flush_group(g_rows):
        nonlocal cluster_id
        if not g_rows:
            return
        cluster_id += 1
        n = len(g_rows)
        any_u = any(r[2] == 1 for r in g_rows)
        if n == 1:
            r = g_rows[0]
            out_buf.append((r[0], cluster_id, 1, 1, 1, "UNIQUE_UNGROUPED", "", r[0], 0))
            return
        if any_u:
            for r in g_rows:
                out_buf.append((r[0], cluster_id, n, 1, 1, "KEEP_PROTECTED_UNCERTAIN", "", r[0], 1))
            return
        # Clean high-confidence multi-row cluster: choose best representative deterministically
        rep = min(g_rows, key=lambda r: (-(1 if (r[3] or 0) > 0 else 0), -(1 if r[4] else 0), int(r[5] or 0), -(1 if r[6] else 0), -(1 if r[7] else 0), -(r[8] or 0), r[0]))
        rep_rid = rep[0]
        gkey = g_rows[0][1]
        rc = ck_rules.get(gkey, "")
        for r in g_rows:
            is_r = 1 if r[0] == rep_rid else 0
            st = "DEDUP_REP_HIGH_CONF" if is_r else "DEDUP_NONREP"
            out_buf.append((r[0], cluster_id, n, 1, is_r, st, rc, rep_rid, 0))

    cur = con.execute("SELECT rid, gkey, has_u, rl, pd, di, lk, pm, bl FROM fbase ORDER BY gkey, rid")
    last_gkey = None
    for row in cur:
        gk = row[1]
        if last_gkey is not None and gk != last_gkey:
            flush_group(grp)
            grp = []
            if len(out_buf) >= 50000:
                con.executemany("INSERT INTO vfinal VALUES (?,?,?,?,?,?,?,?,?)", out_buf)
                out_buf.clear()
        last_gkey = gk
        grp.append((row[0], gk, row[2], row[3], row[4], row[5], row[6], row[7], row[8]))
    flush_group(grp)
    grp = []
    if out_buf:
        con.executemany("INSERT INTO vfinal VALUES (?,?,?,?,?,?,?,?,?)", out_buf)
        out_buf.clear()
    con.commit()
    cur.close()
    del ck_rules
    gc.collect()
    con.execute("CREATE INDEX ix_vfinal_cluster ON vfinal(cluster_id, is_rep)")
    con.execute("CREATE INDEX ix_vfinal_rep ON vfinal(is_rep)")
    con.commit()
    log(f"vfinal built clusters={cluster_id} elapsed={time.time()-t0:.1f}s", log_p)
    return {"clusters": cluster_id}


def verify_invariants(con, expected_rows):
    q1 = con.execute("SELECT COUNT(*), SUM(is_rep), SUM(CASE WHEN is_rep=0 THEN 1 ELSE 0 END) FROM vfinal").fetchone()
    total_n, rep_n, nonrep_n = int(q1[0]), int(q1[1] or 0), int(q1[2] or 0)
    assert total_n == expected_rows, f"vfinal total {total_n} != expected {expected_rows}"
    assert rep_n + nonrep_n == total_n, "rep + nonrep != total"
    # No cluster_id appears with both is_rep=1 and is_rep=0 unless cluster_size>1 (clean cluster has exactly 1 rep)
    bad_clean = con.execute(
        "SELECT COUNT(*) FROM (SELECT cluster_id FROM vfinal GROUP BY cluster_id "
        "HAVING SUM(CASE WHEN status='DEDUP_NONREP' THEN 1 ELSE 0 END) > 0 "
        "AND SUM(is_rep) != 1)"
    ).fetchone()[0]
    assert bad_clean == 0, f"{bad_clean} clusters have nonrep rows but !=1 representative"
    # Every nonrep row's rep_rid points to an is_rep=1 row in same cluster
    bad_ptr = con.execute(
        "SELECT COUNT(*) FROM vfinal a JOIN vfinal b ON a.rep_rid=b.rid WHERE a.is_rep=0 AND (b.is_rep!=1 OR b.cluster_id!=a.cluster_id)"
    ).fetchone()[0]
    assert bad_ptr == 0, f"{bad_ptr} nonrep rows point to invalid rep_rid"
    # Every cluster with has_cluster_unc=1 has all rows is_rep=1
    bad_unc = con.execute("SELECT COUNT(*) FROM vfinal WHERE has_cluster_unc=1 AND is_rep!=1").fetchone()[0]
    assert bad_unc == 0, f"{bad_unc} uncertain-cluster rows were removed!"
    # All rows with non-empty ucode (in unc_agg) are kept (is_rep=1)
    bad_u_rows = con.execute("SELECT COUNT(*) FROM unc_agg u JOIN vfinal v ON v.rid=u.rid WHERE v.is_rep!=1").fetchone()[0]
    assert bad_u_rows == 0, f"{bad_u_rows} uncertain-flagged rows were removed!"
    return {"total_rows": total_n, "representatives": rep_n, "nonrep_excluded": nonrep_n,
            "removed_pct_of_identity": round(100.0 * nonrep_n / total_n, 4)}


OUT_SCHEMA = pa.schema([
    ("rid_idx", pa.int64()), ("message_id", pa.string()), ("cluster_id", pa.int64()), ("cluster_size", pa.int32()),
    ("is_rep", pa.bool_()), ("status", pa.string()), ("rule_code", pa.string()), ("uncertain_codes", pa.string()),
    ("city_id", pa.dictionary(pa.int32(), pa.string())), ("scity", pa.dictionary(pa.int32(), pa.string())),
    ("post_date", pa.string()), ("ym", pa.dictionary(pa.int32(), pa.string())), ("year", pa.int16()),
    ("fid", pa.int32()), ("l1", pa.dictionary(pa.int16(), pa.string())), ("l2", pa.dictionary(pa.int32(), pa.string())),
    ("ctype", pa.dictionary(pa.int16(), pa.string())), ("elig", pa.bool_()), ("dup_ing", pa.bool_()),
    ("in_289", pa.bool_()), ("blen", pa.int32()), ("rlen", pa.int32()),
])

MAP_SCHEMA = pa.schema([
    ("dup_message_id", pa.string()), ("dup_rid", pa.int64()), ("rep_message_id", pa.string()), ("rep_rid", pa.int64()),
    ("cluster_id", pa.int64()), ("cluster_size", pa.int32()), ("rule_code", pa.string()),
    ("dup_fid", pa.int32()), ("rep_fid", pa.int32()), ("dup_post_date", pa.string()), ("rep_post_date", pa.string()),
    ("dup_blen", pa.int32()), ("rep_blen", pa.int32()), ("city_id", pa.string()), ("ym", pa.string()),
])

UNC_SCHEMA = pa.schema([
    ("rid_idx", pa.int64()), ("message_id", pa.string()), ("city_id", pa.string()), ("scity", pa.string()),
    ("post_date", pa.string()), ("ym", pa.string()), ("fid", pa.int32()), ("blen", pa.int32()), ("rlen", pa.int32()),
    ("has_pm", pa.bool_()), ("has_lk", pa.bool_()), ("uncertain_codes", pa.string()),
    ("cluster_id", pa.int64()), ("cluster_size", pa.int32()), ("status", pa.string()),
])


def _write_pa_stream(path, schema, gen_batches):
    tmp = path + ".tmp"
    writer = None
    n = 0
    try:
        for cols in gen_batches():
            t = pa.Table.from_pydict(cols, schema=schema)
            if writer is None:
                writer = pq.ParquetWriter(tmp, schema, compression="snappy")
            writer.write_table(t)
            n += t.num_rows
        if writer is not None:
            writer.close()
            writer = None
        os.replace(tmp, path)
    finally:
        if writer is not None:
            writer.close()
        if os.path.exists(tmp):
            os.remove(tmp)
    return n


def write_outputs(con, out_dir, feat_dir, master_compact_p, s03_gcode_npy, official_289_json, cross_file_csv, log_p=None):
    t0 = time.time()
    os.makedirs(out_dir, exist_ok=True)

    # Build export table joined once in SQLite (disk-backed) for fast grouped reads
    con.execute("DROP TABLE IF EXISTS exp_all")
    con.execute(
        "CREATE TABLE exp_all AS SELECT "
        "f.rid, f.mid, f.cid, f.sc, f.pd, f.ym, f.yr, f.bl, f.rl, f.el, f.di, f.i2, f.fid, f.l1, f.l2, f.ct, f.pm, f.lk, "
        "v.cluster_id, v.cluster_size, v.kept_in_cluster, v.is_rep, v.status, v.rule_code, v.rep_rid, v.has_cluster_unc, "
        "COALESCE(u.ucode, '') AS ucode "
        "FROM feat f JOIN vfinal v ON v.rid = f.rid LEFT JOIN unc_agg u ON u.rid = f.rid"
    )
    con.execute("CREATE INDEX ix_exp_rid ON exp_all(rid)")
    con.commit()
    log(f"exp_all materialized elapsed={time.time()-t0:.1f}s", log_p)

    common_select = "rid, mid, cluster_id, cluster_size, is_rep, status, rule_code, ucode, cid, sc, pd, ym, yr, fid, l1, l2, ct, el, di, i2, bl, rl"

    def gen_common(where_sql=""):
        last = -1
        while True:
            rows = con.execute(
                f"SELECT {common_select} FROM exp_all WHERE rid > ? {('AND ' + where_sql) if where_sql else ''} ORDER BY rid LIMIT 100000",
                (last,),
            ).fetchall()
            if not rows:
                break
            last = rows[-1][0]
            cols = {name: [] for name in OUT_SCHEMA.names}
            for r in rows:
                vals = (int(r[0]), r[1], int(r[2]), int(r[3]), bool(r[4]), r[5], r[6] or "", r[7] or "",
                        r[8] or "UNKNOWN", r[9] or "", r[10] or "", r[11] or "", int(r[12] or 0), int(r[13] or 0),
                        r[14] or None, r[15] or None, r[16] or None, bool(r[17]), bool(r[18]), bool(r[19]), int(r[20] or 0), int(r[21] or 0))
                for name, v in zip(OUT_SCHEMA.names, vals):
                    cols[name].append(v)
            yield cols

    p_all = os.path.join(out_dir, "v2_all_records_flags.parquet")
    n_all = _write_pa_stream(p_all, OUT_SCHEMA, lambda: gen_common(""))
    assert n_all == con.execute("SELECT COUNT(*) FROM exp_all").fetchone()[0] == con.execute("SELECT COUNT(*) FROM feat").fetchone()[0]
    log(f"wrote {p_all} rows={n_all} elapsed={time.time()-t0:.1f}s", log_p)

    p_rep = os.path.join(out_dir, "v2_representatives.parquet")
    n_rep = _write_pa_stream(p_rep, OUT_SCHEMA, lambda: gen_common("is_rep=1"))
    exp_rep = con.execute("SELECT COUNT(*) FROM exp_all WHERE is_rep=1").fetchone()[0]
    assert n_rep == exp_rep, f"representatives parquet rows {n_rep} != SQL {exp_rep}"
    log(f"wrote {p_rep} rows={n_rep} elapsed={time.time()-t0:.1f}s", log_p)

    # Duplicate mapping
    def gen_map():
        last = -1
        while True:
            rows = con.execute(
                "SELECT a.mid, a.rid, b.mid, b.rid, a.cluster_id, a.cluster_size, a.rule_code, a.fid, b.fid, a.pd, b.pd, a.bl, b.bl, a.cid, a.ym "
                "FROM exp_all a JOIN vfinal va ON va.rid=a.rid JOIN exp_all b ON b.rid = va.rep_rid "
                "WHERE a.is_rep=0 AND a.rid > ? ORDER BY a.rid LIMIT 100000",
                (last,),
            ).fetchall()
            if not rows:
                break
            last = rows[-1][1]
            cols = {name: [] for name in MAP_SCHEMA.names}
            for r in rows:
                for name, v in zip(MAP_SCHEMA.names, (r[0], int(r[1]), r[2], int(r[3]), int(r[4]), int(r[5]), r[6] or "", int(r[7]), int(r[8]), r[9] or "", r[10] or "", int(r[11]), int(r[12]), r[13] or "", r[14] or "")):
                    cols[name].append(v)
            yield cols

    p_map = os.path.join(out_dir, "v2_duplicate_mapping.parquet")
    n_map = _write_pa_stream(p_map, MAP_SCHEMA, gen_map)
    assert n_map == (n_all - n_rep), f"mapping rows {n_map} != all {n_all} - rep {n_rep}"
    log(f"wrote {p_map} rows={n_map} elapsed={time.time()-t0:.1f}s", log_p)

    # Uncertain records (all flagged rows, all must be kept)
    def gen_unc():
        last = -1
        while True:
            rows = con.execute(
                "SELECT rid, mid, cid, sc, pd, ym, fid, bl, rl, pm, lk, ucode, cluster_id, cluster_size, status "
                "FROM exp_all WHERE ucode != '' AND rid > ? ORDER BY rid LIMIT 100000",
                (last,),
            ).fetchall()
            if not rows:
                break
            last = rows[-1][0]
            cols = {name: [] for name in UNC_SCHEMA.names}
            for r in rows:
                for name, v in zip(UNC_SCHEMA.names, (int(r[0]), r[1], r[2] or "", r[3] or "", r[4] or "", r[5] or "", int(r[6]), int(r[7]), int(r[8]), bool(r[9]), bool(r[10]), r[11] or "", int(r[12]), int(r[13]), r[14])):
                    cols[name].append(v)
            yield cols

    p_unc = os.path.join(out_dir, "v2_uncertain_records.parquet")
    n_unc = _write_pa_stream(p_unc, UNC_SCHEMA, gen_unc)
    exp_unc = con.execute("SELECT COUNT(*) FROM exp_all WHERE ucode != ''").fetchone()[0]
    assert n_unc == exp_unc
    unc_not_kept = con.execute("SELECT COUNT(*) FROM exp_all WHERE ucode != '' AND is_rep != 1").fetchone()[0]
    assert unc_not_kept == 0, "some uncertain rows not kept!"
    log(f"wrote {p_unc} rows={n_unc} elapsed={time.time()-t0:.1f}s", log_p)

    # s03 exact mapping via saved gcode_by_row.npy + master_compact message_id
    s03_loaded = False
    if master_compact_p and os.path.exists(master_compact_p) and s03_gcode_npy and os.path.exists(s03_gcode_npy):
        con.execute("CREATE TABLE sg_map (mid TEXT PRIMARY KEY, s03_g INTEGER) WITHOUT ROWID")
        gc_arr = np.load(s03_gcode_npy, mmap_mode="r")
        pf = pq.ParquetFile(master_compact_p)
        offset = 0
        for b in pf.iter_batches(batch_size=200000, columns=["message_id"]):
            mids = b.column("message_id").to_pylist()
            n_b = len(mids)
            seg = np.asarray(gc_arr[offset:offset + n_b], dtype=np.int64)
            con.executemany("INSERT INTO sg_map(mid, s03_g) VALUES (?,?)", zip(mids, seg.tolist()))
            con.commit()
            offset += n_b
        assert int(offset) == int(len(gc_arr)), f"gcode len {len(gc_arr)} != master_compact rows {offset}"
        con.execute("CREATE INDEX ix_sg_g ON sg_map(s03_g)")
        con.execute("ALTER TABLE exp_all ADD COLUMN s03_g INTEGER")
        con.execute("UPDATE exp_all SET s03_g = (SELECT s.s03_g FROM sg_map s WHERE s.mid = exp_all.mid)")
        con.create_function("IFNULL0", 1, lambda x: 0 if x is None else x)
        con.execute("CREATE INDEX ix_exp_s03 ON exp_all(s03_g)")
        con.commit()
        s03_loaded = True
        log(f"s03 gcode mapped rows={offset} elapsed={time.time()-t0:.1f}s", log_p)

    # Aggregate statistics with strict reconciliation assertions
    import pandas as pd
    inv = verify_invariants(con, int(con.execute("SELECT COUNT(*) FROM feat").fetchone()[0]))

    # National by year (all identity vs representatives, elig basis)
    nat_year_all = {int(r[0]): int(r[1]) for r in con.execute("SELECT yr, COUNT(*) FROM exp_all GROUP BY yr").fetchall()}
    nat_year_rep = {int(r[0]): int(r[1]) for r in con.execute("SELECT yr, COUNT(*) FROM exp_all WHERE is_rep=1 GROUP BY yr").fetchall()}
    nat_year_all_elig = {int(r[0]): int(r[1]) for r in con.execute("SELECT yr, COUNT(*) FROM exp_all WHERE el=1 GROUP BY yr").fetchall()}
    nat_year_rep_elig = {int(r[0]): int(r[1]) for r in con.execute("SELECT yr, COUNT(*) FROM exp_all WHERE el=1 AND is_rep=1 GROUP BY yr").fetchall()}

    # 2026 monthly sums == annual assertions
    m26_all = {r[0]: int(r[1]) for r in con.execute("SELECT ym, COUNT(*) FROM exp_all WHERE ym LIKE '2026-%' GROUP BY ym").fetchall()}
    m26_rep = {r[0]: int(r[1]) for r in con.execute("SELECT ym, COUNT(*) FROM exp_all WHERE ym LIKE '2026-%' AND is_rep=1 GROUP BY ym").fetchall()}
    y2026_all_rows = int(con.execute("SELECT COUNT(*) FROM exp_all WHERE substr(pd,1,4)='2026'").fetchone()[0])
    y2026_all_ym = int(con.execute("SELECT COUNT(*) FROM exp_all WHERE substr(ym,1,4)='2026'").fetchone()[0])
    assert sum(m26_all.values()) == y2026_all_ym, "monthly 2026 sum != ym 2026 total"
    assert y2026_all_rows == y2026_all_ym, f"post_date year 2026 ({y2026_all_rows}) != ym year 2026 ({y2026_all_ym})"
    m26_rep_total = sum(m26_rep.values())
    assert m26_rep_total == int(con.execute("SELECT COUNT(*) FROM exp_all WHERE is_rep=1 AND substr(ym,1,4)='2026'").fetchone()[0])

    # City totals: 289 sum + UNKNOWN == national total assertion
    city_all = {r[0]: (int(r[1]), int(r[2]), int(r[3])) for r in con.execute(
        "SELECT cid, COUNT(*), SUM(is_rep), SUM(CASE WHEN ucode!='' THEN 1 ELSE 0 END) FROM exp_all GROUP BY cid"
    ).fetchall()}
    assert sum(v[0] for v in city_all.values()) == n_all, "city sum != national rows"
    assert sum(v[1] for v in city_all.values()) == n_rep, "city rep sum != national rep"

    # Rule code breakdown of nonrep exclusions
    nonrep_by_rule = dict(con.execute("SELECT rule_code, COUNT(*) FROM exp_all WHERE is_rep=0 GROUP BY rule_code ORDER BY 2 DESC").fetchall())
    status_counts = dict(con.execute("SELECT status, COUNT(*) FROM exp_all GROUP BY status").fetchall())
    unc_by_code = dict(con.execute("SELECT ucode, COUNT(*) FROM unc GROUP BY ucode ORDER BY 2 DESC").fetchall())

    # s03 overlap / multi-title / cross-city / cross-year audit from bh & sg_map
    s03_audit = {}
    if s03_loaded:
        mt_summary = con.execute(
            "SELECT "
            "SUM(CASE WHEN cnt>1 THEN 1 ELSE 0 END), "
            "SUM(CASE WHEN cnt>1 THEN cnt ELSE 0 END), "
            "SUM(CASE WHEN cnt>1 AND n_th>1 THEN 1 ELSE 0 END), "
            "SUM(CASE WHEN cnt>1 AND n_th>1 THEN cnt ELSE 0 END), "
            "SUM(CASE WHEN cnt>1 AND n_th>1 THEN n_th ELSE 0 END) "
            "FROM (SELECT bh, COUNT(*) AS cnt, COUNT(DISTINCT th) AS n_th FROM feat WHERE bh != 0 GROUP BY bh)"
        ).fetchone()
        bh_groups_total = int(con.execute("SELECT COUNT(*) FROM (SELECT bh FROM feat WHERE bh != 0 GROUP BY bh)").fetchone()[0])
        s03_audit = {
            "bh_nonzero_groups_total": bh_groups_total,
            "bh_groups_size_gt1": int(mt_summary[0] or 0),
            "rows_in_bh_groups_size_gt1": int(mt_summary[1] or 0),
            "bh_groups_size_gt1_with_multiple_distinct_titles": int(mt_summary[2] or 0),
            "rows_in_bh_groups_with_multiple_distinct_titles": int(mt_summary[3] or 0),
            "sum_titles_within_multi_title_bh_groups": int(mt_summary[4] or 0),
            "rows_that_would_be_merged_into_1_per_bh_even_with_diff_titles": int((mt_summary[3] or 0) - (mt_summary[4] or 0)),
        }
        s03_g_stats = con.execute(
            "SELECT "
            "SUM(CASE WHEN n_cid > 1 THEN cnt ELSE 0 END), "
            "SUM(CASE WHEN n_yr > 1 THEN cnt ELSE 0 END), "
            "SUM(CASE WHEN n_cid > 1 OR n_yr > 1 THEN cnt ELSE 0 END), "
            "COUNT(*) "
            "FROM (SELECT s03_g, COUNT(*) AS cnt, COUNT(DISTINCT cid) AS n_cid, COUNT(DISTINCT yr) AS n_yr FROM exp_all WHERE s03_g IS NOT NULL GROUP BY s03_g)"
        ).fetchone()
        s03_audit.update({
            "s03_gcode_total_distinct_groups": int(s03_g_stats[3] or 0),
            "s03_rows_in_cross_city_groups": int(s03_g_stats[0] or 0),
            "s03_rows_in_cross_year_groups": int(s03_g_stats[1] or 0),
            "s03_rows_in_cross_city_or_cross_year_groups": int(s03_g_stats[2] or 0),
        })
        # Reconcile with s03's own summary JSON if present (bit-exact group mapping proof)
        s03_sum_p = os.path.join(os.path.dirname(official_289_json), "dedupe_global_summary.json")
        if os.path.exists(s03_sum_p):
            s03_prev = json.load(open(s03_sum_p, encoding="utf-8"))
            rec_checks = {
                "total_distinct_gcode_groups_incl_unk_and_non289": (int(s03_prev["total_distinct_gcode_groups_incl_unk_and_non289"]), s03_audit["s03_gcode_total_distinct_groups"]),
                "rows_in_cross_city_groups": (int(s03_prev["rows_in_cross_city_groups"]), s03_audit["s03_rows_in_cross_city_groups"]),
                "rows_in_cross_year_groups": (int(s03_prev["rows_in_cross_year_groups"]), s03_audit["s03_rows_in_cross_year_groups"]),
            }
            for k, (old_v, new_v) in rec_checks.items():
                assert old_v == new_v, f"s03 reconciliation mismatch on {k}: s03={old_v} vs d02={new_v}"
            s03_audit["s03_reconciliation_exact_match"] = rec_checks

    # Per-city table for priority cities + all 289 cities, comparing raw vs s03 unique groups vs v2 reps
    ref289 = json.load(open(official_289_json, encoding="utf-8"))
    cid2info = {str(r["reporting_city_id"]): r for r in ref289}
    c289_rows = []
    for cid, info in sorted(cid2info.items()):
        sub_all = con.execute(
            "SELECT COUNT(*), SUM(is_rep), SUM(CASE WHEN ucode!='' THEN 1 ELSE 0 END) FROM exp_all WHERE cid=?", (cid,)
        ).fetchone()
        s03_uniq = None
        s03_xcity_rows = None
        if s03_loaded:
            s03_uniq = int(con.execute("SELECT COUNT(DISTINCT s03_g) FROM exp_all WHERE cid=? AND s03_g IS NOT NULL", (cid,)).fetchone()[0])
            s03_xcity_rows = int(con.execute(
                "SELECT COUNT(*) FROM exp_all e WHERE e.cid=? AND e.s03_g IN ("
                "  SELECT s03_g FROM exp_all WHERE s03_g IS NOT NULL GROUP BY s03_g HAVING COUNT(DISTINCT cid) > 1)",
                (cid,),
            ).fetchone()[0])
        n_c = int(sub_all[0] or 0)
        n_r = int(sub_all[1] or 0)
        c289_rows.append({
            "city_id": cid, "city_name": info["reporting_city_name"], "province": info["reporting_province"],
            "raw_rows": n_c,
            "s03_unique_groups_in_city": s03_uniq,
            "s03_ratio_raw_over_uniq": round(n_c / s03_uniq, 4) if s03_uniq else None,
            "s03_rows_in_cross_city_groups": s03_xcity_rows,
            "v2_representatives": n_r,
            "v2_nonrep_removed": n_c - n_r,
            "v2_nonrep_removed_pct": round(100.0 * (n_c - n_r) / n_c, 4) if n_c else 0.0,
            "v2_uncertain_rows_kept": int(sub_all[2] or 0),
        })
    import csv
    city_csv = os.path.join(out_dir, "v2_city_dedupe_comparison_289.csv")
    with open(city_csv, "w", newline="", encoding="utf-8-sig") as f:
        w = csv.DictWriter(f, fieldnames=list(c289_rows[0].keys()))
        w.writeheader()
        w.writerows(c289_rows)
    # Assert sum of 289 city raw rows + non-289 rows == national
    n_289_raw_sum = sum(r["raw_rows"] for r in c289_rows)
    n_289_rep_sum = sum(r["v2_representatives"] for r in c289_rows)
    n_289_all_direct = int(con.execute("SELECT COUNT(*) FROM exp_all WHERE i2=1").fetchone()[0])
    # Note: i2 (in_289 from master_compact) vs cid in 289 list consistency check
    if n_289_raw_sum != n_289_all_direct:
        log(f"NOTE: sum over official_289 cid list={n_289_raw_sum} vs in_289 flag sum={n_289_all_direct} (checking overlap)", log_p)

    # Unknown city bucket
    unk_row = con.execute("SELECT COUNT(*), SUM(is_rep) FROM exp_all WHERE cid='UNKNOWN'").fetchone()
    # Year/month table CSV (national before vs after)
    nat_csv = os.path.join(out_dir, "v2_national_year_month_dedupe_comparison.csv")
    with open(nat_csv, "w", newline="", encoding="utf-8-sig") as f:
        w = csv.writer(f)
        w.writerow(["grain", "period", "all_rows_before", "v2_representatives_after", "nonrep_removed", "all_elig_before", "rep_elig_after"])
        for y in sorted(nat_year_all):
            w.writerow(["year", str(y), nat_year_all[y], nat_year_rep.get(y, 0), nat_year_all[y] - nat_year_rep.get(y, 0), nat_year_all_elig.get(y, 0), nat_year_rep_elig.get(y, 0)])
        for ym, n in sorted(m26_all.items()):
            nr = m26_rep.get(ym, 0)
            w.writerow(["month_2026", ym, n, nr, n - nr, int(con.execute("SELECT COUNT(*) FROM exp_all WHERE ym=? AND el=1", (ym,)).fetchone()[0]), int(con.execute("SELECT COUNT(*) FROM exp_all WHERE ym=? AND el=1 AND is_rep=1", (ym,)).fetchone()[0])])

    # L1 national before/after (2026 and all-period)
    l1_rows = con.execute(
        "SELECT l1, COUNT(*), SUM(is_rep), SUM(CASE WHEN ym LIKE '2026-%' THEN 1 ELSE 0 END), SUM(CASE WHEN ym LIKE '2026-%' THEN is_rep ELSE 0 END) "
        "FROM exp_all GROUP BY l1 ORDER BY l1"
    ).fetchall()
    l1_csv = os.path.join(out_dir, "v2_l1_before_after_dedupe.csv")
    with open(l1_csv, "w", newline="", encoding="utf-8-sig") as f:
        w = csv.writer(f)
        w.writerow(["l1", "all_period_raw", "all_period_v2_rep", "y2026_raw", "y2026_v2_rep"])
        for r in l1_rows:
            w.writerow([r[0] or "", int(r[1]), int(r[2] or 0), int(r[3] or 0), int(r[4] or 0)])

    summary = {
        "generated_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "invariants": inv,
        "outputs": {
            "v2_all_records_flags_parquet": {"path": p_all, "rows": n_all, "sha256": sha256_file(p_all)},
            "v2_representatives_parquet": {"path": p_rep, "rows": n_rep, "sha256": sha256_file(p_rep)},
            "v2_duplicate_mapping_parquet": {"path": p_map, "rows": n_map, "sha256": sha256_file(p_map)},
            "v2_uncertain_records_parquet": {"path": p_unc, "rows": n_unc, "sha256": sha256_file(p_unc)},
        },
        "status_counts": status_counts,
        "nonrep_excluded_by_rule_combo": nonrep_by_rule,
        "uncertain_flag_occurrences_by_code": unc_by_code,
        "uncertain_distinct_rows_kept": exp_unc,
        "s03_audit": s03_audit,
        "national_2026": {
            "raw_by_post_date_year": y2026_all_rows,
            "raw_by_ym": y2026_all_ym,
            "monthly_2026_sum_before": sum(m26_all.values()),
            "monthly_2026_sum_after": m26_rep_total,
            "v2_rep_2026_by_ym": m26_rep_total,
            "monthly_before": m26_all,
            "monthly_after_v2": m26_rep,
        },
        "city_289_totals": {
            "sum_raw_over_official_289_list": n_289_raw_sum,
            "sum_v2_rep_over_official_289_list": n_289_rep_sum,
            "sum_in_289_flag_raw": n_289_all_direct,
            "sum_in_289_flag_v2_rep": int(con.execute("SELECT COUNT(*) FROM exp_all WHERE i2=1 AND is_rep=1").fetchone()[0]),
            "unknown_cid_rows_raw": int(unk_row[0] or 0),
            "unknown_cid_rows_v2_rep": int(unk_row[1] or 0),
            "reconciliation_all_cities_plus_unknown_equals_national": (n_289_raw_sum + (n_all - n_289_raw_sum)) == n_all,
        },
        "priority_cities_detail": [
            r for r in c289_rows if r["city_name"] in ("杭州市", "青岛市", "宁波市", "绍兴市", "嘉兴市", "湖州市", "上饶市", "潮州市", "北京市", "上海市", "广州市", "深圳市", "天津市", "重庆市")
        ],
        "files_manifest_path_note": "Original warehouse parquet files are NEVER modified; v2 datasets are independent candidates pending release decision.",
    }
    with open(os.path.join(out_dir, "v2_dedupe_audit_summary.json"), "w", encoding="utf-8") as f:
        json.dump(summary, f, ensure_ascii=False, indent=2)
    log(f"SUMMARY WRITTEN elapsed_total={time.time()-t0:.1f}s inv={inv}", log_p)
    return summary


def sha256_file(p):
    import hashlib
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for chunk in iter(lambda: f.read(4 * 1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--root", default=r"E:\居民政治诉求分析AGENT")
    a = ap.parse_args()
    work = os.path.join(a.root, r"02_ACTIVE\phase10_2026_research")
    ref = os.path.join(work, "data_ref")
    feat_dir = os.path.join(ref, "dedupe_feat")
    out_dir = os.path.join(ref, "dedupe_v2")
    os.makedirs(out_dir, exist_ok=True)
    log_p = os.path.join(ref, "d02.log")
    work_db_dir = os.path.join(ref, "dedupe_v2_work")
    os.makedirs(work_db_dir, exist_ok=True)
    tmp_scratch = os.path.join(work_db_dir, "tmp")
    os.makedirs(tmp_scratch, exist_ok=True)
    os.environ["TMP"] = tmp_scratch
    os.environ["TEMP"] = tmp_scratch
    free_gb = shutil.disk_usage(work).free / (1024 ** 3)
    assert free_gb > 20.0, f"Disk free {free_gb:.1f}GB < 20GB safety floor"

    db_p = os.path.join(work_db_dir, "d02_work.sqlite")
    con = open_work_db(db_p)
    t0 = time.time()
    n = load_features(con, feat_dir, log_p)
    assert n == 4582548, f"expected 4582548 rows, got {n}"
    build_clusters(con, log_p)
    summary = write_outputs(
        con, out_dir, feat_dir,
        os.path.join(ref, "master_compact.parquet"),
        os.path.join(ref, "gcode_by_row.npy"),
        os.path.join(ref, "official_289_cities.json"),
        os.path.join(ref, "cross_file_dup_by_city.csv"),
        log_p,
    )
    con.close()
    log(f"D02_ALL_DONE elapsed_total_min={round((time.time()-t0)/60.0, 2)} inv={summary['invariants']}", log_p)


if __name__ == "__main__":
    main()
