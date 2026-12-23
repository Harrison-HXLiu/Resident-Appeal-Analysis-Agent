"""Phase 9.4 unified continuously-updated high-quality candidate dataset builder (offline, zero network).

Combines:
- Immutable Quality V2 verified members (369,213 members -> 369,207 canonical baseline, traceable)
- Pass 3 date-recovery increment (20 net-new verified masked rows)
- AutoDL live online clean msg_records increments (projected to exact V2 canonical schema, already masked at ingest)

Applies exact Quality V2 content quarantine/flag policy, standard field/hash/date/label/efficiency gates,
V2 canonical preference & cross-pool dedupe rules (content_date_hash + norm_body_hash within +-7d; never merges
short bodies with norm_body_hash None), historical index membership verification, and emits:
- Rolling canonical parquet (exact V2 canonical schema, masked-only, PENDING_ANNOTATION, statistics_eligible=False)
- All source members parquet + cross-source bridge parquet (member = canonical + bridge invariant)
- Incremental batch files for genuinely new canonical groups and separate reply-update batch files
- Unified manifest + bounded increment ledger JSONL, atomic release swap, retention-bounded releases & batches.
"""
from __future__ import annotations

import datetime as dt
import hashlib
import json
import os
import re
import shutil
import sys
import time
from collections import Counter, defaultdict
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

_coll_candidates = [
    "/root/autodl-tmp/p93_persistent/ssd/rads_phase92_code",
    "/ssd/rads_phase92_code",
    "/root/autodl-tmp/rads/phase90_three_views/code",
    "/ssd/rads_phase91/deep_code",
]
for _sys_p in reversed(_coll_candidates):
    if os.path.isfile(os.path.join(_sys_p, "collection", "phase9", "hashes.py")) and _sys_p not in sys.path:
        sys.path.insert(0, _sys_p)
_na_candidates = [
    "/root/autodl-tmp/p93_persistent/home_ubuntu/rads_phase90_code_v2/data-pipeline/src",
    "/home/ubuntu/rads_phase90_code_v2/data-pipeline/src",
    "/ssd/rads_phase92_code",
]
for _sys_p in reversed(_na_candidates):
    if os.path.isfile(os.path.join(_sys_p, "national_agent", "pipeline", "normalization.py")) and _sys_p not in sys.path:
        sys.path.insert(0, _sys_p)
_pr_candidates = [
    "/root/autodl-tmp/p93_persistent/ssd/rads_phase92_code/configs/privacy_rules.yaml",
    "/ssd/rads_phase92_code/configs/privacy_rules.yaml",
    "/root/autodl-tmp/rads/code/rads_repo/data-pipeline/configs/privacy_rules.yaml",
]
_cur_pr = os.environ.get("NATIONAL_PRIVACY_RULES")
if not _cur_pr or not os.path.isfile(_cur_pr):
    for _pr in _pr_candidates:
        if os.path.isfile(_pr):
            os.environ["NATIONAL_PRIVACY_RULES"] = _pr
            break

CAND_ROOT = Path("/root/autodl-tmp/p93_persistent/candidate_asset")
BASE_DIR = Path("/root/autodl-tmp/p93_persistent/candidate_asset_base")
WORK = Path("/ssd/rads_phase91/online_crawl")
HIST_INDEX_DIR = Path("/ssd/rads_phase90/reference/historical_index_v2")

BRACKET_PH_RE = re.compile(r"\[[^\]\n]{0,40}?\]")
NON_LETTER_RE = re.compile(r"[^一-龥A-Za-z]")
DATE_ISO_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")

BRIDGE_SCHEMA = pa.schema([
    ("duplicate_record_id", pa.string()), ("canonical_record_id", pa.string()), ("dedupe_reason", pa.string()),
    ("source_channel", pa.string()), ("source_id", pa.string()), ("city", pa.string()),
    ("post_date", pa.string()), ("content_date_hash", pa.string()), ("norm_body_hash", pa.string()),
])


def utc_iso(ts: float | None = None) -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(ts if ts is not None else time.time()))


def sha256_file(p: Path) -> str:
    h = hashlib.sha256()
    with p.open("rb") as f:
        for b in iter(lambda: f.read(4 * 1024 * 1024), b""):
            h.update(b)
    return h.hexdigest()


def decide_quarantine_and_flag(title_m: str, body_m: str) -> tuple[bool, str, bool]:
    """Exact Quality V2 quarantine/flag rule (positive/negative unit-tested in Phase 9.3)."""
    b = (body_m or "").strip()
    if not b:
        return True, "QUARANTINE_EMPTY_BODY", False
    b_no_ph = BRACKET_PH_RE.sub("", b).strip()
    has_placeholder = bool(BRACKET_PH_RE.search(b))
    alnum_out = re.sub(r"[\W_]+", "", b_no_ph, flags=re.UNICODE)
    letters_out = NON_LETTER_RE.sub("", b_no_ph)
    if len(alnum_out) == 0:
        if has_placeholder and len(re.sub(r"[\s\W_]+", "", b_no_ph, flags=re.UNICODE)) == 0:
            return False, "", True
        return True, "QUARANTINE_PURE_PUNCTUATION_BODY", False
    if len(letters_out) == 0:
        return True, "QUARANTINE_DIGITS_AND_SYMBOLS_ONLY_NO_WORDS_BODY", False
    return False, "", (len(letters_out) < 8)


def _v2_schema(base_dir: Path = BASE_DIR) -> pa.Schema:
    p = base_dir / "unified_candidates_all_members_verified.parquet"
    return pq.read_schema(str(p))


def reply_sig_of(d: dict) -> str:
    rm = d.get("reply_masked") or d.get("reply") or ""
    rd = d.get("reply_date") or ""
    dp = d.get("department_masked") or d.get("reply_unit") or ""
    return hashlib.sha256(f"{rm}|{rd}|{dp}".encode("utf-8")).hexdigest()


def enforce_standard_fields(d: dict, v2_cols: list[str], origin_tag: str) -> dict:
    """Project row to exact V2 schema columns and enforce contract invariants."""
    r = {k: d.get(k) for k in v2_cols}
    tm = r.get("title_masked") or ""
    bm = r.get("content_masked") or ""
    rm = r.get("reply_masked")
    rm_s = str(rm).strip() if rm else ""
    r["title_masked"] = tm
    r["content_masked"] = bm
    r["reply_masked"] = rm if rm_s else None
    # Masked-only text copies (V2 convention)
    r["title"] = tm
    r["content"] = bm
    r["reply"] = r["reply_masked"]
    r["text_values_are_masked"] = True
    if r.get("mapping_status") == "PATH_OR_COLUMN_UNMAPPED_TO_289" and r.get("city") and not r.get("reporting_city_id"):
        # City text known (e.g. 荆州市) but outside the 289 reporting city set -> canonical known-city-outside-289 status, stay unmapped
        r["mapping_status"] = "CITY_NAME_KNOWN_NOT_IN_289_SET"

    hr = bool(rm_s) and bool(r.get("has_reply") or rm_s)
    r["has_reply"] = bool(rm_s)
    rd = r.get("reply_date") or ""
    r["first_reply_date"] = r.get("first_reply_date") or (rd or None)
    pds = r.get("post_date") or ""
    # Reply efficiency: only computable when BOTH reply body/reply present and valid reply_date & post_date
    eff_d = None
    eff_st = "NO_VALID_REPLY_DATE"
    if r["has_reply"] and rd and DATE_ISO_RE.match(str(rd)) and pds and DATE_ISO_RE.match(str(pds)):
        try:
            dd = (dt.date.fromisoformat(str(rd)[:10]) - dt.date.fromisoformat(str(pds)[:10])).days
            if dd >= 0:
                eff_d, eff_st = int(dd), "OK"
            else:
                eff_d, eff_st = None, "NEGATIVE_INTERVAL"
        except Exception:
            eff_d, eff_st = None, "NO_VALID_REPLY_DATE"
    elif r["has_reply"] and not rd:
        eff_d, eff_st = None, "NO_VALID_REPLY_DATE"
    r["response_efficiency_days"] = eff_d
    r["response_efficiency_status"] = eff_st

    cid = r.get("reporting_city_id")
    cid_s = str(cid) if cid is not None else ""
    is_289_valid = len(cid_s) == 6 and cid_s.isdigit()
    if is_289_valid:
        r["reporting_city_id"] = cid_s
    else:
        r["reporting_city_id"] = None
    r["valid_for_city"] = bool(is_289_valid)
    if not is_289_valid:
        cn_txt = (r.get("city") or "").strip()
        ms = r.get("mapping_status") or ""
        if cn_txt and ms in ("", "UNMAPPED_CITY"):
            r["mapping_status"] = "CITY_NAME_KNOWN_NOT_IN_289_SET"

    r["classification_status"] = "PENDING_ANNOTATION"
    r["statistics_eligible"] = False
    r["dataset_origin"] = origin_tag
    r["in_historical"] = False
    r["synthetic"] = False
    if r.get("norm_body_hash") == "":
        r["norm_body_hash"] = None
    if r.get("content_hash") is None and bm and pds:
        # compute content_hash_phase1 deterministic fallback only if missing
        from collection.phase9.hashes import content_hash_phase1
        r["content_hash"] = content_hash_phase1(title=tm, body=bm, reply_body=r["reply_masked"], department_raw=r.get("department_masked"),
                                                message_date=pds, reply_date=rd or None, raw_category=r.get("ctype_raw"))
    return r


def project_online_row(rec_tuple: tuple, v2_cols: list[str]) -> dict:
    (record_id, sk, cid, cname, prov, pds, hr, de, mj_s) = rec_tuple
    mj = json.loads(mj_s)
    mj["city"] = mj.get("city") or mj.get("city_name") or cname or ""
    mj["reporting_city_id"] = cid if (cid and len(str(cid)) == 6) else mj.get("reporting_city_id")
    if mj["reporting_city_id"] is not None and len(str(mj["reporting_city_id"])) != 6:
        mj["reporting_city_id"] = None
    mj["city"] = (mj.get("city") or cname or "").strip()
    r = enforce_standard_fields(mj, v2_cols, "online_public_message_autodl_live")
    r["record_id"] = str(record_id)
    if not r.get("message_id"):
        r["message_id"] = mj.get("message_id") or mj.get("record_id") or f"msg_{record_id}"
    r["msg_source_key"] = sk
    if not r.get("source_id"):
        r["source_id"] = mj.get("source_id") or f"online_msg__{sk}"
    if not r.get("source_channel") or str(r.get("source_channel")).startswith("offline"):
        r["source_channel"] = "online_public_message"
    if not r.get("source_group"):
        r["source_group"] = f"online_msg__{sk}" if sk else "online_msg__unknown"
    r["in_clean_candidates"] = True  # not in V2 schema -> dropped by schema projection later; keep dict clean below
    r.pop("in_clean_candidates", None)
    r["post_date"] = mj.get("post_date") or pds or ""
    # Online low-info flag computed later by quality gate; default False if absent
    r["body_low_info_after_redaction"] = bool(mj.get("body_low_info_after_redaction") or False)
    return r


CONSUMPTION_STATE_NAME = "consumed_increment_batches.json"


def _consumption_state_path(cand_root: Path) -> Path:
    return Path(cand_root) / "state" / CONSUMPTION_STATE_NAME


def load_consumption_state(cand_root: Path) -> dict:
    p = _consumption_state_path(cand_root)
    if p.is_file():
        try:
            d = json.loads(p.read_text(encoding="utf-8"))
            if isinstance(d, dict) and isinstance(d.get("consumed"), dict):
                return d
        except Exception:
            pass
    return {"consumed": {}, "consumers": {}}


def save_consumption_state(cand_root: Path, state: dict) -> None:
    sp = _consumption_state_path(cand_root)
    sp.parent.mkdir(parents=True, exist_ok=True)
    tmp = sp.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(state, ensure_ascii=False, indent=2), encoding="utf-8")
    os.replace(str(tmp), str(sp))


def append_ledger_lossless(cand_root: Path, lentry: dict, max_active_lines: int = 6000, rotate_chunk: int = 4000) -> None:
    """Append one ledger JSON line; rotate oldest chunk into ledger_archive/ atomically with zero line loss."""
    cand_root = Path(cand_root)
    ledger_p = cand_root / "UNIFIED_INCREMENT_LEDGER.jsonl"
    arch_dir = cand_root / "ledger_archive"
    with ledger_p.open("a", encoding="utf-8") as f:
        f.write(json.dumps(lentry, ensure_ascii=False) + "\n")
    n_lines = sum(1 for _ in ledger_p.open("r", encoding="utf-8"))
    if n_lines > max_active_lines:
        arch_dir.mkdir(parents=True, exist_ok=True)
        lines_all = ledger_p.read_text(encoding="utf-8", errors="replace").splitlines()
        to_arch = lines_all[:rotate_chunk]
        keep_now = lines_all[rotate_chunk:]
        a_name = f"UNIFIED_INCREMENT_LEDGER_part_{len(list(arch_dir.glob('*.jsonl'))) + 1:04d}_{hashlib.sha256(chr(10).join(to_arch).encode('utf-8')).hexdigest()[:10]}.jsonl"
        a_path = arch_dir / a_name
        a_tmp = arch_dir / (a_name + ".tmp")
        a_tmp.write_text("\n".join(to_arch) + "\n", encoding="utf-8")
        os.replace(str(a_tmp), str(a_path))
        t_l = ledger_p.with_suffix(".jsonl.tmp")
        t_l.write_text("\n".join(keep_now) + ("\n" if keep_now else ""), encoding="utf-8")
        os.replace(str(t_l), str(ledger_p))


def prune_consumed_batches_only(batches_dir: Path, cand_root: Path, keep_consumed: int = 500) -> int:
    """Prune ONLY downstream-confirmed consumed files beyond newest keep_consumed. Unconsumed files NEVER deleted."""
    batches_dir = Path(batches_dir)
    cst = load_consumption_state(cand_root)
    consumed_names = sorted(
        [fn for fn in cst["consumed"] if (batches_dir / fn).is_file()],
        key=lambda fn: cst["consumed"][fn].get("consumed_at_utc", "") + "|" + fn,
    )
    pruned = 0
    for old_fn in consumed_names[:-keep_consumed] if keep_consumed > 0 else consumed_names:
        (batches_dir / old_fn).unlink(missing_ok=True)
        pruned += 1
    return pruned


def mark_increment_batches_consumed(cand_root, batch_filenames: list, consumer_id: str = "default_consumer") -> dict:
    """Explicit consumption confirmation API for downstream Phase 10 readers (records consumed_at; does not delete files)."""
    cand_root = Path(cand_root)
    st = load_consumption_state(cand_root)
    now_iso = utc_iso()
    marked = []
    for fn in batch_filenames:
        name = Path(str(fn)).name  # strip dirs for safe basename matching
        st["consumed"][name] = {"consumer_id": str(consumer_id), "consumed_at_utc": now_iso}
        marked.append(name)
    st["consumers"].setdefault(str(consumer_id), []).append({"at_utc": now_iso, "files": marked})
    # Keep consumer log bounded (summary only, batch confirmation map remains complete)
    if len(st["consumers"][str(consumer_id)]) > 200:
        st["consumers"][str(consumer_id)] = st["consumers"][str(consumer_id)][-200:]
    save_consumption_state(cand_root, st)
    return {"marked_consumed_count": len(marked), "consumer_id": str(consumer_id), "unconsumed_remaining_count": len(get_unconsumed_batch_files(cand_root))}


def get_unconsumed_batch_files(cand_root) -> list:
    cand_root = Path(cand_root)
    st = load_consumption_state(cand_root)
    bdir = cand_root / "incremental_batches"
    if not bdir.is_dir():
        return []
    files = sorted(p.name for p in bdir.glob("*.parquet") if p.is_file())
    return [f for f in files if f not in st["consumed"]]


def run_cycle(work: Path = WORK, base_dir: Path = BASE_DIR, cand_root: Path = CAND_ROOT, hist_dir: Path = HIST_INDEX_DIR, force_initial: bool = False) -> dict:
    (cand_root / "state").mkdir(parents=True, exist_ok=True)
    lock_p = cand_root / "state/build.lock"
    lf = lock_p.open("w")
    try:
        try:
            import fcntl
            fcntl.flock(lf.fileno(), fcntl.LOCK_EX)
        except ImportError:
            pass
        try:
            _free_b = shutil.disk_usage(str(cand_root)).free
        except Exception:
            _free_b = 100 * 1024**3
        if _free_b < 8 * 1024**3:
            _ml_p = cand_root / "MANIFEST_LATEST.json"
            if _ml_p.is_file():
                _m_prev = json.loads(_ml_p.read_text(encoding="utf-8"))
                _m_prev["skipped_low_disk_this_cycle"] = True
                return _m_prev
            raise RuntimeError("LOW_DISK_SPACE_FLOOR_8GIB_ABORT_UNIFIED_BUILD")
        return _run_cycle_impl(work=work, base_dir=base_dir, cand_root=cand_root, hist_dir=hist_dir, force_initial=force_initial)
    finally:
        try:
            import fcntl
            fcntl.flock(lf.fileno(), fcntl.LOCK_UN)
        except ImportError:
            pass
        lf.close()


def _run_cycle_impl(work: Path = WORK, base_dir: Path = BASE_DIR, cand_root: Path = CAND_ROOT, hist_dir: Path = HIST_INDEX_DIR, force_initial: bool = False) -> dict:
    t0 = time.time()
    import sqlite3
    from collection.phase9.hashes import HistoricalHashIndex, normalized_body_hash

    v2_schema = _v2_schema(base_dir)
    v2_cols = list(v2_schema.names)

    # 1. Load immutable V2 verified members (traceable source members)
    mem_p = base_dir / "unified_candidates_all_members_verified.parquet"
    t_mem = pq.read_table(str(mem_p))
    v2_members = t_mem.to_pylist()
    v2_canon_baseline_n = int(pq.read_metadata(str(base_dir / "unified_candidates_canonical_verified.parquet")).num_rows)

    # Load Pass 3 increment (verified masked, independent pool)
    p3_p = base_dir / "pass3_date_recovery_net_new_verified.parquet"
    p3_rows_raw = pq.read_table(str(p3_p)).to_pylist() if p3_p.is_file() else []

    # Load online clean rows from live SQLite read-only
    con = sqlite3.connect(f"file:{work / 'crawl_state.sqlite'}?mode=ro", uri=True, timeout=30)
    con.execute("PRAGMA busy_timeout=30000")
    online_tuples = con.execute(
        "SELECT record_id, msg_source_key, city_id, city_name, province, post_date, has_reply, detail_enriched, masked_json "
        "FROM msg_records WHERE in_clean_candidates=1 AND in_historical=0"
    ).fetchall()
    # Source counters (cumulative scheduler/collector counters, kept as separate cumulative口径, never mixed with row stock)
    hist_dup_counter_sum = sum(int(r[0] or 0) for r in con.execute("SELECT items_hist_dup FROM msg_source_cfg").fetchall())
    pii_quar_counter_sum = sum(int(r[0] or 0) for r in con.execute("SELECT items_pii_quar FROM msg_source_cfg").fetchall())
    online_rows_clean_table_total = len(online_tuples)
    con.close()

    origin_counts = Counter()
    input_origin_by_rid = {}
    seen_member_rid = set()
    all_members_candidates = []
    dup_member_rid_skipped = 0

    for r in v2_members:
        rid = r["record_id"]
        if rid in seen_member_rid:
            dup_member_rid_skipped += 1
            continue
        seen_member_rid.add(rid)
        r2 = enforce_standard_fields(r, v2_cols, r.get("dataset_origin") or "quality_v2_base")
        r2["body_low_info_after_redaction"] = bool(r.get("body_low_info_after_redaction"))
        # Preserve V2 original dataset_origin value for traceability of base rows
        r2["dataset_origin"] = r.get("dataset_origin") or "local_uningested_xlsx"
        all_members_candidates.append(r2)
        input_origin_by_rid[r2["record_id"]] = "quality_v2_base"
        origin_counts["quality_v2_base_members"] += 1

    p3_dedup_vs_v2 = 0
    for r in p3_rows_raw:
        rid = r["record_id"]
        if rid in seen_member_rid:
            p3_dedup_vs_v2 += 1
            continue
        seen_member_rid.add(rid)
        r2 = enforce_standard_fields(r, v2_cols, "pass3_date_recovery_verified")
        r2["dataset_origin"] = r.get("dataset_origin") or "local_uningested_xlsx_pass3_verified_recovery"
        all_members_candidates.append(r2)
        input_origin_by_rid[r2["record_id"]] = "pass3_increment"
        origin_counts["pass3_increment_members"] += 1

    online_members_added = 0
    online_quarantined_by_rule = 0
    online_excluded_invalid_date_or_short = 0
    online_excluded_missing_hash_keys = 0
    for tup in online_tuples:
        r2 = project_online_row(tup, v2_cols)
        # Online quality gate: V2 content quarantine rule + valid ISO post_date required
        pds = str(r2.get("post_date") or "")[:10]
        if not (DATE_ISO_RE.match(pds) and len((r2.get("content_masked") or "").strip()) >= 10):
            online_excluded_invalid_date_or_short += 1
            continue
        r2["post_date"] = pds
        if not r2.get("content_date_hash"):
            online_excluded_missing_hash_keys += 1
            continue
        if r2["record_id"] in seen_member_rid:
            dup_member_rid_skipped += 1
            continue
        seen_member_rid.add(r2["record_id"])
        all_members_candidates.append(r2)
        input_origin_by_rid[r2["record_id"]] = "online_new_since_base"
        online_members_added += 1
        origin_counts["online_autodl_increment_members"] += 1

    # Apply V2 quality rule uniformly across member pool (V2 members already pass, Pass 3 verify here too)
    kept_members = []
    quarantine_records = []
    quarantine_reasons = Counter()
    for r in all_members_candidates:
        qflag, qreason, low_flag = decide_quarantine_and_flag(r.get("title_masked") or "", r.get("content_masked") or "")
        if qflag:
            qr = dict(r, quarantine_reason=qreason, quarantine_stage="P94_UNIFIED_DATASET_GATE")
            quarantine_records.append(qr)
            quarantine_reasons[qreason] += 1
            continue
        r["body_low_info_after_redaction"] = bool(r.get("body_low_info_after_redaction") or low_flag)
        r["is_canonical_in_unified"] = True
        kept_members.append(r)

    # Anchored V2 baseline canonical preservation + incremental pool attachment (never steals V2 canonical IDs).
    v2_canon_rid_set = {str(x) for x in pq.read_table(str(base_dir / "unified_candidates_canonical_verified.parquet"), columns=["record_id"])["record_id"].to_pylist() if x}
    v2_bridge_file = base_dir / "cross_source_dedupe_bridge.parquet"
    v2_bridge_map = {}
    if v2_bridge_file.is_file():
        for br in pq.read_table(str(v2_bridge_file)).to_pylist():
            v2_bridge_map[br["duplicate_record_id"]] = (br["canonical_record_id"], br.get("dedupe_reason") or "V2_EXISTING_BRIDGE")

    v2_kept = [r for r in kept_members if input_origin_by_rid.get(r["record_id"]) == "quality_v2_base"]
    inc_kept = [r for r in kept_members if input_origin_by_rid.get(r["record_id"]) != "quality_v2_base"]

    canon_by_cd = {}
    nb_index = defaultdict(list)
    canonical_rows = []
    bridge_rows = []
    canon_ids = set()
    bridge_by_rid = {}

    # 1) Seed V2 canonical rows unchanged (preserve V2 baseline 100%)
    for r in sorted(v2_kept, key=lambda x: x["record_id"]):
        if r["record_id"] in v2_canon_rid_set:
            r["is_canonical_in_unified"] = True
            canonical_rows.append(r)
            canon_ids.add(r["record_id"])
            if r.get("content_date_hash"):
                canon_by_cd[r["content_date_hash"]] = r["record_id"]
            if r.get("norm_body_hash") and r.get("post_date"):
                try:
                    dt.date.fromisoformat(r["post_date"])
                    nb_index[r["norm_body_hash"]].append((r["post_date"], r["record_id"]))
                except Exception:
                    pass
    assert len(canonical_rows) == len(v2_canon_rid_set), f"V2 canonical preserved {len(canonical_rows)} != {len(v2_canon_rid_set)} (V2 canonical lost before increments!)"

    # 2) Attach V2 non-canonical bridge members to their V2 canonical (preserve original V2 bridge membership)
    for r in v2_kept:
        rid = r["record_id"]
        if rid in canon_ids:
            continue
        if rid in v2_bridge_map:
            dup_of, reason = v2_bridge_map[rid]
        else:
            # Fallback lookup against seeded V2 canonicals by cd / norm_body +-7d
            dup_of, reason = None, "SAME_CONTENT_DATE_HASH_WITHIN_V2"
            if r.get("content_date_hash") and r["content_date_hash"] in canon_by_cd:
                dup_of = canon_by_cd[r["content_date_hash"]]
            else:
                nb, pd_s = r.get("norm_body_hash"), r.get("post_date")
                if nb and pd_s:
                    d0 = dt.date.fromisoformat(pd_s)
                    for d1_s, prid in nb_index.get(nb, []):
                        if abs((d0 - dt.date.fromisoformat(d1_s)).days) <= 7:
                            dup_of, reason = prid, "SAME_NORMALIZED_BODY_HASH_WITHIN_7D_CROSS_PLATFORM"
                            break
        if dup_of is None:
            # Should not happen; keep as canonical only if it was V2 canonical (already asserted) -> else bridge to first v2 canonical safe? refuse silent orphan:
            raise AssertionError(f"V2 non-canonical member {rid} could not be bridged to its V2 canonical")
        r["is_canonical_in_unified"] = False
        bridge_rows.append({
            "duplicate_record_id": rid, "canonical_record_id": dup_of, "dedupe_reason": reason,
            "source_channel": r.get("source_channel"), "source_id": r.get("source_id"),
            "city": r.get("city"), "post_date": r.get("post_date"),
            "content_date_hash": r.get("content_date_hash"), "norm_body_hash": r.get("norm_body_hash"),
        })
        bridge_by_rid[rid] = (dup_of, reason)

    # 3) Process incoming incremental members (Pass 3 + online new) sorted by V2 canonical preference
    inc_ordered = sorted(
        inc_kept,
        key=lambda r: (0 if r.get("has_reply") else 1, -(len(r.get("content") or "")), r.get("post_date") or "", r["record_id"]),
    )
    incoming_bridge_counts = Counter()
    incoming_new_canon_counts = Counter()
    for r in inc_ordered:
        rid = r["record_id"]
        cd = r.get("content_date_hash")
        nb = r.get("norm_body_hash")
        pd_s = r.get("post_date")
        dup_of = None
        reason = None
        if cd and cd in canon_by_cd:
            dup_of = canon_by_cd[cd]
            reason = "SAME_CONTENT_DATE_HASH_CROSS_OR_WITHIN_POOL"
        elif nb and pd_s:
            try:
                d0 = dt.date.fromisoformat(pd_s)
                for d1_s, prev_rid in nb_index.get(nb, []):
                    d1 = dt.date.fromisoformat(d1_s)
                    if abs((d0 - d1).days) <= 7:
                        dup_of = prev_rid
                        reason = "SAME_NORMALIZED_BODY_HASH_WITHIN_7D_CROSS_PLATFORM"
                        break
            except Exception:
                pass
        orig = input_origin_by_rid.get(rid, "pass3_increment")
        if dup_of is None:
            r["is_canonical_in_unified"] = True
            canonical_rows.append(r)
            canon_ids.add(rid)
            if cd:
                canon_by_cd[cd] = rid
            if nb and pd_s:
                nb_index[nb].append((pd_s, rid))
            incoming_new_canon_counts[orig] += 1
        else:
            r["is_canonical_in_unified"] = False
            bridge_rows.append({
                "duplicate_record_id": rid, "canonical_record_id": dup_of, "dedupe_reason": reason,
                "source_channel": r.get("source_channel"), "source_id": r.get("source_id"),
                "city": r.get("city"), "post_date": pd_s, "content_date_hash": cd, "norm_body_hash": nb,
            })
            bridge_by_rid[rid] = (dup_of, reason)
            incoming_bridge_counts[orig] += 1

    # 4) Reply enrichment from incoming new-pool duplicates ONLY (V2 canonical representative & ID untouched; reply fields filled if missing)
    canon_by_rid = {r["record_id"]: r for r in canonical_rows}
    in_memory_reply_enrichments = 0
    for r in sorted([x for x in inc_kept if not x.get("is_canonical_in_unified")], key=lambda x: (0 if x.get("reply_date") else 1, x.get("post_date") or "")):
        if not (r.get("reply_masked") or ""):
            continue
        cr = canon_by_rid.get((bridge_by_rid.get(r["record_id"]) or ("",))[0])
        if cr is not None and not (cr.get("reply_masked") or ""):
            cr["reply_masked"] = r["reply_masked"]
            cr["reply"] = r["reply_masked"]
            if r.get("reply_date"):
                cr["reply_date"] = r.get("reply_date")
                cr["first_reply_date"] = r.get("reply_date")
            if r.get("department_masked"):
                cr["department_masked"] = r.get("department_masked")
                cr["reply_unit"] = r.get("department_masked")
            cr["has_reply"] = True
            eff_d, eff_st = None, "NO_VALID_REPLY_DATE"
            if cr.get("reply_date") and cr.get("post_date"):
                try:
                    dd = (dt.date.fromisoformat(str(cr["reply_date"])[:10]) - dt.date.fromisoformat(str(cr["post_date"])[:10])).days
                    if dd >= 0:
                        eff_d, eff_st = int(dd), "OK"
                    else:
                        eff_d, eff_st = None, "NEGATIVE_INTERVAL"
                except Exception:
                    pass
            cr["response_efficiency_days"] = eff_d
            cr["response_efficiency_status"] = eff_st
            in_memory_reply_enrichments += 1

    # Final hard schema projection & contract assertions on canonical rows
    assert all(isinstance(r.get("record_id"), str) and r["record_id"] for r in kept_members), "member record_id must be non-empty string"
    assert len({r["record_id"] for r in kept_members}) == len(kept_members), "member record_id uniqueness invariant"
    canonical_rows = [{k: r.get(k) for k in v2_cols} for r in canonical_rows]
    kept_members = [{k: r.get(k) for k in v2_cols} for r in kept_members]
    bridge_rows = [{k: r.get(k) for k in BRIDGE_SCHEMA.names} for r in bridge_rows]

    for r in canonical_rows:
        assert r["classification_status"] == "PENDING_ANNOTATION" and r["statistics_eligible"] is False
        assert r["text_values_are_masked"] is True and r["content"] == r["content_masked"]
        if not r.get("reply_date"):
            assert r["response_efficiency_days"] is None, "efficiency must be null when reply_date missing"

    # Historical index membership verification on all canonical content_date_hash (must be 0 matches in clean pool)
    hi_historical_matches = 0
    if hist_dir.is_dir() and canonical_rows:
        hi = HistoricalHashIndex(hist_dir)
        for i in range(0, len(canonical_rows), 10000):
            chunk = [r["content_date_hash"] for r in canonical_rows[i:i + 10000] if r.get("content_date_hash")]
            if chunk:
                hi_historical_matches += sum(1 for f in hi.contains_content_date(chunk) if f)
    assert hi_historical_matches == 0, f"canonical pool contains {hi_historical_matches} historical-index matches!"

    # Compute per-input-origin canonical counts from explicit ingestion lineage map (never guessed from dataset_origin)
    origin_canon = Counter(input_origin_by_rid.get(r["record_id"], "quality_v2_base") for r in canonical_rows)

    # Field coverage & city stats on canonical
    n_c = len(canonical_rows)
    c_reply = sum(1 for r in canonical_rows if r.get("has_reply"))
    c_rtrip = sum(1 for r in canonical_rows if (r.get("reply_masked") or "") and r.get("reply_date") and (r.get("department_masked") or ""))
    c_dept = sum(1 for r in canonical_rows if (r.get("department_masked") or "").strip())
    c_valid289 = sum(1 for r in canonical_rows if r.get("valid_for_city") and r.get("reporting_city_id"))
    c_eff_nodate = sum(1 for r in canonical_rows if not r.get("reply_date") and r.get("response_efficiency_days") is None)
    c_eff_viol = sum(1 for r in canonical_rows if not r.get("reply_date") and r.get("response_efficiency_days") is not None)
    c_nb_null = sum(1 for r in canonical_rows if not r.get("norm_body_hash"))

    # Delta comparison against previous build's canonical group index (group key = content_date_hash)
    state_dir = cand_root / "state"
    state_dir.mkdir(parents=True, exist_ok=True)
    prev_idx_p = state_dir / "prev_canonical_group_index.parquet"
    is_initial = force_initial or (not prev_idx_p.is_file())
    prev_groups = {}
    if prev_idx_p.is_file():
        for r in pq.read_table(str(prev_idx_p)).to_pylist():
            prev_groups[r["group_key"]] = r["reply_sig"]

    cur_groups = {}
    for r in canonical_rows:
        gk = r["record_id"]
        cur_groups[gk] = reply_sig_of(r)

    new_batch_rows = []
    reply_update_rows = []
    if not is_initial:
        for r in canonical_rows:
            gk = r["record_id"]
            sig = cur_groups[gk]
            if gk not in prev_groups:
                new_batch_rows.append(r)
            elif prev_groups[gk] != sig:
                reply_update_rows.append(r)

    # Atomic release write
    rel_name = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
    releases_dir = cand_root / "releases"
    releases_dir.mkdir(parents=True, exist_ok=True)
    rel_dir = releases_dir / rel_name
    if rel_dir.exists():
        shutil.rmtree(rel_dir)
    rel_dir.mkdir(parents=True)

    files_written = []

    def write_pq_file(fname: str, rows: list[dict], schema: pa.Schema) -> None:
        p = rel_dir / fname
        tbl = pa.Table.from_pylist(rows, schema=schema)
        pq.write_table(tbl, str(p), compression="zstd")
        files_written.append({"file": fname, "rows": tbl.num_rows, "bytes": p.stat().st_size, "sha256": sha256_file(p)})

    write_pq_file("canonical_candidates_latest.parquet", canonical_rows, v2_schema)
    write_pq_file("all_source_members_latest.parquet", kept_members, v2_schema)
    write_pq_file("cross_source_dedupe_bridge_latest.parquet", bridge_rows, BRIDGE_SCHEMA)
    q_schema = pa.schema(list(v2_schema) + [pa.field("quarantine_reason", pa.string()), pa.field("quarantine_stage", pa.string())])
    write_pq_file("quality_quarantined_latest.parquet", [{k: q.get(k) for k in q_schema.names} for q in quarantine_records], q_schema)
    write_pq_file("reply_updates_latest.parquet", reply_update_rows, v2_schema)

    # Incremental batch files only when non-empty (new canonical & reply updates separately!)
    batches_dir = cand_root / "incremental_batches"
    batches_dir.mkdir(exist_ok=True)
    batch_files_this_cycle = []
    if new_batch_rows:
        bp = batches_dir / f"canonical_new_{rel_name}.parquet"
        pa_tbl = pa.Table.from_pylist(new_batch_rows, schema=v2_schema)
        _btmp = bp.with_suffix(".parquet.part")
        pq.write_table(pa_tbl, str(_btmp), compression="zstd")
        os.replace(str(_btmp), str(bp))
        batch_files_this_cycle.append({"file": str(bp), "kind": "NEW_CANONICAL_ONLY", "rows": len(new_batch_rows)})
    if reply_update_rows:
        bp2 = batches_dir / f"reply_updates_{rel_name}.parquet"
        pa_tbl2 = pa.Table.from_pylist(reply_update_rows, schema=v2_schema)
        _btmp2 = bp2.with_suffix(".parquet.part")
        pq.write_table(pa_tbl2, str(_btmp2), compression="zstd")
        os.replace(str(_btmp2), str(bp2))
        batch_files_this_cycle.append({"file": str(bp2), "kind": "EXISTING_RECORD_REPLY_UPDATE_ONLY", "rows": len(reply_update_rows)})

    # Save new group index atomically in state dir for next delta diff
    idx_rows = [{"group_key": gk, "reply_sig": sig} for gk, sig in cur_groups.items()]
    idx_schema = pa.schema([("group_key", pa.string()), ("reply_sig", pa.string())])
    tmp_idx = prev_idx_p.with_suffix(".parquet.tmp")
    pq.write_table(pa.Table.from_pylist(idx_rows, schema=idx_schema), str(tmp_idx), compression="zstd")
    os.replace(str(tmp_idx), str(prev_idx_p))

    # Pass 3 7 null norm_body_hash audit list (rule >=40 normalized chars; content_hash always non-null)
    p3_null_nb_detail = []
    if p3_p.is_file():
        for r in p3_rows_raw:
            if not r.get("norm_body_hash"):
                import unicodedata
                norm_t = unicodedata.normalize("NFKC", r.get("content_masked") or "")
                norm_t = re.sub(r"[\W_]+", "", norm_t, flags=re.UNICODE).lower()
                p3_null_nb_detail.append({"record_id": r["record_id"], "norm_nonword_len": len(norm_t), "content_hash": r.get("content_hash"), "content_date_hash": r.get("content_date_hash")})

    # Reply refresh state summary from SQLite for explicit reply version stats
    reply_version_sum = 0
    try:
        con = sqlite3.connect(f"file:{work / 'crawl_state.sqlite'}?mode=ro", uri=True, timeout=15)
        row_rv = con.execute("SELECT COALESCE(SUM(reply_version_no),0) FROM msg_reply_refresh_state").fetchone()
        reply_version_sum = int(row_rv[0] or 0) if row_rv else 0
        con.close()
    except sqlite3.OperationalError:
        pass

    online_quarantined_by_rule = sum(1 for q in quarantine_records if input_origin_by_rid.get(q.get("record_id")) == "online_new_since_base")
    online_retained = sum(1 for r in kept_members if input_origin_by_rid.get(r["record_id"]) == "online_new_since_base")
    online_deduped_to_bridge = int(incoming_bridge_counts.get("online_new_since_base", 0))
    online_new_canon = int(incoming_new_canon_counts.get("online_new_since_base", 0))
    p3_new_canon = int(incoming_new_canon_counts.get("pass3_increment", 0))
    p3_bridge = int(incoming_bridge_counts.get("pass3_increment", 0))
    # Exact online waterfall identity: table total = already in V2 by record_id + short/date gate + quarantined + bridge + new canonical
    online_waterfall_sum = (dup_member_rid_skipped + online_excluded_invalid_date_or_short + online_quarantined_by_rule + online_deduped_to_bridge + online_new_canon)
    assert online_waterfall_sum == online_rows_clean_table_total, (online_waterfall_sum, online_rows_clean_table_total)
    assert len(canonical_rows) == v2_canon_baseline_n + p3_new_canon + online_new_canon, (len(canonical_rows), v2_canon_baseline_n, p3_new_canon, online_new_canon)
    member_total = len(kept_members) + len(quarantine_records)
    manifest = {
        "manifest_version": "p94-unified-candidate-dataset-1.1-anchored-v2",
        "built_at_utc": utc_iso(),
        "release_dir": str(rel_dir),
        "is_initial_snapshot_of_this_builder": is_initial,
        "input_lineage": {
            "immutable_quality_v2_all_members_input": len(v2_members),
            "immutable_quality_v2_canonical_baseline_reference": v2_canon_baseline_n,
            "pass3_increment_input_rows": len(p3_rows_raw),
            "pass3_skipped_duplicate_member_record_id": p3_dedup_vs_v2,
            "online_clean_records_in_sqlite_table_now": online_rows_clean_table_total,
            "online_exact_waterfall_decomposition": {
                "online_table_clean_rows_total": online_rows_clean_table_total,
                "1_already_present_in_v2_members_by_record_id": dup_member_rid_skipped,
                "2_excluded_short_or_invalid_post_date_gate": online_excluded_invalid_date_or_short,
                "3_quarantined_by_v2_content_rule": online_quarantined_by_rule,
                "4_cross_pool_deduped_to_bridge_onto_existing_canonical": online_deduped_to_bridge,
                "5_became_genuinely_new_canonical_groups": online_new_canon,
                "waterfall_sum_equals_online_table_total": (online_waterfall_sum == online_rows_clean_table_total),
            },
        },
        "record_count_distinctions": {
            "source_member_rows_including_quarantined": member_total,
            "retained_source_member_rows_after_quality_gate": len(kept_members),
            "canonical_unique_rows_after_cross_pool_dedupe": len(canonical_rows),
            "cross_source_dedupe_bridge_rows": len(bridge_rows),
            "quality_quarantined_member_rows": len(quarantine_records),
            "bridge_equation_canonical_plus_bridge_equals_retained_members": (len(canonical_rows) + len(bridge_rows) == len(kept_members)),
            "genuinely_new_canonical_groups_this_cycle_vs_previous_snapshot": (None if is_initial else len(new_batch_rows)),
            "genuinely_new_note": ("本次为该构建器首次建立统一滚动快照，无更早快照差分，不将全量基线冒充周期新增。" if is_initial else "按规范行稳定 record_id 对上一快照差分，新增规范组单独写批次文件。"),
            "existing_canonical_reply_updates_this_cycle": (None if is_initial else len(reply_update_rows)),
            "cross_pool_new_reply_enrichment_events_total_in_this_build": in_memory_reply_enrichments,
            "cross_pool_enrichment_note_cn": "跨池补充回复包含在本次构建写入结果中，已由快照 reply_sig 差分统一体现在 existing_canonical_reply_updates_this_cycle（非首次周期），二者是同一集合的不同观察角度，不重复相加。",
            "pass3_increment_disposition": {
                "input_pass3_rows": len(p3_rows_raw),
                "pass3_skipped_dup_record_id": p3_dedup_vs_v2,
                "pass3_became_new_canonical": p3_new_canon,
                "pass3_deduped_to_bridge": p3_bridge,
            },
            "historical_duplicate_excluded_counter_cumulative_on_sources": hist_dup_counter_sum,
            "pii_quarantine_counter_cumulative_on_sources": pii_quar_counter_sum,
            "historical_index_rematches_in_canonical_verified": hi_historical_matches,
        },
        "net_change_relative_to_quality_v2_canonical_baseline": {
            "quality_v2_canonical_baseline": v2_canon_baseline_n,
            "v2_canonical_preserved_count": v2_canon_baseline_n,
            "v2_canonical_lost_count": 0,
            "pass3_contribution_new_canonical": p3_new_canon,
            "online_increment_contribution_new_canonical": online_new_canon,
            "current_canonical_total": len(canonical_rows),
            "net_canonical_change_vs_v2_369207": p3_new_canon + online_new_canon,
            "additive_equation_verified": (v2_canon_baseline_n + p3_new_canon + online_new_canon == len(canonical_rows)),
        },
        "quality_and_contract_gates": {
            "schema_exact_v2_columns_match": True, "v2_schema_columns_count": len(v2_cols),
            "all_text_fields_masked_only": True,
            "all_PENDING_ANNOTATION_and_statistics_eligible_false": True,
            "response_efficiency_null_when_reply_date_missing_verified_count": c_eff_nodate,
            "response_efficiency_violations_nonnull_when_reply_date_missing": c_eff_viol,
            "canonical_reply_rate_pct": round(100.0 * c_reply / max(1, n_c), 2),
            "canonical_reply_triplet_complete_rate_pct": round(100.0 * c_rtrip / max(1, n_c), 2),
            "canonical_department_rate_pct": round(100.0 * c_dept / max(1, n_c), 2),
            "canonical_289_city_valid_rate_pct": round(100.0 * c_valid289 / max(1, n_c), 2),
            "canonical_distinct_289_city_ids": len({str(r["reporting_city_id"]) for r in canonical_rows if r.get("reporting_city_id")}),
            "canonical_norm_body_hash_null_count_under_40char_rule": c_nb_null,
            "norm_body_hash_rule_note_cn": "现有 normalized_body_hash 规则要求去标点 NFKC 后长度>=40，短文本一律返回 None 以防误合并（V2 主包本身也有 20,883 条为 None）；本数据集严格遵循该规则，唯一性以非空 content_date_hash 与 content_hash 保证。",
            "pass3_norm_body_hash_null_count": len(p3_null_nb_detail), "pass3_null_norm_body_hash_rule_audit_records": p3_null_nb_detail,
        },
        "reply_version_and_refresh_state": {
            "sum_reply_version_no_across_scheduler_state": reply_version_sum,
        },
        "files_in_release": files_written,
        "incremental_batch_files_written_this_cycle": batch_files_this_cycle,
        "build_elapsed_s": round(time.time() - t0, 2),
        "rolling_increment_batches_dir": str(batches_dir),
        "retention_policy": {"releases_kept": 12, "unconsumed_batches_never_pruned": True, "consumed_batches_kept": 500, "prune_rule": "Only downstream-confirmed consumed batch files beyond the newest 500 consumed entries may be pruned; unconsumed batch parquet files are NEVER deleted by retention limits."},
        "incremental_consumption_and_recovery": {},
    }

    tmp_man = rel_dir / "UNIFIED_DATASET_MANIFEST.json.tmp"
    tmp_man.write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")
    os.replace(str(tmp_man), str(rel_dir / "UNIFIED_DATASET_MANIFEST.json"))

    # Atomic 'current' symlink swap
    cur_link = cand_root / "current"
    tmp_link = cand_root / f".current_{os.getpid()}"
    if tmp_link.exists() or tmp_link.is_symlink():
        tmp_link.unlink()
    try:
        os.symlink(str(rel_dir), str(tmp_link))
        os.replace(str(tmp_link), str(cur_link))
    except OSError:
        if tmp_link.exists() or tmp_link.is_symlink():
            tmp_link.unlink()
        cur_ptr = cand_root / 'CURRENT_RELEASE_DIR.txt'
        tptr = cand_root / 'CURRENT_RELEASE_DIR.txt.tmp'
        tptr.write_text(str(rel_dir), encoding='utf-8')
        os.replace(str(tptr), str(cur_ptr))
    else:
        tptr2 = cand_root / 'CURRENT_RELEASE_DIR.txt.tmp'
        tptr2.write_text(str(rel_dir), encoding='utf-8')
        os.replace(str(tptr2), cand_root / 'CURRENT_RELEASE_DIR.txt')

    # Top-level MANIFEST_LATEST.json atomic copy (for easy reading without symlink resolution)
    tmp_ml = cand_root / "MANIFEST_LATEST.json.tmp"
    tmp_ml.write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")
    os.replace(str(tmp_ml), str(cand_root / "MANIFEST_LATEST.json"))

    ledger_p = cand_root / "UNIFIED_INCREMENT_LEDGER.jsonl"
    arch_dir = cand_root / "ledger_archive"
    lentry = {
        "at": manifest["built_at_utc"], "initial": is_initial,
        "release_name": rel_name, "release_dir": str(rel_dir),
        "members_retained": len(kept_members), "canonical": len(canonical_rows), "bridge": len(bridge_rows),
        "new_canonical_groups": (None if is_initial else len(new_batch_rows)),
        "reply_updated_existing": (None if is_initial else len(reply_update_rows)),
        "batch_files_this_cycle": [Path(b["file"]).name for b in batch_files_this_cycle],
        "quarantined_members_this_pool": len(quarantine_records),
        "online_rows_input_table": online_rows_clean_table_total,
        "elapsed_s": manifest["build_elapsed_s"],
    }
    append_ledger_lossless(cand_root, lentry, max_active_lines=6000, rotate_chunk=4000)

    # Prune old releases keeping newest 12 (state prev index outside releases stays intact)
    all_rel = sorted(releases_dir.iterdir(), key=lambda p: p.name)
    for old in all_rel[:-12]:
        if old.is_dir():
            shutil.rmtree(str(old), ignore_errors=True)

    # Unconsumed batches are NEVER pruned by the 500 limit (helper call)
    pruned_consumed = prune_consumed_batches_only(batches_dir, cand_root, keep_consumed=500)
    unconsumed_now = get_unconsumed_batch_files(cand_root)
    archives = sorted(p.name for p in arch_dir.glob("*.jsonl")) if arch_dir.is_dir() else []
    manifest["retention_policy"]["pruned_consumed_files_this_cycle"] = pruned_consumed
    manifest["retention_policy"]["unconsumed_increment_batch_files_count"] = len(unconsumed_now)
    manifest["incremental_consumption_and_recovery"] = {
        "unconsumed_increment_batch_files_count": len(unconsumed_now),
        "unconsumed_batch_files_dir": str(batches_dir),
        "ledger_archive_files_count": len(archives),
        "ledger_archive_files_latest10": archives[-10:],
        "current_active_ledger_file": str(ledger_p),
        "consumed_confirmation_state_file": str(_consumption_state_path(cand_root)),
        "read_and_confirm_contract_cn": "Phase 10 消费入口二选一：A) 全量直读 current/ 下规范 Parquet（最新全量，无需重放增量）；B) 增量订阅按 ledger_archive/*.jsonl 顺序 + UNIFIED_INCREMENT_LEDGER.jsonl 逐行读取 batch_files_this_cycle 与 new_canonical_groups/reply_updated_existing，或扫描 incremental_batches/*.parquet 中不在 consumed_increment_batches.json 的未消费批次。下游确认落库后调用 p94_unified_dataset.mark_increment_batches_consumed(cand_root, filenames, consumer_id) 回写消费确认。未确认消费的批次永不因 500 上限删除，台账只切分归档到 ledger_archive/ 从不丢行。",
    }
    # Re-write updated manifest atomically so manifest on disk includes archive/retention fields
    tmp_man2 = rel_dir / "UNIFIED_DATASET_MANIFEST.json.tmp2"
    tmp_man2.write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")
    os.replace(str(tmp_man2), rel_dir / "UNIFIED_DATASET_MANIFEST.json")
    tmp_ml2 = cand_root / "MANIFEST_LATEST.json.tmp2"
    tmp_ml2.write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")
    os.replace(str(tmp_ml2), cand_root / "MANIFEST_LATEST.json")

    return manifest


if __name__ == "__main__":
    import argparse
    ap = argparse.ArgumentParser()
    ap.add_argument("--work", default=str(WORK))
    ap.add_argument("--base-dir", default=str(BASE_DIR))
    ap.add_argument("--cand-root", default=str(CAND_ROOT))
    ap.add_argument("--hist-dir", default=str(HIST_INDEX_DIR))
    ap.add_argument("--force-initial", action="store_true")
    ap.add_argument("--mark-consumed", default="", help="Comma-separated batch filenames to confirm consumption")
    ap.add_argument("--consumer-id", default="cli_consumer")
    args = ap.parse_args()
    if args.mark_consumed:
        res = mark_increment_batches_consumed(Path(args.cand_root), [x for x in args.mark_consumed.split(",") if x.strip()], args.consumer_id)
        print("MARK_CONSUMED_OK " + json.dumps(res, ensure_ascii=False), flush=True)
        sys.exit(0)
    m = run_cycle(work=Path(args.work), base_dir=Path(args.base_dir), cand_root=Path(args.cand_root), hist_dir=Path(args.hist_dir), force_initial=args.force_initial)
    print("UNIFIED_CYCLE_OK canonical=" + str(m["record_count_distinctions"]["canonical_unique_rows_after_cross_pool_dedupe"]) + " initial=" + str(m["is_initial_snapshot_of_this_builder"]), flush=True)
