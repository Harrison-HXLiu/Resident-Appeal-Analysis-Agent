"""Three-state validator for Phase 9 standardized People.cn snapshots.

Statuses & exit codes (never conflate):
- READY        (exit 0): integrity, schema, privacy and placeholder checks pass AND rows >= min_rows.
- DATA_PENDING (exit 2): no integrity/privacy failure, but row count below min_rows (incl. 0).
- FAIL         (exit 1): hash mismatch, missing files, residual PII, non-masked/unlabeled violation,
                         fabricated model labels, or efficiency arithmetic inconsistency.
"""
from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
from pathlib import Path

from .privacy_guard import residual_pii_counts


REQUIRED_COLS = [
    "source_id", "platform_id", "external_id", "source_url", "post_date", "content",
    "title_masked", "content_masked", "text_values_are_masked", "taxonomy_version",
    "topic_l1_id", "topic_l2_id", "classification_status", "nature", "sentiment",
    "response_mode", "response_efficiency_days", "response_efficiency_status",
    "synthetic", "dataset_origin", "collected_at",
]


def validate_snapshot(snapshot_dir: Path, min_rows: int = 1) -> dict:
    snapshot_dir = Path(snapshot_dir)
    problems: list[str] = []
    warnings: list[str] = []
    stats: dict = {}
    mpath = snapshot_dir / "MANIFEST_SHA256.json"
    if not mpath.exists():
        return {"status": "FAIL", "exit_code": 1, "problems": ["MANIFEST_SHA256.json missing"], "stats": stats}
    try:
        manifest = json.loads(mpath.read_text(encoding="utf-8"))
    except Exception as e:
        return {"status": "FAIL", "exit_code": 1, "problems": [f"manifest unreadable: {e}"], "stats": stats}

    import pyarrow.parquet as pq

    files = manifest.get("files") or []
    declared_paths = set()
    total_rows = 0
    pii_rows = 0
    bad_label_rows = 0
    bad_eff_rows = 0
    bad_synthetic_rows = 0
    missing_col_sets = 0
    schema_mismatch_files = 0
    ref_schema = None
    seen_tids: set[str] = set()
    dup_tids = 0
    years: dict[str, int] = {}
    cities: set[str] = set()
    provinces: set[str] = set()
    reply_rows = 0
    mapped_289 = 0

    for f in files:
        rel = f.get("path")
        declared_paths.add(rel)
        p = snapshot_dir / str(rel)
        if not p.exists():
            problems.append(f"missing shard file: {rel}")
            continue
        actual_sha = hashlib.sha256(p.read_bytes()).hexdigest()
        if actual_sha != f.get("sha256"):
            problems.append(f"sha256 mismatch: {rel}")
            continue
        try:
            t = pq.read_table(p)
        except Exception as e:
            problems.append(f"parquet unreadable {rel}: {e}")
            continue
        names = set(t.schema.names)
        if ref_schema is None:
            ref_schema = t.schema
        elif t.schema != ref_schema:
            schema_mismatch_files += 1
        if not set(REQUIRED_COLS).issubset(names):
            missing_col_sets += 1
            problems.append(f"{rel} missing required columns: {sorted(set(REQUIRED_COLS) - names)[:5]}")
            continue
        total_rows += t.num_rows
        rows = t.to_pylist()
        for r in rows:
            if r.get("synthetic") in (True, 1):
                bad_synthetic_rows += 1
            if r.get("text_values_are_masked") not in (True, 1):
                bad_label_rows += 1
            if r.get("classification_status") != "PENDING_ANNOTATION" or r.get("topic_l1_id") is not None or r.get("topic_l2_id") is not None:
                bad_label_rows += 1
            if r.get("nature") is not None or r.get("sentiment") is not None or r.get("response_mode") is not None:
                bad_label_rows += 1
            c_res = residual_pii_counts(r.get("content"))
            t_res = residual_pii_counts(r.get("title"))
            r_res = residual_pii_counts(r.get("reply"))
            if sum(c_res.values()) + sum(t_res.values()) + sum(r_res.values()) > 0:
                pii_rows += 1
            eff = r.get("response_efficiency_days")
            st = r.get("response_efficiency_status")
            pd = r.get("post_date")
            rd = r.get("reply_date")
            if eff is not None:
                try:
                    expected = (dt.date.fromisoformat(rd) - dt.date.fromisoformat(pd)).days if (pd and rd) else None
                    if expected is None or int(eff) != expected or expected < 0:
                        bad_eff_rows += 1
                except Exception:
                    bad_eff_rows += 1
            elif st == "OK":
                bad_eff_rows += 1
            tid = str(r.get("external_id"))
            if tid in seen_tids:
                dup_tids += 1
            seen_tids.add(tid)
            if pd and len(str(pd)) >= 4:
                y = str(pd)[:4]
                years[y] = years.get(y, 0) + 1
            if r.get("reporting_city_id"):
                mapped_289 += 1
                cities.add(str(r["reporting_city_id"]))
            if r.get("province"):
                provinces.add(str(r["province"]))
            if r.get("reply_date"):
                reply_rows += 1

    actual_files = {p.relative_to(snapshot_dir).as_posix() for p in (snapshot_dir / "shards").glob("*.parquet")} if (snapshot_dir / "shards").exists() else set()
    undeclared = actual_files - declared_paths
    if undeclared:
        problems.append(f"undeclared parquet files present in shards/: {len(undeclared)}")
    declared_missing_from_disk = declared_paths - actual_files
    if declared_missing_from_disk:
        problems.append(f"manifest lists files missing on disk: {len(declared_missing_from_disk)}")
    if manifest.get("total_rows") != total_rows:
        problems.append(f"manifest total_rows {manifest.get('total_rows')} != actual {total_rows}")
    if pii_rows:
        problems.append(f"residual PII detected in {pii_rows} masked rows")
    if bad_label_rows:
        problems.append(f"{bad_label_rows} rows violate masked-only or pending-annotation placeholder contract")
    if bad_synthetic_rows:
        problems.append(f"{bad_synthetic_rows} synthetic rows present")
    if bad_eff_rows:
        problems.append(f"{bad_eff_rows} rows violate deterministic response_efficiency arithmetic")
    if schema_mismatch_files:
        problems.append(f"{schema_mismatch_files} shards have non-identical Arrow schema")
    if dup_tids:
        problems.append(f"{dup_tids} duplicate external_id (tid) in current snapshot")

    stats = {
        "total_rows": total_rows, "min_rows_required": min_rows,
        "reply_present_rows": reply_rows,
        "reply_completeness_rate": round(reply_rows / total_rows, 6) if total_rows else None,
        "mapped_289_rows": mapped_289,
        "distinct_reporting_cities": len(cities),
        "distinct_provinces": len(provinces),
        "years": dict(sorted(years.items())),
        "pii_residual_rows": pii_rows, "bad_label_placeholder_rows": bad_label_rows,
        "bad_efficiency_rows": bad_eff_rows, "duplicate_tid_rows": dup_tids,
        "shards": len(files),
    }
    if problems:
        return {"status": "FAIL", "exit_code": 1, "problems": problems, "stats": stats}
    if total_rows < int(min_rows):
        return {"status": "DATA_PENDING", "exit_code": 2,
                "problems": [], "notes": [f"integrity ok but rows {total_rows} < min_rows {min_rows}"],
                "stats": stats}
    return {"status": "READY", "exit_code": 0, "problems": [], "stats": stats}


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--snapshot", type=Path, required=True)
    ap.add_argument("--min-rows", type=int, default=1)
    ap.add_argument("--out", type=Path)
    a = ap.parse_args()
    res = validate_snapshot(a.snapshot, a.min_rows)
    txt = json.dumps(res, ensure_ascii=False, indent=2)
    if a.out:
        a.out.parent.mkdir(parents=True, exist_ok=True)
        a.out.write_text(txt, encoding="utf-8")
    print(txt)
    raise SystemExit(int(res["exit_code"]))


if __name__ == "__main__":
    main()
