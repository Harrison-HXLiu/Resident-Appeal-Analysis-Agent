#!/bin/bash
# Phase 8.2 server-side full-candidate build (runs on AutoDL after scan finalize chain completes).
# Uses the privacy-minimized stats projection (facts_stats_min_v1.parquet: no message_id/raw text/PII,
# reviewed overrides pre-applied) + full v3_r16 candidate export + pseudonymized pool chunks.
set -u
B=/root/autodl-tmp/rads/outputs/phase82/full_build
C=/root/autodl-tmp/rads/code/phase82/full_build/data-pipeline
PY=/root/autodl-tmp/rads/venv_web/bin/python
S=/root/autodl-tmp/rads/outputs/phase82/national_rescan_v2_2026
JOBS=/root/autodl-tmp/rads/control/jobs
POOL=/root/autodl-tmp/rads/datasets/phase82/national_pool_v1
export PYTHONPATH=$C/src
export PYTHONNOUSERSITE=1
export PYTHONIOENCODING=utf-8

echo "WAIT_FINAL_CHAIN $(date '+%F %T')"
for i in $(seq 1 14400); do
  [ -f "$JOBS/p82_full_validate_final.rc" ] && [ -f "$JOBS/p82_full_candidate_export.rc" ] && break
  sleep 30
done
if [ ! -f "$JOBS/p82_full_validate_final.rc" ] || [ ! -f "$JOBS/p82_full_candidate_export.rc" ]; then echo "TIMEOUT waiting finalize chain rc files"; exit 2; fi
VRC=$(cat "$JOBS/p82_full_validate_final.rc" 2>/dev/null)
ERC=$(cat "$JOBS/p82_full_candidate_export.rc" 2>/dev/null)
echo "VALIDATE_FINAL_RC=$VRC CANDIDATE_EXPORT_RC=$ERC $(date '+%F %T')"
[ "$VRC" = "0" ] && [ "$ERC" = "0" ] || { echo "finalize chain failed validate_rc=$VRC export_rc=$ERC; refusing build"; exit 1; }

"$PY" - <<'PY' || exit 1
import json, sys
S="/root/autodl-tmp/rads/outputs/phase82/national_rescan_v2_2026"
p=json.load(open(S+"/FULL_SCAN_PROGRESS_V1.json",encoding="utf-8"))
m=json.load(open(S+"/full_scan_candidate_export_v1/CANDIDATE_EXPORT_MANIFEST_V1.json",encoding="utf-8"))
print("scan", p.get("status"), p.get("rows_done"), p.get("n_shards_done"), "export", m.get("status"), m.get("rows"), m.get("unique_pid"), m.get("duplicate_pid"), m.get("shards_used"))
if p.get("status")!="DONE" or int(p.get("rows_done",0))!=1992550 or int(p.get("n_shards_done",0))!=1002:
    print("NOT_READY scan"); sys.exit(1)
if not (m.get("status")=="COMPLETE" and m.get("rows")==1992550 and m.get("unique_pid")==1992550 and m.get("duplicate_pid")==0 and m.get("shards_used")==1002):
    print("NOT_READY export"); sys.exit(1)
PY

rm -rf "$B/full_build" "$B/package_full" "$B/_smoke_build" "$B/_smoke_pkg" "$B/_smoke_merge_facts.parquet" "$B/_smoke_merge_report.json" "$B/_smoke_build_report.json" "$B/_smoke_build.log"
echo "BUILD_START $(date '+%F %T')"
cd "$B" || exit 1
time "$PY" "$C/scripts/rads_build_phase82_release.py" \
  --facts-in "$B/facts_stats_min_v1.parquet" \
  --labels "$S/full_scan_candidate_export_v1/candidate_labels_v3_r16.parquet" \
  --pool-chunks "$POOL" \
  --facts-projection-report "$B/facts_stats_min_v1_report.json" \
  --build-root "$B/full_build" \
  --package-out "$B/package_full" \
  --attributes-overview "$B/attributes_overview.json" \
  --report-out "$B/REAL_CANDIDATE_FULL_BUILD_REPORT_V1.json" > "$B/full_build.log" 2>&1
rc=$?
echo "BUILD_RC=$rc $(date '+%F %T')"
if [ "$rc" != "0" ]; then tail -60 "$B/full_build.log"; exit "$rc"; fi
tail -5 "$B/full_build.log"
"$PY" - <<'PY' || exit 1
import json, hashlib, time
from pathlib import Path
B=Path("/root/autodl-tmp/rads/outputs/phase82/full_build")
r=json.loads((B/"REAL_CANDIDATE_FULL_BUILD_REPORT_V1.json").read_text(encoding="utf-8"))
pkg=B/"package_full"
man=json.loads((pkg/"RELEASE_MANIFEST.json").read_text(encoding="utf-8"))
files=sorted(str(p.relative_to(pkg)).replace("\\","/") for p in pkg.rglob("*") if p.is_file())
facts=[f for f in files if f.startswith("facts/") or f.endswith("research_facts_v3.parquet")]
val=r.get("validator") or r.get("validation") or {}
assert not facts, f"facts leaked into package: {facts}"
assert r["merge"]["rows"]==4582548 and r["merge"]["statistics_eligible_rows"]==4558403
assert r["merge"]["matched_rows"]==4533384 and r["merge"]["unmatched_rows"]==49164
assert val.get("status")=="READY", f"validator not READY: {val.get('status')}"
assert r["package"]["verify_ok"] is True
done={
 "schema":"rads-phase82-full-build-done-v1",
 "completed_at":time.strftime("%Y-%m-%dT%H:%M:%SZ",time.gmtime()),
 "package_dir":str(pkg),
 "file_count":len(files),
 "facts_in_package":facts,
 "package_total_bytes":sum((pkg/f).stat().st_size for f in files),
 "release_manifest_sha256":hashlib.sha256((pkg/"RELEASE_MANIFEST.json").read_bytes()).hexdigest(),
 "merge":{k:r["merge"].get(k) for k in ("rows","matched_rows","matched_direct_rows","matched_inherited_rows","unmatched_rows","ok_rows","statistics_eligible_rows","label_rows")},
 "statistics":r.get("statistics"),
 "report_index_rows":r.get("report_index_rows"),
 "validator_status":val.get("status"),
 "verify_ok":r["package"]["verify_ok"],
}
(B/"FULL_BUILD_DONE.json").write_text(json.dumps(done,ensure_ascii=False,indent=2),encoding="utf-8")
print(json.dumps(done,ensure_ascii=False))
PY
echo "P82_FULL_BUILD_DONE $(date '+%F %T')"
