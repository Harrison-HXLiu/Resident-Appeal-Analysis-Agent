#!/bin/bash
# Phase 8.2 — after full attr_r16 batch completes, fold real nature/sentiment distributions into
# attributes_overview.json and rebuild the full clean release package (v2) on AutoDL.
set -u
B=/root/autodl-tmp/rads/outputs/phase82/full_build
A=/root/autodl-tmp/rads/outputs/phase82/attr_batch_full_v1
C=/root/autodl-tmp/rads/code/phase82/full_build/data-pipeline
CODE=/root/autodl-tmp/rads/code/phase82
PY=/root/autodl-tmp/rads/venv_web/bin/python
S=/root/autodl-tmp/rads/outputs/phase82/national_rescan_v2_2026
POOL=/root/autodl-tmp/rads/datasets/phase82/national_pool_v1
export PYTHONPATH=$C/src
export PYTHONNOUSERSITE=1
export PYTHONIOENCODING=utf-8
if [ ! -f "$A/ATTR_BATCH_FULL_MANIFEST_V1.json" ]; then echo "NOT_READY: attr batch manifest missing"; exit 0; fi
"$PY" - <<'PY' || exit 1
import json, sys
m=json.load(open("/root/autodl-tmp/rads/outputs/phase82/attr_batch_full_v1/ATTR_BATCH_FULL_MANIFEST_V1.json",encoding="utf-8"))
print("attr_manifest", m.get("complete"), m.get("rows_done"), m.get("tiles_done"), "/", m.get("tiles_planned"))
if not m.get("complete") or int(m.get("rows_done",0))!=1992550: print("NOT_READY attr batch"); sys.exit(1)
PY
cd "$B" || exit 1
rm -rf "$B/full_build_v2" "$B/package_full_v2"
echo "OVERVIEW_START $(date '+%F %T')"
"$PY" "$CODE/phase82_attr_overview_full.py"   --overview-in "$B/attributes_overview.json"   --manifest "$A/ATTR_BATCH_FULL_MANIFEST_V1.json"   --tiles-dir "$A"   --out "$B/attributes_overview_v2_full.json"   --summary-out "$B/ATTR_OVERVIEW_FULL_SUMMARY_V1.json" || exit 1
echo "REBUILD_START $(date '+%F %T')"
"$PY" "$C/scripts/rads_build_phase82_release.py"   --facts-in "$B/facts_stats_min_v1.parquet"   --labels "$S/full_scan_candidate_export_v1/candidate_labels_v3_r16.parquet"   --pool-chunks "$POOL"   --facts-projection-report "$B/facts_stats_min_v1_report.json"   --build-root "$B/full_build_v2"   --package-out "$B/package_full_v2"   --attributes-overview "$B/attributes_overview_v2_full.json"   --report-out "$B/REAL_CANDIDATE_FULL_BUILD_V2_REPORT.json" > "$B/full_build_v2.log" 2>&1
rc=$?
echo "REBUILD_RC=$rc $(date '+%F %T')"
if [ "$rc" != "0" ]; then tail -60 "$B/full_build_v2.log"; exit "$rc"; fi
tail -5 "$B/full_build_v2.log"
"$PY" - <<'PY' || exit 1
import json, hashlib, time
from pathlib import Path
B=Path("/root/autodl-tmp/rads/outputs/phase82/full_build")
r=json.loads((B/"REAL_CANDIDATE_FULL_BUILD_V2_REPORT.json").read_text(encoding="utf-8"))
pkg=B/"package_full_v2"
files=sorted(str(p.relative_to(pkg)).replace("\\","/") for p in pkg.rglob("*") if p.is_file())
facts=[f for f in files if f.startswith("facts/") or f.endswith("research_facts_v3.parquet")]
val=r.get("validation",{})
assert not facts, f"facts leaked: {facts}"
assert val.get("status")=="READY" and r["package"]["verify_ok"] is True
done={"schema":"rads-phase82-full-build-v2-done-v1","completed_at":time.strftime("%Y-%m-%dT%H:%M:%SZ",time.gmtime()),
      "package_dir":str(pkg),"file_count":len(files),"facts_in_package":facts,
      "release_manifest_sha256":hashlib.sha256((pkg/"RELEASE_MANIFEST.json").read_bytes()).hexdigest(),
      "merge":{k:r["merge"].get(k) for k in ("rows","matched_rows","statistics_eligible_rows","ok_rows")},
      "statistics":r.get("statistics"),"report_index_rows":r.get("report_index_rows"),
      "validator_status":val.get("status"),"verify_ok":r["package"]["verify_ok"],
      "attributes_overview":"attributes_overview_v2_full.json (full attr_r16 nature+sentiment, explicit scope)"}
(B/"FULL_BUILD_V2_DONE.json").write_text(json.dumps(done,ensure_ascii=False,indent=2),encoding="utf-8")
print(json.dumps(done,ensure_ascii=False))
PY
echo "P82_FULL_REBUILD_AFTER_ATTR_DONE $(date '+%F %T')"
# Refresh reports with v2 package (updated full four-dim attributes overview); do not fail package if report refresh errors.
if bash "$CODE/run_p82_full_report_refresh_v2_auto.sh" >> "$B/report_refresh_v2_auto.log" 2>&1; then
  echo "P82_FULL_REPORT_REFRESH_V2_OK $(date '+%F %T')"
else
  echo "P82_FULL_REPORT_REFRESH_V2_FAILED (package_full_v2 ready; rerun run_p82_full_report_refresh_v2_auto.sh) $(date '+%F %T')"
fi
