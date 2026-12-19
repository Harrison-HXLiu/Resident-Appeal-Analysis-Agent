#!/bin/bash
# Phase 8.2 — auto full-data report refresh after package_full build.
set -u
B=/root/autodl-tmp/rads/outputs/phase82/full_build
C=/root/autodl-tmp/rads/code/phase82
PY=/root/autodl-tmp/rads/venv/bin/python
OUT=/root/autodl-tmp/rads/outputs/phase82/full_reports_v3
export PYTHONIOENCODING=utf-8
echo "WAIT_FULL_BUILD_DONE $(date '+%F %T')"
for i in $(seq 1 172800); do [ -f "$B/FULL_BUILD_DONE.json" ] && break; sleep 30; done
if [ ! -f "$B/FULL_BUILD_DONE.json" ]; then echo "TIMEOUT waiting FULL_BUILD_DONE.json"; exit 2; fi
echo "FULL_BUILD_DONE_FOUND $(date '+%F %T')"
rm -rf "$OUT/analytics" "$OUT/reports"
mkdir -p "$OUT"
echo "MAPPING_AUDIT_START $(date '+%F %T')"
"$PY" "$C/phase82_full_mapping_audit.py" \
  --facts "$B/full_build/facts/research_facts_v3.parquet" \
  --build-report "$B/REAL_CANDIDATE_FULL_BUILD_REPORT_V1.json" \
  --package-dir "$B/package_full" \
  --out "$B/REAL_CANDIDATE_FULL_MAPPING_AUDIT_V1.json" > "$OUT/full_mapping_audit.log" 2>&1
rc=$?
echo "MAPPING_AUDIT_RC=$rc $(date '+%F %T')"
if [ "$rc" != "0" ]; then tail -40 "$OUT/full_mapping_audit.log"; exit "$rc"; fi
cat "$OUT/full_mapping_audit.log"
echo "FULL_ANALYTICS_START $(date '+%F %T')"
"$PY" "$C/phase82_full_report_analytics.py" \
  --facts "$B/full_build/facts/research_facts_v3.parquet" \
  --package-dir "$B/package_full" \
  --out "$OUT/analytics" \
  --build-report "$B/REAL_CANDIDATE_FULL_BUILD_REPORT_V1.json" > "$OUT/full_analytics.log" 2>&1
rc=$?
echo "FULL_ANALYTICS_RC=$rc $(date '+%F %T')"
if [ "$rc" != "0" ]; then tail -60 "$OUT/full_analytics.log"; exit "$rc"; fi
tail -2 "$OUT/full_analytics.log"
echo "FULL_DOCS_START $(date '+%F %T')"
"$PY" "$C/phase82_build_full_report_docs.py" \
  --analytics-dir "$OUT/analytics" \
  --out "$OUT/reports" --max-brief-cities 0 > "$OUT/full_docs.log" 2>&1
rc=$?
echo "FULL_DOCS_RC=$rc $(date '+%F %T')"
if [ "$rc" != "0" ]; then tail -60 "$OUT/full_docs.log"; exit "$rc"; fi
tail -3 "$OUT/full_docs.log"
"$PY" - <<'PY' || exit 1
import json, hashlib, time
from pathlib import Path
A=Path("/root/autodl-tmp/rads/outputs/phase82/full_reports_v3")
MAN=json.loads((A/"reports/FULL_REPORT_DOCS_MANIFEST_V1.json").read_text(encoding="utf-8"))
AN=json.loads((A/"analytics/FULL_REPORT_ANALYTICS_V1.json").read_text(encoding="utf-8"))
assert AN["schema"]=="rads-phase82-full-report-analytics-v1"
assert AN["scope"]["identity_rows"]==4582548 and AN["scope"]["statistics_eligible_rows"]==4558403
assert MAN["city_briefs_built"] >= 280, MAN["city_briefs_built"]
assert (A/"reports"/MAN["national_report"]).exists() and (A/"reports"/MAN["facts_xlsx"]).exists()
done={"schema":"rads-phase82-full-report-refresh-done-v1","completed_at":time.strftime("%Y-%m-%dT%H:%M:%SZ",time.gmtime()),
      "analytics": str(A/"analytics/FULL_REPORT_ANALYTICS_V1.json"),
      "reports_dir": str(A/"reports"),
      "national_report": MAN["national_report"], "facts_xlsx": MAN["facts_xlsx"],
      "city_briefs_built": MAN["city_briefs_built"],
      "scope": AN["scope"],
      "national_sha256": hashlib.sha256((A/"reports"/MAN["national_report"]).read_bytes()).hexdigest(),
      "note": "Full-data v3_r16 report refresh; isolated from 12/18 archive."}
Path("/root/autodl-tmp/rads/outputs/phase82/full_build/FULL_REPORT_REFRESH_DONE.json").write_text(json.dumps(done,ensure_ascii=False,indent=2),encoding="utf-8")
print(json.dumps({k:done[k] for k in ("national_report","facts_xlsx","city_briefs_built","scope")},ensure_ascii=False))
PY
echo "P82_FULL_REPORT_REFRESH_DONE $(date '+%F %T')"
