#!/bin/bash
# Phase 8.2 — after attribute-complete package_full_v2 exists, refresh full-data reports (national + 289 briefs)
# using the v2 package (updated four-dim attributes overview) and v2 merged facts.
set -u
B=/root/autodl-tmp/rads/outputs/phase82/full_build
C=/root/autodl-tmp/rads/code/phase82
PY=/root/autodl-tmp/rads/venv/bin/python
OUT=/root/autodl-tmp/rads/outputs/phase82/full_reports_v2
export PYTHONIOENCODING=utf-8
for i in $(seq 1 172800); do [ -f "$B/FULL_BUILD_V2_DONE.json" ] && break; sleep 30; done
if [ ! -f "$B/FULL_BUILD_V2_DONE.json" ]; then echo "TIMEOUT waiting FULL_BUILD_V2_DONE.json"; exit 2; fi
if [ ! -f "$B/full_build_v2/facts/research_facts_v3.parquet" ]; then echo "MISSING v2 facts"; exit 1; fi
if [ ! -f "$B/package_full_v2/statistics/attributes_overview.json" ]; then echo "MISSING v2 attributes overview"; exit 1; fi
rm -rf "$OUT"; mkdir -p "$OUT"
echo "V2_ANALYTICS_START $(date '+%F %T')"
"$PY" "$C/phase82_full_report_analytics.py" \
  --facts "$B/full_build_v2/facts/research_facts_v3.parquet" \
  --package-dir "$B/package_full_v2" \
  --out "$OUT/analytics" \
  --build-report "$B/REAL_CANDIDATE_FULL_BUILD_V2_REPORT.json" > "$OUT/analytics.log" 2>&1
rc=$?
echo "V2_ANALYTICS_RC=$rc $(date '+%F %T')"
if [ "$rc" != "0" ]; then tail -60 "$OUT/analytics.log"; exit "$rc"; fi
tail -2 "$OUT/analytics.log"
echo "V2_DOCS_START $(date '+%F %T')"
"$PY" "$C/phase82_build_full_report_docs.py" \
  --analytics-dir "$OUT/analytics" --out "$OUT/reports" --max-brief-cities 0 > "$OUT/docs.log" 2>&1
rc=$?
echo "V2_DOCS_RC=$rc $(date '+%F %T')"
if [ "$rc" != "0" ]; then tail -60 "$OUT/docs.log"; exit "$rc"; fi
tail -2 "$OUT/docs.log"
"$PY" - <<'PY' || exit 1
import json, hashlib, time
from pathlib import Path
A=Path("/root/autodl-tmp/rads/outputs/phase82/full_reports_v2")
MAN=json.loads((A/"reports/FULL_REPORT_DOCS_MANIFEST_V1.json").read_text(encoding="utf-8"))
AN=json.loads((A/"analytics/FULL_REPORT_ANALYTICS_V1.json").read_text(encoding="utf-8"))
assert AN["scope"]["identity_rows"]==4582548 and AN["scope"]["statistics_eligible_rows"]==4558403
assert MAN["city_briefs_built"]==289, MAN["city_briefs_built"]
overview=AN.get("attributes_overview") or {}; scope=overview.get("data_scope_summary") or {}
nature=scope.get("nature") or {}; sent=scope.get("sentiment") or {}
assert nature.get("national_full_scope") is True and sent.get("national_full_scope") is True, "attr v2 scope not full"
done={"schema":"rads-phase82-full-report-refresh-v2-done-v1","completed_at":time.strftime("%Y-%m-%dT%H:%M:%SZ",time.gmtime()),
      "analytics":str(A/"analytics/FULL_REPORT_ANALYTICS_V1.json"),"reports_dir":str(A/"reports"),
      "national_report":MAN["national_report"],"facts_xlsx":MAN["facts_xlsx"],"city_briefs_built":MAN["city_briefs_built"],
      "scope":AN["scope"],
      "attributes_version":overview.get("version"),"attribute_model_version":overview.get("attribute_model_version"),
      "attr_nature_scope":nature,"attr_sentiment_scope":sent,
      "national_sha256":hashlib.sha256((A/"reports"/MAN["national_report"]).read_bytes()).hexdigest(),
      "note":"Attribute-complete v2 full report refresh; separate from v1 12/21 delivery."}
Path("/root/autodl-tmp/rads/outputs/phase82/full_build/FULL_REPORT_REFRESH_V2_DONE.json").write_text(json.dumps(done,ensure_ascii=False,indent=2),encoding="utf-8")
print("P82_FULL_REPORT_REFRESH_V2_DONE",done["national_sha256"])
PY
echo "V2_REPORT_REFRESH_FINISHED $(date '+%F %T')"
