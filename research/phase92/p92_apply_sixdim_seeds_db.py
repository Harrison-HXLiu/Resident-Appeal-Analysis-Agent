"""Offline SQLite seed loader & priority booster for six-dim URLs (runs on lab as ubuntu, zero HTTP)."""
import json
import sys
import time
from pathlib import Path

sys.path.insert(0, "/ssd/rads_phase91/deep_code")
import importlib.util

spec = importlib.util.spec_from_file_location("coll", "/ssd/rads_phase91/deep_code/official_global_collector_lab.py")
coll = importlib.util.module_from_spec(spec)
sys.argv = ["coll"]
spec.loader.exec_module(coll)

db = coll.StateDB(Path("/ssd/rads_phase91/online_crawl/crawl_state.sqlite"))
seeds = json.loads(Path("/ssd/rads_phase91/p92_sixdim_seeds_bundle.json").read_text(encoding="utf-8"))
missing_map = json.loads(Path("/ssd/rads_phase91/p92_missing_cities_map.json").read_text(encoding="utf-8"))
now_iso = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())

created = 0
for s in seeds:
    ok = db.enqueue(s["url"], s["kind"], int(s.get("depth", 0)), float(s["priority"]), s.get("city_ids") or [], now_iso)
    if ok:
        created += 1

m_cids = sorted(missing_map.keys())
ph = ",".join("?" for _ in m_cids)
sql = (
    "UPDATE queue SET priority = CASE WHEN priority < 692.0 THEN 692.0 ELSE priority END "
    "WHERE status = 'PENDING' AND kind IN ('bulletin_article','bulletin_index','yearbook_link','yearbook_frame','yearbook_table_page','doc_attachment') "
    "AND url IN (SELECT url FROM queue_city WHERE city_id IN (" + ph + "))"
)
cur = db.con.execute(sql, m_cids)
boosted = cur.rowcount
db.con.commit()

band_counts = [tuple(r) for r in db.con.execute(
    "SELECT CAST(priority AS INTEGER)/5 AS band, COUNT(*) FROM queue WHERE status='PENDING' GROUP BY band ORDER BY band DESC LIMIT 12"
).fetchall()]
print(json.dumps({
    "sixdim_seeds_input": len(seeds),
    "sixdim_newly_created": created,
    "existing_pending_boosted_to_692": boosted,
    "top_pending_bands": band_counts,
}, ensure_ascii=False))
