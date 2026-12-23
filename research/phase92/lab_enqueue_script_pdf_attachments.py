"""Offline scan of saved HTML script-embedded PDF/DOC attachment links -> online enqueue into queue via SQLite WAL.

Zero network in this script. Inserts only real href URLs found in saved HTML. Never restarts collector.
"""
import json
import re
import sqlite3
import sys
import time
import urllib.parse
from pathlib import Path

sys.path.insert(0, "/ssd/rads_phase91/deep_code")

import lxml.html

DB_PATH = Path("/ssd/rads_phase91/online_crawl/crawl_state.sqlite")

# 1. High-priority direct known PDF (Shizuishan 2024 official PDF link found in hasFJ)
con = sqlite3.connect(str(DB_PATH), timeout=30)
con.execute("PRAGMA busy_timeout=30000")

szs_pdf = "https://www.shizuishan.gov.cn/zwgk/zfxxgkml/tjsj/tjgb/202505/P020250507584052621628.pdf"
exists = con.execute("SELECT status FROM queue WHERE url=?", (szs_pdf,)).fetchone()
if not exists:
    con.execute(
        "INSERT INTO queue(url,kind,depth,priority,status,added_at) VALUES (?,?,1,1006.0,'PENDING',?)",
        (szs_pdf, "doc_attachment", time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())),
    )
else:
    if exists[0] == "PENDING":
        con.execute("UPDATE queue SET priority=1006.0 WHERE url=?", (szs_pdf,))
con.execute("INSERT OR IGNORE INTO queue_city(url,city_id,priority) VALUES (?,?,1006.0)", (szs_pdf, "640200"))
con.commit()

# 2. Map raw_path -> (url, cids) from both queue and harvest tasks
url_by_raw = {}
cids_by_url = {}
for u, rp, cids in con.execute("SELECT url, raw_path, (SELECT group_concat(city_id) FROM queue_city qc WHERE qc.url=q.url) FROM queue q WHERE raw_path IS NOT NULL"):
    if rp:
        url_by_raw[Path(rp).name] = u
        cids_by_url[u] = [x for x in (cids or "").split(",") if x]

con2 = sqlite3.connect("file:/ssd/rads_phase90/official_stats/harvest_state.sqlite?mode=ro", uri=True)
for u, rp, cid in con2.execute("SELECT url, raw_path, city_id FROM tasks WHERE raw_path IS NOT NULL"):
    if rp:
        url_by_raw[Path(rp).name] = u
        if cid:
            cids_by_url.setdefault(u, []).append(str(cid).zfill(6))

city_meta = json.loads(Path("/ssd/rads_phase91/deep_code/city289_meta.json").read_text(encoding="utf-8"))
name_to_cid = {m["city_name"]: cid for cid, m in city_meta.items()}

missing_map = json.loads(Path("/ssd/rads_phase91/p92_missing_cities_map.json").read_text(encoding="utf-8"))

cand_attach = {}  # url -> (prio, set(cids))

for base in (Path("/ssd/rads_phase91/online_crawl/raw_html"), Path("/ssd/rads_phase90/official_stats/raw")):
    for p in base.glob("*.html"):
        if p.name.endswith(".url.txt"):
            continue
        base_u = url_by_raw.get(p.name)
        if not base_u:
            continue
        try:
            raw = p.read_bytes()[:500000].decode("utf-8", "replace")
        except Exception:
            continue
        # find title / city name
        m_t = re.search(r"<title[^>]*>(.*?)</title>", raw, re.S | re.I)
        title = re.sub(r"\s+", " ", m_t.group(1)).strip() if m_t else ""
        page_cids = set(cids_by_url.get(base_u, []))
        for cn, ccid in name_to_cid.items():
            if cn in title and ccid not in page_cids:
                page_cids.add(ccid)
        # only keep cities missing metrics to prioritize
        page_cids = [c for c in page_cids if c in missing_map] or [c for c in page_cids if c in city_meta]
        if not page_cids:
            continue

        # regex href= in raw HTML (covers JS string '<a href="...">')
        hrefs = re.findall(r'href=["\']([^"\']+\.(?:pdf|doc|docx))["\']', raw, flags=re.I)
        for hr in hrefs:
            hr = hr.strip()
            full = urllib.parse.urldefrag(urllib.parse.urljoin(base_u, hr))[0]
            if not full.startswith(("http://", "https://")) or "people.com.cn" in full:
                continue
            if not full.lower().split("?")[0].endswith((".pdf", ".doc", ".docx")) and "download" not in full.lower():
                continue
            is_gb = ("统计公报" in title) or ("统计公报" in hr) or ("gb" in Path(urllib.parse.urlparse(hr).path).name.lower())
            prio = 695.0 if is_gb else 692.0
            key_u = full
            prev = cand_attach.get(key_u)
            cs = set(page_cids[:40])
            if prev:
                cand_attach[key_u] = (max(prev[0], prio), prev[1] | cs)
            else:
                cand_attach[key_u] = (prio, cs)

# Filter out URLs already DONE in queue (don't re-enqueue completed)
existing_status = dict(con.execute("SELECT url, status FROM queue").fetchall())
to_insert = []
for u, (pr, cs) in cand_attach.items():
    st = existing_status.get(u)
    if st is not None and st.startswith("DONE"):
        continue
    if st in ("BLOCKED_HOST", "SKIPPED_HOST_BLOCKED", "SKIPPED_ROBOTS"):
        continue
    to_insert.append((u, pr, cs))

# cap top 150 by priority (deterministic sort by prio desc, url)
to_insert.sort(key=lambda x: (-x[1], x[0]))
to_insert = to_insert[:150]

now_iso = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
ins_n = 0
for u, pr, cs in to_insert:
    st = existing_status.get(u)
    if st is None:
        # canonical simple normalize (strip default :443 / fragment)
        p_u = urllib.parse.urlsplit(u)
        netloc = p_u.hostname or ""
        if p_u.port and not ((p_u.scheme == "https" and p_u.port == 443) or (p_u.scheme == "http" and p_u.port == 80)):
            netloc = f"{netloc}:{p_u.port}"
        u_clean = urllib.parse.urlunsplit((p_u.scheme.lower(), netloc, p_u.path or "/", p_u.query, ""))
        if u_clean in existing_status and str(existing_status[u_clean]).startswith("DONE"):
            continue
        try:
            con.execute("INSERT OR IGNORE INTO queue(url,kind,depth,priority,status,added_at) VALUES (?,?,1,?, 'PENDING', ?)", (u_clean, "doc_attachment", float(pr), now_iso))
            u_use = u_clean
            ins_n += 1
        except Exception:
            u_use = u
    else:
        u_use = u
        if st == "PENDING" and pr > 692.5:
            con.execute("UPDATE queue SET priority=? WHERE url=? AND status='PENDING'", (float(pr), u))
    for c in list(cs)[:40]:
        con.execute("INSERT OR IGNORE INTO queue_city(url,city_id,priority) VALUES (?,?,?)", (u_use, str(c).zfill(6), float(pr)))
con.commit()

# Report statuses of our 6 band-201 targets
targets = con.execute("SELECT url, status, http_status, raw_path FROM queue WHERE priority >= 1005 AND kind IN ('bulletin_article','doc_attachment')").fetchall()
print(json.dumps({"js_attachment_urls_found_total": len(cand_attach), "newly_inserted": ins_n, "targets_1005": [(r[0][:80], r[1], r[2], bool(r[3])) for r in targets]}, ensure_ascii=False, indent=1))
con.close()
