"""Online SQLite enqueue of real body-image URLs (<img src>) from saved bulletin HTML (ZERO NETWORK in script, ZERO restart)."""
import json
import re
import sqlite3
import urllib.parse
import time
from pathlib import Path

import lxml.html

con = sqlite3.connect("/ssd/rads_phase91/online_crawl/crawl_state.sqlite", timeout=30)
con.execute("PRAGMA busy_timeout=30000")
now_iso = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())

city_meta = json.loads(Path("/ssd/rads_phase91/deep_code/city289_meta.json").read_text(encoding="utf-8"))
name_to_cid = {m["city_name"]: cid for cid, m in city_meta.items()}


def enqueue_url(u: str, kind: str, prio: float, cids: list[str]) -> bool:
    # canonicalize fragment & default ports
    p = urllib.parse.urlsplit(u.strip())
    host = (p.hostname or "").lower()
    port = p.port
    netloc = host if (port is None or (p.scheme == "https" and port == 443) or (p.scheme == "http" and port == 80)) else f"{host}:{port}"
    uc = urllib.parse.urlunsplit((p.scheme.lower(), netloc, p.path or "/", p.query, ""))
    if "people.com.cn" in uc:
        return False
    row = con.execute("SELECT status, priority FROM queue WHERE url=?", (uc,)).fetchone()
    if row is None:
        con.execute("INSERT INTO queue(url,kind,depth,priority,status,added_at) VALUES (?,?,1,?, 'PENDING', ?)", (uc, kind, float(prio), now_iso))
        created = True
    else:
        st, pr = row[0], float(row[1])
        if st == "PENDING" and prio > pr:
            con.execute("UPDATE queue SET priority=? WHERE url=?", (float(prio), uc))
        elif st.startswith("DONE"):
            return False
        created = False
    for c in cids[:20]:
        if c:
            con.execute("INSERT OR IGNORE INTO queue_city(url,city_id,priority) VALUES (?,?,?)", (uc, str(c).zfill(6), float(prio)))
    return created


# 1. Priority body-image bulletins for 克孜勒苏 and 太原 from known saved HTML paths (find via url search in queue.raw_path)
priority_targets = [
    ("http://www.xjkz.gov.cn/xjkz/c101979/202606/d76bebc5d6524f16ad96a53ea24f4c57.shtml", "653000", 1030.0),
]
# 太原 page URL in queue is https://tjj.taiyuan.gov.cn or stats.taiyuan — find via raw filename
tj_html_local = "/ssd/rads_phase91/online_crawl/raw_html/"  # locate via queue url containing 30210935
tj_rows = con.execute("SELECT url, raw_path FROM queue WHERE url LIKE '%30210935%' AND raw_path IS NOT NULL").fetchall()
for u, rp in tj_rows:
    priority_targets.append((u, "140100", 1030.0, rp))

enq_hi = 0
for item in priority_targets:
    u = item[0]
    cid = item[1]
    prio = item[2]
    rp = item[3] if len(item) > 3 else con.execute("SELECT raw_path FROM queue WHERE url=?", (u,)).fetchone()[0]
    raw_b = Path(rp).read_bytes()
    doc = lxml.html.fromstring(raw_b)
    base_u = con.execute("SELECT final_url FROM queue WHERE url=?", (u,)).fetchone()[0] or u
    tdiv = doc.xpath("//*[@id='text']")
    img_els = tdiv[0].xpath(".//img[@src]") if tdiv else []
    if not img_els:
        img_els = [e for e in doc.xpath("//img[@src]") if "/u/cms/" in (e.get("src") or "") or "/images/2026" in (e.get("src") or "")]
    for im in img_els:
        src = im.get("src")
        if not src:
            continue
        full = urllib.parse.urljoin(base_u, src)
        if not full.lower().split("?")[0].endswith((".png", ".jpg", ".jpeg")):
            continue
        if enqueue_url(full, "yearbook_image", prio, [cid]):
            enq_hi += 1
print("Priority body images enqueued (new):", enq_hi)

# 2. Shanxi yearListData parent id=10002 per 4 missing-IV cities geo codes
sx_targets = [("10002", "140100000", "140100"), ("10002", "140500000", "140500"), ("10002", "140800000", "140800"), ("10002", "141000000", "141000")]
base = "http://tjj.shanxi.gov.cn/sxsj-show/niandu/yearListData"
sx_n = 0
for nid, geo, cid in sx_targets:
    qurl = f"{base}#p92city{geo}nid{nid}"
    exists = con.execute("SELECT status FROM queue WHERE url=?", (qurl,)).fetchone()
    if exists:
        continue
    bform = json.dumps({"id": nid, "year": "10", "geo": geo}, ensure_ascii=False)
    con.execute("INSERT INTO queue(url,kind,depth,priority,status,added_at,method,req_url,body_form,body_is_json) VALUES (?,?,1,1015.0,'PENDING',?,'POST',?,?,0)",
                (qurl, "stat_json_api", now_iso, base, bform))
    con.execute("INSERT OR IGNORE INTO queue_city(url,city_id,priority) VALUES (?,?,1015.0)", (qurl, cid))
    sx_n += 1
print("Shanxi city geo yearListData parent probes enqueued:", sx_n)

# 3. Scan all saved HTML for image-body bulletins (>=5 body images in #text / article / content area and short text relative to images)
raw_urls = {}
for r in con.execute("SELECT url, raw_path, final_url FROM queue WHERE raw_path IS NOT NULL AND kind NOT LIKE 'msg_%'"):
    if r[1]:
        raw_urls[Path(r[1]).name] = (r[0], r[2] or r[0])
con2 = sqlite3.connect("file:/ssd/rads_phase90/official_stats/harvest_state.sqlite?mode=ro", uri=True)
for u, rp in con2.execute("SELECT url, raw_path FROM tasks WHERE raw_path IS NOT NULL"):
    if rp:
        raw_urls.setdefault(Path(rp).name, (u, u))

low_priority_imgs = 0
for base in (Path("/ssd/rads_phase91/online_crawl/raw_html"), Path("/ssd/rads_phase90/official_stats/raw")):
    for p in base.glob("*.html"):
        if p.name.endswith(".url.txt") or p.name not in raw_urls:
            continue
        u, fu = raw_urls[p.name]
        try:
            raw_b = p.read_bytes()[:600000]
            doc = lxml.html.fromstring(raw_b)
        except Exception:
            continue
        title = " ".join((doc.xpath("//title/text()") or [""])[0].split())
        # must be a statistical bulletin or communique page
        if "统计公报" not in title and "公报" not in title:
            continue
        tdiv = doc.xpath("//*[@id='text'] | //*[@id='zoom'] | //*[@class='TRS_Editor'] | //*[@class='eweb-editor']")
        imgs = []
        txt_len = len((doc.text_content() or "").strip())
        # count body images across document excluding known site assets
        body_imgs = []
        for im in doc.xpath("//img[@src]"):
            s = im.get("src") or ""
            if re.search(r"(\d{10,}.*\.(png|jpg|jpeg)|/u/cms/|/images/20\d{4}/)", s, re.I) and not any(k in s for k in ("icon", "logo", "jiucuo", "qr", "ewm", "wx")):
                body_imgs.append(s)
        if len(body_imgs) < 6 or txt_len > 3500:
            continue
        cids = []
        for cn, cid in name_to_cid.items():
            if cn in title or cn[:-1] in title:
                if cid not in cids:
                    cids.append(cid)
        if not cids:
            cids = [r[0] for r in con.execute("SELECT city_id FROM queue_city WHERE url=? LIMIT 3", (u,)).fetchall()]
        if not cids:
            continue
        for s in body_imgs[:40]:
            full = urllib.parse.urljoin(fu, s)
            if not full.lower().split("?")[0].endswith((".png", ".jpg", ".jpeg")):
                continue
            if enqueue_url(full, "yearbook_image", 694.0, cids[:3]):
                low_priority_imgs += 1

con.commit()
print("Additional image-body bulletin images enqueued at prio 694:", low_priority_imgs)
print("Queue yearbook_image PENDING total:", con.execute("SELECT COUNT(*) FROM queue WHERE kind='yearbook_image' AND status='PENDING'").fetchone()[0])
con.close()
