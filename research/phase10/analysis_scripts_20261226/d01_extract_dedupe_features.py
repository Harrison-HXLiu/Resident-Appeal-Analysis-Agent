"""Streaming resumable extraction of compact dedupe features from enriched/messages + master_compact.

Writes per-batch parquet files atomically (.tmp -> .parquet) and records done_batches in JSON progress.
Never writes raw body/title/reply text into output features: only lengths and blake2b-64 hashes.
"""
import glob
import hashlib
import json
import os
import re
import time
import urllib.parse
import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

ROOT = r"E:\居民政治诉求分析AGENT"
WORK = os.path.join(ROOT, r"02_ACTIVE\phase10_2026_research")
REF = os.path.join(WORK, "data_ref")
OUT_DIR = os.path.join(REF, "dedupe_feat")
os.makedirs(OUT_DIR, exist_ok=True)
PROG_P = os.path.join(REF, "d01_progress.json")
LOG_P = os.path.join(REF, "d01.log")
FILEMAP_P = os.path.join(OUT_DIR, "file_map.json")

TRACK_Q = {"utm_source", "utm_medium", "utm_campaign", "utm_term", "utm_content", "__p92q", "_", "timestamp", "t", "v", "via"}
WS_RE = re.compile(r"\W+", re.U)

t0 = time.time()
BATCH_FILES = 15


def log(msg):
    line = f"{time.strftime('%H:%M:%S')} {msg}"
    print(line, flush=True)
    with open(LOG_P, "a", encoding="utf-8") as f:
        f.write(line + "\n")


def h64(s):
    if not s:
        return 0
    b = hashlib.blake2b(s.encode("utf-8", errors="ignore"), digest_size=8).digest()
    return int.from_bytes(b, "little", signed=True)


def norm_url(u):
    s = (u or "").strip()
    if not s or not s.startswith("http") or len(s) > 400:
        return ""
    try:
        p = urllib.parse.urlparse(s)
    except Exception:
        return ""
    host = (p.hostname or "").lower()
    if not host:
        return ""
    path = (p.path or "").rstrip("/")
    try:
        qs = urllib.parse.parse_qsl(p.query, keep_blank_values=False)
    except Exception:
        qs = []
    qs_f = sorted((k.lower(), v) for k, v in qs if k.lower() not in TRACK_Q and v != "")
    # Require path detail-like numeric id or query id parameter so list-page URLs are not treated as unique detail URLs
    has_qid = any(re.search(r"(id$|no$|num$|unid$|key$|tid$|pid$|code$|guid$)", k) and len(v) >= 4 and re.search(r"\d", v) for k, v in qs_f)
    has_path_id = bool(re.search(r"/(?:t20\d+|view/\d+|[A-Za-z0-9_-]{8,}\.(?:html|shtml|htm|do|aspx))$", path, re.I)) and not re.search(r"index_\d+\.html?$", path, re.I)
    if not (has_qid or has_path_id):
        return ""
    q_part = urllib.parse.urlencode(qs_f)
    out = f"{host}{path}" + (f"?{q_part}" if q_part else "")
    return out[:220]


def norm_pmid(v):
    s = str(v or "").strip()
    if len(s) < 4 or len(s) > 80 or s.lower() in ("none", "null", "nan", "n/a"):
        return ""
    # exclude values that look like dates or pure tiny integers
    if re.fullmatch(r"\d{4}[-/.]\d{1,2}[-/.]\d{1,2}", s):
        return ""
    return s


# Load lightweight master_compact index columns once
log("loading master_compact lightweight columns...")
mc_cols = ["message_id", "city_id", "elig", "dup_ing", "year", "ym", "post_date_eff", "l1", "l2", "ctype", "in_289", "norm_body_h64", "norm_title_h64"]
mc = pq.read_table(os.path.join(REF, "master_compact.parquet"), columns=mc_cols).to_pandas()
mc["message_id"] = mc["message_id"].astype(str)
mc_ids = mc["message_id"].values
mc_idx = pd.Index(mc_ids)
for c in ("l1", "l2", "ctype", "ym"):
    mc[c] = mc[c].astype(object).where(mc[c].notna(), None)
log(f"master_compact loaded rows={len(mc)} elapsed={time.time()-t0:.1f}s")

prog = {"done_batches": [], "rows_done": 0, "next_rid": 0}
if os.path.isfile(PROG_P):
    prog = json.load(open(PROG_P, encoding="utf-8"))

fid_map = {}
if os.path.isfile(FILEMAP_P):
    fid_map = json.load(open(FILEMAP_P, encoding="utf-8"))

files = sorted(glob.glob(os.path.join(ROOT, r"warehouse\enriched\messages\*.parquet")))
batches = [list(enumerate(files))[i: i + BATCH_FILES] for i in range(0, len(files), BATCH_FILES)]
done_set = set(prog["done_batches"])

ec_cols = ["message_id", "platform_message_id", "original_link", "title", "body", "reply_body", "department", "message_date", "source_city_name", "source_file_id", "source_file_path"]
schema = pa.schema([
    ("rid_idx", pa.int64()), ("message_id", pa.string()), ("city_id", pa.dictionary(pa.int32(), pa.string())),
    ("scity", pa.dictionary(pa.int16(), pa.string())), ("pmid", pa.dictionary(pa.int32(), pa.string())),
    ("lk", pa.dictionary(pa.int32(), pa.string())), ("pd", pa.dictionary(pa.int32(), pa.string())),
    ("nb", pa.int64()), ("th", pa.int64()), ("rh", pa.int64()), ("tpl", pa.int64()),
    ("bh40", pa.int64()), ("blen", pa.int32()), ("rlen", pa.int32()), ("elig", pa.bool_()), ("dup_ing", pa.bool_()),
    ("in_289", pa.bool_()), ("fid", pa.int32()), ("l1", pa.dictionary(pa.int8(), pa.string())),
    ("l2", pa.dictionary(pa.int16(), pa.string())), ("ctype", pa.dictionary(pa.int8(), pa.string())),
    ("yr", pa.int16()), ("ym", pa.dictionary(pa.int16(), pa.string())),
])

for bi, batch in enumerate(batches):
    if bi in done_set:
        continue
    b_files = [fp for _, fp in batch]
    buf = {name: [] for name in schema.names}
    rid = int(prog["next_rid"])
    for fp in b_files:
        pf = pq.ParquetFile(fp)
        for b in pf.iter_batches(batch_size=20_000, columns=ec_cols):
            d = b.to_pandas()
            mids = d["message_id"].astype(str).tolist()
            pos = mc_idx.get_indexer(mids)
            assert (pos >= 0).all(), "some message_id not found in master_compact"
            msub = mc.iloc[pos]
            assert (msub["message_id"].values == np.array(mids)).all(), "order mismatch after index lookup"
            cities = msub["city_id"].astype(str).tolist()
            eligs = msub["elig"].astype(bool).tolist()
            dupings = msub["dup_ing"].astype(bool).tolist()
            in289s = msub["in_289"].astype(bool).tolist()
            yrs = msub["year"].fillna(0).astype(int).tolist()
            l1s = msub["l1"].tolist()
            l2s = msub["l2"].tolist()
            cts = msub["ctype"].tolist()
            pdes = msub["post_date_eff"].tolist()
            bh40s = msub["norm_body_h64"].tolist()
            body_l = d["body"].tolist()
            title_l = d["title"].tolist()
            rep_l = d["reply_body"].tolist()
            dept_l = d["department"].tolist()
            pmd_l = d["platform_message_id"].tolist()
            lnk_l = d["original_link"].tolist()
            sc_l = d["source_city_name"].tolist()
            sfid_l = d["source_file_id"].tolist()
            sfp_l = d["source_file_path"].tolist()
            md_l = d["message_date"].tolist()

            def sstr(v):
                if v is None or (isinstance(v, float) and np.isnan(v)):
                    return ""
                s = str(v).strip()
                return "" if s.lower() in ("none", "nan", "nat") else s

            for j in range(len(mids)):
                body = sstr(body_l[j])
                title = sstr(title_l[j])
                rep = sstr(rep_l[j])
                dept = sstr(dept_l[j])
                pd_s = sstr(pdes[j])[:10]
                if len(pd_s) != 10 or pd_s[4] != "-":
                    mds = md_l[j]
                    pd_s = (mds.isoformat()[:10] if hasattr(mds, "isoformat") else sstr(mds)[:10])
                    if len(pd_s) != 10 or pd_s[4] != "-":
                        pd_s = ""
                ym_s = pd_s[:7] if len(pd_s) == 10 else ""

                nb_s = WS_RE.sub("", body) if len(body) >= 4 else ""
                th_s = WS_RE.sub("", title) if len(title) >= 2 else ""
                rh_s = WS_RE.sub("", rep) if len(rep) >= 4 else ""
                dh_s = WS_RE.sub("", dept)[:60]
                tpl_s = f"{th_s}|{nb_s}|{rh_s}|{dh_s}|{pd_s}" if (nb_s and pd_s) else ""

                pm_s = norm_pmid(pmd_l[j])
                lk_s = norm_url(lnk_l[j] if isinstance(lnk_l[j], str) else "")
                sc_s = sstr(sc_l[j])
                sf_id = sstr(sfid_l[j])
                sf_p = sstr(sfp_l[j])
                fkey = sf_id if sf_id else sf_p
                code = fid_map.get(fkey)
                if code is None:
                    code = len(fid_map) + 1
                    fid_map[fkey] = code
                    # save reverse meta separately
                buf["rid_idx"].append(rid)
                buf["message_id"].append(mids[j])
                buf["city_id"].append(cities[j])
                buf["scity"].append(sc_s)
                buf["pmid"].append(pm_s)
                buf["lk"].append(lk_s)
                buf["pd"].append(pd_s)
                buf["nb"].append(h64(nb_s))
                buf["th"].append(h64(th_s))
                buf["rh"].append(h64(rh_s))
                buf["tpl"].append(h64(tpl_s))
                b40v = bh40s[j]
                buf["bh40"].append(int(b40v) if b40v is not None and not (isinstance(b40v, float) and np.isnan(b40v)) else 0)
                buf["blen"].append(len(body))
                buf["rlen"].append(len(rep))
                buf["elig"].append(bool(eligs[j]))
                buf["dup_ing"].append(bool(dupings[j]))
                buf["in_289"].append(bool(in289s[j]))
                buf["fid"].append(int(code))
                buf["l1"].append(sstr(l1s[j]) or None)
                buf["l2"].append(sstr(l2s[j]) or None)
                buf["ctype"].append(sstr(cts[j]) or None)
                buf["yr"].append(int(yrs[j]))
                buf["ym"].append(ym_s or None)
                rid += 1

    # build reverse file map from codes to paths
    tbl = pa.Table.from_pydict(buf, schema=schema)
    tmp_p = os.path.join(OUT_DIR, f"part_b{bi:03d}.parquet.tmp")
    fin_p = os.path.join(OUT_DIR, f"part_b{bi:03d}.parquet")
    pq.write_table(tbl, tmp_p, compression="snappy")
    os.replace(tmp_p, fin_p)
    done_set.add(bi)
    prog = {"done_batches": sorted(done_set), "rows_done": int(prog.get("rows_done") or 0) + tbl.num_rows, "next_rid": rid, "elapsed_s": round(time.time() - t0, 1)}
    json.dump(prog, open(PROG_P + ".tmp", "w", encoding="utf-8"), ensure_ascii=False)
    os.replace(PROG_P + ".tmp", PROG_P)
    json.dump(fid_map, open(FILEMAP_P + ".tmp", "w", encoding="utf-8"))
    os.replace(FILEMAP_P + ".tmp", FILEMAP_P)
    if bi % 3 == 0 or bi == len(batches) - 1:
        log(f"batch {bi+1}/{len(batches)} written rows_in_batch={tbl.num_rows} cumulative={prog['rows_done']} elapsed={time.time()-t0:.1f}s")

log(f"D01_FEATURE_EXTRACTION_DONE batches={len(done_set)} rows={prog['rows_done']} elapsed_s={time.time()-t0:.1f}")
