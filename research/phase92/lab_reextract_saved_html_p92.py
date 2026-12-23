"""Offline re-extraction of already-saved HTML files on lab for missing six-dim metrics (ZERO NETWORK, nice 15).

Scans /ssd/rads_phase91/online_crawl/raw_html and /ssd/rads_phase90/official_stats/raw HTML files.
1) Detects which of the 289 cities appear in page text -> runs D.extract_from_html_bytes per appearing city.
2) Directly parses HTML <table> rows where row label matches a 289 city name and column header explicitly indicates
   户籍人口 / 常住人口 / 人均地区生产总值 / 三次产业增加值 / 城镇居民人均可支配收入.
All candidates saved to JSONL on lab with source_url read from queue.url/raw sidecar files (verified source URLs only).
"""
from __future__ import annotations

import csv
import hashlib
import json
import os
import re
import sqlite3
import time
from collections import Counter, defaultdict
from pathlib import Path

os.nice(15)

import sys
sys.path.insert(0, "/ssd/rads_phase91/deep_code")

import lxml.html
import deep_saved_extract_lab as D

WORK_OUT = Path("/ssd/rads_phase91/online_crawl/p92_offline_reextract")
WORK_OUT.mkdir(parents=True, exist_ok=True)

city_meta = json.loads(Path("/ssd/rads_phase91/deep_code/city289_meta.json").read_text(encoding="utf-8"))
CITIES = []  # (cid, full_name, short_name, province)
for cid, m in city_meta.items():
    cn = m["city_name"]
    short = cn
    for suf in ("彝族自治州", "哈尼族彝族自治州", "壮族苗族自治州", "傣族景颇族自治州", "白族自治州", "傈僳族自治州",
                "藏族自治州", "蒙古族自治州", "柯尔克孜自治州", "回族自治州", "苗族侗族自治州", "土家族苗族自治州",
                "朝鲜族自治州", "布依族苗族自治州", "哈萨克自治州", "傣族自治州", "自治州", "地区", "盟", "市"):
        if cn.endswith(suf) and len(cn) > len(suf) + 1:
            short = cn[: -len(suf)]
            break
    CITIES.append((cid, cn, short, m.get("province") or ""))

# alias owner for unique short names only
alias_owners = defaultdict(set)
for cid, cn, short, pv in CITIES:
    for al in {cn, short}:
        if len(al) >= 2:
            alias_owners[al].add(cid)
UNIQUE_ALIAS = {al: next(iter(v)) for al, v in alias_owners.items() if len(v) == 1 and len(al) >= 2}


def city_id_for_row_label(s: str) -> str | None:
    k = re.sub(r"\s+", "", str(s or ""))
    if not k or len(k) > 16:
        return None
    # exact match on full name or short name or short+州
    if k in UNIQUE_ALIAS and len(k) >= 2:
        # guard province names matching city names like 吉林
        if k == "吉林":
            return None  # skip ambiguous 吉林 in province yearbook unless row says 吉林市
        return UNIQUE_ALIAS[k]
    for cid, cn, short, pv in CITIES:
        if cn == k:
            return cid
    for cid, cn, short, pv in CITIES:
        if k in (short, short + "市", short + "州") and len(short) >= 2 and cn != "吉林市":
            if cn.endswith("自治州") or cn.endswith("地区") or cn.endswith("盟"):
                # only accept explicit short+州 for autonomous prefectures if unique short
                pass
    return None


HEADER_METRIC_RULES = [
    # order matters: specific before generic
    ("registered_pop_wan", re.compile(r"(户籍总人口|户籍人口|年末户籍|户籍.*人口)"), re.compile(r"(出生|死亡|自然|户数|迁入|迁出|城镇|乡村|非农业|非农|市辖区|%)")),
    ("permanent_pop_wan", re.compile(r"(常住人口|年末常住|常住总人口)"), re.compile(r"(户籍|外来|城镇常住|乡村|出生|死亡|比重|%)")),
    ("gdp_per_capita_yuan", re.compile(r"(人均地区生产总值|人均生产总值|人均GDP)"), re.compile(r"(指数|增长|比上年|%)")),
    ("first_industry_value_yi", re.compile(r"^(第一产业|第一产业增加值|一产增加值|第1产业)$"), re.compile(r"(指数|增长|比重|构成|%|就业|人数|产值)")),
    ("second_industry_value_yi", re.compile(r"^(第二产业|第二产业增加值|二产增加值|第2产业)$"), re.compile(r"(指数|增长|比重|构成|%|就业|人数|产值)")),
    ("third_industry_value_yi", re.compile(r"^(第三产业|第三产业增加值|三产增加值|第3产业)$"), re.compile(r"(指数|增长|比重|构成|%|就业|人数|产值)")),
    ("gdp_yi", re.compile(r"^(地区生产总值|生产总值|GDP)$"), re.compile(r"(指数|增长|人均|构成|比重|%|一产|第一产业)")),
    ("urban_income_yuan", re.compile(r"(城镇居民人均可支配收入|城镇常住居民人均可支配收入)"), re.compile(r"(农村|增长|%)")),
]


def clean_hdr_text(s: str) -> str:
    return re.sub(r"\s+", "", str(s or ""))


def parse_numeric_cell(s: str) -> float | None:
    t = str(s or "").strip().replace(",", "").replace("\xa0", "")
    if t in ("", "-", "—", "–", "…", "...", ".."):
        return None
    if not re.fullmatch(r"\d+(\.\d+)?", t):
        return None
    try:
        return float(t)
    except ValueError:
        return None


def extract_multicity_tables(doc, final_url: str, ref_year: int | None) -> list[dict]:
    out = []
    now_iso = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    for ti, tbl in enumerate(doc.xpath("//table")):
        trs = tbl.xpath(".//tr")
        if len(trs) < 5 or len(trs) > 80:
            continue
        # Build header matrix from first up to 6 rows
        hdr_rows = []
        for r in trs[:6]:
            cells = [clean_hdr_text(c.text_content()) for c in r.xpath("./th|./td")]
            hdr_rows.append(cells)
        # choose header row index: row with most known metric keywords
        best_hri = 0
        best_hscore = -1
        for hri, cells in enumerate(hdr_rows):
            sc = sum(1 for c in cells if any(rx.search(c) for _, rx, _ in HEADER_METRIC_RULES))
            if sc > best_hscore:
                best_hscore = sc
                best_hri = hri
        if best_hscore < 1:
            continue
        h_cells = hdr_rows[best_hri]
        # optional sub-header next row for 第一产业 under 增加值 group
        sub_cells = hdr_rows[best_hri + 1] if best_hri + 1 < len(hdr_rows) else []

        col_metrics = []  # (col_idx, metric, matched_header_text)
        # First pass exact header matches
        used_cols = set()
        for ci, hc in enumerate(h_cells):
            if not hc or ci == 0:
                continue
            for m_name, inc_rx, exc_rx in HEADER_METRIC_RULES:
                if m_name in ("first_industry_value_yi", "second_industry_value_yi", "third_industry_value_yi"):
                    # avoid matching 构成 (%) or 指数 — header text in Chinese clean form exact-ish
                    if inc_rx.match(hc) and not exc_rx.search(hc):
                        # check unit context: table must have 亿元 for value tables — verify below
                        col_metrics.append((ci, m_name, hc))
                        used_cols.add(ci)
                        break
                else:
                    if inc_rx.search(hc) and not exc_rx.search(hc):
                        col_metrics.append((ci, m_name, hc))
                        used_cols.add(ci)
                        break
        # Handle group header like "分产业增加值" spanning columns where subheader has 第一产业/第二产业/第三产业 and unit 亿元
        hdr_join = " ".join(" ".join(r) for r in hdr_rows[:best_hri + 1])
        unit_ok_yi = ("亿元" in hdr_join or "亿元" in clean_hdr_text(" ".join(hdr_rows[0] + (hdr_rows[1] if len(hdr_rows) > 1 else [])))) and ("%" not in (h_cells[0] if h_cells else ""))
        if not any(x[1] == "first_industry_value_yi" for x in col_metrics):
            for ci, sc in enumerate(sub_cells):
                s_clean = clean_hdr_text(sc)
                for m_name, key in (("first_industry_value_yi", "第一产业"), ("second_industry_value_yi", "第二产业"), ("third_industry_value_yi", "第三产业")):
                    if s_clean == key and ("增加值" in hdr_join) and unit_ok_yi:
                        col_metrics.append((ci, m_name, f"{key}增加值(子列,上组含增加值,单位亿元)"))
        # unit checks per metric
        clean_col_metrics = []
        for ci, m_name, h_txt in col_metrics:
            if m_name in ("first_industry_value_yi", "second_industry_value_yi", "third_industry_value_yi", "gdp_yi") and not unit_ok_yi:
                continue
            if m_name == "gdp_per_capita_yuan" and ("元" not in hdr_join):
                continue
            if m_name == "urban_income_yuan" and ("元" not in hdr_join):
                continue
            if m_name in ("registered_pop_wan", "permanent_pop_wan") and ("万人" not in hdr_join and "人" not in hdr_join):
                continue
            clean_col_metrics.append((ci, m_name, h_txt))
        if not clean_col_metrics:
            continue

        # unit scale for pop if header says 人 not 万人
        pop_factor = 0.0001 if ("万人" not in hdr_join and "人" in hdr_join) else 1.0

        for ri in range(best_hri + 1, len(trs)):
            cells_raw = [D.ntext(c.text_content()) for c in trs[ri].xpath("./th|./td")]
            if len(cells_raw) < 2:
                continue
            cid = city_id_for_row_label(cells_raw[0])
            if not cid:
                continue
            for ci, m_name, h_txt in clean_col_metrics:
                if ci >= len(cells_raw):
                    continue
                val = parse_numeric_cell(cells_raw[ci])
                if val is None or val <= 0:
                    continue
                if m_name in ("registered_pop_wan", "permanent_pop_wan"):
                    val = round(val * pop_factor, 6)
                    if not (2.0 <= val <= 4000.0):
                        continue
                elif m_name == "gdp_per_capita_yuan":
                    if not (3000 <= val <= 600000):
                        continue
                elif m_name == "urban_income_yuan":
                    if not (3000 <= val <= 150000):
                        continue
                elif m_name in ("first_industry_value_yi", "second_industry_value_yi", "third_industry_value_yi", "gdp_yi"):
                    if val > 100000:
                        continue
                yr = ref_year or 2024
                snip = f"官方表格第{ti+1}表 | 行：{cells_raw[0].strip()} | 列：{h_txt} | 值={val}（单位见表头） | 表头单位：{hdr_join[:40]}"
                out.append({
                    "city_id": cid, "metric": m_name, "reference_year": int(yr), "value": val,
                    "unit": "万人" if "pop_wan" in m_name else ("元" if m_name in ("gdp_per_capita_yuan", "urban_income_yuan") else "亿元"),
                    "scope": "全市", "source_url": final_url, "evidence_snippet": snip,
                    "extraction_method": "p92_multicity_html_table_row", "year_basis": "yearbook_or_page_title_year" if ref_year else "page_context_year",
                    "score": 78.0, "retrieved_at": now_iso, "task_id": "p92_saved_html_table_reextract",
                })
    return out


def main():
    t0 = time.time()
    con = sqlite3.connect("/ssd/rads_phase91/online_crawl/crawl_state.sqlite")
    url_by_raw = {}
    for url, raw_path, cids in con.execute("SELECT url, raw_path, (SELECT group_concat(city_id) FROM queue_city qc WHERE qc.url=q.url) FROM queue q WHERE raw_path IS NOT NULL").fetchall():
        if raw_path:
            url_by_raw[raw_path] = (url, cids or "")
    # also .url.txt sidecars
    html_files = []
    for base in (Path("/ssd/rads_phase91/online_crawl/raw_html"), Path("/ssd/rads_phase90/official_stats/raw")):
        if not base.exists():
            continue
        for p in base.glob("*.html"):
            if p.name.endswith(".url.txt"):
                continue
            html_files.append(p)
    html_files = sorted(set(html_files))
    print(f"HTML files to mine offline: {len(html_files)}", flush=True)

    alias_owner = defaultdict(list)
    for cid, cn, short, pv in CITIES:
        for al in D.city_aliases(cn):
            pair = (cid, cn, pv)
            if pair not in alias_owner[al]:
                alias_owner[al].append(pair)
    alias_owner = {k: v for k, v in alias_owner.items() if len(v) == 1}

    out_path = WORK_OUT / "saved_html_reextract_candidates.jsonl"
    all_cands = []
    n_files_with_hits = 0
    metric_counter = Counter()

    for fi, fp in enumerate(html_files, 1):
        raw = fp.read_bytes()
        url = ""
        linked_cids = []
        if str(fp) in url_by_raw:
            url, cid_s = url_by_raw[str(fp)]
            linked_cids = [x for x in cid_s.split(",") if x]
        else:
            side = Path(str(fp) + ".url.txt")
            if side.exists():
                url = side.read_text(encoding="utf-8").strip()
            elif (fp.parent / (fp.stem + ".url.txt")).exists():
                url = (fp.parent / (fp.stem + ".url.txt")).read_text(encoding="utf-8").strip()
        if not url.startswith("http"):
            # check rads_phase90 manifest if present
            continue

        # find cities mentioned in decoded text
        try:
            doc = D.parse_html_doc(raw)
            txt = D.ntext(doc.text_content()[:400000])
        except Exception:
            txt = ""
        page_cids = set(linked_cids)
        # only match by full city name to avoid false alias collisions in text search
        for cid, cn, short, pv in CITIES:
            if cid in page_cids:
                continue
            if cn in txt:
                page_cids.add(cid)
        page_cids = sorted(page_cids)[:45]
        if not page_cids:
            continue

        ym = re.search(r"(20(?:1[89]|2[0-6]))\s*年", txt[:1500])
        ref_yr = int(ym.group(1)) if ym else None

        file_cands = []
        for cid in page_cids:
            cm = city_meta.get(cid)
            if not cm:
                continue
            item = {**cm, "task_id": "p92_reex_" + fp.stem[:10] + "_" + cid, "url": url, "title": ""}
            try:
                rc, info, _ = D.extract_from_html_bytes(raw, item, time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), alias_owner, allow_province_table_only=True)
                file_cands.extend(rc)
            except Exception:
                pass
        # direct multi-city table rows
        try:
            doc2 = D.parse_html_doc(raw)
            t_rows = extract_multicity_tables(doc2, url, ref_yr)
            file_cands.extend(t_rows)
        except Exception:
            pass

        # filter to target metrics and dedup within file
        keep_metrics = {"registered_pop_wan", "permanent_pop_wan", "gdp_per_capita_yuan", "urban_income_yuan",
                        "first_industry_value_yi", "second_industry_value_yi", "third_industry_value_yi", "gdp_yi"}
        ded = {}
        for r in file_cands:
            if r.get("metric") not in keep_metrics:
                continue
            r["source_url"] = url
            k = (r["city_id"], r["metric"], int(r["reference_year"]), round(float(r["value"]), 4))
            if k not in ded or r.get("score", 50) > ded[k].get("score", 50):
                ded[k] = r
        fl = list(ded.values())
        if fl:
            n_files_with_hits += 1
            all_cands.extend(fl)
            for r in fl:
                metric_counter[r["metric"]] += 1
        if fi % 100 == 0:
            print(f"processed {fi}/{len(html_files)} files, candidates so far={len(all_cands)}", flush=True)

    with out_path.open("w", encoding="utf-8") as f:
        for r in all_cands:
            f.write(json.dumps(r, ensure_ascii=False) + "\n")

    summary = {
        "status": "COMPLETED", "elapsed_s": round(time.time() - t0, 1), "html_files_scanned": len(html_files),
        "files_with_candidates": n_files_with_hits, "candidates_total_dedup_in_file": len(all_cands),
        "by_metric": dict(metric_counter), "out_path": str(out_path),
    }
    (WORK_OUT / "reextract_summary.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
    print("SUMMARY:", json.dumps(summary, ensure_ascii=False), flush=True)


if __name__ == "__main__":
    main()
