"""RADS Phase 7.2 / L6 v3 — 市统计局公报发现 + 指标提取（逐城市落盘追加）。

与 v2 的区别：
  * 不再依赖「省局分市公报汇总栏目」（多数省局没有），改为从市统计局站点定向 BFS
    定位「统计公报」栏目与文章；
  * 每个城市处理完立即把结果 append 进 PROVINCIAL_CITY_METRICS_V3.csv，
    避免中途中断丢失成果；
  * 已存在的 (city, metric) 不重复写入。

用法：
    python l6_v3_pipeline.py --provinces 四川省,江苏省 [--sites path.csv] [--max-pages 30]

输出：
  05_city_profiles/PROVINCIAL_CITY_METRICS_V3.csv          （长表，18 列，与 V2 同构）
  05_city_profiles/PROVINCIAL_CITY_METRICS_V3_LOG.csv      （抓取/解析日志）
  05_city_profiles/PROVINCIAL_CITY_COMMUNIQUE_INDEX_V3.csv （文章索引）
"""
from __future__ import annotations

import argparse
import hashlib
import re
import sys
import time
import urllib.parse
import heapq
from collections import deque
from pathlib import Path

import pandas as pd

ROOT = Path(r"E:\居民政治诉求分析AGENT\02_ACTIVE\phase72_teacher_multilabel")
sys.path.insert(0, str(ROOT / "scripts"))
import l6_extract_lib as L  # noqa: E402

OUT = ROOT / "05_city_profiles"
WORK = ROOT / ".tmp" / "l6" / "work"
WORK.mkdir(parents=True, exist_ok=True)
CACHE = ROOT / ".tmp" / "l6" / "cache3"
CACHE.mkdir(parents=True, exist_ok=True)

MASTER = pd.read_csv(OUT / "CITY_PROFILE_289_WITH_METRICS.csv")

V3 = OUT / "PROVINCIAL_CITY_METRICS_V3.csv"
V3_LOG = OUT / "PROVINCIAL_CITY_METRICS_V3_LOG.csv"
V3_IDX = OUT / "PROVINCIAL_CITY_COMMUNIQUE_INDEX_V3.csv"

COLS = ["province", "city_name", "metric", "value", "raw_number", "unit_original",
        "unit_normalized", "reference_year", "source_title", "source_url",
        "source_organization", "admin_scope", "extraction_method", "evidence_location",
        "evidence_snippet", "footnote_suspect", "match_rule", "retrieved_at"]

CLEAN = re.compile(r"[\u200b\u200c\u200d\ufeff\xa0\t]+")
SKIP_RE = re.compile(r"\.(pdf|doc|docx|xls|xlsx|zip|rar|jpg|jpeg|png|gif|mp4|wmv|css|js|ico)$", re.I)
FOLLOW = re.compile(r"统计公报|年度公报|国民经济和社会发展|统计信息|统计数据|统计资料|"
                     r"数据发布|信息公开|统计年鉴|数据|公报|年鉴")
URL_FOLLOW = re.compile(r"(tjgb|gongbao|/gb/|tjsj|tjxx|tjzl|sjfb|zwgk|xxgk|zfxxgk|"
                         r"xxgkml|tjfw|shuju|datainfo)", re.I)
TITLE_YEAR_FIRST = re.compile(r"^\s*(\d{4})\s*年\s*(.{1,16}?(?:市|州|盟|地区))")
TITLE_CITY_FIRST = re.compile(r"^\s*(.{1,16}?(?:市|州|盟|地区))\s*(\d{4})\s*年")
YEAR_ANY = re.compile(r"(20\d{2})\s*年")
# 只认「国民经济和社会发展统计公报」这类主公报；排除工资/普查/经费投入等专项公报
MAIN_GB = re.compile(r"国民经济|经济和社会发展")
EXCLUDE_GB = re.compile(r"工资|普查|经费|抽样调查|投入|能源|环境统计|科技统计|"
                        r"人口变动|就业|城镇单位|农村住户|住户调查")


def clean(s: str) -> str:
    return CLEAN.sub("", s).strip()


def cached_fetch(url: str):
    key = hashlib.sha1(url.encode("utf-8")).hexdigest()[:20]
    f, meta = CACHE / f"{key}.bin", CACHE / f"{key}.txt"
    if f.exists() and meta.exists():
        st, ct = meta.read_text(encoding="utf-8").split("\t", 1)
        return int(st), f.read_bytes(), ct
    st, raw, ct = L.fetch(url, timeout=25)
    if st == 200 and raw:
        f.write_bytes(raw)
        meta.write_text(f"{st}\t{ct}", encoding="utf-8")
    return st, raw, ct


def page_links(url: str):
    st, raw, _ = cached_fetch(url)
    if st != 200 or not raw:
        return st, []
    html = L.decode(raw)
    out = []
    for m in re.finditer(r'<a[^>]+href=["\']([^"\']+)["\'][^>]*>(.*?)</a>', html, re.S | re.I):
        href = m.group(1).strip()
        if href.lower().startswith(("javascript:", "mailto:", "tel:", "#")):
            continue
        t = clean(re.sub(r"<[^>]+>", "", m.group(2)).replace("&nbsp;", " "))
        t = re.sub(r"\s+", " ", t)
        out.append((urllib.parse.urljoin(url, href), t))
    return 200, out


def _prefix_segments(home: str) -> list[str]:
    p = urllib.parse.urlparse(home).path.strip("/")
    if not p:
        return []
    segs = [s for s in p.split("/") if s]
    if segs and re.search(r"\.(html?|shtml|jsp)$", segs[-1], re.I):
        segs = segs[:-1]
    return segs[:2]


def match_master(province: str, token: str) -> str | None:
    sub = MASTER[MASTER["province"] == province]
    names = list(sub["city_name"])
    if token in names:
        return token
    for n in names:
        if n.startswith(token) or token.startswith(n):
            return n
    t2 = token[:2]
    for n in names:
        if n[:2] == t2:
            return n
    return None


def discover(province: str, city: str, home: str, max_pages: int = 30,
             years=(2025, 2024), time_budget: int = 240) -> list[dict]:
    """定向 BFS：只跟进「公报/统计数据/信息公开」类栏目链接，收集 {year}年{市}统计公报文章。"""
    host = urllib.parse.urlparse(home).netloc
    pref = _prefix_segments(home)
    # 优先级队列：公报栏目优先，避免页数预算被首页的泛化「数据/公开」链接耗尽
    q = [(0, 0, 0, home)]
    counter = 0
    seen, arts = set(), []
    art_urls = set()
    t0 = time.time()
    while q and len(seen) < max_pages:
        if time.time() - t0 > time_budget:
            break                      # 慢站点保护：单城市最长 time_budget 秒
        _, _, depth, url = heapq.heappop(q)
        if url in seen or depth > 5:
            continue
        if urllib.parse.urlparse(url).netloc != host:
            continue
        if pref:
            segs = [s for s in urllib.parse.urlparse(url).path.strip("/").split("/") if s]
            if segs[:len(pref)] != pref:
                continue
        seen.add(url)
        st, links = page_links(url)
        time.sleep(0.35)
        if st != 200:
            continue
        for u, t in links:
            if not t:
                continue
            yr = ctok = None
            m = TITLE_YEAR_FIRST.match(t)
            if m:
                yr, ctok = int(m.group(1)), m.group(2)
            else:
                m = TITLE_CITY_FIRST.match(t)
                if m:
                    ctok, yr = m.group(1), int(m.group(2))
            if (yr and ctok and "统计公报" in t and yr in years and ctok[:2] == city[:2]
                    and (MAIN_GB.search(t) or not EXCLUDE_GB.search(t))):
                if u not in art_urls:
                    art_urls.add(u)
                    arts.append({"province": province, "city_token": ctok, "year": yr,
                                 "title": t, "url": u, "index_url": url})
            if depth < 5 and u not in seen and not SKIP_RE.search(u) and (
                    (FOLLOW.search(t) and len(t) <= 20) or URL_FOLLOW.search(u)):
                if urllib.parse.urlparse(u).netloc == host and not SKIP_RE.search(u):
                    if re.search(r"统计公报|tjgb|gongbao", t + u, re.I):
                        pr = 0
                    elif re.search(r"统计信息|统计数据|数据发布|统计资料", t):
                        pr = 1
                    elif re.search(r"公开|zwgk|xxgk|zfxxgk", t + u, re.I):
                        pr = 2
                    elif URL_FOLLOW.search(u):
                        pr = 3
                    else:
                        pr = 4
                    counter += 1
                    heapq.heappush(q, (pr, counter, depth + 1, u))
    return arts


def detect_org(text: str, fallback: str) -> str:
    m = re.search(r"([一-龥]{2,14}?(?:市|州|盟|地区)统计局)", text[:3000])
    if m:
        return m.group(1)
    m = re.search(r"([一-龥]{2,14}?统计局)", text[:3000])
    if m:
        return m.group(1)
    return fallback


def append_rows(path: Path, rows: list[dict], cols: list[str]) -> None:
    if not rows:
        return
    df = pd.DataFrame(rows)[cols]
    df.to_csv(path, mode="a", header=not path.exists(), index=False, encoding="utf-8-sig")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--provinces", default="")
    ap.add_argument("--sites", default=str(OUT / "CITY_BUREAU_SITES_V3.csv"))
    ap.add_argument("--max-pages", type=int, default=40)
    ap.add_argument("--time-budget", type=int, default=420)
    ap.add_argument("--dry-index", action="store_true")
    ap.add_argument("--shard", default="", help="写入 v3_shards/<tag>.csv，避免并行进程互相覆盖")
    a = ap.parse_args()

    global V3, V3_LOG, V3_IDX
    if a.shard:
        sh = OUT / "v3_shards"
        sh.mkdir(parents=True, exist_ok=True)
        V3, V3_LOG, V3_IDX = sh / f"{a.shard}.csv", sh / f"{a.shard}_log.csv", sh / f"{a.shard}_idx.csv"

    sites_path = Path(a.sites)
    if not sites_path.exists():
        sites_path = OUT / "CITY_BUREAU_SITES.csv"
    sites = pd.read_csv(sites_path)
    provs = [p for p in a.provinces.split(",") if p] or sorted(sites["province"].unique())
    sites = sites[sites["province"].isin(provs)]

    existing = set()
    if V3.exists():
        e = pd.read_csv(V3)
        existing = set(zip(e["city_name"], e["metric"]))
        print(f"[resume] V3 already has {len(e)} rows / {e['city_name'].nunique()} cities")

    idx_rows, log_rows = [], []
    for r in sites.itertuples():
        prov, city, home = r.province, r.city_name, r.home_url
        if city not in set(MASTER["city_name"]):
            print(f"[skip] {prov}/{city} 不在 289 主表")
            continue
        try:
            arts = discover(prov, city, home, max_pages=a.max_pages,
                            time_budget=a.time_budget)
        except Exception as e:
            print(f"[err] {prov}/{city} discover {type(e).__name__}: {e}")
            log_rows.append({"province": prov, "city_name": city, "home_url": home,
                             "note": f"discover_error {type(e).__name__}: {e}"})
            continue
        if not arts:
            print(f"[none] {prov}/{city} 未发现 2025/2024 统计公报")
            log_rows.append({"province": prov, "city_name": city, "home_url": home,
                             "note": "未发现 2025/2024 统计公报文章链接"})
            continue
        arts = sorted(arts, key=lambda x: (0 if MAIN_GB.search(x["title"]) else 1,
                                       -x["year"]))
        for art in arts:
            art["city_name"] = match_master(prov, art["city_token"]) or city
        idx_rows += [{**x, "source_organization": f"{city}统计局"} for x in arts]
        print(f"[found] {prov}/{city} {arts[0]['year']} {arts[0]['title'][:40]} ({len(arts)} 篇)")

        if a.dry_index:
            continue

        # 逐篇尝试（最多 3 篇），取第一篇能提取到指标的主公报
        for best in arts[:3]:
            st, raw, ct = cached_fetch(best["url"])
            log = {"province": prov, "city_name": city, "year": best["year"],
                   "url": best["url"], "http_status": st, "bytes": len(raw),
                   "content_type": ct}
            if st != 200 or not raw:
                log["note"] = f"抓取失败 status={st}"
                log_rows.append(log)
                print(f"    FETCH FAIL {st} {best['url'][:70]}")
                continue
            try:
                text, method, chunks = L.to_text(best["url"], raw, str(WORK))
            except Exception as e:
                log["note"] = f"解析失败 {type(e).__name__}: {e}"
                log_rows.append(log)
                print(f"    PARSE FAIL {type(e).__name__}")
                continue
            if not text.strip():
                log["note"] = "文本层为空"
                log_rows.append(log)
                print("    EMPTY TEXT")
                continue
            org = detect_org(text, f"{city}统计局")
            res = L.extract_metrics(text, chunks)
            log.update({"extraction_method": method, "text_len": len(text),
                        "metrics_found": len(res)})
            log_rows.append(log)

            rows, dropped = [], []
            for k, v in res.items():
                if not v["scope_ok"]:
                    dropped.append(k)
                    log_rows.append({"province": prov, "city_name": city,
                                     "url": best["url"],
                                     "note": f"口径存疑已弃用 {k}: {v['evidence'][:120]}"})
                    continue
                if (city, k) in existing:
                    continue
                existing.add((city, k))
                rows.append({
                    "province": prov, "city_name": city, "metric": k, "value": v["value"],
                    "raw_number": v["raw_number"], "unit_original": v["unit_original"],
                    "unit_normalized": v["unit_normalized"],
                    "reference_year": best["year"],
                    "source_title": best["title"], "source_url": best["url"],
                    "source_organization": org, "admin_scope": "全市",
                    "extraction_method": method,
                    "evidence_location": v["evidence_location"],
                    "evidence_snippet": v["evidence"][:300],
                    "footnote_suspect": v["footnote_suspect"], "match_rule": v["pattern"],
                    "retrieved_at": pd.Timestamp.now().isoformat(timespec="seconds"),
                })
            append_rows(V3, rows, COLS)          # 逐城市落盘
            print(f"    -> {method} metrics={sorted(res)} new={len(rows)} "
                  f"dropped={dropped} [{best['title'][:30]}]")
            if res:
                break

    if idx_rows:
        append_rows(V3_IDX, idx_rows, ["province", "city_name", "city_token", "year",
                                       "title", "url", "source_organization", "index_url"])
    if log_rows:
        pd.DataFrame(log_rows).to_csv(
            V3_LOG, mode="a", header=not V3_LOG.exists(), index=False, encoding="utf-8-sig")
    if V3.exists():
        d = pd.read_csv(V3)
        print(f"\nV3 rows={len(d)} cities={d['city_name'].nunique()} "
              f"provinces={sorted(d['province'].unique())}")


if __name__ == "__main__":
    main()
