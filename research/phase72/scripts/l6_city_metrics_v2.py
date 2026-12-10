"""RADS Phase 7.2 / L6 v2 — 分市统计公报指标提取（多格式、逐值带证据）。

流程：
  1) 从「省统计局分市统计公报栏目索引页」解析出 (年份, 市, 标题, URL)；
     索引页若分页则顺序跟进 index_1.html / index_2.html …
  2) 每个城市取最新可得年份（2025 优先，其次 2024）；
  3) 按 html / pdf / docx / doc 适配器转文本，再用规则提取；
  4) 每个数值输出为一行，带 来源URL / 统计年份 / 发布机构 / 原始单位 / 行政范围 /
     提取方法 / 证据位置 / 证据片段 / 脚注疑似标记；
  5) 匹配不到就留空，绝不估算。

输出：
  05_city_profiles/PROVINCIAL_CITY_COMMUNIQUE_INDEX_V2.csv
  05_city_profiles/PROVINCIAL_CITY_METRICS_V2.csv          （长表，一行一个指标值）
  05_city_profiles/PROVINCIAL_CITY_METRICS_V2_WIDE.csv     （宽表，一行一个城市）
  05_city_profiles/PROVINCIAL_CITY_METRICS_V2_LOG.csv      （抓取/解析日志）
"""
from __future__ import annotations

import re
import sys
import time
import urllib.parse
from pathlib import Path

import pandas as pd

ROOT = Path(r"E:\居民政治诉求分析AGENT\02_ACTIVE\phase72_teacher_multilabel")
sys.path.insert(0, str(ROOT / "scripts"))
import l6_extract_lib as L  # noqa: E402

OUT = ROOT / "05_city_profiles"
WORK = ROOT / ".tmp" / "l6" / "work"
WORK.mkdir(parents=True, exist_ok=True)

MASTER = pd.read_csv(OUT / "CITY_PROFILE_289_WITH_METRICS.csv")

# 省 -> 索引页（分市统计公报栏目）
INDEX_PAGES = [
    {"province": "陕西省", "url": "https://tjj.shaanxi.gov.cn/tjsj/ndsj/tjgb/gs/",
     "org": "陕西省统计局", "paginate": False},
    {"province": "湖北省", "url": "https://tjj.hubei.gov.cn/tjsj/tjgb/ndtjgb/sztjgb/",
     "org": "湖北省统计局", "paginate": True},
    {"province": "湖南省", "url": "http://tjj.hunan.gov.cn/hntj/tjfx/tjgb/szgb/index.html",
     "org": "湖南省统计局", "paginate": True},
    {"province": "安徽省", "url": "https://tjj.ah.gov.cn/ssah/qwfbjd/tjgb/sjtjgbao/index.html",
     "org": "安徽省统计局（栏目索引，正文发布于各市统计局）", "paginate": True},
    {"province": "吉林省", "url": "https://tjj.jl.gov.cn/tjsj/tjgb/ndgb/",
     "org": "吉林省统计局", "paginate": True},
]

# 单城市省级单位（直辖市），直接指定公报页
MANUAL_SOURCES = [
    {"province": "北京市", "year": 2025, "city_token": "北京市",
     "title": "北京市2025年国民经济和社会发展统计公报",
     "url": "https://tjj.beijing.gov.cn/tjsj_31433/tjgb_31445/ndgb_31446/202603/t20260326_4566469.html",
     "org": "北京市统计局"},
    {"province": "天津市", "year": 2025, "city_token": "天津市",
     "title": "2025年天津市国民经济和社会发展统计公报",
     "url": "https://stats.tj.gov.cn/tjsj_52032/tjgb/202603/t20260323_7267486.html",
     "org": "天津市统计局"},
]

TITLE_YEAR_FIRST = re.compile(
    r"^\s*(\d{4})\s*年\s*(.{1,16}?(?:市|州|盟|地区))\s*(?:国民经济|经济和社会)")
TITLE_CITY_FIRST = re.compile(
    r"^\s*(.{1,16}?(?:市|州|盟|地区))\s*(\d{4})\s*年\s*(?:国民经济|经济和社会)")
TITLE_HAS_GB = re.compile(r"统计公报")
# 标题里常见零宽字符/不间断空格，必须清掉否则城市名匹配不上
CLEAN = re.compile(r"[\u200b\u200c\u200d\ufeff\xa0\t]+")


def clean(s: str) -> str:
    return CLEAN.sub("", s).strip()


CACHE = ROOT / ".tmp" / "l6" / "cache"
CACHE.mkdir(parents=True, exist_ok=True)


def cached_fetch(url: str):
    """带本地落盘缓存的抓取，避免重跑时重复请求官方站点。"""
    import hashlib
    key = hashlib.sha1(url.encode("utf-8")).hexdigest()[:20]
    f = CACHE / f"{key}.bin"
    meta = CACHE / f"{key}.txt"
    if f.exists() and meta.exists():
        st, ct = meta.read_text(encoding="utf-8").split("\t", 1)
        return int(st), f.read_bytes(), ct
    st, raw, ct = L.fetch(url)
    if st == 200 and raw:
        f.write_bytes(raw)
        meta.write_text(f"{st}\t{ct}", encoding="utf-8")
    return st, raw, ct


def parse_title(t: str):
    t = clean(t)
    m = TITLE_YEAR_FIRST.match(t)
    if m:
        return int(m.group(1)), m.group(2)
    m = TITLE_CITY_FIRST.match(t)
    if m:
        return int(m.group(2)), m.group(1)
    return None, None


def page_links(url: str) -> list[tuple[str, str]]:
    st, raw, _ = cached_fetch(url)
    if st != 200 or not raw:
        return []
    html = L.decode(raw)
    out = []
    for m in re.finditer(r'<a[^>]+href=["\']([^"\']+)["\'][^>]*>(.*?)</a>', html, re.S | re.I):
        t = re.sub(r"<[^>]+>", "", m.group(2))
        t = re.sub(r"&nbsp;?", " ", t)
        t = re.sub(r"\s+", " ", t).strip()
        out.append((urllib.parse.urljoin(url, m.group(1)), t))
    return out


def collect_index(cfg: dict) -> list[dict]:
    rows, seen_url = [], set()
    pages = [cfg["url"]]
    if cfg.get("paginate"):
        base = cfg["url"]
        stem = base[:-len("index.html")] if base.endswith("index.html") else base
        pages += [f"{stem}index_{i}.html" for i in range(1, 6)]
    for pu in pages:
        got = page_links(pu)
        if not got:
            continue
        new = 0
        for u, t in got:
            if not TITLE_HAS_GB.search(t):
                continue
            year, city = parse_title(t)
            if not year or not city:
                continue
            if u in seen_url:
                continue
            seen_url.add(u)
            new += 1
            rows.append({"province": cfg["province"], "year": year, "city_token": city,
                         "title": t, "url": u, "source_organization": cfg["org"],
                         "index_url": pu})
        if new == 0 and pu != cfg["url"]:
            break
        time.sleep(0.4)
    return rows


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


def detect_org(text: str, fallback: str) -> str:
    m = re.search(r"([一-龥]{2,12}?(?:市|州|盟|地区)统计局)", text[:2000])
    if m:
        return m.group(1)
    m = re.search(r"([一-龥]{2,12}?统计局)", text[:2000])
    if m:
        return m.group(1)
    return fallback


def main() -> None:
    idx_rows = []
    for cfg in INDEX_PAGES:
        r = collect_index(cfg)
        print(f"[index] {cfg['province']}: {len(r)} communique links")
        idx_rows += r
        time.sleep(0.5)
    for m in MANUAL_SOURCES:
        idx_rows.append({**m, "index_url": m["url"]})

    idx = pd.DataFrame(idx_rows)
    # 合并「市统计局站点发现」得到的补充索引（若存在）
    bureau_idx_path = OUT / "CITY_BUREAU_COMMUNIQUE_INDEX.csv"
    if bureau_idx_path.exists():
        b = pd.read_csv(bureau_idx_path)
        if len(b):
            keep = ["province", "year", "city_token", "title", "url",
                    "source_organization", "index_url"]
            b = b[[c for c in keep if c in b.columns]]
            idx = pd.concat([idx, b], ignore_index=True)
            print(f"[index] + 市统计局站点发现 {len(b)} 条")
    idx["city_token"] = idx["city_token"].astype(str).map(clean)
    idx["city_name"] = [match_master(r.province, r.city_token) for r in idx.itertuples()]
    idx.to_csv(OUT / "PROVINCIAL_CITY_COMMUNIQUE_INDEX_V2.csv", index=False,
               encoding="utf-8-sig")

    # 每个城市取最新年份（仅保留能匹配到 289 主表的城市）
    tgt = idx[idx["city_name"].notna() & idx["year"].isin([2025, 2024])].copy()
    tgt = tgt.sort_values(["province", "city_name", "year"], ascending=[True, True, False])
    tgt = tgt.drop_duplicates(subset=["province", "city_name"], keep="first")
    print(f"[target] {len(tgt)} city communiques to extract")

    metric_rows, wide_rows, log_rows = [], [], []
    for i, r in enumerate(tgt.itertuples(), 1):
        st, raw, ct = cached_fetch(r.url)
        log = {"province": r.province, "city_name": r.city_name, "year": r.year,
               "url": r.url, "http_status": st, "bytes": len(raw), "content_type": ct}
        rec = {"province": r.province, "city_name": r.city_name,
               "reference_year": r.year, "source_title": r.title,
               "source_url": r.url, "http_status": st}
        if st != 200 or not raw:
            log["note"] = f"抓取失败 status={st}"
            log_rows.append(log)
            wide_rows.append({**rec, "missing_reason": f"抓取失败 status={st}"})
            print(f"  [{i}/{len(tgt)}] {r.city_name} FETCH FAIL {st}")
            continue
        try:
            text, method, chunks = L.to_text(r.url, raw, str(WORK))
        except Exception as e:
            log["note"] = f"解析失败 {type(e).__name__}: {e}"
            log_rows.append(log)
            wide_rows.append({**rec, "missing_reason": f"解析失败 {type(e).__name__}"})
            print(f"  [{i}/{len(tgt)}] {r.city_name} PARSE FAIL {type(e).__name__}")
            continue
        if not text.strip():
            log["note"] = "文本层为空"
            log_rows.append(log)
            wide_rows.append({**rec, "missing_reason": "文本层为空（如扫描件 PDF）"})
            print(f"  [{i}/{len(tgt)}] {r.city_name} EMPTY TEXT")
            continue
        org = detect_org(text, r.source_organization)
        res = L.extract_metrics(text, chunks)
        log.update({"extraction_method": method, "text_len": len(text),
                    "metrics_found": len(res)})
        log_rows.append(log)

        w = dict(rec)
        w["source_organization"] = org
        w["extraction_method"] = method
        for k, v in res.items():
            if not v["scope_ok"]:
                # 口径存疑（市辖区/市区/市本级）——不采用，只记录在日志里
                log_rows.append({"province": r.province, "city_name": r.city_name,
                                 "url": r.url, "note": f"口径存疑已弃用 {k}: {v['evidence'][:120]}"})
                continue
            metric_rows.append({
                "province": r.province, "city_name": r.city_name, "metric": k,
                "value": v["value"], "raw_number": v["raw_number"],
                "unit_original": v["unit_original"], "unit_normalized": v["unit_normalized"],
                "reference_year": r.year, "source_title": r.title, "source_url": r.url,
                "source_organization": org, "admin_scope": "全市",
                "extraction_method": method,
                "evidence_location": v["evidence_location"],
                "evidence_snippet": v["evidence"][:300],
                "footnote_suspect": v["footnote_suspect"],
                "match_rule": v["pattern"],
                "retrieved_at": pd.Timestamp.now().isoformat(timespec="seconds"),
            })
            w[k] = v["value"]
        w["missing_reason"] = None if res else "公报文本中未匹配到任何目标指标"
        wide_rows.append(w)
        print(f"  [{i}/{len(tgt)}] {r.city_name} {r.year} {method} -> {sorted(res)}")
        time.sleep(0.5)

    md = pd.DataFrame(metric_rows)
    md.to_csv(OUT / "PROVINCIAL_CITY_METRICS_V2.csv", index=False, encoding="utf-8-sig")
    pd.DataFrame(wide_rows).to_csv(OUT / "PROVINCIAL_CITY_METRICS_V2_WIDE.csv",
                                   index=False, encoding="utf-8-sig")
    pd.DataFrame(log_rows).to_csv(OUT / "PROVINCIAL_CITY_METRICS_V2_LOG.csv",
                                  index=False, encoding="utf-8-sig")
    print(f"\nmetric rows: {len(md)} | cities: {md['city_name'].nunique() if len(md) else 0}")
    if len(md):
        print(md.groupby("metric").size().to_string())


if __name__ == "__main__":
    main()
