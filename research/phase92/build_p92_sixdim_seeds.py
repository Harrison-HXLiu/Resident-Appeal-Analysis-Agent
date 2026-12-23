"""Build Phase 9.2 six-dim targeted seed bundle from verified real URLs (zero guessed URLs)."""
from __future__ import annotations

import csv
import json
import re
import urllib.parse
from pathlib import Path

P92 = Path(r"E:\居民政治诉求分析AGENT\02_ACTIVE\phase92_corpus_city_profile")
PH91 = Path(r"E:\居民政治诉求分析AGENT\02_ACTIVE\phase91_data_quality_collection")

V5 = PH91 / "02_city_profile/final_master_v5/CITY_PROFILE_289_SIX_DIM_MASTER_V1.csv"
V2_CSV = Path(r"E:\居民政治诉求分析AGENT\02_ACTIVE\phase72_teacher_multilabel\05_city_profiles\PROVINCIAL_CITY_COMMUNIQUE_INDEX_V2.csv")


def main():
    with V5.open(encoding="utf-8-sig", newline="") as f:
        v5 = list(csv.DictReader(f))

    target_metrics = ["city_size_pop_wan", "gdp_per_capita_yuan", "urban_income_yuan", "first_industry_value_yi",
                      "second_industry_value_yi", "third_industry_value_yi", "permanent_pop_wan", "registered_pop_wan",
                      "first_industry_share"]
    missing_cities = {}
    for r in v5:
        mm = [m for m in target_metrics if not str(r.get(m, "")).strip()]
        if mm or not r.get("population_m_pct", "").strip():
            missing_cities[r["reporting_city_id"]] = {"city_name": r["city_name"], "province": r["province"], "missing": mm}

    prov_missing_cids = {}
    for cid, d in missing_cities.items():
        prov_missing_cids.setdefault(d["province"], []).append(cid)
    for pv in prov_missing_cids:
        prov_missing_cids[pv] = sorted(prov_missing_cids[pv])

    # Name matcher to reporting_city_id (exact city_name or unambiguous short token)
    name_to_cid = {r["city_name"]: r["reporting_city_id"] for r in v5}
    short_map = {}
    for r in v5:
        cn = r["city_name"]
        sh = cn[:-1] if cn.endswith("市") else cn
        short_map.setdefault(sh, set()).add(r["reporting_city_id"])
    short_map = {k: next(iter(v)) for k, v in short_map.items() if len(v) == 1}

    def resolve_token(tok: str) -> str | None:
        t = (tok or "").strip()
        if t in name_to_cid:
            return name_to_cid[t]
        if t in short_map:
            return short_map[t]
        for cn, cid in name_to_cid.items():
            if t and (t == cn or cn.startswith(t) and len(t) >= 2):
                return cid
        return None

    seeds = []

    def add_seed(url: str, kind: str, cids: list[str], prio: float, depth: int = 0, tag: str = ""):
        if not url or not url.startswith(("http://", "https://")):
            return
        if "people.com.cn" in url or ".zip" in url.lower():
            return
        cids_clean = [c for c in dict.fromkeys(cids or []) if c]
        seeds.append({
            "url": url.strip(), "kind": kind, "depth": int(depth), "priority": float(prio),
            "city_ids": cids_clean[:45], "tag": tag,
        })

    # 1. COMMUNIQUE_INDEX_V2 342 exact URLs
    with V2_CSV.open(encoding="utf-8-sig", newline="") as f:
        for r in csv.DictReader(f):
            cid = resolve_token(r.get("city_token") or "")
            u = (r.get("url") or "").strip()
            yr = int(r.get("year") or 2024)
            if not cid:
                continue
            # prioritize 2023-2025 years for recency and 户籍 pair with V5 2024/2023 常住
            prio = 697.0 if yr >= 2024 else 693.0
            add_seed(u, "bulletin_article", [cid], prio, 1, "communique_index_v2")
            iu = (r.get("index_url") or "").strip()
            if iu.startswith("http"):
                add_seed(iu, "bulletin_index", [cid], 694.0, 0, "communique_index_v2_index")

    # 2. Provincial 各市公报 & 公报汇总 index URLs (verified in local logs or saved HTML breadcrumbs)
    prov_index = [
        ("陕西省", ["https://tjj.shaanxi.gov.cn/tjsj/ndsj/tjgb/gs/", "https://tjj.shaanxi.gov.cn/tjsj/ndsj/tjgb/"], "bulletin_index"),
        ("湖南省", ["http://tjj.hunan.gov.cn/hntj/tjfx/tjgb/szgb/index.html", "http://tjj.hunan.gov.cn/hntj/tjfx/tjgb/index.html"], "bulletin_index"),
        ("河南省", ["https://tjj.henan.gov.cn/tjfw/tjgb/"], "bulletin_index"),
        ("山西省", ["https://tjj.shanxi.gov.cn/tjsj/tjgb/"], "bulletin_index"),
        ("安徽省", ["https://tjj.ah.gov.cn/ssah/qwfbjd/tjgb/sjtjgbao/index.html", "https://tjj.ah.gov.cn/ssah/qwfbjd/tjgb/index.html"], "bulletin_index"),
        ("湖北省", ["https://tjj.hubei.gov.cn/tjsj/tjgb/"], "bulletin_index"),
        ("四川省", ["https://tjj.sc.gov.cn/scstjj/c112126/list.shtml"], "bulletin_index"),
        ("海南省", ["https://stats.hainan.gov.cn/tjgb/fzgb/", "https://stats.hainan.gov.cn/tjgb/"], "bulletin_index"),
        ("内蒙古自治区", ["https://tj.nmg.gov.cn/tjyw/tjgb/"], "bulletin_index"),
        ("吉林省", ["http://tjj.jl.gov.cn/tjsj/tjgb/ndgb/index_4.html"], "bulletin_index"),
    ]
    for pv, urls, k in prov_index:
        cids = prov_missing_cids.get(pv, [])
        # also include all province cities (even non-missing don't hurt; keep to missing cities for precision)
        for u in urls:
            add_seed(u, k, cids, 695.0, 0, "prov_bulletin_index")
    add_seed("http://stjj.guizhou.gov.cn/tjsj/", "data_nav_index", prov_missing_cids.get("贵州省", []), 694.0, 0, "guizhou_tjsj_nav")

    # 3. Provincial yearbook catalog / image yearbook index URLs (all real URLs from local files/anchors)
    yb_seeds = [
        ("河南省", "https://tjj.henan.gov.cn/tjfw/tjcbw/tjnj/"),
        ("河北省", "https://tjj.hebei.gov.cn/hbstjj/sj/sjcx/tjnj/"),
        ("河北省", "http://tjj.hebei.gov.cn/hetj/tjnj/2020/zk/indexch.htm"),
        ("湖北省", "https://tjj.hubei.gov.cn/tjsj/sjkscx/tjnj/"),
        ("陕西省", "https://tjj.shaanxi.gov.cn/tjsj/ndsj/tjnj/"),
        ("山西省", "http://tjj.shanxi.gov.cn/sxsj-show/yearData"),
        ("山西省", "http://tjj.shanxi.gov.cn/sxsj-show/niandu/niandu"),
        ("重庆市", "https://tjj.cq.gov.cn/zwgk_233/tjnj/"),
        ("辽宁省", "https://tjj.ln.gov.cn/tjj/tjsj/tjnj/index.shtml"),
        ("福建省", "https://tjj.fujian.gov.cn/tongjinianjian/dz2026/zk/indexch.htm"),
        ("山东省", "http://tjj.shandong.gov.cn/tjnj/nj2025/zk/indexch.htm"),
        ("山东省", "http://tjj.shandong.gov.cn/tjnj/nj2024/zk/indexch.htm"),
        ("黑龙江省", "http://tjj.hlj.gov.cn/tjjnianjian/2023/zk/indexch.htm"),
        ("黑龙江省", "https://tjj.hlj.gov.cn/tjjnianjian/2025/zk/indexch.htm"),
        ("北京市", "https://tjj.beijing.gov.cn/tjsj_31433/tjnj_31441/bjtjnj_31442/"),
        ("天津市", "https://stats.tj.gov.cn/tjsj_52032/tjnj/"),
    ]
    for pv, u in yb_seeds:
        add_seed(u, "yearbook_link", prov_missing_cids.get(pv, []), 696.0, 0, "prov_yearbook_index")

    # Specific verbatim JPG table URLs from evidence CSV / SD left.html (real relative hrefs resolved against official indexch.htm)
    hlj_jpgs = [
        "https://tjj.hlj.gov.cn/tjjnianjian/2025/zk/html/02-06.jpg",
        "https://tjj.hlj.gov.cn/tjjnianjian/2025/zk/html/03-07.jpg",
        "https://tjj.hlj.gov.cn/tjjnianjian/2025/zk/html/03-08.jpg",
        "https://tjj.hlj.gov.cn/tjjnianjian/2025/zk/html/03-09.jpg",
        "https://tjj.hlj.gov.cn/tjjnianjian/2025/zk/html/05-08.jpg",
    ]
    for u in hlj_jpgs:
        add_seed(u, "yearbook_image", prov_missing_cids.get("黑龙江省", []), 690.0, 1, "hlj_known_jpg")

    # SD yearbook specific table images via urljoin from official index URL + real href in sd_nj2025_left.html
    sd_left = Path(r"E:\居民政治诉求分析AGENT\02_ACTIVE\phase72_teacher_multilabel\.tmp\worklineB\sd_nj2025_left.html").read_bytes().decode("utf-8", "replace")
    sd_base = "http://tjj.shandong.gov.cn/tjnj/nj2025/zk/indexch.htm"
    for m in re.finditer(r'<a[^>]+href=["\']([^"\']+)["\'][^>]*>(.*?)</a>', sd_left, re.S | re.I):
        href, anc = m.group(1), re.sub(r"<[^>]+>", "", m.group(2)).strip()
        if href.lower().endswith((".jpg", ".png")) and re.search(r"(户籍|各市人口|常住人口|地区生产总值|三次产业|产业增加值|可支配收入)", anc) and not re.search(r"(指数|职工|工资)", anc):
            full = urllib.parse.urljoin(sd_base, href)
            add_seed(full, "yearbook_image", prov_missing_cids.get("山东省", []), 691.0, 1, "sd_yearbook_table_img")

    # 4. Zero-checked 10 cities specific verified URLs & real portal entry URLs
    add_seed("http://www.xjkz.gov.cn/xjkz/c101979/202606/d76bebc5d6524f16ad96a53ea24f4c57.shtml", "bulletin_article", ["653000"], 699.0, 1, "zero_653000_2025gb")
    add_seed("https://www.xjkz.gov.cn/xjkz/c101979/xxgk_gksx_gb.shtml", "bulletin_index", ["653000"], 699.0, 0, "zero_653000_gb_index")
    add_seed("http://www.qhd.gov.cn/", "data_nav_index", ["130300"], 696.0, 0, "zero_130300_home")
    add_seed("https://www.baoding.gov.cn/", "data_nav_index", ["130600"], 696.0, 0, "zero_130600_origin")
    add_seed("https://www.sansha.gov.cn", "data_nav_index", ["460300"], 696.0, 0, "zero_460300_home")
    add_seed("http://www.yushuzhou.gov.cn/", "data_nav_index", ["632700"], 696.0, 0, "zero_632700_home")
    add_seed("http://www.guoluo.gov.cn/", "data_nav_index", ["632600"], 696.0, 0, "zero_632600_home")
    # Link 绵阳 existing tjnj/公报 URLs via higher priority boost on lab; also add tjj.my.gov.cn tjnj verbatim URL
    add_seed("http://tjj.my.gov.cn/mystjj/c101742/tjnj.shtml", "yearbook_link", ["510700"], 697.0, 0, "zero_510700_tjnj")
    # 天水、定西、巴音郭楞 真实公报 URLs from crawl logs
    for u, cname in [
        ("http://www.tianshui.gov.cn/info/2541/1262602.htm", "天水市"),
        ("http://www.tianshui.gov.cn/info/2541/1140592.htm", "天水市"),
        ("http://www.tianshui.gov.cn/info/2541/1046772.htm", "天水市"),
        ("http://www.dingxi.gov.cn/art/2026/6/1/art_19960_1897006.html", "定西市"),
        ("http://www.xjbz.gov.cn/xjbz/c101602/202604/c6a6a4e406f34565a90fdfc4486bb8b7.shtml", "巴音郭楞蒙古自治州"),
        ("http://www.xjbz.gov.cn/xjbz/c101602/202505/c36059e9522b46ea9ff5280786553039.shtml", "巴音郭楞蒙古自治州"),
        ("http://www.xjbz.gov.cn/xjbz/c101602/202408/0a96c7e56aac4fd28e2b4b03fd386ac4.shtml", "巴音郭楞蒙古自治州"),
    ]:
        cid = name_to_cid.get(cname)
        add_seed(u, "bulletin_article", [cid] if cid else [], 696.0, 1, "crawl_log_gongbao")

    # Dedupe by (url, kind): merge city_ids, take max priority
    merged = {}
    for s in seeds:
        k = (s["url"], s["kind"])
        if k not in merged:
            merged[k] = dict(s)
        else:
            m0 = merged[k]
            m0["priority"] = max(m0["priority"], s["priority"])
            m0["city_ids"] = list(dict.fromkeys((m0["city_ids"] + s["city_ids"])[:45]))
            if s["kind"] == "bulletin_index" and m0["kind"] != "bulletin_index":
                pass
    final_seeds = sorted(merged.values(), key=lambda x: -x["priority"])

    out = P92 / "p92_sixdim_seeds_bundle.json"
    out.write_text(json.dumps(final_seeds, ensure_ascii=False, indent=1), encoding="utf-8")
    (P92 / "p92_missing_cities_map.json").write_text(json.dumps(missing_cities, ensure_ascii=False, indent=1), encoding="utf-8")

    from collections import Counter
    print("Six-dim seeds total:", len(final_seeds), "by kind:", dict(Counter(s["kind"] for s in final_seeds)))
    covered_cids = {c for s in final_seeds for c in s["city_ids"]}
    zero10 = {"653000", "632600", "632700", "460300", "130300", "510700", "610700", "130600", "610500", "500000"}
    print("Zero-checked 10 cities covered by seeds:", {z: (z in covered_cids) for z in sorted(zero10)})
    missing_covered = sum(1 for c in missing_cities if c in covered_cids)
    print(f"Missing-metric cities covered by seeds: {missing_covered} / {len(missing_cities)}")


if __name__ == "__main__":
    main()
