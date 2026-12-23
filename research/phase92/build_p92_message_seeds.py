"""Build deduplicated real-parameter message source seeds for lab systemd global collector."""
from __future__ import annotations
import hashlib
import json
import urllib.parse
from pathlib import Path

HERE = Path(__file__).resolve().parent
SPECS = json.loads((HERE / "p92_all_source_specs.json").read_text(encoding="utf-8"))


def page_key_for(fam: str, bt: dict) -> str:
    for pk in ("pageIndex", "pageNum", "currentPage", "page"):
        if pk in bt:
            return pk
    if fam == "igi":
        return "pageIndex"
    if fam == "gz12345":
        return "page"
    return "pageNum"


def main():
    out = []
    grouped = {}

    keep_fams = {"igi", "jpaas", "frontmail", "nanjing_443", "lanzhou_proxy", "km_leadmailbox_explicit",
                 "wuhan_lxgs", "shenyang_xjhf", "changchun_zxhf", "html_static_list"}

    for s in SPECS:
        fam = s["family"]
        if fam not in keep_fams:
            continue  # exclude nanjing :32767 insecure TLS spec and duplicates
        bt = dict(s.get("body_template") or {})
        # strip None values and dynamic cache-buster params
        for k in list(bt.keys()):
            if bt[k] is None:
                bt.pop(k, None)
            elif k in ("t", "_", "timestamp", "nonce", "sign") and not isinstance(bt[k], (int, str)):
                bt.pop(k, None)
        if fam not in ("wuhan_lxgs", "shenyang_xjhf", "changchun_zxhf", "html_static_list", "km_leadmailbox_explicit", "lanzhou_proxy"):
            pk = page_key_for(fam, bt)
            bt[pk] = "{PAGE}"
        if "pageSize" in bt and (bt["pageSize"] is None or (isinstance(bt["pageSize"], int) and bt["pageSize"] < 1)):
            bt["pageSize"] = 20
        if fam == "jpaas" and not bt.get("platformUid"):
            continue

        host = urllib.parse.urlparse(s["list_url"]).hostname or ""
        if fam == "igi":
            skey = f"{bt.get('siteId')}|{bt.get('appId', bt.get('appID'))}"
        elif fam == "jpaas":
            skey = str(bt.get("platformUid"))
        elif fam == "frontmail":
            skey = json.dumps(bt.get("params"), sort_keys=True, ensure_ascii=False)
        elif fam == "nanjing_443":
            skey = str(s.get("fixed_year") or bt.get("year"))
        else:
            skey = s["list_url"].split("?")[0]

        gk = (fam, host, skey)
        cand = {
            "family": fam,
            "method": s.get("method") or ("POST" if fam == "frontmail" else "GET"),
            "list_url": s["list_url"],
            "body_template": bt,
            "body_is_json": bool(s.get("body_is_json")),
            "city_name": s.get("city_name"),
            "province": s.get("province"),
            "city_id": s.get("city_id"),
            "referer": s.get("referer") or f"{urllib.parse.urlparse(s['list_url']).scheme}://{host}/",
            "origin_rel_path": s.get("rel_path"),
        }
        if s.get("wlwz_detail_api"):
            cand["wlwz_detail_api"] = s["wlwz_detail_api"]
        score = (1 if cand["city_name"] else 0, 1 if "{PAGE}" in json.dumps(bt) else 0, len(json.dumps(bt)))
        if gk not in grouped or score > grouped[gk][0]:
            grouped[gk] = (score, cand)

    for (fam, host, skey), (_, cand) in grouped.items():
        uid = hashlib.sha1(f"{fam}|{host}|{skey}".encode()).hexdigest()[:10]
        cand["source_key"] = f"{fam}_{uid}"
        out.append(cand)

    # Explicit 广州 from scrape_guangzhou.py (exact verified code)
    out.append({
        "source_key": "gz12345_guangzhou",
        "family": "gz12345", "method": "POST",
        "list_url": "https://www.gz.gov.cn/gz12345/orderInterf/listCaseOpen.do",
        "body_template": {"orderType": "", "page": "{PAGE}", "keyWord": "", "registerTime": "", "replyTime": ""},
        "body_is_json": False,
        "city_name": "广州市", "province": "广东省", "city_id": "440100",
        "referer": "https://www.gz.gov.cn/gz12345/hdjl/algk.do",
        "origin_rel_path": "副省级城市/副省级省会/广州/scrape_guangzhou.py",
    })
    # Explicit 南昌 wlwz_ajax from scrape_nanchang.py (probe once without cookie; auto permanent block if WAF)
    out.append({
        "source_key": "wlwz_nanchang",
        "family": "wlwz_ajax", "method": "POST",
        "list_url": "https://www.nc.gov.cn/u/api/wlwz/listpageAjax",
        "body_template": {"currentPage": "{PAGE}", "query_number": "", "keyword": ""},
        "body_is_json": False,
        "city_name": "南昌市", "province": "江西省", "city_id": "360100",
        "referer": "https://www.nc.gov.cn/ncszf/hygqhdjl/2021_xjlist.shtml",
        "wlwz_detail_api": "https://www.nc.gov.cn/u/api/wlwz/getinfoAjax",
        "origin_rel_path": "普通省会/南昌/scrape_nanchang.py",
    })

    # Ensure unique source_key
    seen_sk = set()
    final = []
    for s in out:
        sk = s["source_key"]
        if sk in seen_sk:
            sk = sk + "_" + hashlib.sha1(json.dumps(s["body_template"], sort_keys=True, ensure_ascii=False).encode()).hexdigest()[:4]
            s["source_key"] = sk
        seen_sk.add(sk)
        final.append(s)

    p = HERE / "p92_message_seeds.json"
    p.write_text(json.dumps(final, ensure_ascii=False, indent=1), encoding="utf-8")
    from collections import Counter
    print("Seeds total:", len(final), "by family:", dict(Counter(s["family"] for s in final)))
    cities = {s["city_name"] for s in final if s["city_name"]}
    print("Distinct city_names covered by seeds:", len(cities))


if __name__ == "__main__":
    main()
