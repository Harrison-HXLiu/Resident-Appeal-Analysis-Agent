"""Supplemental wrapper-agnostic dict-literal extractor for message platform params."""
from __future__ import annotations
import ast
import json
import re
from pathlib import Path
from urllib.parse import urljoin

import sys
sys.path.insert(0, str(Path(__file__).resolve().parent))
from extract_exact_source_specs_v2 import eval_node, replace_page_vars, resolve_geo, PageVar

DATA = Path(r"E:\居民政治诉求分析AGENT\data")
ROOT = Path(r"E:\居民政治诉求分析AGENT\02_ACTIVE\phase91_data_quality_collection\01_collection")
BASE_SPECS = json.loads((ROOT / "p92_extracted_specs_v2.json").read_text(encoding="utf-8"))


def env_for_script(tree):
    env = {}
    for node in ast.walk(tree):
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.args.defaults:
            args = node.args.args[-len(node.args.defaults):]
            for a, dnode in zip(args, node.args.defaults):
                v = eval_node(dnode, env)
                if v is not None and not isinstance(v, PageVar):
                    env.setdefault(a.arg, v)
    assigns = [(t.targets[0].id, t.value) for t in ast.walk(tree) if isinstance(t, ast.Assign) and len(t.targets) == 1 and isinstance(t.targets[0], ast.Name)]
    for _ in range(8):
        ch = False
        for nm, vn in assigns:
            v = eval_node(vn, env)
            if v is not None and not isinstance(v, PageVar):
                if isinstance(v, (str, int, dict, list)) and (not isinstance(v, str) or len(v) < 600):
                    if nm not in env or env[nm] is None:
                        env[nm] = v
                        ch = True
        if not ch:
            break
    return env


def main():
    specs = list(BASE_SPECS)
    existing_hosts = {}
    for s in specs:
        host = re.sub(r"^https?://", "", s["list_url"]).split("/")[0].split(":")[0]
        existing_hosts.setdefault((s["family"], host), []).append(s)

    added = []
    for py in sorted(DATA.rglob("*.py")):
        rel = py.relative_to(DATA).as_posix()
        src = py.read_text(encoding="utf-8", errors="ignore")
        if re.search(r"(selenium|playwright|DrissionPage|ddddocr|execjs|Crypto\.Cipher)", src):
            continue
        if re.search(r"[\"']Cookie[\"']\s*:\s*[\"'][^\"']{8,}", src):
            continue
        if not re.search(r"(openGovmsgbox|find-mail-pub-list|frontMail/mailList)", src):
            continue
        try:
            tree = ast.parse(src)
        except Exception:
            continue
        env = env_for_script(tree)
        # Find API base URLs in script
        urls = []
        referers = []
        for k, v in env.items():
            if isinstance(v, str) and v.startswith(("http://", "https://")) and ".gov.cn" in v:
                if "Referer" in k or "REFERER" in k:
                    referers.append(v)
                else:
                    urls.append(v)
        for node in ast.walk(tree):
            if isinstance(node, ast.Dict):
                for k in node.keys:
                    kk = eval_node(k, env) if k else None
                    if kk == "Referer" or kk == "referer":
                        vv = eval_node(node.values[node.keys.index(k)], env)
                        if isinstance(vv, str) and vv.startswith("http"):
                            referers.append(vv)

        # concrete candidate URLs for each family
        fam_urls = {
            "igi": [u for u in urls if "openGovmsgbox.do" in u],
            "jpaas": [u for u in urls if "find-mail-pub-list" in u],
            "frontmail": [u for u in urls if u.endswith("mailList") or "frontMail" in u and "list" in u.lower()],
        }
        # also construct via urljoin for IGI if only BASE_URL string exists and path literal exists
        igi_path = None
        for u in urls:
            if u.endswith(".do"):
                pass
        if not fam_urls["igi"] and "openGovmsgbox.do" in src:
            m = re.search(r"[\"']((?:/IGI)?/[^\"']*openGovmsgbox\.do)[\"']", src)
            base_u = next((u for u in urls if re.match(r"^https?://[^/]+\.gov\.cn$", u)), None)
            if m and base_u:
                fam_urls["igi"] = [urljoin(base_u, m.group(1))]
        if not fam_urls["jpaas"] and "find-mail-pub-list" in src:
            base_u = next((u for u in urls if re.match(r"^https?://[^/]+\.gov\.cn$", u)), None)
            if base_u:
                fam_urls["jpaas"] = [urljoin(base_u, "/api-gateway/jpaas-jact-web-server/front/find-mail-pub-list")]

        # extract dict literals
        dicts = []
        for node in ast.walk(tree):
            if isinstance(node, ast.Dict):
                d = eval_node(node, env)
                if isinstance(d, dict) and len(d) >= 2:
                    dr = replace_page_vars(d)
                    dicts.append(dr)

        cid, cname, prov = resolve_geo(rel, src)
        ref = next((r for r in referers if ".gov.cn" in r), urls[0] if urls else None)

        # IGI dicts: contains method listGovmsgboxs (or siteId + pageIndex)
        if fam_urls["igi"]:
            u0 = fam_urls["igi"][0]
            host = re.sub(r"^https?://", "", u0).split("/")[0].split(":")[0]
            for d in dicts:
                method_val = str(d.get("method", ""))
                if method_val == "listGovmsgboxs" or ("siteId" in d and any(pk in d for pk in ("pageIndex", "pageNum")) and "method" not in d):
                    d2 = dict(d)
                    if "method" not in d2:
                        d2["method"] = "listGovmsgboxs"
                    if "resultType" not in d2:
                        d2["resultType"] = "json"
                    # page key
                    pk_found = next((pk for pk in ("pageIndex", "pageNum", "page") if pk in d2), "pageIndex")
                    d2[pk_found] = "{PAGE}"
                    if d2.get("pageSize") is None:
                        d2["pageSize"] = 20
                    # drop dynamic timestamp params
                    for junk in ("t", "_", "timestamp"):
                        if junk in d2 and d2[junk] is None:
                            d2.pop(junk, None)
                    key = (host, json.dumps({k: d2[k] for k in ("siteId", "appId", "appID") if k in d2}, sort_keys=True))
                    ex = existing_hosts.setdefault(("igi", host), [])
                    if any(e.get("_gkey") == key for e in ex):
                        continue
                    item = {"family": "igi", "method": "GET", "list_url": u0, "body_template": d2, "body_is_json": False,
                            "rel_path": rel, "line": 0, "city_id": cid, "city_name": cname, "province": prov,
                            "detail_api_hint": u0, "referer": ref, "_gkey": key}
                    ex.append(item)
                    added.append(item)
                    break

        # jpaas dicts: platformUid present
        if fam_urls["jpaas"]:
            u0 = fam_urls["jpaas"][0]
            host = re.sub(r"^https?://", "", u0).split("/")[0].split(":")[0]
            ex = existing_hosts.setdefault(("jpaas", host), [])
            for d in dicts:
                if d.get("platformUid") and any(pk in d for pk in ("pageNum", "pageIndex", "page")):
                    d2 = dict(d)
                    pk_found = next(pk for pk in ("pageNum", "pageIndex", "page") if pk in d2)
                    d2[pk_found] = "{PAGE}"
                    if d2.get("pageSize") is None:
                        d2["pageSize"] = 20
                    d2.pop("t", None)
                    uid = str(d2["platformUid"])
                    if any(str(e["body_template"].get("platformUid")) == uid for e in ex):
                        continue
                    item = {"family": "jpaas", "method": "GET", "list_url": u0, "body_template": d2, "body_is_json": False,
                            "rel_path": rel, "line": 0, "city_id": cid, "city_name": cname, "province": prov,
                            "detail_api_hint": u0.replace("find-mail-pub-list", "mail-pub-detail"), "referer": ref}
                    ex.append(item)
                    added.append(item)
                    break

        # frontmail dicts: json body has pageNum + params dict
        fm_urls = [u for u in urls if "mailList" in u]
        if fm_urls:
            u0 = next((u for u in fm_urls if "frontMail/mailList" in u), fm_urls[0])
            host = re.sub(r"^https?://", "", u0).split("/")[0].split(":")[0]
            ex = existing_hosts.setdefault(("frontmail", host), [])
            for d in dicts:
                if "params" in d and isinstance(d.get("params"), dict) and any(k in d for k in ("pageNum", "page", "pageIndex")):
                    d2 = dict(d)
                    pk = next(k for k in ("pageNum", "page", "pageIndex") if k in d2)
                    d2[pk] = "{PAGE}"
                    if not d2.get("pageSize"):
                        d2["pageSize"] = 20
                    inner = json.dumps(d2.get("params"), sort_keys=True)
                    if any(json.dumps(e["body_template"].get("params"), sort_keys=True) == inner for e in ex):
                        continue
                    item = {"family": "frontmail", "method": "POST", "list_url": u0, "body_template": d2, "body_is_json": True,
                            "rel_path": rel, "line": 0, "city_id": cid, "city_name": cname, "province": prov,
                            "detail_api_hint": u0.replace("mailList", "detail"), "referer": ref}
                    ex.append(item)
                    added.append(item)
                    break

    # Also attach Referer from per-script scan to BASE_SPECS matching host when missing
    for s in specs:
        s.setdefault("referer", None)

    all_specs = specs + added
    for s in all_specs:
        s.pop("_gkey", None)
    out = ROOT / "p92_all_source_specs.json"
    out.write_text(json.dumps(all_specs, ensure_ascii=False, indent=1), encoding="utf-8")
    from collections import Counter
    print("Added:", len(added), "Total:", len(all_specs))
    print("By family:", dict(Counter(s["family"] for s in all_specs)))
    print("By family unique city_name:")
    for fam in ("igi", "frontmail", "jpaas"):
        sub = [s for s in all_specs if s["family"] == fam]
        cities = sorted({s["city_name"] for s in sub if s["city_name"]})
        print(f"  {fam}: {len(sub)} specs, {len(cities)} cities: {cities}")


if __name__ == "__main__":
    main()
