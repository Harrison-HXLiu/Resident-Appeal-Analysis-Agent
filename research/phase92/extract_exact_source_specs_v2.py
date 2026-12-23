"""Enhanced AST extractor for public message list endpoints (fixed-point env, params mutation, defaults)."""
from __future__ import annotations
import ast
import csv
import json
import re
from collections import Counter
from pathlib import Path
from urllib.parse import urljoin

DATA = Path(r"E:\居民政治诉求分析AGENT\data")
ROOT = Path(r"E:\居民政治诉求分析AGENT\02_ACTIVE\phase91_data_quality_collection")
V5 = ROOT / "02_city_profile/final_master_v5/CITY_PROFILE_289_SIX_DIM_MASTER_V1.csv"
OUT = ROOT / "01_collection/p92_extracted_specs_v2.json"

CITY_BY_NAME = {}
with V5.open(encoding="utf-8-sig", newline="") as f:
    for r in csv.DictReader(f):
        cn = r["city_name"]
        CITY_BY_NAME[cn] = (r["reporting_city_id"] or None, cn, r["province"])
        CITY_BY_NAME[cn[:-1] if cn.endswith("市") else cn] = (r["reporting_city_id"] or None, cn, r["province"])

PROV_MAP = {
    "北京": "北京市", "天津": "天津市", "上海": "上海市", "重庆": "重庆市",
    "河北": "河北省", "山西": "山西省", "内蒙古": "内蒙古自治区", "辽宁": "辽宁省", "吉林": "吉林省", "黑龙江": "黑龙江省",
    "江苏": "江苏省", "浙江": "浙江省", "安徽": "安徽省", "福建": "福建省", "江西": "江西省", "山东": "山东省",
    "河南": "河南省", "湖北": "湖北省", "湖南": "湖南省", "广东": "广东省", "广西": "广西壮族自治区", "海南": "海南省",
    "四川": "四川省", "贵州": "贵州省", "云南": "云南省", "西藏": "西藏自治区", "陕西": "陕西省", "甘肃": "甘肃省",
    "青海": "青海省", "宁夏": "宁夏回族自治区", "新疆": "新疆维吾尔自治区",
}
EXTRA_NON289 = {
    "乌鲁木齐": ("乌鲁木齐市", "新疆维吾尔自治区"), "克拉玛依": ("克拉玛依市", "新疆维吾尔自治区"),
    "临夏": ("临夏回族自治州", "甘肃省"), "甘南": ("甘南藏族自治州", "甘肃省"),
    "果洛": ("果洛藏族自治州", "青海省"), "海北": ("海北藏族自治州", "青海省"), "黄南": ("黄南藏族自治州", "青海省"),
    "海西": ("海西蒙古族藏族自治州", "青海省"), "玉树": ("玉树藏族自治州", "青海省"),
    "昌吉": ("昌吉回族自治州", "新疆维吾尔自治区"), "伊犁": ("伊犁哈萨克自治州", "新疆维吾尔自治区"),
    "巴音郭楞": ("巴音郭楞蒙古自治州", "新疆维吾尔自治区"), "克孜勒苏": ("克孜勒苏柯尔克孜自治州", "新疆维吾尔自治区"),
    "博尔塔拉": ("博尔塔拉蒙古自治州", "新疆维吾尔自治区"), "阿克苏": ("阿克苏地区", "新疆维吾尔自治区"),
    "喀什": ("喀什地区", "新疆维吾尔自治区"), "和田": ("和田地区", "新疆维吾尔自治区"),
    "塔城": ("塔城地区", "新疆维吾尔自治区"), "阿勒泰": ("阿勒泰地区", "新疆维吾尔自治区"),
    "阿坝": ("阿坝藏族羌族自治州", "四川省"), "甘孜": ("甘孜藏族自治州", "四川省"), "凉山": ("凉山彝族自治州", "四川省"),
    "黔西南": ("黔西南布依族苗族自治州", "贵州省"), "黔东南": ("黔东南苗族侗族自治州", "贵州省"), "黔南": ("黔南布依族苗族自治州", "贵州省"),
    "楚雄": ("楚雄彝族自治州", "云南省"), "红河": ("红河哈尼族彝族自治州", "云南省"), "文山": ("文山壮族苗族自治州", "云南省"),
    "西双版纳": ("西双版纳傣族自治州", "云南省"), "大理": ("大理白族自治州", "云南省"), "德宏": ("德宏傣族景颇族自治州", "云南省"),
    "怒江": ("怒江傈僳族自治州", "云南省"), "迪庆": ("迪庆藏族自治州", "云南省"),
    "恩施": ("恩施土家族苗族自治州", "湖北省"), "湘西": ("湘西土家族苗族自治州", "湖南省"),
    "大兴安岭": ("大兴安岭地区", "黑龙江省"), "阿里": ("阿里地区", "西藏自治区"), "那曲": ("那曲市", "西藏自治区"),
    "儋州": ("儋州市", "海南省"), "三沙": ("三沙市", "海南省"), "东莞": ("东莞市", "广东省"), "中山": ("中山市", "广东省"),
    "嘉峪关": ("嘉峪关市", "甘肃省"),
}


class PageVar:
    def __init__(self, name: str = ""):
        self.name = name


def eval_node(node, env):
    try:
        return _eval(node, env)
    except RecursionError:
        return None


def _eval(node, env):
    if node is None:
        return None
    if isinstance(node, ast.Constant):
        return node.value
    if isinstance(node, ast.Name):
        if node.id in env:
            return env[node.id]
        if node.id in ("page", "page_num", "pageNum", "page_no", "page_index", "pageIndex", "p", "page_no_str", "pageIndexStr", "page_index_str", "cur_page", "pageNumStr", "start_record", "startRecord", "end_record", "endRecord"):
            return PageVar(node.id)
        return None
    if isinstance(node, ast.BinOp):
        a, b = eval_node(node.left, env), eval_node(node.right, env)
        if isinstance(node.op, ast.Add):
            if isinstance(a, (int, float)) and isinstance(b, (int, float)):
                return a + b
            if isinstance(a, str) and isinstance(b, (str, int)):
                return a + str(b)
        if isinstance(node.op, ast.Sub) and isinstance(a, int) and isinstance(b, int):
            return a - b
        if isinstance(node.op, ast.Mult) and isinstance(a, int) and isinstance(b, int):
            return a * b
        return None
    if isinstance(node, ast.JoinedStr):
        out = []
        for v in node.values:
            if isinstance(v, ast.Constant):
                out.append(str(v.value))
            elif isinstance(v, ast.FormattedValue):
                val = eval_node(v.value, env)
                if isinstance(val, PageVar) or val is None:
                    out.append("{PAGE}")
                else:
                    out.append(str(val))
        return "".join(out)
    if isinstance(node, ast.Dict):
        d = {}
        for k, v in zip(node.keys, node.values):
            if k is None:
                vv = eval_node(v, env)
                if isinstance(vv, dict):
                    d.update(vv)
                continue
            kk = eval_node(k, env)
            if kk is None:
                return None
            d[str(kk)] = eval_node(v, env)
        return d
    if isinstance(node, (ast.List, ast.Tuple)):
        return [eval_node(x, env) for x in node.elts]
    if isinstance(node, ast.Call):
        fn = node.func
        fname = fn.id if isinstance(fn, ast.Name) else (fn.attr if isinstance(fn, ast.Attribute) else "")
        if fname == "dict":
            d = {}
            for kw in node.keywords:
                if kw.arg:
                    d[kw.arg] = eval_node(kw.value, env)
            return d
        if fname == "copy" and isinstance(fn, ast.Attribute):
            v = eval_node(fn.value, env)
            return dict(v) if isinstance(v, dict) else None
        if fname == "urljoin" and len(node.args) == 2:
            b, s = eval_node(node.args[0], env), eval_node(node.args[1], env)
            if isinstance(b, str) and isinstance(s, str):
                return urljoin(b, s)
        if fname == "str" and node.args:
            v = eval_node(node.args[0], env)
            return "{PAGE}" if isinstance(v, PageVar) else (str(v) if v is not None else None)
        if fname == "int" and node.args:
            v = eval_node(node.args[0], env)
            if isinstance(v, (int, str)):
                try:
                    return int(v)
                except ValueError:
                    return None
        if fname in ("now_ms", "int"):
            return None
    if isinstance(node, ast.UnaryOp) and isinstance(node.op, ast.USub):
        v = eval_node(node.operand, env)
        return -v if isinstance(v, (int, float)) else None
    return None


def replace_page_vars(obj):
    if isinstance(obj, PageVar):
        return "{PAGE}"
    if isinstance(obj, str):
        if obj.startswith("{PAGE}") or obj.endswith("{PAGE}") or "{PAGE}" in obj:
            return re.sub(r"\{PAGE\}", "{PAGE}", obj)
        return obj
    if isinstance(obj, dict):
        return {k: replace_page_vars(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [replace_page_vars(x) for x in obj]
    return obj


def has_page_placeholder(obj) -> bool:
    return "{PAGE}" in json.dumps(obj, ensure_ascii=False)


def resolve_geo(rel: str, src: str):
    parts = Path(rel).parts
    prov = None
    for seg in parts:
        for pk, pv in PROV_MAP.items():
            if seg == pk or seg == pv or seg.startswith(pk + "_") or seg == pk + "省":
                prov = pv
    # explicit province string in script (e.g. "province": "江苏省" or CITY="乌鲁木齐")
    # segment name match first
    best = None
    for seg in reversed(parts):
        s_clean = re.sub(r"\.(py|ipynb)$", "", seg)
        for nm in sorted(list(CITY_BY_NAME.keys()) + list(EXTRA_NON289.keys()), key=len, reverse=True):
            if len(nm) < 2:
                continue
            if s_clean == nm or s_clean == nm + "市" or re.match(r"^[^_]*_" + re.escape(nm) + r"([_\-市\s]|$)", s_clean) or s_clean.startswith(nm + "市"):
                best = nm
                break
        if best:
            break
    if best:
        if best in CITY_BY_NAME:
            cid, cn, pv = CITY_BY_NAME[best]
            return cid, cn, pv
        cn, pv = EXTRA_NON289[best]
        return None, cn, pv
    # script-level city name assignment e.g. CITY_NAME = "xx市"
    m = re.search(r"(?:CITY_NAME|CITY|city_name)\s*[:=]\s*[\"']([^\"']{2,20})[\"']", src)
    if m and m.group(1) in CITY_BY_NAME:
        cid, cn, pv = CITY_BY_NAME[m.group(1)]
        return cid, cn, pv
    if prov:
        return None, None, prov
    return None, None, None


def main():
    specs = []
    seen = set()
    for py in sorted(DATA.rglob("*.py")):
        rel = py.relative_to(DATA).as_posix()
        src = py.read_text(encoding="utf-8", errors="ignore")
        if re.search(r"(selenium|playwright|DrissionPage|ddddocr|execjs|Crypto\.Cipher)", src):
            continue
        if re.search(r"[\"']Cookie[\"']\s*:\s*[\"'][^\"']{8,}", src):
            continue
        if "login" in src.lower() and "def login" in src.lower():
            continue
        try:
            tree = ast.parse(src)
        except Exception:
            continue

        # Defaults from function args
        env = {}
        for node in ast.walk(tree):
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.args.defaults:
                args = node.args.args[-len(node.args.defaults):]
                for a, dnode in zip(args, node.args.defaults):
                    val = eval_node(dnode, env)
                    if val is not None and not isinstance(val, PageVar):
                        env.setdefault(a.arg, val)

        assigns = []
        sub_assigns = []
        for node in ast.walk(tree):
            if isinstance(node, ast.Assign) and len(node.targets) == 1:
                t = node.targets[0]
                if isinstance(t, ast.Name):
                    assigns.append((t.id, node.value))
                elif isinstance(t, ast.Subscript) and isinstance(t.value, ast.Name):
                    k = eval_node(t.slice, env)
                    if isinstance(k, str):
                        sub_assigns.append((t.value.id, k, node.value))

        # Fixed point passes
        for _pass in range(8):
            changed = False
            for nm, vnode in assigns:
                if nm in ("url", "u", "link", "href") and isinstance(env.get(nm), str):
                    pass
                val = eval_node(vnode, env)
                if val is not None and not isinstance(val, PageVar):
                    if nm not in env or (env[nm] is None and val is not None):
                        if isinstance(val, str) and (len(val) > 500 and not val.startswith("http")):
                            continue
                        env[nm] = val
                        changed = True
            for nm, k, vnode in sub_assigns:
                if nm in env and isinstance(env[nm], dict):
                    val = eval_node(vnode, env)
                    if (k not in env[nm] or env[nm][k] is None) and val is not None:
                        env[nm][k] = val
                        changed = True
            if not changed:
                break

        # headers constant check (skip if static non-empty Cookie)
        found_list = []
        for node in ast.walk(tree):
            if not isinstance(node, ast.Call):
                continue
            f = node.func
            if not isinstance(f, ast.Attribute):
                continue
            req_method_override = None
            url_arg_node = None
            if f.attr in ("get", "post"):
                method = f.attr.upper()
                url_arg_node = node.args[0] if node.args else None
            elif f.attr == "request" and len(node.args) >= 2:
                mv = eval_node(node.args[0], env)
                if isinstance(mv, str) and mv.upper() in ("GET", "POST"):
                    method = mv.upper()
                    url_arg_node = node.args[1]
            if url_arg_node is None:
                continue
            url_v = eval_node(url_arg_node, env)
            if not isinstance(url_v, str) or ".gov.cn" not in url_v:
                continue
            method = f.attr.upper()
            params_v, data_v, json_v = None, None, None
            for kw in node.keywords:
                if kw.arg == "params":
                    params_v = eval_node(kw.value, env)
                elif kw.arg == "data":
                    data_v = eval_node(kw.value, env)
                elif kw.arg == "json":
                    json_v = eval_node(kw.value, env)
            params_r = replace_page_vars(params_v) if isinstance(params_v, (dict, list)) else (params_v if isinstance(params_v, str) and "{PAGE}" in params_v else None)
            data_r = replace_page_vars(data_v) if isinstance(data_v, (dict, list)) else None
            json_r = replace_page_vars(json_v) if isinstance(json_v, (dict, list)) else None

            fam = None
            if "openGovmsgbox.do" in url_v and "listGovmsgboxs" in json.dumps(params_r or {}, ensure_ascii=False):
                fam = "igi"
            elif "frontMail/mailList" in url_v or (url_v.endswith("/mailList") and "api-mailbox" in url_v):
                fam = "frontmail"
            elif "find-mail-pub-list" in url_v:
                fam = "jpaas"
            elif "listCaseOpen.do" in url_v:
                fam = "gz12345"
            elif "algk/listPage" in url_v:
                fam = "nanjing"
            elif "wlwz/listpageAjax" in url_v:
                fam = "wlwz_ajax"
            elif "mailpublist_dataproxy" in url_v:
                fam = "lanzhou_proxy"
            elif "leadmailbox/front/api/list" in url_v:
                fam = "km_leadmailbox"
            elif method == "GET" and re.search(r"(\.shtml|\.html|/)$", url_v.split("?")[0]) and re.search(r"(hdjl|zmhd|szxx|ldxx|wzxx|sjxj|mail|lygs|xjgs|zxhf|sqpt|xjlist|wlwz)", url_v, re.I):
                if re.search(r"(留言|来信|信箱|回复|信访|咨询)", src) and "t20" not in url_v:
                    fam = "html_static_list"

            if fam is None:
                continue
            if method == "GET":
                bt = params_r if isinstance(params_r, dict) else {}
            else:
                if json_r is not None and isinstance(json_r, dict):
                    bt = json_r
                    is_json = True
                elif data_r is not None and isinstance(data_r, dict):
                    bt = data_r
                    is_json = False
                else:
                    bt = params_r if isinstance(params_r, dict) else {}
                    is_json = False
                if isinstance(params_r, dict) and has_page_placeholder(params_r):
                    # lanzhou case: page numbers in query params while form in data
                    if not has_page_placeholder(bt):
                        bt = {"__query_params__": params_r, "__form__": bt}
            if method == "GET":
                is_json = False

            # Fix PAGE placeholder embedded as substring of string like "page=1" -> replace exact "{PAGE}" only
            cid, cname, prov = resolve_geo(rel, src)
            # extra detail API hint for frontmail/igi/jpaas (from constants in script)
            detail_url = None
            for k_nm, k_v in env.items():
                if isinstance(k_v, str) and (("mail-pub-detail" in k_v) or ("frontMail/detail" in k_v) or ("viewGovmsgbox" in k_v)):
                    detail_url = k_v.split("?")[0]
                    break

            # dedupe skip jpaas without platformUid or IGI without siteId
            if fam == "jpaas" and (not isinstance(bt, dict) or not bt.get("platformUid")):
                continue
            if fam == "igi" and (not isinstance(bt, dict) or not bt.get("siteId")):
                continue
            # normalize page key values to {PAGE} placeholder if page-like key present
            if isinstance(bt, dict):
                for pk in list(bt.keys()):
                    if pk in ("pageNum", "pageIndex", "currentPage", "page") and (bt[pk] in (1, "1") or bt[pk] == "{PAGE}" or isinstance(bt[pk], str)):
                        if pk == "pageIndex" or pk == "pageNum" or pk == "currentPage":
                            bt[pk] = "{PAGE}"
                if "pageSize" in bt and bt["pageSize"] is None:
                    bt["pageSize"] = 20
                elif "limit" in bt and bt["limit"] is None:
                    bt["limit"] = 20

            item = {
                "family": fam, "method": method, "list_url": url_v, "body_template": bt,
                "body_is_json": bool(is_json), "rel_path": rel, "line": node.lineno,
                "city_id": cid, "city_name": cname, "province": prov, "detail_api_hint": detail_url,
            }
            key = (fam, url_v.split("?")[0], method, json.dumps(bt, ensure_ascii=False, sort_keys=True))
            if key in seen:
                continue
            seen.add(key)
            specs.append(item)

    # Explicit static HTML sources we already read scripts for (exact URLs & selectors coded in handler):
    explicit_static = [
        ("wuhan_lxgs", "420100", "https://www.wuhan.gov.cn/hdjl/lxgs/index.shtml"),
        ("shenyang_xjhf", "210100", "https://www.shenyang.gov.cn/zmhd/szxx/xjhff/index.html"),
        ("changchun_zxhf", "220100", "http://www.changchun.gov.cn/hd/szxx/zxhf/index.html"),
    ]
    for code_s, cid, u in explicit_static:
        cn = next(v[1] for v in CITY_BY_NAME.values() if v[0] == cid)
        pv = next(v[2] for v in CITY_BY_NAME.values() if v[0] == cid)
        specs.append({"family": code_s, "method": "GET", "list_url": u, "body_template": {}, "body_is_json": False,
                      "rel_path": "explicit_script_read", "line": 0, "city_id": cid, "city_name": cn, "province": pv, "detail_api_hint": None})

    # Explicit km leadmailbox bootstrap
    specs.append({"family": "km_leadmailbox_explicit", "method": "GET", "list_url": "https://www.km.gov.cn/leadmailbox/front/api/config",
                  "body_template": {"appkey": "e58a4b5c-378b-4110-ad1c-06826fd4fdf1"}, "body_is_json": False,
                  "rel_path": "普通省会/昆明/crawl_kunming 来信选登.py", "line": 43, "city_id": CITY_BY_NAME["昆明"][0], "city_name": "昆明市", "province": "云南省",
                  "detail_api_hint": None})

    # 南京 standard 443 (no :32767 insecure TLS) per year 2026..2021
    for yr in range(2026, 2020, -1):
        specs.append({"family": "nanjing_443", "method": "GET", "list_url": f"https://szxx.nanjing.gov.cn/prod-api/wsxf/algk/listPage",
                      "body_template": {"year": yr, "pageNum": "{PAGE}", "pageSize": 100}, "body_is_json": False,
                      "rel_path": "explicit_nanjing_443_from_南京市.py", "line": 117, "city_id": "320100", "city_name": "南京市", "province": "江苏省",
                      "detail_api_hint": None, "fixed_year": yr})

    # Clean obvious nulls in numeric pageSize / page size fields: leave null only if unknown and handler supplies default
    OUT.write_text(json.dumps(specs, ensure_ascii=False, indent=1), encoding="utf-8")
    cnt = Counter(s["family"] for s in specs)
    print("Total specs:", len(specs), dict(cnt))
    mapped_city = sum(1 for s in specs if s["city_name"])
    print("With city_name:", mapped_city, "/", len(specs))
    for fam in ("igi", "frontmail", "jpaas"):
        print(f"== {fam} ==")
        for s in [x for x in specs if x["family"] == fam]:
            print("  ", s["city_name"], s["city_id"], s["method"], s["list_url"][:80], json.dumps(s["body_template"], ensure_ascii=False)[:180])


if __name__ == "__main__":
    main()
