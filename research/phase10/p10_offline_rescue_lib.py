"""Offline-only rescue analysis library for Phase 10 433-candidate re-study.

ZERO network I/O: never imports requests / urllib.request / http.client and never opens sockets.
All parser tests call the real p92_message_collector / p95_message_adapters functions on cached bytes.
"""
from __future__ import annotations

import hashlib
import json
import os
import re
import sys
import time
import urllib.parse
import urllib.robotparser
from pathlib import Path
from typing import Any

for _p in (
    "/home/ubuntu/rads_phase90_code_v2/data-pipeline/src",
    "/root/autodl-tmp/p93_persistent/home_ubuntu/rads_phase90_code_v2/data-pipeline/src",
    "/ssd/rads_phase92_code",
    "/root/autodl-tmp/p93_persistent/ssd/rads_phase92_code",
    "/ssd/rads_phase91/deep_code",
):
    if os.path.isdir(_p) and _p not in sys.path:
        sys.path.insert(0, _p)

if not os.path.isfile(os.environ.get("NATIONAL_PRIVACY_RULES") or ""):
    for _pr in (
        "/root/autodl-tmp/p93_persistent/ssd/rads_phase92_code/configs/privacy_rules.yaml",
        "/ssd/rads_phase92_code/configs/privacy_rules.yaml",
    ):
        if os.path.isfile(_pr):
            os.environ["NATIONAL_PRIVACY_RULES"] = _pr
            break

import lxml.html  # noqa: E402
import p92_message_collector as M  # noqa: E402
import p95_message_adapters as PA  # noqa: E402
import p95_source_expansion as SX  # noqa: E402
from collection.phase9 import hashes as HS  # noqa: E402
from collection.phase9 import privacy_guard as PG  # noqa: E402
from collection.phase9.hashes import HistoricalHashIndex  # noqa: E402
from national_agent.pipeline.normalization import normalize_link, is_stable_link  # noqa: E402

UA_NATIVE = "RADS-Research-OfficialStatsCollector/9.1 (academic research; single serial worker; >=12.5s global spacing)"
NAV_TITLES = PA.NAV_TITLES
URL_KEYS = list(PA.URL_KEYS)

PII_DROP_COMMON = [
    "linkmanName", "linkmanPhone", "linkPhone", "linkMan", "userName", "phone", "mobile", "telNum", "tel",
    "email", "ip", "ipPlace", "idcard", "idCard", "idNumber", "cardNo", "fromName", "fromPhone",
    "mobilePhone", "telephone", "contactPhone", "contactName", "lxr", "lxdh", "sjhm", "sfzh",
    "nickName", "nickname", "realName", "callerPhone", "callerName", "userMobile", "userTel",
    "fromMobile", "fromTel", "manMobile", "manPhone", "manName", "proposerName", "proposerPhone",
]

PREFERRED_BODY_KEYS = [
    "content", "askContent", "messageBoardContent", "letterContent", "orderContent", "body", "mailContent",
    "msgContent", "contentText", "questionContent", "HTMLCONTENT", "CONTENT", "xxnr", "blnr", "nr", "NR",
    "wtnr", "callerContent", "question", "contentHtml", "msgContent", "xjnr", "tsnr", "zxnr", "lyContent",
    "appContent", "consultContent", "issueContent", "reqContent", "leaveContent", "txtContent", "mainContent",
    "messageContent", "Content", "pubContent", "summary",
]
PREFERRED_DATE_KEYS = [
    "submittime", "submitTime", "SUBMITTIME", "createTime", "createtime", "createDate", "create_date",
    "tjsj", "addDate", "addTime", "addtime", "add_time", "postDate", "post_date", "postDateStr",
    "publishTime", "publishDate", "inputtime", "inputTime", "inputdate", "input_date", "writeDate", "writeTime",
    "sendTime", "sendDate", "lysj", "xfrq", "registerDate", "registrationTime", "sqrq", "applyDate",
    "recordDate", "date", "time", "timeStr", "sysTime", "fssj", "cjsj",
]
REPLY_DATE_KEY_HINTS = ("reply", "answer", "finish", "complete", "hfsj", "bjsj", "dfsj", "dealtime", "handletime", "replied", "blsj", "shsj", "jssj", "wcsj", "endtime")
BAD_DATE_KEY_SUBSTR = tuple(REPLY_DATE_KEY_HINTS) + ("expiry", "expire", "deadline")

WAF_CHECK_RE = re.compile(
    r"(安全验证|滑块验证|访问过于频繁|可疑的攻击行为|Jiasule|X-Via-JSL|challenge-platform|创宇盾|yunaq|当前访问疑似|请输入验证码|图形验证码|请先登录|登录后查看|Access Denied|Request blocked)",
    re.I,
)
NAV_URL_EXCLUDE = re.compile(
    r"(?:javascript:|mailto:|tel:|/sso/|/login|/register|/regist|/search|/wza/|/znwd/|/irs-c-web/|/sso\.gov|/bmfw/|/bsfw/?$)",
    re.I,
)
INDEX_URL_RE = re.compile(r"(?:/index(?:_\d+)?\.s?html?|/col/[^/]+/index\.html?|\.gov\.cn/?$)", re.I)

DATE_RE_HTML = re.compile(r"20\d{2}\s*[-/.年]\s*\d{1,2}\s*[-/.月]\s*\d{1,2}")

# Common extra Chinese labels on detail pages (label -> field), merged with LABEL_ALIASES defaults.
EXTRA_LABEL_CANDIDATES = {
    "body": [
        "诉求内容", "信件正文", "问政内容", "留言正文", "网民留言", "市民留言", "群众留言", "群众诉求", "反映问题", "反映情况",
        "问题描述", "问题详情", "问题反映", "详细内容", "详情内容", "具体内容", "内容详情", "内容描述", "办件内容", "工单内容",
        "投诉内容", "建议内容", "建议意见", "意见建议", "意见", "信件详情", "留言详情", "诉求详情", "咨询详情", "信件内容摘要",
        "内容摘要", "摘要", "正文内容", "原始诉求", "事项描述", "情况描述", "情况反映", "标题及内容", "提问内容", "互动内容",
        "公开内容", "办理内容", "信件正文内容", "内容", "正文", "留言内容", "来信内容", "信件内容", "咨询内容", "诉求内容",
    ],
    "reply": [
        "答复内容", "回复内容", "办理情况", "办理结果", "处理结果", "处理情况", "答复情况", "回复情况", "答复意见", "回复意见",
        "处理意见", "办结意见", "官方回复", "官方答复", "部门回复", "部门答复", "承办单位回复", "回复正文", "答复正文",
        "反馈结果", "反馈内容", "处理结果反馈", "回复详情", "答复详情", "结果反馈", "公开回复", "公开答复",
    ],
    "post_date": [
        "来信日期", "留言日期", "提交日期", "发表日期", "写信日期", "投诉日期", "咨询日期", "建议日期", "登记日期", "发布日期",
        "公开日期", "发文日期", "成文日期", "提交时间", "来信时间", "留言时间", "反映时间", "发表时间", "发布时间", "公开时间",
        "日期", "时间", "信件日期", "留言日期", "办件日期", "受理日期", "收件日期", "写信时间", "登记时间",
    ],
    "reply_date": [
        "答复时间", "回复时间", "办结时间", "处理时间", "办理时间", "答复日期", "回复日期", "办结日期", "处理日期", "回复日期",
        "反馈时间", "反馈日期", "公开答复时间",
    ],
    "dept": [
        "回复部门", "答复部门", "回复单位", "答复单位", "办理部门", "办理单位", "承办单位", "责任单位", "责任部门", "处理部门",
        "处理单位", "主办部门", "主办単位", "公开单位", "发布单位", "来信办理单位", "承办单位名称",
    ],
}
REMOVE_DUPLICATE_NOTE = True


def get_tools() -> dict[str, Any]:
    hi = HistoricalHashIndex(Path("/ssd/rads_phase90/reference/historical_index_v2"))
    return {"M": M, "SX": SX, "PA": PA, "PG": PG, "HS": HS, "hi": hi, "lh": lxml.html}


def canonicalize(u: str) -> str:
    try:
        u = urllib.parse.urldefrag(str(u or "").strip())[0]
        p = urllib.parse.urlsplit(u)
        if not p.hostname:
            return u
        scheme = (p.scheme or "http").lower()
        host = p.hostname.lower()
        port = p.port
        netloc = host if (port is None or (scheme == "https" and port == 443) or (scheme == "http" and port == 80)) else f"{host}:{port}"
        path = p.path or "/"
        return urllib.parse.urlunsplit((scheme, netloc, path, p.query, ""))
    except Exception:
        return str(u or "")


def robots_precheck_offline(robots_map: dict, url: str, now: float | None = None) -> tuple[bool, str]:
    now = now if now is not None else time.time()
    try:
        p = urllib.parse.urlparse(url)
    except Exception:
        return False, "bad_url"
    scheme = p.scheme or "http"
    host = p.hostname or ""
    if host.endswith(".gov.cn") is False or "people.com.cn" in host or "liuyan" in host:
        return False, "policy_host"
    row = robots_map.get(f"{scheme}://{host}")
    if not row:
        # No cached robots: native collector will fetch robots fail-closed; allow queue candidate precheck only
        # unless host had known block (checked separately via host_block).
        return True, "no_cached_robots_native_fail_closed"
    age = now - float(row.get("fetched_epoch") or 0)
    pol = row.get("policy") or ""
    if pol in ("fail_closed_robots_html_waf", "disallow_host_blocked", "fail_closed_unreachable"):
        if age < 86400 * 7:
            return False, f"robots_policy_stop:{pol}"
        return False, f"robots_policy_stale_stop:{pol}"
    if pol == "allow_all_not_found":
        return True, "robots_404"
    if pol == "parse_rules":
        rp = urllib.robotparser.RobotFileParser()
        rp.parse((row.get("rules_text") or "").splitlines())
        ok = bool(rp.can_fetch(UA_NATIVE, canonicalize(url)))
        return ok, "robots_rules_allow" if ok else "robots_rules_disallow"
    return False, f"robots_unknown_policy:{pol}"


def base_identity(detail_url: str, cd_hex: str) -> tuple[str, str, str, str]:
    if detail_url and detail_url.startswith("http"):
        try:
            link_n = normalize_link(detail_url)
            if link_n and is_stable_link(link_n) and "__p92q=" not in link_n:
                ik = hashlib.sha256(("link|" + link_n).encode("utf-8")).hexdigest()
                return ik, "original_link", "rec_" + hashlib.sha256(("record|" + ik).encode()).hexdigest()[:32], "msg_" + hashlib.sha256(("message|" + ik).encode()).hexdigest()[:32]
        except Exception:
            pass
    ik = hashlib.sha256(("content_date|" + cd_hex).encode("utf-8")).hexdigest()
    return ik, "content_date_sha256", "rec_" + hashlib.sha256(("record|" + ik).encode()).hexdigest()[:32], "msg_" + hashlib.sha256(("message|" + ik).encode()).hexdigest()[:32]


def valid_year_date(v) -> str:
    d = M.parse_date_iso(v) or ""
    if d and 2018 <= int(d[:4]) <= 2026:
        return d
    return ""


def eval_candidate_items(items: list[dict], sk: str, tools: dict, con_ro, cap: int = 50) -> dict:
    M_ = tools["M"]
    hs = tools["HS"]
    pg = tools["PG"]
    hi = tools["hi"]
    uniq = {}
    n_body_ge4 = 0
    valid_bd = 0
    y2026_bd = 0
    n_post_date_valid = 0
    for it in items:
        if not isinstance(it, dict):
            continue
        body_c = M_.clean_html_text(it.get("body"))
        pd_s = valid_year_date(it.get("post_date"))
        title_c = M_.clean_html_text(it.get("title"))
        if body_c and len(body_c) >= 4:
            n_body_ge4 += 1
        if pd_s:
            n_post_date_valid += 1
        if len(body_c) >= 4 and pd_s:
            valid_bd += 1
            if pd_s.startswith("2026"):
                y2026_bd += 1
        if not (len(body_c) >= 4 and pd_s):
            continue
        du = str(it.get("detail_url") or "").strip()
        cd_hex = hs.content_date_hash_v2(title_c, body_c, pd_s)
        rd_s = M_.parse_date_iso(it.get("reply_date"))
        ch_hex = hs.content_hash_phase1(title=title_c, body=body_c, reply_body=M_.clean_html_text(it.get("reply")), department_raw=M_.clean_html_text(it.get("dept")) or None, message_date=pd_s, reply_date=rd_s, raw_category=M_.clean_html_text(it.get("category")))
        ik, ikt, rid, _mid = base_identity(du, cd_hex)
        if rid not in uniq:
            uniq[rid] = (cd_hex, ch_hex, body_c, title_c, reply_c_clean(it), dept_c_clean(it), du, pd_s, M_.clean_html_text(it.get("category")))
        if len(uniq) >= cap:
            break
    rids = list(uniq.keys())
    if not rids:
        return {
            "n_items": len(items), "body_ge4_items": n_body_ge4, "post_date_items": n_post_date_valid,
            "valid_bd": valid_bd, "y2026_bd": y2026_bd, "distinct_rid": 0,
            "pred_new_clean_nonhist": 0, "pred_hist_dup": 0, "pred_pii_quar": 0, "pred_sx_clean_for_sk": 0,
        }
    cd_list = [uniq[r][0] for r in rids]
    ch_list = [uniq[r][1] for r in rids]
    try:
        hist_cd = hi.contains_content_date(cd_list).tolist()
        hist_ch = hi.contains_content_hash(ch_list).tolist()
    except Exception:
        hist_cd = [False] * len(rids)
        hist_ch = [False] * len(rids)
    ex_rid = {}
    ex_url = {}
    try:
        for i in range(0, len(rids), 200):
            chunk = rids[i:i + 200]
            ph = ",".join("?" * len(chunk))
            for rr in con_ro.execute(f"SELECT record_id, msg_source_key FROM msg_records WHERE record_id IN ({ph})", chunk).fetchall():
                ex_rid[rr[0]] = rr[1]
        dus = [uniq[r][6] for r in rids if uniq[r][6]]
        for i in range(0, len(dus), 200):
            chunk = dus[i:i + 200]
            ph = ",".join("?" * len(chunk))
            for du0, sk0 in con_ro.execute(f"SELECT detail_url, msg_source_key FROM msg_records WHERE detail_url IN ({ph}) AND detail_url != ''", chunk).fetchall():
                ex_url.setdefault(du0, sk0)
    except Exception:
        pass

    pred_new = 0
    pred_hist = 0
    pred_pii = 0
    for idx, r in enumerate(rids):
        cd_hex, ch_hex, body_c, title_c, rep_c, dep_c, du, pd_s, cat_c = uniq[r]
        if hist_cd[idx] or hist_ch[idx]:
            pred_hist += 1
            continue
        t_m, ti = pg.redact_and_check(title_c)
        b_m, bi = pg.redact_and_check(body_c)
        r_m, ri = pg.redact_and_check(rep_c or "")
        d_m, di = pg.redact_and_check(dep_c or "")
        if not (ti["pass"] and bi["pass"] and ri["pass"] and di["pass"]):
            pred_pii += 1
            continue
        # Brand-new canonical row insertable under this source_key
        if r not in ex_rid and (not du or du not in ex_url):
            pred_new += 1
    baseline_sk_clean = 0
    try:
        baseline_sk_clean = int(con_ro.execute(
            "SELECT COUNT(*) FROM msg_records WHERE msg_source_key=? AND in_clean_candidates=1 AND in_historical=0 AND post_date IS NOT NULL AND post_date!='' AND length(COALESCE(json_extract(masked_json,'$.content_masked'),'')) >= 4",
            (sk,),
        ).fetchone()[0])
    except Exception:
        pass
    return {
        "n_items": len(items), "body_ge4_items": n_body_ge4, "post_date_items": n_post_date_valid,
        "valid_bd": valid_bd, "y2026_bd": y2026_bd, "distinct_rid": len(uniq),
        "pred_new_clean_nonhist": pred_new, "pred_hist_dup": pred_hist, "pred_pii_quar": pred_pii,
        "baseline_sk_clean": baseline_sk_clean, "pred_sx_clean_for_sk": baseline_sk_clean + pred_new,
    }


def reply_c_clean(it: dict) -> str:
    return M.clean_html_text(it.get("reply"))


def dept_c_clean(it: dict) -> str:
    return M.clean_html_text(it.get("dept"))


def safe_raw_drop_list(cfg: dict) -> list[str]:
    used = set()
    for fk in ("field_map", "detail_field_map"):
        fm = cfg.get(fk) or {}
        if isinstance(fm, dict):
            for v in fm.values():
                vals = v if isinstance(v, list) else ([v] if isinstance(v, str) else [])
                for one in vals:
                    s = str(one)
                    used.add(s)
                    used.add(s.split(".")[-1])
    for k in ("id_key",):
        v = cfg.get(k)
        if v:
            vals = v if isinstance(v, list) else [v]
            for one in vals:
                used.add(str(one).split(".")[-1])
    out = []
    for k in PII_DROP_COMMON:
        if k not in used and k not in out:
            out.append(k)
    return out


def request_sig(spec: dict) -> tuple:
    u = spec.get("req_url") or ""
    p = urllib.parse.urlparse(u)
    q = sorted(urllib.parse.parse_qsl(p.query, keep_blank_values=True))
    method = (spec.get("method") or "GET").upper()
    b = spec.get("body_form_str")
    b_norm = None
    if b:
        try:
            b_norm = json.dumps(json.loads(b), sort_keys=True, ensure_ascii=False)
        except Exception:
            b_norm = b
    path = p.path or "/"
    bj = 1 if spec.get("body_is_json") else 0
    return (method, path, tuple(q), b_norm, bj)


def build_spec_matches_ref(cfg_new: dict, ref_row: dict | None) -> bool:
    if not ref_row:
        return True
    try:
        s1 = M.build_list_task_spec(cfg_new, 1)
    except Exception:
        return False
    u_ref = ref_row.get("req_url") or ""
    if not u_ref:
        return False
    body_ref = ref_row.get("body_form")
    spec_ref = {"req_url": u_ref, "method": ref_row.get("method") or "GET", "body_form_str": body_ref, "body_is_json": ref_row.get("body_is_json") or 0}
    return request_sig(s1) == request_sig(spec_ref)


def iter_list_paths(payload, max_depth=6):
    found = {}
    def walk(node, path, depth):
        if depth > max_depth:
            return
        if isinstance(node, dict):
            for k, v in node.items():
                kp = f"{path}.{k}" if path else str(k)
                if str(k).lower() in ("children", "child", "childrens", "menu", "menus", "tree"):
                    continue
                if isinstance(v, list) and v and all(isinstance(x, dict) for x in v[:5]):
                    found[kp] = v
                elif isinstance(v, (dict, list)):
                    walk(v, kp, depth + 1)
        elif isinstance(node, list):
            for i, x in enumerate(node[:2]):
                if isinstance(x, (dict, list)):
                    walk(x, path, depth + 1)
    if isinstance(payload, (dict, list)):
        walk(payload, "", 0)
    out = [(p, r) for p, r in found.items() if p.split(".")[-1].lower() not in ("replys", "replylist", "replycontents", "replies", "replyvolist", "replylistmap", "wphandlelogs", "handlelogs", "replylistvo")]
    # Also root list
    if isinstance(payload, list) and payload and all(isinstance(x, dict) for x in payload[:5]):
        out.insert(0, ("", payload))
    return out


def collect_field_stats(rows: list[dict]) -> dict:
    sample = [r for r in rows[:25] if isinstance(r, dict)]
    keys = set()
    for r in sample:
        for k, v in r.items():
            if isinstance(v, dict):
                for kk, vv in v.items():
                    if isinstance(vv, (str, int, float)) and not isinstance(vv, bool):
                        keys.add(f"{k}.{kk}")
            elif not isinstance(v, (list, dict)):
                keys.add(str(k))
    stats = {}
    n = max(1, len(sample))
    for k in keys:
        vals = [PA._dig(r, k) for r in sample]
        nonnull = [v for v in vals if v is not None and str(v).strip() != ""]
        strs = [str(v).strip() for v in nonnull if isinstance(v, (str, int, float)) and not isinstance(v, bool)]
        if not strs:
            continue
        avg_len = sum(len(s) for s in strs) / len(strs)
        date_hits = sum(1 for s in strs if M.parse_date_iso(s)) / len(strs)
        url_hits = sum(1 for s in strs if s.lower().startswith(("http://", "https://", "/"))) / len(strs)
        distinct = len(set(strs)) / n
        stats[k] = {"avg_len": avg_len, "date_ratio": date_hits, "url_ratio": url_hits, "distinct_ratio": distinct, "nonnull_ratio": len(nonnull) / n, "sample": strs[:3]}
    return stats


def infer_json_field_maps(rows: list[dict], base_cfg: dict) -> list[dict]:
    st = collect_field_stats(rows)
    for k in list(st.keys()):
        parts = [p.lower() for p in k.split(".")[:-1]]
        if any(p in ("replys", "replylist", "replycontents", "replies", "replyvolist", "wphandlelogs", "handlelogs") for p in parts):
            st.pop(k, None)
    body_c = []
    for k, d in st.items():
        kl = k.lower().split(".")[-1]
        full_l = k.lower()
        if any(x in full_l for x in ("reply", "answer", "url", "href", "link", "time", "date", "phone", "tel", "name", "id", "code", "area", "type", "status", "count", "num")) and kl not in ("content", "contenttext", "body", "nr", "xxnr", "msgcontent"):
            # allow specific named body keys below anyway
            pass
        if kl in ("tel", "mobile", "phone", "email", "ip") or full_l.endswith(("phone", "mobile", "tel")):
            continue
        if d["url_ratio"] > 0.4 or d["date_ratio"] > 0.2 or d["avg_len"] < 5:
            continue
        # exclude explicit reply-ish keys
        if any(h in kl for h in ("reply", "answer", "hfnr", "dfnr", "replycontent", "replybody", "replay")):
            continue
        if any(h in kl for h in ("title", "subject", "topic", "bt", "dept", "unit", "org")) and d["avg_len"] < 25:
            continue
        score = 0.0
        if kl in [x.lower() for x in PREFERRED_BODY_KEYS]:
            score += 100 - [x.lower() for x in PREFERRED_BODY_KEYS].index(kl)
        score += min(d["avg_len"], 200) * 0.2 + d["nonnull_ratio"] * 20
        body_c.append((score, k))
    body_c.sort(key=lambda x: (-x[0], x[1]))
    body_keys = [k for _, k in body_c[:10]]

    # date keys (never reply dates)
    date_scored = []
    for k, d in st.items():
        kl = k.lower().split(".")[-1]
        full_l = k.lower()
        if any(h in full_l for h in BAD_DATE_KEY_SUBSTR):
            continue
        if d["date_ratio"] < 0.4:
            continue
        score = 0.0
        if kl in [x.lower() for x in PREFERRED_DATE_KEYS]:
            score += 200 - [x.lower() for x in PREFERRED_DATE_KEYS].index(kl)
        score += d["date_ratio"] * 50
        date_scored.append((score, k))
    date_scored.sort(key=lambda x: (-x[0], x[1]))
    date_keys = [k for _, k in date_scored[:8]]

    title_keys = []
    for tk in PA.DEFAULT_TITLE_KEYS:
        if tk in st and st[tk]["date_ratio"] < 0.2 and st[tk]["avg_len"] >= 3:
            if tk not in title_keys:
                title_keys.append(tk)
    for k, d in st.items():
        kl = k.lower().split(".")[-1]
        if k not in title_keys and d["avg_len"] >= 4 and 5 <= d["avg_len"] <= 120 and d["date_ratio"] < 0.2 and d["url_ratio"] < 0.2:
            if not any(h in kl for h in ("content", "body", "reply", "dept", "name", "phone", "id", "time", "date", "type", "area")):
                title_keys.append(k)
    title_keys = title_keys[:6]

    reply_keys = []
    for rk in PA.DEFAULT_REPLY_KEYS + ["replyContents", "dfnr", "gkdfnr", "pubDfContent", "replys", "replyVOList", "REPLYS", "replyList"]:
        if rk in st or any(rk in r for r in rows[:5]):
            if rk not in reply_keys:
                reply_keys.append(rk)
    for k, d in st.items():
        kl = k.lower().split(".")[-1]
        if k not in reply_keys and any(h in kl for h in ("reply", "answer", "dfnr", "replycontent", "hfcontent")) and d["date_ratio"] < 0.3 and d["avg_len"] >= 4 and d["url_ratio"] < 0.3:
            reply_keys.append(k)
    reply_keys = reply_keys[:6]

    # id key
    id_keys = []
    for ik in ("id", "ID", "mailId", "letterId", "infoId", "metadataId", "METADATAID", "uuid", "unid", "wpid", "instId", "handle_code", "mailNum", "docId", "serialNumber", "orderId", "caseId", "xfjbh", "lxid"):
        if ik in st and st[ik]["distinct_ratio"] >= 0.6 and st[ik]["url_ratio"] < 0.5:
            id_keys.append(ik)
    for k, d in st.items():
        if k not in id_keys and k.lower().split(".")[-1] in ("id", "mailid", "letterid", "infoid", "uuid", "docid") and d["distinct_ratio"] >= 0.6:
            id_keys.append(k)
    id_key = id_keys[0] if id_keys else None

    if not body_keys and not date_keys:
        return []

    combos = []
    # Primary list-fallback combos
    b_lists = []
    if body_keys:
        b_lists.append(body_keys[:5])
        for bk in body_keys[:3]:
            b_lists.append([bk] + [x for x in body_keys if x != bk][:3])
    else:
        b_lists.append([])
    d_lists = []
    if date_keys:
        d_lists.append(date_keys[:5])
        d_lists.append(date_keys[:2])
    else:
        d_lists.append([])

    seen = set()
    for bi, bl in enumerate(b_lists[:4]):
        for di, dl in enumerate(d_lists[:2]):
            fm = {
                "body": bl,
                "post_date": dl,
                "title": title_keys[:4],
                "reply": reply_keys[:4] if reply_keys else list(PA.DEFAULT_REPLY_KEYS[:6]),
            }
            if id_key:
                fm["external_id"] = [id_key] + [x for x in (id_keys[1:3] if id_keys else []) if x != id_key]
            sig = json.dumps(fm, sort_keys=True, ensure_ascii=False)
            if sig not in seen:
                seen.add(sig)
                combos.append(fm)
    return combos


def find_json_paths_for_rows(payload, cfg_rows_paths=None):
    found = dict(iter_list_paths(payload))
    ordered = []
    for rp in list(cfg_rows_paths or []) + [p for p, _ in sorted(found.items(), key=lambda kv: (-len(kv[1]), kv[0]))]:
        if rp in ordered:
            continue
        rows = PA._dig(payload, rp)
        if isinstance(rows, list) and rows and isinstance(rows[0], dict):
            ordered.append(rp)
        elif rp == "" and isinstance(payload, list) and payload and isinstance(payload[0], dict):
            ordered.append(rp)
    # score paths: prefer lists whose dicts have date-like or body-like keys
    def path_score(rp):
        rows = PA._dig(payload, rp) or []
        samp = [r for r in rows[:10] if isinstance(r, dict)]
        if not samp:
            return 0
        ds = collect_field_stats(samp)
        has_date = sum(1 for k, d in ds.items() if d["date_ratio"] >= 0.4 and not any(h in k.lower() for h in BAD_DATE_KEY_SUBSTR))
        has_body = sum(1 for k, d in ds.items() if d["avg_len"] >= 15 and d["date_ratio"] < 0.1 and d["url_ratio"] < 0.3)
        return has_date * 5 + has_body * 6 + min(len(rows), 50)
    ordered.sort(key=lambda rp: -path_score(rp))
    return ordered[:6]


def try_json_rescues(list_blobs: list[tuple[bytes, str]], sk: str, base_cfg: dict, tools: dict, con_ro, proven_same_host: list[dict], ref_qrow: dict | None) -> tuple[list[dict], dict]:
    """Returns (ranked accepted cfg entries, debug info)."""
    M_ = tools["M"]
    SX_ = tools["SX"]
    decoded = []
    for b, furl in list_blobs:
        try:
            obj = json.loads(M_.decode_body(b, ""))
            decoded.append((b, furl, obj))
        except Exception:
            continue
    if not decoded:
        return [], {"json_decodable": 0}
    # Choose primary blob with most rows
    decoded.sort(key=lambda t: -max([len(r) for _, r in iter_list_paths(t[2])] + [0]))
    b0, furl0, obj0 = decoded[0]
    path_cands = find_json_paths_for_rows(obj0, base_cfg.get("rows_paths"))

    # Template config preserving original request spec (critical: native page-1 probe gets same bytes)
    tpl_cfg = dict(base_cfg)
    tpl_cfg["list_url"] = base_cfg.get("list_url") or furl0
    tpl_cfg["family"] = "json_mapped"
    tpl_cfg.pop("page_url_template", None) if base_cfg.get("family") in ("html_mapped", "html_static_list") and not base_cfg.get("page_url_template") else None
    for k in ("link_regex", "exclude_link_regex", "row_xpath", "link_xpath", "link_xpath_in_row", "prefer_onclick", "link_onclick_regex", "use_html_mapped", "detail_id_map", "detail_xpath_map", "detail_meta_map", "total_pages_regex"):
        tpl_cfg.pop(k, None)
    tpl_cfg["skip_details"] = bool(base_cfg.get("skip_details", False))
    tpl_cfg["probe_isolate"] = True
    tpl_cfg["probe_detail_sample_max"] = 8

    raw_cfgs = []
    # Variant A: explicit inferred field maps on top 2 list paths
    for rp in path_cands[:2]:
        rows = PA._dig(obj0, rp) or []
        fms = infer_json_field_maps(rows, base_cfg)
        for fm in fms[:6]:
            c = dict(tpl_cfg)
            c["rows_paths"] = [rp]
            c["field_map"] = fm
            if fm.get("external_id"):
                c["id_key"] = fm["external_id"][0]
            # total pages path only if verified numeric in payload
            tp_path = find_total_pages_path(obj0, rp)
            if tp_path:
                c["total_pages_path"] = tp_path
            # Build safe raw_drop list
            c["raw_drop_keys_recursive"] = safe_raw_drop_list(c)
            c["raw_drop_required"] = True
            raw_cfgs.append(("json_mapped_inferred", c))

    # Variant B: same-host proven json_mapped field_map/rows_paths templates (request spec unchanged!)
    for pr in proven_same_host[:8]:
        pc = pr.get("cfg") or {}
        if pc.get("family") not in ("json_mapped", "jpaas", "frontmail", "igi", "wlwz_ajax", "nanjing_443"):
            continue
        if pr.get("status") == "BLOCKED_REFUSED":
            continue
        pfam = pc.get("family")
        c = dict(tpl_cfg)
        c["family"] = pfam
        # Keep body_template of base_cfg so request payload unchanged
        for key in ("rows_paths", "field_map", "total_pages_path", "page_size", "detail_root_paths", "detail_field_map"):
            if key in pc and pfam == "json_mapped":
                c[key] = json.loads(json.dumps(pc[key], ensure_ascii=False))
        if pfam == "json_mapped" and not c.get("field_map"):
            continue
        c["raw_drop_keys_recursive"] = safe_raw_drop_list(c)
        c["raw_drop_required"] = True
        raw_cfgs.append((f"same_host_proven_{pfam}", c))

    # Also test native non-mapped family parsers on JSON (only if request spec unchanged and parser output good)
    for pfam in ("frontmail", "igi", "jpaas", "wlwz_ajax", "nanjing_443"):
        c = dict(tpl_cfg)
        c["family"] = pfam
        c.pop("field_map", None)
        c.pop("rows_paths", None)
        if pfam == "igi":
            qd = dict(urllib.parse.parse_qsl(urllib.parse.urlparse(c.get("list_url") or "").query))
            sid = qd.get("siteId") or (c.get("body_template") or {}).get("siteId") or (c.get("body_template") or {}).get("siteID")
            if sid is not None:
                c["siteId_param"] = str(sid)
        c["raw_drop_keys_recursive"] = safe_raw_drop_list(c)
        c["raw_drop_required"] = True
        raw_cfgs.append((f"native_family_remap_{pfam}", c))

    results = []
    seen_sig = set()
    for kind, c in raw_cfgs:
        # Request spec invariant for page 1
        if not build_spec_matches_ref(c, ref_qrow):
            continue
        sig = (c.get("family"), json.dumps(c.get("rows_paths") or [], ensure_ascii=False), json.dumps(c.get("field_map") or {}, sort_keys=True, ensure_ascii=False))
        if sig in seen_sig:
            continue
        seen_sig.add(sig)
        # Sanitize equivalence check on primary cached raw (and require strict JSON utf-8 roundtrip)
        drop_keys = c.get("raw_drop_keys_recursive") or []
        b_san, ok_san = M_.strip_json_keys_recursive_bytes(b0, drop_keys, True)
        if not ok_san or not b_san:
            continue
        try:
            p_before = M_.parse_family_list(c["family"], b0, furl0, "application/json", c, 1)
            p_after = M_.parse_family_list(c["family"], b_san, furl0, "application/json", c, 1)
        except Exception:
            continue
        if p_after.get("outcome") != "items" or not (p_after.get("items") or []):
            continue
        # Verify non-PII fields identical before/after sanitize (body, title, post_date)
        ib = [(x.get("title"), x.get("body"), x.get("post_date")) for x in (p_before.get("items") or [])]
        ia = [(x.get("title"), x.get("body"), x.get("post_date")) for x in (p_after.get("items") or [])]
        san_equiv = (ib == ia)
        if not san_equiv:
            continue

        items = p_after.get("items") or []
        # Check identity distinctness / collapse
        ev = eval_candidate_items(items, sk, tools, con_ro)
        # If detail_url shared constant collapses identity and body inline, try dropping constant URL_KEYS from JSON
        dropped_url_key = None
        if ev["valid_bd"] >= 5 and ev["distinct_rid"] < min(5, ev["valid_bd"]):
            try:
                payload = json.loads(b_san.decode("utf-8"))
                rows = None
                for rp in c.get("rows_paths") or [""]:
                    cand = PA._dig(payload, rp)
                    if isinstance(cand, list) and cand and isinstance(cand[0], dict):
                        rows = cand
                        break
                if rows is None:
                    for rp, cand in iter_list_paths(payload):
                        rows = cand
                        break
                if rows:
                    for uk in URL_KEYS:
                        vals = [str(r.get(uk) or "") for r in rows[:20] if isinstance(r, dict)]
                        if vals and len(set(vals)) <= 2 and uk not in drop_keys:
                            c_try = dict(c)
                            c_try["raw_drop_keys_recursive"] = sorted(set(drop_keys) | {uk})
                            bs2, ok2 = M_.strip_json_keys_recursive_bytes(b0, c_try["raw_drop_keys_recursive"], True)
                            if ok2 and bs2:
                                p2 = M_.parse_family_list(c["family"], bs2, furl0, "application/json", c_try, 1)
                                ib2 = [(x.get("title"), x.get("body"), x.get("post_date")) for x in (p2.get("items") or [])]
                                if ib2 == ia:
                                    ev2 = eval_candidate_items(p2.get("items") or [], sk, tools, con_ro)
                                    if ev2["distinct_rid"] > ev["distinct_rid"]:
                                        c = c_try
                                        items = p2.get("items") or []
                                        ev = ev2
                                        dropped_url_key = uk
                                        break
            except Exception:
                pass

        # Require year-valid body+date count >=5 and identity not collapsed (distinct_rid >= min(5, valid_bd))
        if ev["valid_bd"] < 5:
            continue
        if ev["distinct_rid"] < min(5, ev["valid_bd"]):
            continue
        # Prefer sources where SX enrollment gate reachable: pred_sx_clean_for_sk>=3 OR non-inline detail-needed items
        # Check how many list items lack inline body (needing detail)
        n_list_body = sum(1 for x in items if len(M_.clean_html_text(x.get("body"))) >= 4)
        # Build detail spec count check on first items to know if detail probes will be enqueued
        det_specs_n = 0
        for it in items[:8]:
            try:
                ds = M_.build_detail_task_spec(c, it)
                if ds:
                    det_specs_n += 1
            except Exception:
                pass
        if ev["pred_sx_clean_for_sk"] < 3 and det_specs_n == 0:
            # Would never reach 3 clean rows natively (unless details needed and dspec exists)
            continue
        results.append({
            "kind": kind,
            "cfg": c,
            "offline_metrics": {**ev, "detail_specs_sampled": det_specs_n, "n_list_body": n_list_body, "sanitize_equiv": True, "dropped_shared_url_key": dropped_url_key},
        })

    results.sort(key=lambda r: (
        1 if r["offline_metrics"]["pred_new_clean_nonhist"] >= 3 else 0,
        min(r["offline_metrics"]["pred_sx_clean_for_sk"], 12),
        min(r["offline_metrics"]["valid_bd"], 30),
        r["offline_metrics"]["y2026_bd"],
    ), reverse=True)
    return results[:4], {"json_decodable": len(decoded), "list_paths": path_cands[:4]}


def find_total_pages_path(obj, rows_path):
    for p in PA.TOTAL_PAGES_PATHS:
        try:
            v = PA._dig(obj, p)
            if v is not None and str(v).strip().isdigit() and 1 <= int(v) <= 1000000:
                return p
        except Exception:
            pass
    return None


def safe_xpath_for(el) -> str | None:
    try:
        if not isinstance(el.tag, str):
            return None
        eid = el.get("id")
        if eid and re.fullmatch(r"[A-Za-z0-9_-]{1,60}", eid):
            return f"//*[@id='{eid}']"
        tag = el.tag.lower()
        cls = (el.get("class") or "").strip()
        if cls and len(cls) <= 60 and "'" not in cls and len(cls.split()) <= 3:
            # use contains class token for first class token
            tok = cls.split()[0]
            if re.fullmatch(r"[A-Za-z0-9_-]{2,40}", tok):
                return f"//{tag}[contains(concat(' ', normalize-space(@class), ' '), ' {tok} ')]"
    except Exception:
        pass
    return None


def discover_extra_detail_labels(doc) -> dict[str, str]:
    found = {}
    # Map normalized label -> field (only strong unambiguous labels)
    label_set = set()
    for t in doc.xpath("//th|//td|//dt|//span|//div|//p|//label"):
        try:
            if not isinstance(t.tag, str):
                continue
            txt = M.clean_html_text(t.text_content())
        except Exception:
            continue
        if not txt or len(txt) > 14:
            continue
        nl = re.sub(r"[\s\u3000：:]+", "", txt)
        if 2 <= len(nl) <= 12:
            label_set.add(nl)
    for fld, cands in EXTRA_LABEL_CANDIDATES.items():
        for lb in cands:
            nlb = re.sub(r"[\s：:]+", "", lb)
            if nlb in label_set:
                found[nlb] = fld
    return found


def find_detail_overlays(detail_samples: list[dict], list_items: list[dict], list_cfg: dict, tools: dict, con_ro, max_overlay_keep=3) -> list[dict]:
    """detail_samples: list of dicts {req_url, final_url, bytes, fb} (http 200 cached details)."""
    if not detail_samples:
        return []
    # Prefer samples matching list item URLs
    item_urls = set()
    for it in list_items[:40]:
        du = str(it.get("detail_url") or "").strip()
        if du:
            item_urls.add(canonicalize(du))
            item_urls.add(canonicalize(du).split("#")[0])
    matched, other_valid = [], []
    for ds in detail_samples:
        u1 = canonicalize(ds.get("req_url") or "")
        u2 = canonicalize(ds.get("final_url") or "")
        rec = dict(ds)
        if u1 in item_urls or u2 in item_urls:
            matched.append(rec)
        else:
            other_valid.append(rec)
    pool = (matched if len(matched) >= 2 else matched + other_valid)[:8]
    if not pool:
        return []

    fam = list_cfg.get("family") or "html_mapped"
    overlays = [({}, "default_labels")]

    # Candidate overlays discovered per sample then merged / voted
    label_votes: dict[str, dict[str, int]] = {}
    xpath_cands = {"body": [], "reply": [], "post_date": []}
    id_cands = {"body": []}

    for ds in pool[:5]:
        b = ds["bytes"]
        is_json = b.lstrip()[:1] in (b"{", b"[")
        if is_json:
            continue
        try:
            doc = lxml.html.fromstring(M.decode_body(b, ""))
        except Exception:
            continue
        dl = discover_extra_detail_labels(doc)
        for lbl, fld in dl.items():
            label_votes.setdefault(fld, {})
            label_votes[fld][lbl] = label_votes[fld].get(lbl, 0) + 1

        # body xpath candidates: elements with content-like id/class or large text container with low wrapper ratio
        scored_x = []
        for el in doc.xpath("//*"):
            if not isinstance(el.tag, str) or el.tag in ("script", "style", "a", "span", "nav", "header", "footer"):
                continue
            try:
                txt = M.clean_html_text(el.text_content())
            except Exception:
                continue
            L = len(txt)
            if L < 25 or L > 12000:
                continue
            # leaf-ish: children text sum much smaller than self text OR element is td/div with direct text
            ch_txt_sum = sum(len(M.clean_html_text(c.text_content())) for c in el if isinstance(getattr(c, "tag", None), str))
            if ch_txt_sum > L * 0.75 and el.tag != "td":
                continue
            eid = str(el.get("id") or "").lower()
            ecl = str(el.get("class") or "").lower()
            hint = sum(1 for t in ("content", "detail", "body", "nr", "xxnr", "wtnr", "ask", "txt", "article", "zoom", "letter", "mail", "neirong", "xinxiang", "con") if t in eid or t in ecl)
            xp = safe_xpath_for(el)
            if not xp:
                continue
            # Prefer elements that do NOT embed reply labels in first 40 chars when longer text is body
            nav_pen = 1 if re.search(r"首页.*政务公开.*(互动交流|新闻)", txt[:120]) else 0
            sc = hint * 40 + min(L, 600) * 0.1 - nav_pen * 500 - (L * 0.01 if ch_txt_sum > 0 else 0)
            scored_x.append((sc, xp, L))
        scored_x.sort(key=lambda x: -x[0])
        seen_xp = set()
        for sc, xp, L in scored_x:
            if xp in seen_xp or sc <= 0:
                continue
            seen_xp.add(xp)
            xpath_cands["body"].append(xp)
            if len(xpath_cands["body"]) > 18:
                break
        # post_date xpath candidates: elements with short text containing a date and label 时间/日期 nearby or id/class containing time/date
        for el in doc.xpath("//*"):
            if not isinstance(el.tag, str) or el.tag in ("script", "style"):
                continue
            txt = M.clean_html_text(el.text_content())
            if not txt or len(txt) > 80:
                continue
            if not DATE_RE_HTML.search(txt):
                continue
            elid = (str(el.get("id") or "") + " " + str(el.get("class") or "")).lower()
            if not any(t in elid for t in ("time", "date", "sj", "rq", "pub")):
                continue
            xp = safe_xpath_for(el)
            if xp:
                xpath_cands["post_date"].append(xp)

    merged_dl = {}
    for fld, d in label_votes.items():
        # keep labels appearing in >=2 samples OR top labels if few samples
        min_cnt = 2 if len(pool) >= 3 else 1
        labels_ok = [k for k, c in sorted(d.items(), key=lambda kv: -kv[1]) if c >= min_cnt][:10]
        if labels_ok:
            # detail_label_map is label->field
            for lb in labels_ok:
                # avoid mapping a label to two fields ambiguously
                if lb not in merged_dl:
                    merged_dl[lb] = fld

    if merged_dl:
        overlays.append(({"detail_label_map": merged_dl}, "extra_label_map"))

    # Test top body xpaths (combined with merged_dl or standalone) to find verified ones
    best_body_xps = []
    seen_bxp = set()
    for xp in xpath_cands["body"][:14]:
        if xp in seen_bxp:
            continue
        seen_bxp.add(xp)
        ov_test = dict({"detail_xpath_map": {"body": xp}})
        if merged_dl:
            ov_test["detail_label_map"] = merged_dl
        # Test extraction across pool (quick without hash eval)
        n_b = 0
        bodies = []
        n_bd = 0
        for ds in pool[:6]:
            fb_nt = {"post_date": ds.get("fb_pd") or None, "reply_date": None, "publish_date": None, "category": None, "external_id": ds.get("fb_ext") or ""}
            try:
                dd = M.parse_family_detail(fam, ds["bytes"], ds.get("final_url") or "", "application/json" if ds["bytes"].lstrip()[:1] in (b"{", b"[") else "text/html", {**list_cfg, **ov_test}, fb_nt)
            except Exception:
                continue
            bc = M.clean_html_text(dd.get("body"))
            pd = valid_year_date(dd.get("post_date"))
            if len(bc) >= 4:
                n_b += 1
                bodies.append(bc)
            if len(bc) >= 4 and pd:
                n_bd += 1
        if n_bd >= min(3, len(pool)) and len(set(bodies)) >= min(2, len(bodies)):
            best_body_xps.append((n_bd, xp))

    best_body_xps.sort(key=lambda x: -x[0])
    for n_bd, xp in best_body_xps[:3]:
        ov = {}
        if merged_dl:
            ov["detail_label_map"] = dict(merged_dl)
        ov["detail_xpath_map"] = {"body": xp}
        # If post_date missing on details, try adding post_date xpath from pool
        # (tested in full eval below, only add if improves)
        overlays.append((ov, f"xpath_body:{xp}"))
        for pxp in list(dict.fromkeys(xpath_cands["post_date"]))[:5]:
            ov2 = dict(ov)
            ov2["detail_xpath_map"] = {"body": xp, "post_date": pxp}
            overlays.append((ov2, f"xpath_body:{xp}+pd:{pxp}"))

    # Full offline evaluation of overlays: build simulated detail items for matched/sampled details
    out = []
    seen_sig = set()
    for ov, label in overlays:
        sig = json.dumps(ov, sort_keys=True, ensure_ascii=False)
        if sig in seen_sig:
            continue
        seen_sig.add(sig)
        sim_items = []
        ok_details = 0
        tested_n = 0
        for ds in pool[:8]:
            b = ds["bytes"]
            is_j = b.lstrip()[:1] in (b"{", b"[")
            ct = "application/json" if is_j else "text/html"
            fb_nt = {"post_date": ds.get("fb_pd") or None, "reply_date": None, "publish_date": None, "category": None, "external_id": ds.get("fb_ext") or ""}
            try:
                dd = M.parse_family_detail(fam, b, ds.get("final_url") or "", ct, {**list_cfg, **ov}, fb_nt)
            except Exception:
                continue
            tested_n += 1
            du = ds.get("req_url") or ds.get("final_url") or ""
            if ds.get("detail_key_url"):
                du = ds["detail_key_url"]
            it = {
                "title": dd.get("title") or "", "body": dd.get("body") or "", "reply": dd.get("reply") or "",
                "dept": dd.get("dept") or "", "post_date": dd.get("post_date"), "reply_date": dd.get("reply_date"),
                "external_id": dd.get("external_id") or ds.get("fb_ext") or du, "detail_url": du, "category": dd.get("category") or "",
            }
            if len(M.clean_html_text(it["body"])) >= 4 and valid_year_date(it["post_date"]):
                ok_details += 1
            sim_items.append(it)
        blens = sorted(len(M.clean_html_text(x["body"])) for x in sim_items if len(M.clean_html_text(x["body"])) >= 4)
        if blens and blens[len(blens) // 2] < 18:
            continue
        eq_t = sum(1 for x in sim_items if x["body"] and M.clean_html_text(x["body"]) == M.clean_html_text(x["title"]))
        if ok_details > 0 and eq_t > max(0, ok_details // 4):
            continue
        # Only compute hash/PII metrics if >=3 valid details or pool small with >=2
        if ok_details < min(3, max(1, len(pool) // 2)) and ok_details < 3:
            continue
        ev = eval_candidate_items(sim_items, list_cfg.get("source_key") or "", tools, con_ro)
        out.append({
            "overlay": ov, "label": label, "ok_details": ok_details, "tested_details": tested_n,
            "matched_samples_used": len(matched), "sim_eval": ev,
        })
    out.sort(key=lambda x: (x["ok_details"], x["sim_eval"]["pred_new_clean_nonhist"], x["sim_eval"]["valid_bd"]), reverse=True)
    return out[:max_overlay_keep]


def same_root_gov_domain(u: str, base_url: str) -> bool:
    try:
        h1 = (urllib.parse.urlparse(u).hostname or "").lower()
        h2 = (urllib.parse.urlparse(base_url).hostname or "").lower()
    except Exception:
        return False
    if not h1.endswith(".gov.cn") or not h2.endswith(".gov.cn"):
        return False
    p1 = h1.split(".")
    p2 = h2.split(".")
    return len(p1) >= 3 and len(p2) >= 3 and p1[-3:] == p2[-3:]


def find_html_list_configs(html_b: bytes, final_url: str, base_cfg: dict, tools: dict) -> list[dict]:
    M_ = tools["M"]
    SX_ = tools["SX"]
    variants = []
    common_excl = r"(?:javascript:|mailto:|tel:|/sso/|/login|/regist|/register|/search|/wza/|/znwd/|/irs-c-web/|/index(?:_\d+)?\.s?html?(?:\?|$)|\.gov\.cn/?$)"
    link_regex_pool = [
        None,
        r"/t20\d{6}_\d+\.(?:shtml|html|htm)",
        r"/\d{4,}(?:[/?#]|$)",
        r"/[a-fA-F0-9]{20,}",
        r"(?:infoId|letterId|mailId|messageId|lxid|wfId|docId|id|bh)=[0-9a-zA-Z-]+",
        r"[?&][a-zA-Z_]*(?:id|Id|ID)=[0-9a-zA-Z-]{3,}",
        r"\d{7,}",
        r"\.(?:shtml|html|htm)(?:\?|$)",
    ]
    for cross in (False, True):
        for rx in ("//tr[.//a]", "//li[.//a]"):
            for lr in link_regex_pool:
                ex = {"row_xpath": rx, "exclude_link_regex": common_excl}
                if lr is not None:
                    ex["link_regex"] = lr
                if cross:
                    ex["allow_cross_host_links"] = True
                variants.append(("html_mapped", ex))
    # Also plain generic html_static_list (native generic anchor filter + row date)
    variants.append(("html_static_list", {}))
    variants.append(("html_static_list", {"use_html_mapped": False}))

    # Adaptive link_regex from most common dated link directory prefix
    try:
        txt = M_.decode_body(html_b, "")
        doc = lxml.html.fromstring(txt)
        dated_paths = []
        for a in doc.xpath("//a[@href]"):
            href = str(a.get("href") or "").strip()
            if not href or href.startswith(("javascript:", "#", "mailto:")):
                continue
            found_dt = False
            p_el = a
            for _ in range(5):
                p_el = p_el.getparent() if p_el is not None else None
                if p_el is None or not isinstance(p_el.tag, str):
                    break
                ptxt = M_.clean_html_text(p_el.text_content())
                if DATE_RE_HTML.search(ptxt or ""):
                    if p_el.tag in ("li", "tr") or len(ptxt) < 300 or found_dt:
                        found_dt = True
                        break
            if found_dt:
                u = urllib.parse.urljoin(final_url, href)
                pu = urllib.parse.urlparse(u)
                if pu.path and not INDEX_URL_RE.search(pu.path) and not NAV_URL_EXCLUDE.search(u):
                    dated_paths.append((pu.path, (pu.hostname or "").lower() != (urllib.parse.urlparse(final_url).hostname or "").lower()))
        if dated_paths:
            from collections import Counter
            dirs = Counter("/".join(p.split("/")[:3]) + "/" for p, _ in dated_paths if len(p.split("/")) >= 3)
            cross_any = any(c for _, c in dated_paths)
            for pref, cnt in dirs.most_common(2):
                if cnt >= 4 and pref.count("/") >= 3 and len(pref) >= 5:
                    for rx in ("//tr[.//a]", "//li[.//a]"):
                        ex = {"row_xpath": rx, "link_regex": re.escape(pref) + r".*(?:\.s?html?|/|id=|\d{4,})", "exclude_link_regex": common_excl}
                        if cross_any:
                            ex["allow_cross_host_links"] = True
                        variants.insert(0, ("html_mapped", ex))
    except Exception:
        pass

    out = []
    seen = set()
    for fam, extra in variants:
        c = dict(base_cfg)
        c["family"] = fam
        if fam == "html_mapped":
            c.pop("use_html_mapped", None)
        else:
            if extra.get("use_html_mapped"):
                c["use_html_mapped"] = True
            else:
                c.pop("use_html_mapped", None)
        for k in ("link_regex", "exclude_link_regex", "row_xpath", "link_xpath", "link_xpath_in_row", "allow_cross_host_links"):
            c.pop(k, None)
        c.update(extra)
        if base_cfg.get("page_url_template") and fam in ("html_mapped", "html_static_list"):
            c["page_url_template"] = base_cfg["page_url_template"]
        c["probe_isolate"] = True
        c["probe_detail_sample_max"] = 8
        c["skip_details"] = False
        try:
            p = M_.parse_family_list(fam, html_b, final_url, "text/html", c, 1)
        except Exception:
            continue
        items = p.get("items") or []
        if len(items) < 5:
            continue
        good_items = []
        for it in items:
            du = str(it.get("detail_url") or "").strip()
            ok_u, _ = SX_.policy_url_allowed(du)
            if not ok_u:
                continue
            if c.get("allow_cross_host_links") and not same_root_gov_domain(du, final_url):
                continue
            if du == final_url or du.rstrip("/") == final_url.rstrip("/"):
                continue
            if NAV_URL_EXCLUDE.search(du):
                continue
            good_items.append(it)
        if len(good_items) < 5:
            continue
        du_set = {str(x.get("detail_url") or "") for x in good_items}
        if len(du_set) < min(5, len(good_items)):
            continue
        ds_valid = [valid_year_date(x.get("post_date")) for x in good_items]
        n_dated = sum(1 for x in ds_valid if x)
        n_2026 = sum(1 for x in ds_valid if x.startswith("2026"))
        n_index_like = sum(1 for x in good_items if INDEX_URL_RE.search(str(x.get("detail_url") or "")))
        if n_index_like > len(good_items) * 0.4:
            continue
        sig = json.dumps({k: c.get(k) for k in ("family", "use_html_mapped", "row_xpath", "link_regex", "allow_cross_host_links")}, sort_keys=True)
        if sig in seen:
            continue
        seen.add(sig)
        out.append({
            "cfg": c,
            "filtered_items": items,
            "list_stats": {"n_raw_items": len(items), "n_items": len(good_items), "n_dated": n_dated, "n_2026": n_2026, "distinct_urls": len(du_set), "n_index_like": n_index_like, "has_next": p.get("has_next"), "info": p.get("info")},
        })
    out.sort(key=lambda r: (
        1 if r["list_stats"]["n_dated"] >= 8 else 0,
        min(r["list_stats"]["n_dated"], 30),
        min(r["list_stats"]["n_2026"], 30),
        min(r["list_stats"]["distinct_urls"], 30),
        -r["list_stats"]["n_index_like"],
    ), reverse=True)
    return out[:8]


def classify_root_cause(row: dict, cfg: dict, lq_rows: list[dict], detail_q_rows: list[dict], html_b: bytes | None, json_obj, furl: str) -> tuple[str, dict]:
    info = {}
    src_st = row.get("src_status") or ""
    enote = row.get("evaluation_note") or ""
    cst = row.get("cand_status") or ""
    if src_st.startswith("BLOCKED") or "robots_disallow" in (row.get("src_last_note") or "") or "waf" in enote.lower():
        return "CAPTCHA_OR_LOGIN_OR_WAF", info
    if html_b is not None:
        try:
            txt = M.decode_body(html_b, "")
        except Exception:
            txt = ""
        if WAF_CHECK_RE.search(txt[:25000]):
            return "CAPTCHA_OR_LOGIN_OR_WAF", info
    # HTTP 404 / parser mismatch checks when no good 200 list
    if html_b is None and json_obj is None:
        # no 200 cached list raw
        if "repeat_page" in enote.lower() or re.search(r'"repeat_page":\s*true', enote):
            return "PAGINATION_WRONG", info
        if "HTTP_404" in enote or "http=404" in enote or "HTTP_400" in enote:
            u_l = cfg.get("list_url") or ""
            if "{PAGE}" in u_l or re.search(r"[?&](p|page|pageNo|pageNum|currPage|pageIndex)=", u_l):
                return "PAGINATION_WRONG", info
            return "TRULY_EMPTY_OR_NO_ITEMS", {"no_200_raw": True}
        return "TRULY_EMPTY_OR_NO_ITEMS", {"no_200_raw": True}

    old_fam = cfg.get("family") or ""
    # Run old parser on cached 200 list to see what old cfg extracted
    old_n, old_dated, old_body, old_parsed_urls = 0, 0, 0, []
    try:
        ct_old = "application/json" if json_obj is not None else "text/html"
        po = M.parse_family_list(old_fam, html_b if html_b is not None else json.dumps(json_obj, ensure_ascii=False).encode("utf-8"), furl, ct_old, cfg, 1)
        oi = po.get("items") or []
        old_n = len(oi)
        for it in oi:
            if valid_year_date(it.get("post_date")):
                old_dated += 1
            if len(M.clean_html_text(it.get("body"))) >= 4:
                old_body += 1
            if it.get("detail_url"):
                old_parsed_urls.append(str(it["detail_url"]))
    except Exception:
        pass
    info.update({"old_items": old_n, "old_dated": old_dated, "old_body": old_body})

    # Check pagination wrong: repeat_page or wrong page param and page>1 rows all same ids_digest / 404 on deep page
    if "repeat_page" in enote.lower() or '"repeat_page": true' in enote.lower():
        return "PAGINATION_WRONG", info
    if "PARSER_MISMATCH" in enote and html_b is None:
        return "PAGINATION_WRONG", info

    if json_obj is not None:
        # Raw JSON has items? find largest list of dicts
        paths = iter_list_paths(json_obj)
        best_rows = max([r for _, r in paths] + [[]], key=len)
        if not best_rows:
            return "TRULY_EMPTY_OR_NO_ITEMS", {**info, "json_lists": len(paths)}
        st = collect_field_stats(best_rows)
        has_raw_body = any(d["avg_len"] >= 6 and d["date_ratio"] < 0.2 for k, d in st.items())
        has_raw_date = any(d["date_ratio"] >= 0.4 and not any(h in k.lower() for h in BAD_DATE_KEY_SUBSTR) for k, d in st.items())
        # If old config family was html_mapped on JSON endpoint -> family/parser mismatch manifesting as no body/date
        if old_dated < 3 and has_raw_date and has_raw_body:
            return "DATE_FIELD_UNPARSED", {**info, "raw_list_path_candidates": len(paths), "old_family_on_json": old_fam}
        if has_raw_body and not has_raw_date:
            return "DATE_FIELD_UNPARSED", info
        if has_raw_date and has_raw_body and old_body < 5:
            return "BODY_FIELD_UNPARSED", {**info, "old_family_on_json": old_fam}
        if old_dated >= 5 and old_body >= 5:
            # Items parsed on page1 but probe got historical/no net clean
            return "CROSS_YEAR_ONLY_PAGE1", {**info, "json_page1_dated": old_dated}
        return "BODY_FIELD_UNPARSED", {**info, "raw_list_path_candidates": len(paths)}

    # HTML raw present
    try:
        txt = M.decode_body(html_b, "")
        doc = lxml.html.fromstring(txt)
        tr_a = len(doc.xpath("//tr[.//a]"))
        li_a = len(doc.xpath("//li[.//a]"))
        n_scripts = len(doc.xpath("//script"))
        n_ext_scripts = len(doc.xpath("//script[@src]"))
        # Count anchors with nearby date and plausible non-nav href
        dated_anchors = 0
        dated_2026 = 0
        all_dmax = ""
        for a in doc.xpath("//a[@href]"):
            href = str(a.get("href") or "").strip()
            if not href or href.startswith(("javascript:", "#", "mailto:", "tel:")):
                continue
            p_el = a
            for _ in range(3):
                p_el = p_el.getparent() if p_el is not None else None
                if p_el is not None and p_el.tag in ("li", "tr", "div"):
                    break
            ptxt = M.clean_html_text(p_el.text_content()) if p_el is not None else ""
            m_d = DATE_RE_HTML.search(ptxt or "")
            if m_d:
                du = urllib.parse.urljoin(furl, href)
                if INDEX_URL_RE.search(du) or NAV_URL_EXCLUDE.search(du):
                    continue
                pd = M.parse_date_iso(m_d.group(0)) or ""
                if pd:
                    dated_anchors += 1
                    if pd.startswith("2026"):
                        dated_2026 += 1
                    if pd > all_dmax:
                        all_dmax = pd
        info.update({"bytes": len(html_b), "tr_a": tr_a, "li_a": li_a, "n_scripts": n_scripts, "n_ext_scripts": n_ext_scripts, "dated_anchors": dated_anchors, "dated_2026": dated_2026, "max_date": all_dmax})
        if dated_anchors < 5:
            # JS shell criteria: small html or very few list rows and scripts present or SPA hash route
            is_spa = "#/" in (cfg.get("list_url") or "") or len(html_b) < 5000 or n_ext_scripts >= 3 or n_scripts >= 4
            if is_spa and (len(html_b) < 120000) and (tr_a + li_a < 30 or dated_anchors == 0):
                return "JS_SHELL_EMPTY_HTML", info
            return "TRULY_EMPTY_OR_NO_ITEMS", info
        # Has dated anchors on cached HTML
        if old_dated < 3:
            # Old config grabbed nav links without dates / wrong rows -> date field / link selection unparsed
            return "DATE_FIELD_UNPARSED", info
        if old_body < 4:
            # Old items had dates but body missing; detail probe failed to supply body -> body unparsed or cross-year
            if cst == "VERIFIED_PAGE_OK_BUT_HISTORICAL_OR_NO_NET_CLEAN" or (all_dmax and all_dmax < "2026-01-01" and dated_2026 == 0):
                return "CROSS_YEAR_ONLY_PAGE1", info
            return "BODY_FIELD_UNPARSED", info
        return "CROSS_YEAR_ONLY_PAGE1", info
    except Exception:
        return "TRULY_EMPTY_OR_NO_ITEMS", info
