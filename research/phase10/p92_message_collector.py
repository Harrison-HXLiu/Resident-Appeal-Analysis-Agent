"""Phase 9.2 online public resident-message extension for the single lab global collector.

All HTTP goes exclusively through GlobalCollector.get_with_redirects (same flock, >=12.5s global wire
spacing, max_retries=0, no auto redirects, robots fail-closed, host_block, http_audit).
Module itself performs ZERO network I/O directly.

Data hygiene:
- Unredacted strings live only in RAM for hashing and redaction, never written to disk/SQLite/JSON.
- Identity uses stable detail link when valid, else content_date sha256.
- Dedupe against historical_index_v2 (content_date_hash_v2 + content_hash_phase1 + identity) AND within
  msg_records by content_date_hash, detail_url, and norm_body_hash (+-7 days cross-source).
- Residual PII after Phase2 v0.2.2 redaction -> in_clean_candidates=0 quarantine (masked text only).
- Every output row: classification_status='PENDING_ANNOTATION', statistics_eligible=False.
- Refused sources (401/403/412/429, WAF/captcha page, login JSON, robots disallow on list) are persistently
  marked BLOCKED_REFUSED; all their PENDING queue rows cancelled; never re-enqueued or re-probed.
"""
from __future__ import annotations

import ast
import datetime as dt
import hashlib
import html as html_mod
import json
import os
import re
import sqlite3
import time
import urllib.parse
import urllib.robotparser
from pathlib import Path
from typing import Any, Callable

import lxml.html

SCHEMA_VERSION = "rads-phase9-standard-message-1.0.0"
PRIORITY_LIST = 700.0  # band 140 (700..704); list and detail tasks share band for fair host round-robin
PRIORITY_PROBE = 1000.0  # probes run first once
MAX_PAGES_HARD = 1500
MAX_PENDING_PER_SOURCE = 8000
MAX_PENDING_GLOBAL = 60000
INCREMENTAL_REFRESH_INTERVAL_S = 6 * 3600.0

WAF_TEXT_RE = re.compile(
    r"(安全验证|滑块验证|访问过于频繁|可疑的攻击行为|Jiasule|X-Via-JSL|challenge-platform|创宇盾|yunaq|"
    r"当前访问疑似|请输入验证码|图形验证码|请先登录|登录后查看|登录后才能|Access Denied|Request blocked)"
)

LABEL_ALIASES = {
    "post_date": {"提交时间", "来信时间", "留言时间", "咨询时间", "写信时间", "创建时间", "登记时间", "反映时间", "投诉时间", "来信日期", "留言日期", "发布时间",
                  "受理时间", "发表时间", "提交日期", "登记日期", "写信日期", "公开时间"},
    "reply_date": {"答复日期", "答复时间", "回复时间", "办理时间", "办结时间", "回复日期", "处理时间", "反馈时间", "办结日期", "处理日期", "回复日期"},
    "title": {"标题", "信件标题", "留言标题", "来信标题", "信件名称", "事项主题", "主题", "诉求主题", "办件标题", "留言题目", "来信题目", "信件主题", "诉求标题", "问题标题"},
    "body": {"内容", "正文", "来信内容", "留言内容", "咨询内容", "信件内容", "诉求内容", "反映内容", "投诉内容", "事项内容", "咨询问题", "问题描述", "来信正文",
             "留言摘要", "信件摘要", "来信摘要", "咨询摘要", "诉求摘要", "问题内容", "留言详情", "信件详情", "正文内容", "具体诉求"},
    "reply": {"答复内容", "回复内容", "回复情况", "办理结果", "答复结果", "处理结果", "答复意见", "办理答复", "回复意见", "官方回复", "回复",
              "答复情况", "回复结果", "处理答复", "答复详情", "回复详情", "官方答复"},
    "dept": {"答复单位", "回复单位", "答复部门", "回复部门", "办理单位", "承办单位", "处理单位", "处理对象", "答复人", "回复人",
             "承办部门", "办理部门", "处理部门", "答复机关", "责任部门", "经办单位", "回复机构", "办理机构"},
}

FAMILY_LABEL_MAP = {
    "gz_detail": {"留言时间": "post_date", "答复时间": "reply_date", "事项主题": "title", "事项内容": "body", "回复单位": "dept", "回复情况": "reply"},
    "lanzhou_detail": {"内容": "body", "答复单位": "dept", "答复时间": "reply_date", "答复内容": "reply"},
}


def utc_iso() -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def sha256_hex(s: str) -> str:
    return hashlib.sha256(s.encode("utf-8")).hexdigest()


def sha256_bytes(b: bytes) -> str:
    return hashlib.sha256(b).hexdigest()


def clean_html_text(val: Any) -> str:
    """Use national_agent clean_text semantics (NFKC, HTML strip, whitespace collapse) to match hashes."""
    if val is None:
        return ""
    from national_agent.pipeline.normalization import clean_text as _nt_clean
    out = _nt_clean(val)
    return out or ""


def parse_date_iso(v: Any) -> str | None:
    if v is None:
        return None
    if isinstance(v, dt.datetime):
        d = v.date()
    elif isinstance(v, dt.date):
        d = v
    elif isinstance(v, (int, float)) and not isinstance(v, bool):
        fv = float(v)
        if fv > 1e11:
            fv = fv / 1000.0
        if 946684800 <= fv <= 1924992000:  # epoch seconds 2000..2030 -> Beijing calendar date (UTC+8), independent of server TZ
            try:
                d = dt.datetime.fromtimestamp(fv, tz=dt.timezone(dt.timedelta(hours=8))).date()
            except Exception:
                return None
        elif 20000 <= fv <= 60000:
            try:
                d = (dt.datetime(1899, 12, 30) + dt.timedelta(days=fv)).date()
            except Exception:
                return None
        else:
            return None
    else:
        s = str(v).strip()
        # pure digit epoch ms/s string (Beijing calendar date UTC+8)
        if re.fullmatch(r"\d{10}(\d{3})?", s):
            try:
                fv = int(s) / (1000.0 if len(s) == 13 else 1.0)
                d = dt.datetime.fromtimestamp(fv, tz=dt.timezone(dt.timedelta(hours=8))).date()
            except Exception:
                return None
        elif re.fullmatch(r"(?:19|20)\d{6}", s):
            try:
                d = dt.date(int(s[:4]), int(s[4:6]), int(s[6:8]))
            except ValueError:
                return None
        else:
            m = re.search(r"((?:19|20)\d{2})\s*[-/年\.]\s*(\d{1,2})\s*[-/月\.]\s*(\d{1,2})", s)
            if not m:
                return None
            try:
                d = dt.date(int(m.group(1)), int(m.group(2)), int(m.group(3)))
            except ValueError:
                return None
    if not (dt.date(1995, 1, 1) <= d <= dt.date(2026, 12, 31)):
        return None
    return d.isoformat()


def decode_body(body: bytes, content_type: str = "") -> str:
    m = re.search(r"charset=([A-Za-z0-9_-]+)", content_type or "", re.I)
    if not m:
        m2 = re.search(rb'charset=["\']?([A-Za-z0-9_-]+)', body[:3000], re.I)
        m_charset = m2.group(1).decode("ascii", "ignore") if m2 else None
    else:
        m_charset = m.group(1)
    for enc in ([m_charset] if m_charset else []) + ["utf-8", "gb18030"]:
        if not enc:
            continue
        try:
            return body.decode(enc)
        except Exception:
            continue
    return body.decode("utf-8", "replace")


def parse_html_doc(body: bytes, content_type: str = ""):
    txt = decode_body(body, content_type)
    try:
        return lxml.html.fromstring(txt), txt
    except Exception:
        return None, txt


def extract_label_pairs_from_html(body: bytes, content_type: str = "", explicit_map: dict[str, str] | None = None) -> dict[str, str]:
    """Exact normalized-label matching in table rows and inline 'label：value' blocks (no naive substring)."""
    doc, txt = parse_html_doc(body, content_type)
    out: dict[str, str] = {}
    label_to_field = dict(explicit_map) if explicit_map else {}
    for fld, aliases in LABEL_ALIASES.items():
        for al in aliases:
            label_to_field.setdefault(al, fld)

    def norm_label(s: str) -> str:
        return re.sub(r"[\s\u3000：:：]+", "", s or "")

    def put(fld: str, val: str):
        v = clean_html_text(val)
        if not v:
            return
        # avoid assigning value that is itself just another label
        if len(v) <= 14 and norm_label(v) in {norm_label(k) for k in label_to_field}:
            return
        if fld not in out or not out[fld]:
            out[fld] = v

    if doc is not None:
        # table rows: th/td cells (handle 2-column label/value and 4-column label/value/label/value)
        for tr in doc.xpath("//tr"):
            cells = [c for c in tr.xpath("./th|./td") if len(c.xpath(".//tr")) == 0]
            texts = [clean_html_text(c.text_content()) for c in cells]
            i = 0
            while i < len(texts):
                raw = texts[i]
                nl = norm_label(raw)
                # inline label：value inside one cell
                if ("：" in raw or ":" in raw) and len(raw) <= 60:
                    k_part, v_part = re.split(r"[：:]", raw, maxsplit=1)
                    nfld = label_to_field.get(norm_label(k_part)) or (label_to_field.get(nl) if False else None)
                    if nfld and v_part.strip():
                        put(nfld, v_part)
                        i += 1
                        continue
                fld = label_to_field.get(nl) if len(nl) <= 12 else None
                if fld and i + 1 < len(texts):
                    put(fld, texts[i + 1])
                    i += 2
                    continue
                i += 1
        # dt/dd pairs
        for dl in doc.xpath("//dl"):
            dts = dl.xpath(".//dt")
            dds = dl.xpath(".//dd")
            for j, dtn in enumerate(dts):
                nl = norm_label(clean_html_text(dtn.text_content()))
                fld = label_to_field.get(nl)
                if fld and j < len(dds):
                    put(fld, clean_html_text(dds[j].text_content()))

    # fallback regex over full text lines for '标签：值' lines (strict label boundary)
    flat = txt
    # replace tags with newlines for line segmentation
    seg_text = re.sub(r"<[^>]+>", "\n", flat)
    lines = [clean_html_text(x) for x in seg_text.splitlines() if x and clean_html_text(x)]
    for idx, ln in enumerate(lines):
        if len(ln) > 300:
            # try inline label matches on long blocks (e.g. paragraph with multiple labels)
            pass
        m = re.match(r"^\s*([^:：\n]{2,12})\s*[：:]\s*(.*)$", ln, re.S)
        if m:
            nl = norm_label(m.group(1))
            fld = label_to_field.get(nl)
            if fld and m.group(2).strip():
                put(fld, m.group(2))
    # boundary-based extraction for multi-label inline paragraphs (like changchun/shenyang)
    full_join = clean_html_text(" ".join(lines))
    label_list = sorted(label_to_field.keys(), key=len, reverse=True)

    def label_pat(lb: str) -> str:
        return r"\s*".join(re.escape(ch) for ch in lb)

    all_lb_pat = "|".join(label_pat(x) for x in label_list)
    for lb in label_list:
        fld = label_to_field[lb]
        if fld in out and out[fld]:
            continue
        if len(out.get(fld, "")) > 10 and fld in ("body", "reply"):
            continue
        pat = label_pat(lb) + r"\s*[：:]\s*(.*?)(?=(?:\s*" + all_lb_pat + r"\s*[：:])|(?:[\u4e00-\u9fa5A-Za-z0-9（）()]{1,20}回复\s*[：:])|$)"
        mm = re.search(pat, full_join, re.S)
        if mm and mm.group(1).strip():
            put(fld, mm.group(1))

    # Standalone label lines WITHOUT colon followed by content lines (e.g. Baoshan mailbox detail layout)
    stop_only = {re.sub(r"[\s\u3000\xa0:：]+", "", x) for x in ("办理情况", "信件办理情况", "办理流程", "处理流程", "来信信息", "回复信息", "信件信息")}
    known_nl = set(label_to_field.keys()) | stop_only
    nl_to_fld = dict(label_to_field)
    blocks_by_field: dict[str, list[str]] = {}
    short_cands: dict[str, list[str]] = {}
    for idx, ln in enumerate(lines):
        nl = re.sub(r"[\s\u3000\xa0:：]+", "", ln or "")
        if not nl or len(nl) > 12:
            continue
        fld = nl_to_fld.get(nl)
        if not fld:
            continue
        vals = []
        for ln2 in lines[idx + 1: idx + 80]:
            nl2 = re.sub(r"[\s\u3000\xa0:：]+", "", ln2 or "")
            if nl2 in known_nl:
                break
            if ln2.strip():
                vals.append(ln2.strip())
        if not vals:
            continue
        joined_v = " ".join(vals).strip()
        if fld in ("body", "reply"):
            blocks_by_field.setdefault(fld, []).append(joined_v)
        else:
            short_cands.setdefault(fld, []).append(vals[0] if vals else joined_v)
    for fld, cands_b in blocks_by_field.items():
        best_b = max(cands_b, key=len)
        if len(best_b) > len(out.get(fld) or ""):
            out[fld] = best_b
    for fld, cands_s in short_cands.items():
        if fld in out and out[fld]:
            continue
        for v0 in cands_s:
            if not v0 or len(v0) > 120:
                continue
            if fld in ("post_date", "reply_date") and not parse_date_iso(v0):
                continue
            out[fld] = v0
            break
    return out


def build_detail_url(family: str, cfg: dict, ext_id: Any, base_item: dict | None = None) -> str | None:
    bi = base_item or {}
    origin = urllib.parse.urlparse(cfg["list_url"])
    base_root = f"{origin.scheme}://{origin.netloc}"
    if family == "jpaas":
        api = cfg.get("detail_api") or cfg["list_url"].replace("find-mail-pub-list", "mail-pub-detail")
        return api + ("&" if "?" in api else "?") + urllib.parse.urlencode({"iid": str(ext_id)})
    if family == "frontmail":
        api = cfg.get("detail_api") or cfg["list_url"].replace("mailList", "detail")
        return api + ("&" if "?" in api else "?") + urllib.parse.urlencode({"mailId": str(ext_id)})
    if family == "igi":
        api = cfg["list_url"].split("?")[0]
        sid = cfg.get("siteId_param") or (cfg.get("body_template") or {}).get("siteId") or ""
        q = {"method": "viewGovmsgbox", "siteId": sid, "metadataId": str(ext_id)}
        return api + ("&" if "?" in api else "?") + urllib.parse.urlencode(q)
    if family == "gz12345":
        return "https://www.gz.gov.cn/gz12345/hdjl/caseDetail.do?" + urllib.parse.urlencode({"instId": str(ext_id)})
    if family == "km_leadmailbox":
        return f"{base_root}/leadmailbox/front/api/info/{ext_id}"
    return None


# ---------------------------------------------------------------------------
# Pure family parsers -> dict(outcome, items, next_list_pages, total_pages, has_next, info, json_ok)
# Item dict keys: external_id, detail_url, title, body, reply, dept, post_date, reply_date, category, fallback_only
# ---------------------------------------------------------------------------

def _ts_to_date(v: Any) -> str | None:
    if v is None or v == "":
        return None
    return parse_date_iso(v)


SZ_HDJLPT_ALLOWED_FIELDS = ("id", "handle_code", "title", "content", "reply", "time", "reply_time", "org_name", "type", "summary", "pub_url", "url")


def parse_date_loose_ymd(val) -> str:
    """Parse YYYY-MM-DD from ISO-like strings or 10/13-digit epoch values; return '' when not confidently parseable."""
    if val is None or isinstance(val, bool):
        return ""
    if isinstance(val, (int, float)):
        fv = float(val)
        if 946684800.0 <= fv < 4102444800.0:
            return time.strftime("%Y-%m-%d", time.gmtime(fv + 8 * 3600))
        if 946684800000.0 <= fv < 4102444800000.0:
            return time.strftime("%Y-%m-%d", time.gmtime(fv / 1000.0 + 8 * 3600))
        return ""
    s = str(val).strip()
    if not s:
        return ""
    if re.fullmatch(r"\d{10}(\.\d+)?", s):
        fv = float(s)
        if 946684800.0 <= fv < 4102444800.0:
            return time.strftime("%Y-%m-%d", time.gmtime(fv + 8 * 3600))
        return ""
    if re.fullmatch(r"\d{13}", s):
        fv = float(s) / 1000.0
        if 946684800.0 <= fv < 4102444800.0:
            return time.strftime("%Y-%m-%d", time.gmtime(fv + 8 * 3600))
        return ""
    if re.fullmatch(r"(?:19|20)\d{6}", s):
        y, mo, d = int(s[:4]), int(s[4:6]), int(s[6:8])
        if 1 <= mo <= 12 and 1 <= d <= 31:
            try:
                import datetime as _dt
                _dt.date(y, mo, d)
                return f"{y:04d}-{mo:02d}-{d:02d}"
            except ValueError:
                return ""
    m = re.match(r"^(\d{4})[-/.年](\d{1,2})[-/.月](\d{1,2})", s)
    if m:
        y, mo, d = int(m.group(1)), int(m.group(2)), int(m.group(3))
        if 1990 <= y <= 2100 and 1 <= mo <= 12 and 1 <= d <= 31:
            try:
                import datetime as _dt
                _dt.date(y, mo, d)
                return f"{y:04d}-{mo:02d}-{d:02d}"
            except ValueError:
                return ""
    return ""


def is_placeholder_id_body(body_c: str, external_id: str = "") -> bool:
    """True when mapped 'body' is an identifier token (hex UUID / long numeric order code), never appeal prose."""
    s = str(body_c or "").strip()
    if not s:
        return False
    if external_id and s == str(external_id).strip() and len(s) >= 12:
        return True
    if re.fullmatch(r"[0-9a-fA-F]{16,64}", s):
        return True
    if re.fullmatch(r"\d{15,}", s):
        return True
    return False


def is_pre2026_date_str(val) -> bool:
    """True only when val confidently parses to a calendar date strictly before 2026-01-01."""
    d = parse_date_loose_ymd(val)
    return bool(d and d < "2026-01-01")


def should_stop_past_2026(cfg: dict, req_url: str, items: list, probe_iso: bool = False, page_num: int | None = None) -> bool:
    """True when list page crossed fully into pre-2026 dates (stop deeper pages; protect explicit ascending sources)."""
    if probe_iso or cfg.get("allow_pre2026_detail") or cfg.get("ascending_frontier"):
        return False
    low_u = str(req_url or "").lower()
    is_desc = bool(cfg.get("stop_at_pre2026_page")) or ("submittime_desc" in low_u) or ("ordertype=2" in low_u)
    if len(items) < 3:
        return False
    valid_ds = [d for d in (parse_date_loose_ymd(it.get("post_date")) for it in items if isinstance(it, dict)) if d]
    if len(valid_ds) < max(3, len(items) // 2):
        return False
    all_pre = all(d < "2026-01-01" for d in valid_ds)
    if not all_pre:
        return False
    # Explicit flag / known descending URLs stop even on early pages; default non-ascending sources stop from page 3+
    return bool(is_desc or (page_num is not None and int(page_num) > 2))


def _sz_epoch_to_bj_iso(val) -> str:
    if val in (None, "", 0):
        return ""
    try:
        ts = float(val)
        if ts > 1e11:
            ts = ts / 1000.0
        dt = dt.datetime.fromtimestamp(ts, tz=dt.timezone(dt.timedelta(hours=8)))
        return dt.strftime("%Y-%m-%d")
    except Exception:
        return parse_date_iso(val) or ""


def parse_sz_hdjlpt_list(body: bytes, final_url: str, content_type: str, cfg: dict, page_num: int) -> dict:
    res = {"outcome": "parse_error", "items": [], "next_list_pages": [], "total_pages": None, "has_next": None, "info": "", "json_ok": False}
    txt = decode_body(body, content_type)
    if not txt.lstrip().startswith(("{", "[")):
        res["info"] = "non_json_response"
        return res
    try:
        payload = json.loads(txt)
    except Exception:
        res["info"] = "json_decode_error"
        return res
    if not isinstance(payload, dict):
        res["info"] = "json_not_dict"
        return res
    res["json_ok"] = True
    if payload.get("errcode") != 0:
        res["info"] = f"errcode={payload.get('errcode')}"
        msg = str(payload.get("errmessage") or "")
        if any(k in msg for k in ("登录", "权限", "拒绝")):
            res["outcome"] = "refused"
        return res
    d = payload.get("data")
    if not isinstance(d, dict):
        res["info"] = "data_not_dict"
        return res
    rows = d.get("list") or []
    total = int(d.get("total") or 0)
    try:
        ps = int(cfg.get("page_size") or 100)
    except Exception:
        ps = 100
    ps = max(1, ps)
    tp = int((total + ps - 1) // ps) if total else None
    items = []
    for raw in rows:
        if not isinstance(raw, dict):
            continue
        # Strict field whitelist: nickname / user identifiers are NEVER read or copied
        r = {k: raw.get(k) for k in SZ_HDJLPT_ALLOWED_FIELDS}
        body_txt = clean_html_text(r.get("content"))
        title_txt = clean_html_text(r.get("title"))
        reply_txt = clean_html_text(r.get("reply"))
        dept_txt = clean_html_text(r.get("org_name"))
        pd_s = _sz_epoch_to_bj_iso(r.get("time"))
        rd_s = _sz_epoch_to_bj_iso(r.get("reply_time"))
        ext_id = str(r.get("handle_code") or r.get("id") or "").strip()
        rid_num = r.get("id")
        det_url = str(r.get("pub_url") or r.get("url") or "").strip()
        if not det_url and rid_num is not None:
            det_url = urllib.parse.urljoin(final_url, f"detail?pid={rid_num}")
        items.append({
            "title": title_txt, "body": body_txt, "reply": reply_txt, "dept": dept_txt,
            "category": clean_html_text(r.get("type") or r.get("summary")),
            "post_date": pd_s, "reply_date": rd_s,
            "external_id": ext_id or (str(rid_num) if rid_num is not None else ""),
            "detail_url": det_url, "source_url": det_url,
            "inline_complete": True,
        })
    res["items"] = items
    res["total_pages"] = tp
    res["has_next"] = (page_num < tp) if tp is not None else bool(items)
    res["outcome"] = "items" if items else "empty"
    res["info"] = f"sz_hdjlpt ok total={total} page={page_num} n={len(items)}"
    return res


def parse_family_list(family: str, body: bytes, final_url: str, content_type: str, cfg: dict, page_num: int) -> dict:
    if family == "sz_hdjlpt":
        return parse_sz_hdjlpt_list(body, final_url, content_type, cfg, page_num)
    res = {"outcome": "parse_error", "items": [], "next_list_pages": [], "total_pages": None, "has_next": None, "info": "", "json_ok": False}
    if family in ("json_mapped", "html_mapped", "beijing_hdjl") or (family == "html_static_list" and cfg.get("use_html_mapped")):
        import lxml.html as _lh
        import p95_message_adapters as _p95a
        if family == "beijing_hdjl":
            return _p95a.parse_beijing_list(body, final_url, content_type, cfg, page_num, clean_html_text, parse_date_iso, decode_body)
        if family == "json_mapped":
            return _p95a.parse_json_mapped_list(body, final_url, content_type, cfg, page_num, clean_html_text, parse_date_iso, decode_body)
        return _p95a.parse_html_mapped_list(body, final_url, content_type, cfg, page_num, clean_html_text, parse_date_iso, _lh)
    try:
        if family in ("html_static_wuhan", "wuhan_lxgs"):
            doc, txt = parse_html_doc(body, content_type)
            links = []
            if doc is not None:
                for a in doc.xpath("//ul[contains(concat(' ', normalize-space(@class), ' '), ' lxgs ')]//a[@href]"):
                    href = str(a.get("href") or "")
                    if "t20" in href and href.endswith(".shtml"):
                        u = urllib.parse.urljoin(final_url, href)
                        if u not in links:
                            links.append(u)
            items = [{"detail_url": u, "title": "", "body": "", "external_id": u} for u in links]
            res.update({"items": items, "outcome": "items" if items else "empty", "has_next": bool(items)})
            return res

        if family == "shenyang_xjhf":
            doc, txt = parse_html_doc(body, content_type)
            items = []
            if doc is not None:
                for li in doc.xpath("//ul[contains(@class,'xsy_rul1')]/li"):
                    aa = li.xpath(".//a[@href]")
                    sp = li.xpath(".//span")
                    if not aa:
                        continue
                    href = str(aa[0].get("href") or "")
                    u = urllib.parse.urljoin(final_url, href)
                    t_raw = clean_html_text(aa[0].text_content())
                    m_t = re.search(r"\[(.*?)\]", t_raw)
                    cat = m_t.group(1) if m_t else ""
                    title_clean = re.sub(r"^\[.*?\]\s*", "", t_raw)
                    dt_s = clean_html_text(sp[0].text_content()) if sp else ""
                    items.append({"detail_url": u, "title": title_clean, "body": "", "external_id": u,
                                  "post_date": parse_date_iso(dt_s), "category": cat})
            res.update({"items": items, "outcome": "items" if items else "empty", "has_next": bool(items)})
            return res

        if family == "changchun_zxhf":
            doc, txt = parse_html_doc(body, content_type)
            items = []
            if doc is not None:
                for li in doc.xpath("//ul[contains(@class,'xyh_listul')]//li"):
                    aa = li.xpath(".//a[@href]")
                    if not aa:
                        continue
                    href = str(aa[0].get("href") or "")
                    u = urllib.parse.urljoin(final_url, href)
                    sp = li.xpath(".//span")
                    ds = clean_html_text(sp[0].text_content()).strip("[]") if sp else ""
                    items.append({"detail_url": u, "title": clean_html_text(aa[0].get("title") or aa[0].text_content()),
                                  "body": "", "external_id": u, "post_date": parse_date_iso(ds)})
            m_pg = re.search(r"countPage\s*=\s*(\d+)", txt)
            tp = int(m_pg.group(1)) if m_pg else None
            if tp is not None:
                res["total_pages"] = tp
            res.update({"items": items, "outcome": "items" if items else "empty", "has_next": (page_num < tp) if tp else bool(items)})
            return res

        if family == "lanzhou_proxy":
            txt = decode_body(body, content_type)
            m_ds = re.search(r"dataStore\s*=\s*(\[.*?\])\s*;", txt, re.S)
            if not m_ds:
                res["info"] = "no dataStore literal"
                return res
            try:
                arr = ast.literal_eval(m_ds.group(1))
            except Exception as e:
                res["info"] = f"dataStore literal_eval failed {type(e).__name__}"
                return res
            res["json_ok"] = True
            items = []
            origin = urllib.parse.urlparse(final_url)
            base_front = f"{origin.scheme}://{origin.netloc}/lm/front/"
            for h in arr:
                try:
                    frag = lxml.html.fromstring("<table><tr>" + str(h) + "</tr></table>")
                except Exception:
                    continue
                cells = [clean_html_text(td.text_content()) for td in frag.xpath("//td")]
                aa = frag.xpath("//a[@href]")
                if len(cells) < 5 or not aa:
                    continue
                href = str(aa[0].get("href") or "")
                du = urllib.parse.urljoin(base_front, href) if not href.startswith("/lm/") else f"{origin.scheme}://{origin.netloc}{href}"
                items.append({
                    "detail_url": du, "external_id": cells[0] or href, "title": clean_html_text(aa[0].text_content()),
                    "body": "", "post_date": parse_date_iso(cells[4]), "category": clean_html_text(cells[1]),
                })
            res.update({"items": items, "outcome": "items" if items else "empty", "has_next": bool(items)})
            return res

        # JSON families
        try:
            payload = json.loads(decode_body(body, content_type))
        except Exception as e:
            res["info"] = f"json_decode_error:{type(e).__name__}"
            return res
        res["json_ok"] = True
        if not isinstance(payload, dict):
            res["info"] = "json_not_dict"
            return res

        if family in ("jpaas",):
            msg0 = str(payload.get("message") or payload.get("msg") or "")
            if payload.get("code") in (401, 403) or (payload.get("success") is False):
                if payload.get("code") in (401, 403) or re.search(r"(登录|权限|验证|拒绝|非法)", msg0):
                    res["outcome"] = "refused"
                    res["info"] = msg0[:120] or f"code={payload.get('code')}"
                else:
                    res["outcome"] = "parse_error"
                    res["info"] = f"success=false msg={msg0[:80]}"
                return res
            if "data" not in payload:
                res["outcome"] = "parse_error"
                res["info"] = "data key missing in jpaas json"
                return res
            rows = payload.get("data")
            if isinstance(rows, dict):
                rows = rows.get("list") or rows.get("records") or rows.get("rows") or []
            rows = rows or []
            items = []
            for r in rows:
                if not isinstance(r, dict):
                    continue
                ext_id = r.get("iid") or r.get("id") or r.get("uuid") or r.get("mainIid")
                if not ext_id:
                    continue
                du = build_detail_url("jpaas", cfg, ext_id)
                items.append({
                    "external_id": str(ext_id), "detail_url": du,
                    "title": r.get("title") or r.get("gkbt") or r.get("subject") or r.get("theme") or "",
                    "body": r.get("content") or r.get("body") or r.get("mailContent") or "",
                    "reply": r.get("replyContent") or r.get("replyBody") or "",
                    "dept": r.get("replyDept") or r.get("deptName") or r.get("department") or "",
                    "post_date": parse_date_iso(r.get("submitTime") or r.get("submitDate") or r.get("showAcceptDate") or r.get("addTime") or r.get("createTime") or r.get("writeTime") or r.get("time")),
                    "reply_date": parse_date_iso(r.get("replyTime") or r.get("replyDate") or r.get("answerTime")),
                    "category": r.get("typeName") or r.get("category") or r.get("mailType") or "",
                })
            res.update({"items": items, "outcome": "items" if items else "empty", "has_next": bool(items)})
            return res

        if family == "frontmail":
            st = payload.get("status")
            msg = str(payload.get("message") or payload.get("msg") or "")
            if payload.get("code") in (401, 403) or st in ("fail", "error") or (st not in ("success", None)):
                if payload.get("code") in (401, 403) or re.search(r"(登录|权限|验证|拒绝)", msg):
                    res["outcome"] = "refused"
                else:
                    res["outcome"] = "parse_error"
                res["info"] = f"status={st} code={payload.get('code')} msg={msg[:100]}"
                return res
            if "data" not in payload:
                res["outcome"] = "parse_error"
                res["info"] = "data key missing in frontmail json"
                return res
            d = payload.get("data") or {}
            if isinstance(d, list):
                rows = d
            else:
                rows = d.get("rows") or d.get("list") or d.get("records") or []
            items = []
            for r in rows:
                if not isinstance(r, dict):
                    continue
                mid = r.get("id") or r.get("mailId")
                if not mid:
                    continue
                du = build_detail_url("frontmail", cfg, mid)
                reps = r.get("replyContents") or []
                r0 = reps[0] if reps and isinstance(reps[0], dict) else {}
                items.append({
                    "external_id": str(mid), "detail_url": du,
                    "title": r.get("title") or "",
                    "body": r.get("content") or r.get("mailContent") or "",
                    "reply": r0.get("replyContent") or r.get("replyContent") or "",
                    "dept": r0.get("allName") or r0.get("deptName") or r.get("deptName") or "",
                    "post_date": parse_date_iso(r.get("createTime") or r.get("sendTime") or r.get("addTime")),
                    "reply_date": parse_date_iso(r0.get("replyTime") or r.get("replyTime")),
                    "category": r.get("mailType") or r.get("categoryName") or "",
                })
            res.update({"items": items, "outcome": "items" if items else "empty", "has_next": bool(items)})
            return res

        if family == "igi":
            datas = payload.get("datas")
            if datas is None:
                msg = str(payload.get("msg") or payload.get("message") or payload.get("error") or "")
                if re.search(r"(登录|权限|验证|拒绝|非法)", msg):
                    res["outcome"] = "refused"
                res["info"] = f"datas_missing msg={msg[:80]} keys={list(payload.keys())[:6]}"
                return res
            if isinstance(datas, list):
                rows, pinfo = datas, {}
            elif isinstance(datas, dict):
                rows = datas.get("data") or datas.get("list") or []
                pinfo = datas.get("pageInfo") or {}
            else:
                rows, pinfo = [], {}
            tp = pinfo.get("totalPages")
            try:
                tp_int = int(tp) if tp is not None else None
            except Exception:
                tp_int = None
            res["total_pages"] = tp_int
            items = []
            for r in rows:
                if not isinstance(r, dict):
                    continue
                mid = r.get("METADATAID") or r.get("metadataId") or r.get("ID") or r.get("id")
                if not mid:
                    continue
                du = build_detail_url("igi", {**cfg, "siteId_from_template": cfg.get("siteId_param", "")}, mid)
                reps = r.get("REPLYS") if isinstance(r.get("REPLYS"), list) else []
                rlast = reps[-1] if reps and isinstance(reps[-1], dict) else {}
                reply_txt = r.get("REPLYCONTENT") or rlast.get("REPLYCONTENT") or rlast.get("REPLYHTMLCONTENT") or ""
                items.append({
                    "external_id": str(mid), "detail_url": du,
                    "title": r.get("TITLE") or r.get("title") or "",
                    "body": r.get("HTMLCONTENT") or r.get("CONTENT") or r.get("content") or "",
                    "reply": reply_txt,
                    "dept": r.get("DEALDEPTNAME") or r.get("REPLYDEPT") or rlast.get("REPLYDEPT") or "",
                    "post_date": _ts_to_date(r.get("SUBMITTIME") or r.get("submittime")),
                    "reply_date": _ts_to_date(r.get("REPLYTIME") or r.get("FINISHTIME") or rlast.get("REPLYTIME")),
                    "category": r.get("GOVMSGBOXTYPE") or r.get("GOVMSGBOXTYPE1") or "",
                })
            has_next = (page_num < tp_int) if tp_int else (len(items) > 0)
            res.update({"items": items, "outcome": "items" if items else "empty", "has_next": has_next})
            return res

        if family == "gz12345":
            if payload.get("result") != "success":
                msg = str(payload.get("message") or payload.get("msg") or payload.get("result") or "")
                if re.search(r"(登录|权限|验证|拒绝|非法)", msg):
                    res["outcome"] = "refused"
                res["info"] = f"result={payload.get('result')} msg={msg[:80]}"
                return res
            cases = payload.get("cases") or []
            items = []
            for c in cases:
                if not isinstance(c, dict):
                    continue
                iid = c.get("instId")
                if not iid:
                    continue
                du = build_detail_url("gz12345", cfg, iid)
                items.append({
                    "external_id": str(iid), "detail_url": du,
                    "title": c.get("requestTopic") or c.get("title") or "",
                    "body": c.get("orderContent") or c.get("content") or "",
                    "reply": "", "dept": c.get("replyDept") or "",
                    "post_date": parse_date_iso(c.get("registerDate")),
                    "reply_date": parse_date_iso(c.get("replyDate")),
                    "category": c.get("orderType") or "",
                })
            res.update({"items": items, "outcome": "items" if items else "empty", "has_next": bool(items)})
            return res

        if family in ("nanjing_443", "nanjing"):
            code = payload.get("code")
            if code not in (None, 0, 200, "0", "200"):
                msg = str(payload.get("msg") or payload.get("message") or "")
                if code in (401, 403) or re.search(r"(登录|权限|验证|拒绝)", msg):
                    res["outcome"] = "refused"
                else:
                    res["outcome"] = "parse_error"
                    res["info"] = f"code={code} msg={msg[:80]}"
                return res
            if "rows" not in payload:
                res["outcome"] = "parse_error"
                res["info"] = "rows key missing in nanjing json"
                return res
            rows = payload.get("rows") or []
            try:
                tot = int(payload.get("total") or 0)
            except Exception:
                tot = 0
            ps = int(cfg.get("page_size") or 100)
            tp = max(1, (tot + ps - 1) // ps) if tot else None
            res["total_pages"] = tp
            items = []
            for r in rows:
                if not isinstance(r, dict):
                    continue
                items.append({
                    "external_id": str(r.get("xfjbh") or r.get("id") or ""),
                    "detail_url": "",  # inline list data: content_date identity (no fake URL)
                    "source_url": final_url,
                    "title": r.get("gkbt") or "",
                    "body": r.get("gkxfnr") or "",
                    "reply": r.get("gkdfnr") or "",
                    "dept": r.get("hfdw") or "",
                    "post_date": parse_date_iso(r.get("xfrq")),
                    "reply_date": parse_date_iso(r.get("bjsj")),
                    "category": r.get("nrflmc") or "",
                    "inline_complete": True,
                })
            has_next = (page_num < tp) if tp else bool(items)
            res.update({"items": items, "outcome": "items" if items else "empty", "has_next": has_next})
            return res

        if family in ("km_config", "km_leadmailbox_explicit"):
            if payload.get("code") != 0:
                res["info"] = f"code={payload.get('code')}"
                return res
            bid = (payload.get("data") or {}).get("boardId")
            if not bid:
                res["info"] = "no boardId in config"
                return res
            res.update({"outcome": "config_board", "info": str(bid), "has_next": False})
            return res

        if family == "km_leadmailbox":
            if payload.get("code") != 0:
                res["info"] = f"code={payload.get('code')}"
                return res
            pg = payload.get("page") or {}
            rows = pg.get("list") or []
            items = []
            for r in rows:
                if not isinstance(r, dict):
                    continue
                iid = r.get("infoId")
                if not iid:
                    continue
                du = build_detail_url("km_leadmailbox", cfg, iid)
                reps = r.get("replys") or []
                r0 = reps[0] if reps and isinstance(reps[0], dict) else {}
                items.append({
                    "external_id": str(iid), "detail_url": du,
                    "title": r.get("title") or "", "body": r.get("content") or "",
                    "reply": r0.get("replyContent") or r.get("replyContent") or "",
                    "dept": r0.get("replyUser") or r.get("replyUser") or "",
                    "post_date": parse_date_iso(r.get("createTime")),
                    "reply_date": parse_date_iso(r0.get("replyTime") or r.get("infoReplyTime")),
                    "category": "",
                })
            res.update({"items": items, "outcome": "items" if items else "empty", "has_next": bool(items)})
            return res

        if family == "wlwz_ajax":
            d = payload.get("data") or {}
            pg = d.get("page") or {}
            rows = pg.get("list") or []
            items = []
            for r in rows:
                if not isinstance(r, dict) or not r.get("ID"):
                    continue
                items.append({
                    "external_id": str(r["ID"]), "detail_url": "",
                    "title": r.get("THEME") or "", "body": r.get("CONTENT") or "",
                    "reply": r.get("REPLY_CONTENT") or "", "dept": r.get("NAME") or "",
                    "post_date": parse_date_iso(r.get("CREATE_DATE")),
                    "reply_date": parse_date_iso(r.get("REPLY_DATE2") or r.get("REPLY_DATE")),
                    "category": "", "inline_complete": True, "wlwz_id": str(r["ID"]),
                })
            is_last = pg.get("lastPage", False)
            has_next = bool(rows) and not is_last and pg.get("hasNextPage", True)
            res.update({"items": items, "outcome": "items" if items else "empty", "has_next": has_next})
            return res

        res["info"] = f"unsupported_family:{family}"
        return res
    except Exception as e:
        res["outcome"] = "parse_error"
        res["info"] = f"parser_exc:{type(e).__name__}:{str(e)[:100]}"
        return res


def parse_family_detail(family: str, body: bytes, final_url: str, content_type: str, cfg: dict, fallback: dict | None) -> dict:
    fb = dict(fallback or {})
    if family == "beijing_hdjl":
        import p95_message_adapters as _p95a
        return _p95a.parse_beijing_detail(body, final_url, content_type, cfg, fb, clean_html_text, parse_date_iso, decode_body, extract_label_pairs_from_html)
    if family in ("json_mapped", "html_mapped") or (family == "html_static_list" and (cfg.get("use_html_mapped") or cfg.get("detail_label_map") or cfg.get("detail_api"))):
        import p95_message_adapters as _p95a
        return _p95a.parse_mapped_detail(family, body, final_url, content_type, cfg, fb, clean_html_text, parse_date_iso, decode_body, extract_label_pairs_from_html)
    if family in ("wuhan_lxgs", "html_static_wuhan"):
        doc, txt = parse_html_doc(body, content_type)
        d = {}
        if doc is not None:
            for bar in doc.xpath("//*[contains(concat(' ', normalize-space(@class), ' '), ' content-bar ')]"):
                sp = bar.xpath(".//span")
                cb = bar.xpath(".//*[contains(concat(' ', normalize-space(@class), ' '), ' content ')]")
                if not sp or not cb:
                    continue
                lb = clean_html_text(sp[0].text_content()).rstrip("：:").strip()
                val = clean_html_text(cb[0].text_content())
                mp = {"来信时间": "post_date", "回复时间": "reply_date", "信件名称": "title", "信件内容": "body", "回复部门": "dept", "回复内容": "reply"}
                if lb in mp:
                    d[mp[lb]] = val
        if not d.get("body"):
            d2 = extract_label_pairs_from_html(body, content_type)
            for k, v in d2.items():
                d.setdefault(k, v)
        out = {**fb, **{k: v for k, v in d.items() if v}}
        out["post_date"] = parse_date_iso(out.get("post_date")) or fb.get("post_date")
        out["reply_date"] = parse_date_iso(out.get("reply_date")) or fb.get("reply_date")
        return out

    if family == "shenyang_xjhf":
        doc, _ = parse_html_doc(body, content_type)
        d = dict(fb)
        if doc is not None:
            tw = doc.xpath("//*[contains(concat(' ', normalize-space(@class), ' '), ' weiti ')]//*[contains(concat(' ', normalize-space(@class), ' '), ' fl ')]")
            if tw:
                d["title"] = re.sub(r"^标\s*题[:：]\s*", "", clean_html_text(tw[0].text_content())).strip() or d.get("title", "")
            blocks = doc.xpath("//*[contains(concat(' ', normalize-space(@class), ' '), ' xinj ')]")

            def lb_txt(block, label):
                for node in block.xpath(f".//*[contains(text(), '{label}')]"):
                    txt = clean_html_text(node.text_content())
                    return clean_html_text(re.sub(r"^.*?" + label, "", txt, count=1)).replace("：", "").replace(":", "").strip()
                return ""
            if len(blocks) >= 1:
                d["post_date"] = parse_date_iso(lb_txt(blocks[0], "留言时间")) or d.get("post_date")
                wt = blocks[0].xpath(".//*[contains(concat(' ', normalize-space(@class), ' '), ' wtnei ')]")
                if wt:
                    d["body"] = clean_html_text(wt[0].text_content())
            if len(blocks) >= 2:
                d["dept"] = lb_txt(blocks[1], "回复部门") or d.get("dept", "")
                d["reply_date"] = parse_date_iso(lb_txt(blocks[1], "答复时间")) or d.get("reply_date")
                wt2 = blocks[1].xpath(".//*[contains(concat(' ', normalize-space(@class), ' '), ' wtnei ')]")
                if wt2:
                    d["reply"] = clean_html_text(wt2[0].text_content())
        d["post_date"] = parse_date_iso(d.get("post_date")) or d.get("post_date")
        d["reply_date"] = parse_date_iso(d.get("reply_date")) or d.get("reply_date")
        return d

    # Generic label-based detail for jpaas HTML, gz_detail, lanzhou, changchun, km fallback, igi html
    explicit_map = FAMILY_LABEL_MAP.get("gz_detail" if family == "gz12345" else ("lanzhou_detail" if family == "lanzhou_proxy" else None))
    if explicit_map:
        # merge explicit + generic
        d0 = extract_label_pairs_from_html(body, content_type, explicit_map=None)
        d1 = extract_label_pairs_from_html(body, content_type, explicit_map=explicit_map)
        d = {**d0}
        for k, v in d1.items():
            if v:
                d[k] = v
    else:
        d = extract_label_pairs_from_html(body, content_type)

    # JSON detail families
    if family in ("frontmail", "jpaas_json_detail", "km_leadmailbox", "igi_json_detail", "igi"):
        try:
            payload = json.loads(decode_body(body, content_type))
        except Exception:
            payload = None
        if isinstance(payload, dict):
            if family == "frontmail":
                info = payload.get("data") or {}
                reps = info.get("replyContents") or [] if isinstance(info, dict) else []
                r0 = reps[0] if reps and isinstance(reps[0], dict) else {}
                if isinstance(info, dict) and info:
                    d = {
                        "title": info.get("title") or fb.get("title", ""),
                        "body": info.get("content") or fb.get("body", ""),
                        "reply": r0.get("replyContent") or info.get("replyContent") or fb.get("reply", ""),
                        "dept": r0.get("allName") or r0.get("deptName") or info.get("deptName") or fb.get("dept", ""),
                        "post_date": parse_date_iso(info.get("createTime") or fb.get("post_date")),
                        "reply_date": parse_date_iso(r0.get("replyTime") or info.get("replyTime") or fb.get("reply_date")),
                        "category": fb.get("category") or info.get("mailType") or "",
                        "external_id": fb.get("external_id") or str(info.get("serialNumber") or ""),
                    }
            elif family in ("igi", "igi_json_detail"):
                info = payload.get("datas") or {}
                reps = info.get("REPLYS") or [] if isinstance(info, dict) else []
                rlast = reps[-1] if reps and isinstance(reps[-1], dict) else {}
                if isinstance(info, dict) and info:
                    d = {
                        "title": info.get("TITLE") or fb.get("title", ""),
                        "body": info.get("HTMLCONTENT") or info.get("CONTENT") or fb.get("body", ""),
                        "reply": rlast.get("REPLYCONTENT") or rlast.get("REPLYHTMLCONTENT") or info.get("REPLYCONTENT") or fb.get("reply", ""),
                        "dept": info.get("DEALDEPTNAME") or rlast.get("REPLYDEPT") or info.get("REPLYDEPT") or fb.get("dept", ""),
                        "post_date": parse_date_iso(info.get("SUBMITTIME")) or fb.get("post_date"),
                        "reply_date": parse_date_iso(info.get("FINISHTIME") or rlast.get("REPLYTIME")) or fb.get("reply_date"),
                        "category": fb.get("category") or info.get("GOVMSGBOXTYPE") or "",
                        "external_id": fb.get("external_id", ""),
                    }
            else:  # km_leadmailbox / jpaas json detail
                info = payload.get("data") or payload.get("datas") or {}
                reps = payload.get("replys") or []
                r0 = reps[0] if reps and isinstance(reps[0], dict) else {}
                if isinstance(info, dict) and info:
                    d = {
                        "title": info.get("title") or info.get("TITLE") or fb.get("title", ""),
                        "body": info.get("content") or info.get("CONTENT") or fb.get("body", ""),
                        "reply": r0.get("replyContent") or info.get("replyContent") or info.get("REPLYCONTENT") or fb.get("reply", ""),
                        "dept": r0.get("replyUser") or info.get("replyUser") or info.get("replyDept") or fb.get("dept", ""),
                        "post_date": parse_date_iso(info.get("createTime") or info.get("submitTime") or fb.get("post_date")),
                        "reply_date": parse_date_iso(r0.get("replyTime") or info.get("replyTime") or fb.get("reply_date")),
                        "category": fb.get("category", ""),
                        "external_id": fb.get("external_id", ""),
                    }
        out = {**fb, **{k: v for k, v in d.items() if v is not None and v != ""}}
        out["post_date"] = parse_date_iso(out.get("post_date")) or fb.get("post_date")
        out["reply_date"] = parse_date_iso(out.get("reply_date")) or fb.get("reply_date")
        return out

    out = {**fb}
    for k, v in d.items():
        if v:
            out[k] = v
    out["post_date"] = parse_date_iso(out.get("post_date")) or fb.get("post_date")
    out["reply_date"] = parse_date_iso(out.get("reply_date")) or fb.get("reply_date")
    return out


# ---------------------------------------------------------------------------
# Stateful extension (SQLite metadata + masked records only; zero unmasked text on disk in DB/exports)
# ---------------------------------------------------------------------------

def ensure_queue_columns(con: sqlite3.Connection) -> None:
    cols = [
        ("method", "TEXT DEFAULT 'GET'"),
        ("req_url", "TEXT"),
        ("body_form", "TEXT"),
        ("body_is_json", "INTEGER DEFAULT 0"),
        ("referer", "TEXT"),
        ("msg_source_key", "TEXT"),
        ("msg_extra", "TEXT"),
        ("task_sig", "TEXT"),
    ]
    for name, typ in cols:
        try:
            con.execute(f"ALTER TABLE queue ADD COLUMN {name} {typ}")
        except sqlite3.OperationalError:
            pass
    con.execute("CREATE INDEX IF NOT EXISTS idx_queue_task_sig ON queue(task_sig)")
    con.execute("CREATE INDEX IF NOT EXISTS idx_queue_msg_source_status ON queue(msg_source_key, status)")
    con.commit()


def _replace_page(obj: Any, p: int, is_json_body: bool, page_size: int = 20) -> Any:
    off = (int(p) - 1) * int(page_size)
    p0 = int(p) - 1
    if isinstance(obj, str):
        if obj == "{PAGE}":
            return int(p) if is_json_body else str(p)
        if obj == "{PAGE0}":
            return int(p0) if is_json_body else str(p0)
        if obj == "{OFFSET}":
            return int(off) if is_json_body else str(off)
        return obj.replace("{PAGE}", str(p)).replace("{PAGE0}", str(p0)).replace("{OFFSET}", str(off))
    if isinstance(obj, dict):
        return {k: _replace_page(v, p, is_json_body, page_size) for k, v in obj.items()}
    if isinstance(obj, list):
        return [_replace_page(x, p, is_json_body, page_size) for x in obj]
    return obj


def build_static_page_url(family: str, base_list_url: str, page_num: int) -> str:
    if page_num <= 1:
        return base_list_url
    if family == "wuhan_lxgs":
        return base_list_url.replace("index.shtml", f"index_{page_num - 1}.shtml")
    if family in ("shenyang_xjhf", "changchun_zxhf"):
        return base_list_url.replace("index.html", f"index_{page_num - 1}.html")
    return base_list_url


def build_list_task_spec(cfg: dict, page_num: int) -> dict:
    """Return {req_url, method, body_form_str, body_is_json, referer, extra_headers} for list page."""
    fam = cfg["family"]
    method = (cfg.get("method") or "GET").upper()
    bt = cfg.get("body_template") or {}
    referer = cfg.get("referer") or cfg["list_url"]
    extra_headers = dict(cfg.get("extra_headers") or {})
    if fam == "beijing_hdjl":
        try:
            ps_bj = int(cfg.get("page_size") or (bt or {}).get("page.pageSize") or 20)
        except Exception:
            ps_bj = 20
        bt_b = _replace_page(bt, page_num, False, ps_bj)
        base_q_raw = urllib.parse.parse_qsl(urllib.parse.urlparse(cfg["list_url"]).query, keep_blank_values=True)
        extra_kv = {k: v for k, v in (bt_b or {}).items() if v is not None}
        bq_keys = {k for k, _ in base_q_raw}
        merged_bj = [(k, extra_kv.get(k, v)) for k, v in base_q_raw] + [(k, v) for k, v in extra_kv.items() if k not in bq_keys]
        base_u_bj = cfg["list_url"].split("?")[0]
        req_url_bj = base_u_bj + ("?" + urllib.parse.urlencode(merged_bj) if merged_bj else "")
        body_str_bj = None
        if method != "GET" and not cfg.get("params_in_query", True):
            body_str_bj = json.dumps(bt_b, ensure_ascii=False)
        return {"req_url": req_url_bj, "method": method, "body_form_str": body_str_bj, "body_is_json": False,
                "referer": referer, "extra_headers": extra_headers}
    if fam in ("wuhan_lxgs", "shenyang_xjhf", "changchun_zxhf", "html_static_list", "html_mapped"):
        if cfg.get("page_url_template") or cfg.get("first_page_url") or "{PAGE}" in str(cfg["list_url"]) or "{PAGE0}" in str(cfg["list_url"]):
            tpl_u = cfg.get("first_page_url") if (page_num == 1 and cfg.get("first_page_url")) else (cfg.get("page_url_template") or cfg["list_url"])
            off_s = str((int(page_num) - 1) * int(cfg.get("page_size") or 20))
            req_url = str(tpl_u).replace("{PAGE}", str(page_num)).replace("{PAGE0}", str(int(page_num) - 1)).replace("{OFFSET}", off_s)
            return {"req_url": req_url, "method": "GET",
                    "body_form_str": None, "body_is_json": False, "referer": referer, "extra_headers": extra_headers}
        return {"req_url": build_static_page_url(fam, cfg["list_url"], page_num), "method": "GET",
                "body_form_str": None, "body_is_json": False, "referer": referer, "extra_headers": extra_headers}
    if fam == "lanzhou_proxy":
        ps = 10
        s = (page_num - 1) * ps + 1
        e = page_num * ps
        q = urllib.parse.urlencode({"startrecord": s, "endrecord": e, "perpage": ps})
        req_url = cfg["list_url"].split("?")[0] + "?" + q
        form_d = {k: v for k, v in bt.items() if k not in ("__query_params__", "__form__")}
        if "__form__" in bt and isinstance(bt["__form__"], dict):
            form_d = bt["__form__"]
        return {"req_url": req_url, "method": "POST", "body_form_str": json.dumps(form_d, ensure_ascii=False),
                "body_is_json": False, "referer": referer, "extra_headers": extra_headers}
    if fam == "km_leadmailbox":
        params = {"page": page_num, "limit": cfg.get("page_size") or 20, "boardId": cfg.get("boardId") or "", "keyword": ""}
        req_url = cfg["list_url"].split("?")[0] + "?" + urllib.parse.urlencode(params)
        return {"req_url": req_url, "method": "GET", "body_form_str": None, "body_is_json": False, "referer": referer, "extra_headers": extra_headers}
    try:
        ps_eff = int(cfg.get("page_size") or bt.get("pageSize") or bt.get("limit") or bt.get("size") or bt.get("number") or 20)
        if ps_eff <= 0:
            ps_eff = 20
    except Exception:
        ps_eff = 20
    if method == "GET":
        params = _replace_page(bt, page_num, False, ps_eff)
        if isinstance(params, dict):
            params = {k: v for k, v in params.items() if v is not None}
        base_q_raw = urllib.parse.parse_qsl(urllib.parse.urlparse(cfg["list_url"]).query, keep_blank_values=True)
        base_q = []
        for k, v in base_q_raw:
            v2 = _replace_page(v, page_num, False, ps_eff)
            base_q.append((k, v2))
        base_q = [(k, v) for k, v in base_q if k not in (params or {}) and v is not None]
        merged_q = base_q + list((params or {}).items())
        path_u = cfg["list_url"].split("?")[0].replace("{PAGE}", str(page_num)).replace("{PAGE0}", str(int(page_num) - 1)).replace("{OFFSET}", str((int(page_num) - 1) * int(ps_eff)))
        req_url = path_u + ("?" + urllib.parse.urlencode(merged_q, doseq=True) if merged_q else "")
        return {"req_url": req_url, "method": "GET", "body_form_str": None, "body_is_json": False, "referer": referer, "extra_headers": extra_headers}
    # POST
    body_d = _replace_page(bt, page_num, bool(cfg.get("body_is_json")), ps_eff)
    if isinstance(body_d, dict):
        body_d = {k: v for k, v in body_d.items() if v is not None}
    if fam == "gz12345":
        extra_headers.setdefault("X-Requested-With", "XMLHttpRequest")
    if fam == "wlwz_ajax":
        extra_headers.setdefault("X-Requested-With", "XMLHttpRequest")
    if cfg.get("body_is_json"):
        extra_headers.setdefault("Accept", "application/json, text/javascript, */*; q=0.01")
    return {"req_url": cfg["list_url"], "method": "POST",
            "body_form_str": json.dumps(body_d, ensure_ascii=False), "body_is_json": bool(cfg.get("body_is_json")),
            "referer": referer, "extra_headers": extra_headers}


def build_detail_task_spec(cfg: dict, item: dict) -> dict | None:
    fam = cfg["family"]
    if fam == "beijing_hdjl":
        du = (item.get("detail_url") or "").strip()
        if not du:
            return None
        return {
            "req_url": du, "method": "GET", "body_form_str": None, "body_is_json": False,
            "referer": cfg.get("referer") or cfg["list_url"],
            "extra_headers": dict(cfg.get("extra_headers") or {}),
            "detail_key_url": du,
        }
    if fam in ("json_mapped", "html_mapped") or (fam == "html_static_list" and (cfg.get("use_html_mapped") or cfg.get("detail_api"))):
        import p95_message_adapters as _p95a
        return _p95a.build_mapped_detail_spec(cfg, item, cfg["list_url"])
    if item.get("inline_complete") and not item.get("wlwz_id"):
        return None
    if item.get("wlwz_id"):
        du = cfg["list_url"].split("?")[0]
        # nc.gov.cn getinfoAjax sibling endpoint from script
        api = cfg.get("wlwz_detail_api") or "https://www.nc.gov.cn/u/api/wlwz/getinfoAjax"
        return {"req_url": api, "method": "POST", "body_form_str": json.dumps({"id": item["wlwz_id"]}, ensure_ascii=False),
                "body_is_json": False, "referer": cfg.get("referer") or "https://www.nc.gov.cn/ncszf/hygqhdjl/2021_xjlist.shtml",
                "extra_headers": {"X-Requested-With": "XMLHttpRequest", "Accept": "application/json, text/javascript, */*; q=0.01"},
                "detail_key_url": du + ("&" if "?" in du else "?") + "wlwz_id=" + urllib.parse.quote(str(item["wlwz_id"]))}
    du = item.get("detail_url")
    if not du:
        return None
    if fam == "igi":
        # detail_api_hint in script may be list endpoint; ensure method=viewGovmsgbox JSON endpoint used
        return {"req_url": du, "method": "GET", "body_form_str": None, "body_is_json": False,
                "referer": cfg.get("referer") or cfg["list_url"], "extra_headers": {}, "detail_key_url": du}
    return {"req_url": du, "method": "GET", "body_form_str": None, "body_is_json": False,
            "referer": cfg.get("referer") or cfg["list_url"], "extra_headers": {}, "detail_key_url": du}


def parse_generic_html_list(body: bytes, final_url: str, cfg: dict | None = None) -> list[dict]:
    doc, _ = parse_html_doc(body)
    items = []
    if doc is None:
        return items
    host = (urllib.parse.urlparse(final_url).hostname or "").lower()
    seen = set()
    js_tmpl = (cfg or {}).get("js_detail_url_template")
    js_re_s = (cfg or {}).get("js_link_regex") or r"detail\(['\"]([^'\"]+)['\"]\)"
    js_re = re.compile(js_re_s) if js_tmpl else None
    for a in doc.xpath("//ul//a[@href] | //table//a[@href]"):
        href = str(a.get("href") or "").strip()
        if not href or href.lower().startswith(("mailto:", "#")):
            continue
        if href.lower().startswith("javascript:"):
            if not (js_tmpl and js_re):
                continue
            mj = js_re.search(href)
            if not mj or not mj.group(1):
                continue
            sc_qs = urllib.parse.parse_qs(urllib.parse.urlparse(final_url).query).get("siteCode", [str((cfg or {}).get("site_code_default") or "")])[0]
            u_str = str(js_tmpl).replace("{id}", urllib.parse.quote(str(mj.group(1)), safe="")).replace("{siteCode}", urllib.parse.quote(str(sc_qs), safe=""))
            u = urllib.parse.urljoin(final_url, u_str)
        else:
            u = urllib.parse.urljoin(final_url, href)
        pu = urllib.parse.urlparse(u)
        if (pu.hostname or "").lower() != host:
            continue
        if not js_tmpl and not re.search(r"\.(shtml|html|htm)(\?|$)|t20|infoId=|id=|\d{6,}", u, re.I):
            continue
        title = clean_html_text(a.get("title") or a.text_content())
        parent_txt = ""
        p = a
        tr_el = None
        for _ in range(3):
            p = p.getparent() if p is not None else None
            if p is not None and p.tag == "tr" and tr_el is None:
                tr_el = p
            if p is not None and p.tag in ("li", "tr", "div"):
                parent_txt = clean_html_text(p.text_content())
                break
        if len(title) < 4 and tr_el is not None:
            tds = tr_el.xpath("./td")
            idx_t = int((cfg or {}).get("title_td_index") or 0) if (cfg or {}).get("js_detail_url_template") else -1
            if 0 <= idx_t < len(tds):
                title = clean_html_text(tds[idx_t].text_content())
        m_d = re.search(r"20\d{2}[-/年\.]\d{1,2}[-/月\.]\d{1,2}", parent_txt or "")
        pd_s = parse_date_iso(m_d.group(0)) if m_d else None
        if u in seen or len(title) < 4:
            continue
        seen.add(u)
        items.append({"detail_url": u, "external_id": u, "title": title, "body": "", "post_date": pd_s})
        if len(items) >= 30:
            break
    return items

def strip_json_keys_recursive_bytes(body: bytes, drop_keys: list | None, required: bool = False) -> tuple[bytes, bool]:
    """Return (sanitized_json_bytes, ok). Never mutates input; on failure returns ok=False (caller fail-closes when required)."""
    if not drop_keys:
        return body, True
    try:
        obj = json.loads(body.decode("utf-8", "replace"))
        ks = {str(k) for k in drop_keys}

        def _walk(n):
            if isinstance(n, dict):
                for k in list(n.keys()):
                    if k in ks:
                        n.pop(k, None)
                    else:
                        _walk(n[k])
            elif isinstance(n, list):
                for x in n:
                    _walk(x)

        _walk(obj)
        return json.dumps(obj, ensure_ascii=False).encode("utf-8"), True
    except Exception:
        return b"", False


def strip_html_elements_by_id_bytes(body: bytes, element_ids: list | None, required: bool = False) -> tuple[bytes, bool]:
    """Clear text & children of elements with given id values before any disk write or parsing."""
    if not element_ids:
        return body, True
    try:
        import lxml.html as _lh
        doc = _lh.fromstring(body.decode("utf-8", "ignore") or "<html></html>")
        for eid in element_ids:
            safe_eid = str(eid or "").replace("'", "")
            if not safe_eid:
                continue
            for nd in doc.xpath(f"//*[@id='{safe_eid}']"):
                for ch in list(nd):
                    nd.remove(ch)
                nd.text = ""
        return _lh.tostring(doc, encoding="utf-8", method="html"), True
    except Exception:
        return b"", False


class MessageExtension:
    def __init__(self, con: sqlite3.Connection, work_dir: Path, city_meta: dict, hi: Any = None, redactor: Any = None):
        self.con = con
        self.work = Path(work_dir)
        self.msg_root = self.work / "msg_sources"
        for sub in ("raw", "exports"):
            (self.msg_root / sub).mkdir(parents=True, exist_ok=True)
        self.city_meta = city_meta
        self._hi = hi
        if redactor is None:
            import sys
            for _p in (
                "/home/ubuntu/rads_phase90_code_v2/data-pipeline/src",
                "/root/autodl-tmp/p93_persistent/home_ubuntu/rads_phase90_code_v2/data-pipeline/src",
                "/ssd/rads_phase92_code",
                "/root/autodl-tmp/p93_persistent/ssd/rads_phase92_code",
            ):
                if os.path.isdir(_p) and _p not in sys.path:
                    sys.path.insert(0, _p)
            _cur_pr = os.environ.get("NATIONAL_PRIVACY_RULES") or ""
            if not os.path.isfile(_cur_pr):
                for _pr in (
                    "/root/autodl-tmp/p93_persistent/ssd/rads_phase92_code/configs/privacy_rules.yaml",
                    "/ssd/rads_phase92_code/configs/privacy_rules.yaml",
                ):
                    if os.path.isfile(_pr):
                        os.environ["NATIONAL_PRIVACY_RULES"] = _pr
                        break
            from collection.phase9 import privacy_guard as _pg
            from collection.phase9 import hashes as _hs
            self.pg = _pg
            self.hs = _hs
        else:
            self.pg = redactor["pg"]
            self.hs = redactor["hs"]
        ensure_queue_columns(self.con)
        self._init_db()

    @property
    def hi(self):
        if self._hi is None:
            from collection.phase9.hashes import HistoricalHashIndex
            self._hi = HistoricalHashIndex(Path("/ssd/rads_phase90/reference/historical_index_v2"))
        return self._hi

    def _init_db(self) -> None:
        self.con.executescript(
            """
            CREATE TABLE IF NOT EXISTS msg_source_cfg (
                source_key TEXT PRIMARY KEY, family TEXT, city_name TEXT, province TEXT, city_id TEXT,
                config_json TEXT NOT NULL, status TEXT NOT NULL DEFAULT 'ACTIVE', blocked_reason TEXT,
                pages_done INTEGER DEFAULT 0, total_pages_hint INTEGER, last_list_epoch REAL,
                items_new_clean INTEGER DEFAULT 0, items_detail_enriched INTEGER DEFAULT 0,
                items_hist_dup INTEGER DEFAULT 0, items_pii_quar INTEGER DEFAULT 0,
                items_dedup_events INTEGER DEFAULT 0, last_note TEXT, updated_at TEXT
            );
            CREATE TABLE IF NOT EXISTS msg_pages (
                source_key TEXT, page_cursor TEXT, ids_digest TEXT, items_count INTEGER, first_completed_at TEXT,
                PRIMARY KEY (source_key, page_cursor, ids_digest)
            );
            CREATE INDEX IF NOT EXISTS idx_msg_pages_digest ON msg_pages(source_key, ids_digest);
            CREATE TABLE IF NOT EXISTS msg_records (
                record_id TEXT PRIMARY KEY,
                msg_source_key TEXT, identity_key TEXT, identity_key_type TEXT, external_id TEXT,
                content_date_hash TEXT, norm_body_hash TEXT, post_date TEXT,
                detail_url TEXT, source_url TEXT, city_name TEXT, province TEXT, city_id TEXT,
                has_reply INTEGER NOT NULL DEFAULT 0, detail_enriched INTEGER NOT NULL DEFAULT 0,
                in_historical INTEGER NOT NULL DEFAULT 0, in_clean_candidates INTEGER NOT NULL DEFAULT 1,
                candidate_tier TEXT NOT NULL DEFAULT 'LIST_BODY_VERIFIED',
                masked_json TEXT NOT NULL, first_saved_at TEXT, updated_at TEXT
            );
            CREATE INDEX IF NOT EXISTS idx_msg_records_durl ON msg_records(detail_url);
            CREATE INDEX IF NOT EXISTS idx_msg_records_cd ON msg_records(content_date_hash);
            CREATE INDEX IF NOT EXISTS idx_msg_records_clean ON msg_records(in_clean_candidates, in_historical);
            CREATE TABLE IF NOT EXISTS msg_event_once (
                event_key TEXT PRIMARY KEY, created_at TEXT
            );
            """
        )
        self.con.commit()

    def _city_resolve(self, city_name: str | None, province: str | None) -> tuple[str | None, str, str, str, bool]:
        by_name = getattr(self, "_by_name", None)
        if by_name is None:
            by_name = {}
            for cid, m in self.city_meta.items():
                by_name[m["city_name"]] = cid
                if m["city_name"].endswith("市"):
                    by_name.setdefault(m["city_name"][:-1], cid)
            self._by_name = by_name
        if city_name:
            for cand in (city_name, city_name + "市" if not city_name.endswith("市") else city_name, city_name[:-1] if city_name.endswith("市") else city_name):
                if cand in by_name:
                    cid = by_name[cand]
                    cm = self.city_meta[cid]
                    return cid, cm["city_name"], cm.get("province") or (province or ""), "MATCHED_289_REPORT_CITY", True
        return None, city_name or "", province or "", "CITY_NAME_KNOWN_NOT_IN_289_SET" if city_name else "UNMAPPED_CITY", False

    def _event_once(self, key: str) -> bool:
        cur = self.con.execute("INSERT OR IGNORE INTO msg_event_once(event_key, created_at) VALUES (?,?)", (key, utc_iso()))
        return cur.rowcount > 0

    def _bump_counter(self, source_key: str, col: str, amount: int = 1) -> None:
        assert col in ("items_new_clean", "items_detail_enriched", "items_hist_dup", "items_pii_quar", "items_dedup_events")
        self.con.execute(f"UPDATE msg_source_cfg SET {col}={col}+?, updated_at=? WHERE source_key=?", (amount, utc_iso(), source_key))

    def mark_source_blocked(self, source_key: str, reason: str) -> None:
        self.con.execute(
            "UPDATE msg_source_cfg SET status='BLOCKED_REFUSED', blocked_reason=?, updated_at=? WHERE source_key=?",
            (reason[:250], utc_iso(), source_key),
        )
        self.con.execute(
            "UPDATE queue SET status='SKIPPED_SOURCE_BLOCKED', note=? WHERE msg_source_key=? AND status IN ('PENDING','RUNNING')",
            (f"source permanently refused ({reason[:120]}); cancelled without fetch", source_key),
        )
        self.con.commit()

    def set_source_status(self, source_key: str, status: str, note: str = "") -> None:
        self.con.execute(
            "UPDATE msg_source_cfg SET status=?, last_note=?, updated_at=? WHERE source_key=?",
            (status, note[:250], utc_iso(), source_key),
        )
        if status in ("STOPPED_PARSER_MISMATCH", "STOPPED_HTTP_404", "STOPPED_HTTP_500", "STOPPED_HTTP_502"):
            self.con.execute(
                "UPDATE queue SET status='SKIPPED_SOURCE_STOPPED', note=? WHERE msg_source_key=? AND status='PENDING' AND kind='msg_list'",
                (f"source stopped ({status}); remaining list pages skipped", source_key),
            )
        self.con.commit()

    def get_source_cfg(self, source_key: str) -> tuple[dict, str]:
        r = self.con.execute("SELECT config_json, status FROM msg_source_cfg WHERE source_key=?", (source_key,)).fetchone()
        if not r:
            return {}, "MISSING"
        return json.loads(r[0]), r[1]

    def save_source_cfg(self, source_key: str, cfg: dict) -> None:
        self.con.execute("UPDATE msg_source_cfg SET config_json=?, updated_at=? WHERE source_key=?", (json.dumps(cfg, ensure_ascii=False), utc_iso(), source_key))
        self.con.commit()

    def enqueue_msg_task(
        self,
        source_key: str,
        kind: str,
        spec: dict,
        page_num: int | None,
        priority: float,
        msg_extra: dict,
        city_id: str | None,
        cycle_tag: str = "init",
        allow_refetch_done_list: bool = False,
    ) -> bool:
        cfg_row = self.con.execute("SELECT status FROM msg_source_cfg WHERE source_key=?", (source_key,)).fetchone()
        if not cfg_row or cfg_row[0] == "BLOCKED_REFUSED":
            return False
        method = (spec.get("method") or "GET").upper()
        req_url = spec["req_url"]
        body_form_str = spec.get("body_form_str")
        task_sig = sha256_hex(f"{method}|{req_url}|{body_form_str or ''}")

        # source pending caps
        gpend = self.con.execute("SELECT COUNT(*) FROM queue WHERE status IN ('PENDING','RUNNING')").fetchone()[0]
        if gpend >= MAX_PENDING_GLOBAL:
            return False
        spend = self.con.execute("SELECT COUNT(*) FROM queue WHERE msg_source_key=? AND status IN ('PENDING','RUNNING')", (source_key,)).fetchone()[0]
        if spend >= MAX_PENDING_PER_SOURCE:
            return False

        statuses = [r[0] for r in self.con.execute("SELECT status FROM queue WHERE task_sig=?", (task_sig,)).fetchall()]
        for st in statuses:
            if st in ("PENDING", "RUNNING"):
                return False
            if st in ("SKIPPED_ROBOTS", "BLOCKED_HOST", "BLOCKED_SOURCE_WAF", "SKIPPED_SOURCE_BLOCKED", "STOPPED_SOURCE_REFUSED"):
                return False
            if st.startswith("DONE") and kind == "msg_detail":
                return False
            if st.startswith("DONE") and kind != "msg_detail" and not allow_refetch_done_list:
                return False

        qkey = f"{req_url}{'&' if '?' in req_url else '?'}__p92q={sha256_hex(task_sig + '|' + cycle_tag + '|' + str(time.time()))[:20]}"
        now_iso = utc_iso()
        added_sortable = f"{time.time():.6f}"
        self.con.execute(
            """INSERT INTO queue(url,kind,depth,priority,status,attempts,added_at,method,req_url,body_form,body_is_json,referer,msg_source_key,msg_extra,task_sig)
               VALUES (:url, :kind, 0, :priority, 'PENDING', 0, :added_at, :method, :req_url, :body_form, :body_is_json, :referer, :msg_source_key, :msg_extra, :task_sig)""",
            {
                "url": qkey, "kind": kind, "priority": float(priority), "added_at": added_sortable,
                "method": method, "req_url": req_url, "body_form": body_form_str,
                "body_is_json": 1 if spec.get("body_is_json") else 0, "referer": spec.get("referer"),
                "msg_source_key": source_key, "msg_extra": json.dumps(msg_extra, ensure_ascii=False), "task_sig": task_sig,
            },
        )
        if city_id and str(city_id) in self.city_meta:
            self.con.execute("INSERT OR IGNORE INTO queue_city(url,city_id,priority) VALUES (?,?,?)", (qkey, str(city_id), float(priority)))
        self.con.commit()
        return True

    # ---------------- Ingest & upsert masked candidate rows ----------------

    def _redact_fields(self, title_c: str, body_c: str, reply_c: str, dept_c: str) -> tuple[dict, bool, str]:
        tm, ti = self.pg.redact_and_check(title_c or "")
        bm, bi = self.pg.redact_and_check(body_c or "")
        rm, ri = self.pg.redact_and_check(reply_c or "")
        dm, di = self.pg.redact_and_check(dept_c or "")
        ok = bool(ti["pass"] and bi["pass"] and ri["pass"] and di["pass"])
        return {"title": tm, "body": bm, "reply": rm, "dept": dm}, ok, str(bi.get("rules_version") or "phase2-privacy-v0.2.2")

    def _compute_hashes(self, title_c: str, body_c: str, reply_c: str, dept_c: str, cat_c: str, pd_s: str) -> tuple[str, str, str | None]:
        cd_hex = self.hs.content_date_hash_v2(title_c, body_c, pd_s)
        ch_hex = self.hs.content_hash_phase1(title=title_c, body=body_c, reply_body=reply_c or None, department_raw=dept_c or None,
                                             message_date=pd_s, reply_date=None, raw_category=cat_c or None)
        nb_hex = self.hs.normalized_body_hash(body_c)
        return cd_hex, ch_hex, nb_hex

    def _base_identity(self, detail_url: str, cd_hex: str) -> tuple[str, str, str, str]:
        if detail_url and detail_url.startswith("http"):
            try:
                from national_agent.pipeline.normalization import is_stable_link, normalize_link
                link_n = normalize_link(detail_url)
                if link_n and is_stable_link(link_n) and "__p92q=" not in link_n:
                    ik = sha256_hex("link|" + link_n)
                    rec_id = "rec_" + sha256_hex("record|" + ik)[:32]
                    msg_id = "msg_" + sha256_hex("message|" + ik)[:32]
                    return ik, "original_link", rec_id, msg_id
            except Exception:
                pass
        ik = sha256_hex("content_date|" + cd_hex)
        rec_id = "rec_" + sha256_hex("record|" + ik)[:32]
        msg_id = "msg_" + sha256_hex("message|" + ik)[:32]
        return ik, "content_date_sha256", rec_id, msg_id

    def _find_existing_record(self, record_id: str, detail_url: str) -> tuple[str, dict] | None:
        r = self.con.execute("SELECT record_id, masked_json, in_historical FROM msg_records WHERE record_id=?", (record_id,)).fetchone()
        if r is None and detail_url:
            r = self.con.execute("SELECT record_id, masked_json, in_historical FROM msg_records WHERE detail_url=? ORDER BY first_saved_at ASC LIMIT 1", (detail_url,)).fetchone()
        if r is None:
            return None
        return r[0], json.loads(r[1])

    def ingest_items(
        self, items: list[dict], source_key: str, cfg: dict, is_list: bool,
        precomputed_hist: list[tuple[bool, bool]] | None = None,
    ) -> dict[str, int]:
        """Ingest raw (RAM-only) item dicts. Returns counts dict. Never writes unmasked text to DB/disk."""
        stats = {"new_clean": 0, "new_clean_2026": 0, "updated_existing": 0, "hist_dup": 0, "pii_quar": 0, "skipped_tiny_or_nodate": 0, "dup_dedup_logged": 0, "page_hist_dup": 0, "page_pii_quar": 0}
        if not items:
            return stats
        # Precompute cleaned strings & hashes in RAM only
        prepped = []
        for it in items:
            title_c = clean_html_text(it.get("title"))
            body_c = clean_html_text(it.get("body"))
            reply_c = clean_html_text(it.get("reply"))
            dept_c = clean_html_text(it.get("dept"))
            cat_c = clean_html_text(it.get("category"))
            pd_s = parse_date_iso(it.get("post_date"))
            rd_s = parse_date_iso(it.get("reply_date"))
            prepped.append((it, title_c, body_c, reply_c, dept_c, cat_c, pd_s, rd_s))

        valid_idx = [i for i, x in enumerate(prepped) if len(x[2]) >= 4 and x[6]]
        if precomputed_hist is None:
            cd_list = []
            ch_list = []
            for i in valid_idx:
                x = prepped[i]
                cd_hex, ch_hex, _ = self._compute_hashes(x[1], x[2], x[3], x[4], x[5], x[6])
                x_cd = cd_hex
                prepped[i] = (*x, x_cd, ch_hex)
                cd_list.append(x_cd)
                ch_list.append(ch_hex)
            cd_flags = self.hi.contains_content_date(cd_list).tolist() if cd_list else []
            ch_flags = self.hi.contains_content_hash(ch_list).tolist() if ch_list else []
            hist_map = {idx: (bool(a), bool(b)) for idx, a, b in zip(valid_idx, cd_flags, ch_flags)}
        else:
            hist_map = {idx: precomputed_hist[k] for k, idx in enumerate(valid_idx)} if len(precomputed_hist) == len(valid_idx) else {}
        hash_cache = {idx: (prepped[idx][8], prepped[idx][9]) for idx in valid_idx}

        src_r = self.con.execute("SELECT city_name, province, city_id FROM msg_source_cfg WHERE source_key=?", (source_key,)).fetchone()
        cfg_cn = src_r[0] if src_r else cfg.get("city_name")
        cfg_pv = src_r[1] if src_r else cfg.get("province")

        for idx, row_p in enumerate(prepped):
            it, title_c, body_c, reply_c, dept_c, cat_c, pd_s, rd_s = row_p[:8]
            detail_url = (it.get("detail_url") or "").strip()
            external_id = str(it.get("external_id") or "")
            src_url = it.get("source_url") or detail_url or ""

            if len(body_c) < 4 or not pd_s or is_placeholder_id_body(body_c, external_id):
                stats["skipped_tiny_or_nodate"] += 1
                if is_placeholder_id_body(body_c, external_id):
                    stats["page_id_placeholder_body_skip"] = int(stats.get("page_id_placeholder_body_skip") or 0) + 1
                continue

            cd_hex, ch_hex = hash_cache.get(idx, (None, None))
            if cd_hex is None:
                cd_hex, ch_hex, _ = self._compute_hashes(title_c, body_c, reply_c, dept_c, cat_c, pd_s)
            is_hist_cd, is_hist_ch = hist_map.get(idx, (False, False))
            is_hist = bool(is_hist_cd or is_hist_ch)

            # Use item-level detail_url only when the item actually has its own URL; pure inline list rows without
            # per-item URLs must use content_date_hash identity (otherwise all rows share list URL and collapse into 1 row).
            ik, ikt, record_id, message_id = self._base_identity(detail_url if detail_url else "", cd_hex)
            existing = self._find_existing_record(record_id, detail_url)

            if is_hist:
                stats["page_hist_dup"] += 1
                if self._event_once(f"histdup:{cd_hex}"):
                    self._bump_counter(source_key, "items_hist_dup", 1)
                    stats["hist_dup"] += 1
                if existing is not None:
                    ex_rid, ex_json = existing
                    ex_json["in_historical"] = True
                    ex_json["in_clean_candidates"] = False
                    ex_json["candidate_tier"] = "VERIFIED_HISTORICAL_AT_RECHECK"
                    self.con.execute(
                        "UPDATE msg_records SET in_historical=1, in_clean_candidates=0, candidate_tier=?, masked_json=?, updated_at=? WHERE record_id=?",
                        ("VERIFIED_HISTORICAL_AT_RECHECK", json.dumps(ex_json, ensure_ascii=False), utc_iso(), ex_rid),
                    )
                    self.con.commit()
                continue

            # Redact fields now (needed both for new rows and merges)
            m_fields, pii_ok, rule_ver = self._redact_fields(title_c, body_c, reply_c, dept_c)
            nb_hex = self.hs.normalized_body_hash(body_c)

            eff_days = None
            eff_st = "NO_VALID_REPLY_DATE"
            if rd_s and pd_s:
                try:
                    dd = (dt.date.fromisoformat(rd_s) - dt.date.fromisoformat(pd_s)).days
                    if dd >= 0:
                        eff_days = dd
                        eff_st = "OK"
                    else:
                        eff_st = "NEGATIVE_INTERVAL"
                except Exception:
                    pass

            cn_hint = it.get("city_name") or cfg_cn
            pv_hint = it.get("province") or cfg_pv
            cid_r, cname_r, prov_r, map_st, valid_city = self._city_resolve(cn_hint, pv_hint)

            if existing is not None:
                ex_rid, ex_json = existing
                # Merge masked-only fields (never unmasked)
                merged = dict(ex_json)
                for k_m, k_d in (("title", "title_masked"), ("body", "content_masked"), ("reply", "reply_masked"), ("dept", "department_masked")):
                    nv = m_fields[k_m] if pii_ok else ""
                    ov = ex_json.get(k_d) or ""
                    if nv and (not ov or (not is_list and k_m in ("body", "reply", "dept"))):
                        merged[k_d] = nv
                        merged[{"title": "title", "body": "content", "reply": "reply", "dept": "dept"}[k_m]] = nv
                if pii_ok and (m_fields["reply"] or ex_json.get("reply_masked")):
                    if rd_s:
                        merged["reply_date"] = rd_s
                        merged["first_reply_date"] = rd_s
                    merged["has_reply"] = bool(merged.get("reply_masked"))
                if rd_s and not merged.get("reply_date"):
                    merged["reply_date"] = rd_s
                if not merged.get("post_date") and pd_s:
                    merged["post_date"] = pd_s
                if it.get("publish_date") and not merged.get("publish_date"):
                    merged["publish_date"] = it["publish_date"]
                if it.get("post_date_caliber"):
                    merged["post_date_caliber"] = it["post_date_caliber"]
                if eff_days is not None and merged.get("response_efficiency_days") is None:
                    merged["response_efficiency_days"] = eff_days
                    merged["first_reply_interval_days"] = eff_days
                    merged["response_efficiency_status"] = eff_st
                new_tier = ex_json.get("candidate_tier") or "LIST_BODY_VERIFIED"
                if not is_list:
                    new_tier = "DETAIL_VERIFIED"
                    detail_enriched = 1
                    if self._event_once(f"enrich:{ex_rid}"):
                        self._bump_counter(source_key, "items_detail_enriched", 1)
                else:
                    detail_enriched = 1 if ex_json.get("detail_enriched") else 0
                merged["candidate_tier"] = new_tier
                merged["detail_enriched"] = bool(detail_enriched)
                merged["reply_enrichment_pending"] = not bool(merged.get("reply_masked")) and not bool(detail_enriched)
                self.con.execute(
                    "UPDATE msg_records SET masked_json=?, has_reply=?, detail_enriched=?, candidate_tier=?, updated_at=? WHERE record_id=?",
                    (json.dumps(merged, ensure_ascii=False), 1 if merged.get("reply_masked") else 0, detail_enriched, new_tier, utc_iso(), ex_rid),
                )
                self.con.commit()
                stats["updated_existing"] += 1
                continue

            # Brand-new canonical candidate row for this item
            has_reply = bool(m_fields["reply"])
            tier = "DETAIL_VERIFIED" if not is_list else "LIST_BODY_VERIFIED"
            rec_dict = {
                "schema_version": SCHEMA_VERSION,
                "message_id": message_id, "record_id": record_id, "record_key": ik,
                "identity_key": ik, "identity_key_type": ikt,
                "source_id": f"online_msg__{cfg.get('family', 'msg')}__{(urllib.parse.urlparse(src_url or cfg.get('list_url', '')).hostname or 'gov')}",
                "platform_id": urllib.parse.urlparse(src_url or cfg.get("list_url", "")).hostname or "",
                "platform_key": f"online_msg__{source_key}",
                "msg_source_key": source_key, "source_family": cfg.get("family", ""),
                "external_id": external_id, "source_url": src_url or detail_url,
                "title_masked": m_fields["title"], "content_masked": m_fields["body"], "reply_masked": m_fields["reply"] or None,
                "title": m_fields["title"], "content": m_fields["body"], "reply": m_fields["reply"] or None,
                "department_masked": m_fields["dept"] or None, "reply_unit": m_fields["dept"] or None, "dept": m_fields["dept"] or None,
                "post_date": pd_s, "reply_date": rd_s, "first_reply_date": rd_s,
                "publish_date": it.get("publish_date") or None,
                "post_date_caliber": it.get("post_date_caliber") or cfg.get("post_date_caliber") or "MESSAGE_DATE_FIELD",
                "response_efficiency_days": eff_days, "first_reply_interval_days": eff_days,
                "response_efficiency_status": eff_st, "response_efficiency_basis": "calendar_days_reply_date_minus_post_date_masked_candidate",
                "province": prov_r, "city": cname_r, "city_name": cname_r, "reporting_city_id": cid_r,
                "mapping_status": map_st, "valid_for_city": bool(valid_city),
                "ctype_raw": cat_c or None, "category": cat_c or None, "platform_status_raw": None,
                "dataset_origin": "online_public_message_p92", "in_historical": False, "in_new_source": True,
                "is_canonical_in_unified": True, "synthetic": False, "text_values_are_masked": True,
                "masked_text_rule_version": rule_ver,
                "classification_status": "PENDING_ANNOTATION", "label_source": "unlabeled_pending_annotation_paid_api_paused",
                "attribute_label_source": "pending_batch_annotation",
                "topic_l1": None, "topic_l1_id": None, "topic_l1_name": None,
                "topic_l2": None, "topic_l2_id": None, "topic_l2_name": None,
                "nature": None, "nature_label_status": "PENDING_ANNOTATION",
                "sentiment": None, "sentiment_label_status": "PENDING_ANNOTATION",
                "response_mode": None, "response_mode_label_status": "PENDING_ANNOTATION",
                "statistics_eligible": False,
                "batch_id": "p92_online_" + utc_iso()[:10], "imported_at": utc_iso(), "collected_at": utc_iso(),
                "content_date_hash": cd_hex, "content_hash": ch_hex, "norm_body_hash": nb_hex,
                "version_no": 1, "is_current": True,
                "candidate_tier": tier, "detail_enriched": not is_list,
                "reply_enrichment_pending": not has_reply and is_list,
                "in_clean_candidates": True,
            }

            in_clean = 1
            final_tier = tier
            if not pii_ok:
                stats["page_pii_quar"] += 1
                in_clean = 0
                final_tier = "PII_RESIDUAL_QUARANTINE"
                rec_dict["in_clean_candidates"] = False
                rec_dict["candidate_tier"] = final_tier
                rec_dict["is_canonical_in_unified"] = False
                if self._event_once(f"piiq:{record_id}"):
                    self._bump_counter(source_key, "items_pii_quar", 1)
                    stats["pii_quar"] += 1

            # Cross-record content_date_hash dedupe tracking (keep in per-source view, link for unified dedupe)
            dup_r = self.con.execute(
                "SELECT record_id FROM msg_records WHERE content_date_hash=? AND in_historical=0 AND record_id!=? ORDER BY first_saved_at ASC LIMIT 1",
                (cd_hex, record_id),
            ).fetchone()
            cross_dup_of = dup_r[0] if dup_r else None
            rec_dict["same_content_date_existing_record_id"] = cross_dup_of

            self.con.execute(
                """INSERT OR REPLACE INTO msg_records
                   (record_id, msg_source_key, identity_key, identity_key_type, external_id, content_date_hash, norm_body_hash,
                    post_date, detail_url, source_url, city_name, province, city_id, has_reply, detail_enriched, in_historical,
                    in_clean_candidates, candidate_tier, masked_json, first_saved_at, updated_at)
                   VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (record_id, source_key, ik, ikt, external_id, cd_hex, nb_hex, pd_s, detail_url, src_url,
                 cname_r, prov_r, cid_r, 1 if has_reply else 0, 1 if (not is_list and in_clean) else 0, 0, in_clean,
                 final_tier, json.dumps(rec_dict, ensure_ascii=False), utc_iso(), utc_iso()),
            )
            if in_clean:
                self._bump_counter(source_key, "items_new_clean", 1)
                stats["new_clean"] += 1
                if pd_s and str(pd_s) >= "2026-01-01":
                    stats["new_clean_2026"] += 1
                if not is_list:
                    if self._event_once(f"enrich:{record_id}"):
                        self._bump_counter(source_key, "items_detail_enriched", 1)
            self.con.commit()
        return stats

    # ---------------- Task execution inside GlobalCollector (all HTTP rate-gated by gc) ----------------

    def run_task(self, gc: Any, row: Any) -> bool:
        source_key = row["msg_source_key"]
        orig_kind = row["kind"]
        kind = orig_kind
        if kind == "msg_reply_refresh":
            kind = "msg_detail"
        qurl = row["url"]
        now_iso = utc_iso()

        src_row = self.con.execute("SELECT status, config_json FROM msg_source_cfg WHERE source_key=?", (source_key,)).fetchone()
        if not src_row:
            self.con.execute("UPDATE queue SET status='SKIPPED_SOURCE_STOPPED', note='missing msg_source_cfg' WHERE url=?", (qurl,))
            self.con.commit()
            return True
        src_status, cfg_json = src_row[0], src_row[1]
        cfg = json.loads(cfg_json)
        fam = cfg.get("family") or "jpaas"

        if src_status == "BLOCKED_REFUSED":
            self.con.execute("UPDATE queue SET status='SKIPPED_SOURCE_BLOCKED', note='source already BLOCKED_REFUSED' WHERE url=?", (qurl,))
            self.con.commit()
            return True
        if src_status == "CANDIDATE_REJECTED":
            self.con.execute("UPDATE queue SET status='SKIPPED_SOURCE_STOPPED', note='candidate source rejected by p95 gate' WHERE url=?", (qurl,))
            self.con.commit()
            return True
        probe_iso = bool(src_status == "CANDIDATE_PROBE")

        req_url = row["req_url"] or qurl
        method = (row["method"] or "GET").upper()
        body_form = json.loads(row["body_form"]) if row["body_form"] else None
        body_is_json = bool(row["body_is_json"])
        referer = row["referer"] or cfg.get("referer") or req_url
        extra = json.loads(row["msg_extra"]) if row["msg_extra"] else {}

        # Pre-fetch 2026 relevance gates for msg_detail (zero network on skip; msg_reply_refresh exempt).
        if kind == "msg_detail" and orig_kind != "msg_reply_refresh":
            now_s = utc_iso()
            if src_status.startswith("STOPPED") and not probe_iso:
                self.con.execute(
                    "UPDATE queue SET status='SKIPPED_SOURCE_STOPPED', note=?, fetched_at=? WHERE url=? AND status IN ('PENDING','RUNNING')",
                    ("stopped_source_detail_not_fetched_zero_network", now_s, qurl),
                )
                self.con.commit()
                return True
            if not probe_iso and not cfg.get("allow_pre2026_detail"):
                fb_pd = (extra.get("fallback") or {}).get("post_date") if isinstance(extra.get("fallback"), dict) else None
                if is_pre2026_date_str(fb_pd):
                    self.con.execute(
                        "UPDATE queue SET status='CANCELLED_PRE2026_DETAIL', note=?, fetched_at=? WHERE url=? AND status IN ('PENDING','RUNNING')",
                        ("pre2026_post_date_in_list_metadata_zero_network", now_s, qurl),
                    )
                    self.con.commit()
                    return True
            if not probe_iso and not cfg.get("skip_detail_dedup_prefetch_guard"):
                try:
                    fb_g = extra.get("fallback") if isinstance(extra.get("fallback"), dict) else {}
                    dk_g = str(extra.get("detail_key_url") or "").strip()
                    item_du_g = str(fb_g.get("detail_url") or "").strip()
                    vals_g = tuple(sorted({v for v in (qurl, dk_g, item_du_g) if v and len(v) > 8}))
                    row_g = None
                    if vals_g:
                        ph = ",".join("?" for _ in vals_g)
                        row_g = self.con.execute(
                            f"SELECT 1 FROM msg_records WHERE COALESCE(detail_enriched,0)=1 AND in_clean_candidates=1 AND in_historical=0 "
                            f"AND (detail_url IN ({ph}) OR source_url IN ({ph})) LIMIT 1",
                            vals_g + vals_g,
                        ).fetchone()
                except Exception:
                    row_g = None
                if row_g:
                    self.con.execute(
                        "UPDATE queue SET status='DONE_MSG_DETAIL', http_status=NULL, note=?, fetched_at=? WHERE url=? AND status IN ('PENDING','RUNNING')",
                        (json.dumps({"new_clean": 0, "updated_existing": 0, "hist_dup": 0, "skipped_already_enriched_clean": 1}, ensure_ascii=False), now_s, qurl),
                    )
                    self.con.commit()
                    return True

        page_num = int(extra.get("page") or 1)
        priority = float(row["priority"] or PRIORITY_LIST)
        cycle_tag = str(extra.get("cycle_tag") or "init")

        gc.db.con.execute("UPDATE queue SET status='RUNNING' WHERE url=?", (qurl,))
        gc.db.con.commit()
        gc.heartbeat("RUNNING", current_url=req_url, current_kind=f"{kind}:{fam}", current_source=source_key)

        # robots check (rate-gated inside gc; fail-closed)
        try:
            ok_robots, robots_note = gc.check_robots_allowed(req_url)
        except InterruptedError:
            self.con.execute("UPDATE queue SET status='PENDING' WHERE url=?", (qurl,))
            self.con.commit()
            return False
        if not ok_robots:
            self.con.execute("UPDATE queue SET status='SKIPPED_ROBOTS', note=?, fetched_at=? WHERE url=?", (robots_note, utc_iso(), qurl))
            self.con.commit()
            if kind == "msg_detail":
                cfg["detail_robots_skips"] = int(cfg.get("detail_robots_skips") or 0) + 1
                if cfg["detail_robots_skips"] >= 3:
                    cfg["skip_details"] = True
                self.save_source_cfg(source_key, cfg)
            else:
                self.mark_source_blocked(source_key, f"robots_disallow_list:{robots_note}")
                self.con.execute("UPDATE queue SET status='SKIPPED_SOURCE_BLOCKED' WHERE msg_source_key=? AND status='PENDING'", (source_key,))
                self.con.commit()
            gc.heartbeat("RUNNING", last_url=req_url, last_status="SKIPPED_ROBOTS", last_note=robots_note)
            return True

        # Check host_block before fetch (gc.get_with_redirects also checks)
        req_extra_headers = dict(extra.get("extra_headers") or {})
        req_session_cookies = None
        if fam == "sz_hdjlpt" and kind == "msg_list":
            by_host = getattr(self, "_sz_csrf_by_host", None)
            if by_host is None:
                by_host = {}
                self._sz_csrf_by_host = by_host
            warm_url = cfg.get("csrf_bootstrap_url") or referer or "https://www.sz.gov.cn/hdjlpt/published?via=pc"
            hkey = urllib.parse.urlparse(warm_url).hostname or warm_url
            store = by_host.get(hkey)
            now_ep = time.time()
            if not store or now_ep - float(store.get("epoch") or 0) > 1800.0:
                ok_r, _ = gc.check_robots_allowed(warm_url)
                if not ok_r:
                    self.con.execute("UPDATE queue SET status='SKIPPED_ROBOTS' WHERE url=?", (qurl,))
                    self.con.commit()
                    return True
                wres = gc.get_with_redirects(warm_url, is_robots=False, return_cookies=True)
                wb = (wres.get("body") or b"").decode("utf-8", "replace")
                mt = re.search(r"_CSRF\s*=\s*['\"]([^'\"]+)['\"]", wb)
                if mt:
                    store = {"token": mt.group(1), "cookies": wres.get("cookies") or {}, "epoch": now_ep}
                    by_host[hkey] = store
            if store and store.get("token"):
                req_extra_headers["X-CSRF-TOKEN"] = store["token"]
                req_session_cookies = store.get("cookies") or None
        try:
            _gw_kw = dict(method=method, body_form=body_form, body_is_json=body_is_json, referer=referer, extra_headers=req_extra_headers)
            if req_session_cookies is not None:
                _gw_kw["session_cookies"] = req_session_cookies
            res = gc.get_with_redirects(req_url, is_robots=False, **_gw_kw)
        except InterruptedError:
            self.con.execute("UPDATE queue SET status='PENDING' WHERE url=?", (qurl,))
            self.con.commit()
            return False
        except Exception as e:
            hb_cls = getattr(gc, "HostBlockedNowExc", None)
            is_hb = (hb_cls is not None and isinstance(e, hb_cls)) or type(e).__name__ == "HostBlockedNow"
            if is_hb:
                self.mark_source_blocked(source_key, f"host_blocked:{str(e)[:140]}")
                self.con.execute("UPDATE queue SET status='BLOCKED_HOST', note=?, fetched_at=? WHERE url=?", (str(e)[:200], utc_iso(), qurl))
                self.con.commit()
                gc.heartbeat("RUNNING", last_url=req_url, last_status="BLOCKED_HOST", last_note=str(e)[:100])
                return True
            self.con.execute(
                "UPDATE queue SET status='FAILED_MSG_TASK_INTERNAL', note=?, fetched_at=? WHERE url=?",
                (f"{type(e).__name__}: {str(e)[:180]}", utc_iso(), qurl),
            )
            self.con.commit()
            gc.heartbeat("RUNNING", last_url=req_url, last_status="FAILED_MSG_TASK_INTERNAL", last_note=f"{type(e).__name__}: {str(e)[:100]}")
            return True

        status = int(res.get("status") or 0)
        body = res.get("body") or b""
        headers = res.get("headers") or {}
        ct = str(headers.get("content-type") or "")
        final_url = res.get("final_url") or req_url

        if fam == "sz_hdjlpt" and body:
            try:
                raw_j = json.loads(body.decode("utf-8", "replace"))
                dl = (raw_j.get("data") or {}).get("list") if isinstance(raw_j, dict) else None
                if isinstance(dl, list):
                    for it_r in dl:
                        if isinstance(it_r, dict):
                            for pk in ("nickname", "nickName", "ip", "ipPlace", "userType", "phone", "mobile"):
                                if pk in it_r:
                                    it_r.pop(pk, None)
                    body = json.dumps(raw_j, ensure_ascii=False).encode("utf-8")
            except Exception:
                pass

        if body and (cfg.get("raw_drop_keys_recursive") or cfg.get("raw_strip_element_ids")):
            _san_ok_all = True
            if cfg.get("raw_drop_keys_recursive"):
                body, _ok_j = strip_json_keys_recursive_bytes(body, cfg.get("raw_drop_keys_recursive"), bool(cfg.get("raw_drop_required")))
                _san_ok_all = _san_ok_all and _ok_j
            if body and cfg.get("raw_strip_element_ids"):
                body, _ok_h = strip_html_elements_by_id_bytes(body, cfg.get("raw_strip_element_ids"), bool(cfg.get("raw_strip_required")))
                _san_ok_all = _san_ok_all and _ok_h
            if not _san_ok_all and (cfg.get("raw_drop_required") or cfg.get("raw_strip_required")):
                self.con.execute("UPDATE queue SET status='FAILED_RAW_SANITIZE_FAIL_CLOSED', note=?, fetched_at=? WHERE url=?",
                                 (json.dumps({"raw_sanitize_failed_zero_disk_write": True}), utc_iso(), qurl))
                self.con.commit()
                gc.heartbeat("RUNNING", last_url=req_url, last_status="FAILED_RAW_SANITIZE_FAIL_CLOSED")
                return True

        # Save raw public response only on controlled lab disk (never synced local or git)
        raw_path = ""
        if body:
            try:
                import shutil as _shutil
                _free_b = _shutil.disk_usage(str(self.msg_root)).free
            except Exception:
                _free_b = 50 * 1024**3
            if _free_b >= 5 * 1024**3:
                sha = sha256_bytes(body)
                ext = ".json" if ("json" in ct.lower() or body[:1] in (b"{", b"[")) else ".html"
                fp = self.msg_root / "raw" / f"{sha[:32]}{ext}"
                _tp = fp.with_suffix(fp.suffix + ".part")
                _tp.write_bytes(body)
                os.replace(str(_tp), str(fp))
                _ut = fp.with_suffix(fp.suffix + ".url.txt")
                _ut_tmp = fp.parent / (fp.name + ".url.txt.tmp")
                _ut_tmp.write_text(final_url, encoding="utf-8")
                os.replace(str(_ut_tmp), str(fp.parent / (fp.name + ".url.txt")))
                raw_path = str(fp)

        def finish_queue(st: str, note_obj: Any, extra_cols: dict | None = None) -> None:
            note_s = json.dumps(note_obj, ensure_ascii=False)[:380] if isinstance(note_obj, (dict, list)) else str(note_obj)[:380]
            self.con.execute(
                "UPDATE queue SET status=?, http_status=?, fetched_at=?, note=?, final_url=?, raw_path=? WHERE url=?",
                (st, status, utc_iso(), note_s, final_url, raw_path or None, qurl),
            )
            self.con.commit()
            gc.heartbeat("RUNNING", last_url=req_url, last_status=st, last_http=status)

        # Non-200 handling (401/403/412/429 already raised HostBlockedNow upstream in get_with_redirects; never relax those)
        if status != 200:
            if kind == "msg_detail" and status in (404, 500, 502, 503, 504):
                # List body already captured at list time; never re-hash redacted fallback strings as content_date basis.
                finish_queue(f"DONE_DETAIL_HTTP_{status}_NO_RETRY", {"status": status, "no_retry": True, "list_fields_preserved": True})
                return True
            self.con.execute("UPDATE msg_source_cfg SET last_list_epoch=? WHERE source_key=?", (time.time(), source_key))
            if kind != "msg_detail" and not probe_iso:
                if status == 0 and page_num == 1:
                    # Page-1 transport timeout/connection error must not kill source or cancel sibling PENDING lists:
                    # bounded 2 backoff retries (3 attempts total) at low priority 705, then skip only this single page.
                    net_rc = 0
                    try:
                        net_rc = int(extra.get("net_retry_count") or 0)
                    except Exception:
                        net_rc = 0
                    if net_rc < 2:
                        extra_next = dict(extra) if isinstance(extra, dict) else {}
                        extra_next["net_retry_count"] = net_rc + 1
                        self.set_source_status(source_key, "PAGINATING", note=f"transient page-1 network timeout; backoff retry {net_rc + 1}/2 queued")
                        self.con.execute(
                            "UPDATE queue SET status='PENDING', priority=705.0, msg_extra=?, note=?, fetched_at=NULL WHERE url=?",
                            (json.dumps(extra_next, ensure_ascii=False), f"transient_timeout_backoff_retry_{net_rc + 1}_of_2", qurl),
                        )
                        self.con.commit()
                        gc.heartbeat("RUNNING", last_url=req_url, last_status="BACKOFF_RETRY_PENDING", last_note=f"net_retry_{net_rc + 1}_of_2")
                        return True
                    self.set_source_status(source_key, "PAGINATING", note="page-1 network timeout after 3 attempts; single page skipped, source kept paginating")
                    self.con.commit()
                    finish_queue("SKIPPED_NETWORK_MAX_RETRY", {"status": status, "bounded_retries_exhausted": True, "net_retry_count": net_rc, "page": page_num})
                    return True
                if fam == "igi" and status == 400:
                    self.con.commit()
                    finish_queue("HTTP_400", {"status": 400, "transient_igi_400_source_preserved": True, "page": page_num})
                    return True
                # Deep-page 404/400 is end-of-pages (frontier kept via EXHAUSTED_PAGES_DONE); transient 5xx / backfill net error never kills source.
                if status in (404, 400) and page_num > 1:
                    self.set_source_status(source_key, "EXHAUSTED_PAGES_DONE", note=f"HTTP {status} at deep page {page_num} treated as end of pages; forward frontier retained")
                    self.con.commit()
                    finish_queue("DONE_MSG_LIST_EXHAUSTED", {"status": status, "page": page_num, "deep_end_of_pages": True, "frontier_retained": True})
                    return True
                if status in (500, 502, 503, 504) or (status == 0 and page_num > 1):
                    self.con.commit()
                    finish_queue(f"HTTP_{status}" if status > 0 else "NETWORK_ERROR", {"status": status, "transient_list_error_source_preserved": True, "page": page_num})
                    return True
                self.set_source_status(source_key, f"STOPPED_HTTP_{status}" if status > 0 else "STOPPED_NETWORK_ERROR", note=f"status={status} note={str(res.get('note'))[:80]}")
                self.con.execute("UPDATE queue SET status='SKIPPED_SOURCE_STOPPED' WHERE msg_source_key=? AND status='PENDING' AND kind='msg_list'", (source_key,))
                self.con.commit()
            finish_queue(f"HTTP_{status}" if status > 0 else "NETWORK_ERROR", {"status": status, "no_retry": True})
            return True

        # Status 200: parse first (distinguish real API JSON payload from WAF HTML)
        if kind == "msg_config_km" or (fam in ("km_config", "km_leadmailbox_explicit") and kind == "msg_list"):
            parsed = parse_family_list("km_config", body, final_url, ct, cfg, page_num)
        elif kind == "msg_list":
            if fam == "html_static_list" and not cfg.get("use_html_mapped"):
                doc_items = parse_generic_html_list(body, final_url, cfg)
                parsed = {"outcome": "items" if doc_items else "parse_error", "items": doc_items, "has_next": bool(doc_items),
                          "total_pages": None, "info": "generic_html_list", "json_ok": False}
            else:
                parsed = parse_family_list(fam, body, final_url, ct, cfg, page_num)
        else:
            parsed = None

        outcome = parsed["outcome"] if parsed is not None else "detail"
        # WAF / login gate detection ONLY when not a valid parsed family response
        if outcome in ("parse_error", "refused", "detail") or (outcome == "empty" and not parsed.get("json_ok")):
            sample_txt = decode_body(body[:80000], ct)[:25000]
            is_html_doc = ("<html" in sample_txt[:2000].lower()) or ("<!doctype" in sample_txt[:200].lower())
            if WAF_TEXT_RE.search(sample_txt) or (is_html_doc and re.search(r"(<form[^>]+(?:login|passport)|type=[\"']password[\"']|请先登录后)", sample_txt, re.I)):
                self.mark_source_blocked(source_key, "waf_captcha_or_login_page_on_200")
                self.con.execute("UPDATE msg_source_cfg SET last_list_epoch=? WHERE source_key=?", (time.time(), source_key))
                self.con.commit()
                finish_queue("BLOCKED_SOURCE_WAF", {"blocked": True, "reason": "waf_captcha_or_login_page_on_200_no_retry_no_bypass"})
                return True

        if outcome == "refused":
            self.mark_source_blocked(source_key, f"api_json_refused:{parsed.get('info', '')[:120]}")
            self.con.execute("UPDATE msg_source_cfg SET last_list_epoch=? WHERE source_key=?", (time.time(), source_key))
            self.con.commit()
            finish_queue("SKIPPED_SOURCE_REFUSED", {"blocked": True, "api_refusal": parsed.get("info", "")[:100]})
            return True

        # List completion
        if kind != "msg_detail":
            self.con.execute("UPDATE msg_source_cfg SET last_list_epoch=? WHERE source_key=?", (time.time(), source_key))
            self.con.commit()

            if parsed.get("outcome") == "config_board":
                cfg["boardId"] = parsed["info"]
                cfg["family"] = "km_leadmailbox"
                cfg["method"] = "GET"
                cfg["list_url"] = f"{urllib.parse.urlparse(final_url).scheme}://{urllib.parse.urlparse(final_url).netloc}/leadmailbox/front/api/list"
                self.save_source_cfg(source_key, cfg)
                self.con.execute("UPDATE msg_source_cfg SET family='km_leadmailbox', status='PAGINATING' WHERE source_key=?", (source_key,))
                self.con.commit()
                lspec = build_list_task_spec(cfg, 1)
                self.enqueue_msg_task(source_key, "msg_list", lspec, 1, PRIORITY_LIST,
                                      {"page": 1, "cycle_tag": cycle_tag, "extra_headers": lspec.get("extra_headers")}, cfg.get("city_id"))
                finish_queue("DONE_MSG_CONFIG", {"boardId_acquired": True})
                return True

            if outcome == "parse_error":
                # Genuine HTML page with links? For static HTML families 0 items on page>1 = end of pages
                if fam in ("wuhan_lxgs", "shenyang_xjhf", "changchun_zxhf") and page_num > 1:
                    self.con.execute("UPDATE msg_source_cfg SET status='EXHAUSTED_PAGES_DONE', last_note=? WHERE source_key=?",
                                     (f"no more links at page {page_num}", source_key))
                    self.con.commit()
                    finish_queue("DONE_MSG_LIST_EXHAUSTED", {"page": page_num, "items": 0})
                    return True
                if probe_iso:
                    finish_queue("DONE_MSG_PARSER_MISMATCH_STOPPED", {"info": parsed.get("info", "")[:150], "probe_iso": True, "page": page_num})
                    return True
                pinfo_s = str(parsed.get("info") or "")
                is_transient_parse = (pinfo_s == "errcode=419") or pinfo_s.startswith("json_decode_error")
                if is_transient_parse:
                    # errcode=419 is stale CSRF token (not login refusal; login/permission already routed to outcome=refused upstream).
                    # Invalidate cached token so the retry warms a fresh CSRF token immediately.
                    if pinfo_s == "errcode=419" and fam == "sz_hdjlpt":
                        try:
                            warm_u = cfg.get("csrf_bootstrap_url") or referer or "https://www.sz.gov.cn/hdjlpt/published?via=pc"
                            hk = urllib.parse.urlparse(warm_u).hostname or warm_u
                            bh = getattr(self, "_sz_csrf_by_host", None)
                            if isinstance(bh, dict):
                                bh.pop(hk, None)
                        except Exception:
                            pass
                    net_rc = 0
                    try:
                        net_rc = int(extra.get("net_retry_count") or 0)
                    except Exception:
                        net_rc = 0
                    if net_rc < 2:
                        extra_next = dict(extra) if isinstance(extra, dict) else {}
                        extra_next["net_retry_count"] = net_rc + 1
                        self.set_source_status(source_key, "PAGINATING", note=f"transient parse ({pinfo_s[:40]}) backoff retry {net_rc + 1}/2 queued")
                        self.con.execute(
                            "UPDATE queue SET status='PENDING', priority=705.0, msg_extra=?, note=?, fetched_at=NULL WHERE url=?",
                            (json.dumps(extra_next, ensure_ascii=False), f"transient_parse_backoff_retry_{net_rc + 1}_of_2", qurl),
                        )
                        self.con.commit()
                        gc.heartbeat("RUNNING", last_url=req_url, last_status="BACKOFF_RETRY_PENDING", last_note=f"transient_parse_retry_{net_rc + 1}_of_2")
                        return True
                    self.set_source_status(source_key, "PAGINATING", note=f"transient parse after 3 attempts ({pinfo_s[:40]}); page skipped, source preserved")
                    self.con.commit()
                    finish_queue("SKIPPED_NETWORK_MAX_RETRY", {"transient_parse_exhausted": True, "info": pinfo_s[:80], "net_retry_count": net_rc, "page": page_num})
                    return True
                if page_num > 1:
                    finish_queue("PARSER_MISMATCH_PAGE_SKIP", {"info": parsed.get("info", "")[:150], "page": page_num, "deep_parse_skip_source_preserved": True})
                    return True
                self.set_source_status(source_key, "STOPPED_PARSER_MISMATCH", note=f"{parsed.get('info', '')[:150]} raw={raw_path}")
                finish_queue("DONE_MSG_PARSER_MISMATCH_STOPPED", {"info": parsed.get("info", "")[:150], "no_auto_retry": True})
                return True

            if outcome == "empty":
                if probe_iso:
                    finish_queue("DONE_MSG_LIST_EMPTY", {"page": page_num, "items": 0, "source_status": "CANDIDATE_PROBE_EMPTY"})
                    return True
                st = "STOPPED_EMPTY_NO_DATA" if page_num == 1 else "EXHAUSTED_PAGES_DONE"
                self.set_source_status(source_key, st, note=f"empty valid response at page {page_num}")
                finish_queue("DONE_MSG_LIST_EMPTY", {"page": page_num, "items": 0, "source_status": st})
                return True

            items = parsed["items"]
            # Repeat page detection (different page returning identical external id set)
            ids_key_list = sorted(str(x.get("external_id") or x.get("detail_url") or "") for x in items if (x.get("external_id") or x.get("detail_url")))
            ids_digest = sha256_hex("|".join(ids_key_list)) if ids_key_list else sha256_hex(body[:5000].decode("utf-8", "ignore"))
            repeat_page = False
            if page_num > 1 and ids_digest and items:
                other = self.con.execute(
                    "SELECT page_cursor FROM msg_pages WHERE source_key=? AND ids_digest=? AND page_cursor!=? LIMIT 1",
                    (source_key, ids_digest, str(page_num)),
                ).fetchone()
                if other is not None:
                    repeat_page = True

            stop_beyond_2026 = should_stop_past_2026(cfg, req_url, items, probe_iso, page_num)
            if stop_beyond_2026 and kind == "msg_list":
                cfg["pre2026_stop_at_page"] = int(page_num)
                self.save_source_cfg(source_key, cfg)
                cur_b = self.con.execute("UPDATE queue SET status='SKIPPED_PAST_2026_FRONTIER' WHERE msg_source_key=? AND kind='msg_list' AND status='PENDING' AND CAST(COALESCE(json_extract(msg_extra,'$.page'),0) AS INTEGER) > ?", (source_key, int(page_num)))
                self.con.commit()
                finish_queue("DONE_MSG_LIST_PRE2026_BOUNDARY", {"page": int(page_num), "items_on_page": len(items), "new_clean": 0, "new_clean_2026": 0, "pre2026_boundary_no_ingest": True, "cancelled_deeper_lists": int(cur_b.rowcount or 0), "next_list_enqueued": False})
                return True
            stats = self.ingest_items(items, source_key, cfg, is_list=True)

            # Enqueue detail tasks for items needing detail body or reply enrichment
            enq_details = 0
            skip_pre2026_det = 0
            skip_inline_complete_det = 0
            if not cfg.get("skip_details"):
                items_det = items[:int(cfg.get("probe_detail_sample_max") or 6)] if probe_iso else items
                det_prio = 715.0 if probe_iso else PRIORITY_LIST
                for it in items_det:
                    if not probe_iso and not cfg.get("allow_pre2026_detail") and is_pre2026_date_str(it.get("post_date")):
                        skip_pre2026_det += 1
                        continue
                    if not probe_iso:
                        b_txt = str(it.get("body") or "").strip()
                        r_txt = str(it.get("reply") or "").strip()
                        pd_it = parse_date_loose_ymd(it.get("post_date"))
                        if len(b_txt) >= 20 and len(r_txt) >= 10 and pd_it.startswith("2026"):
                            skip_inline_complete_det += 1
                            continue
                    dspec = build_detail_task_spec(cfg, it)
                    if not dspec:
                        continue
                    fb_safe = self._masked_fallback_for_extra(it)
                    mex = {"fallback": fb_safe, "detail_key_url": dspec.get("detail_key_url") or dspec["req_url"],
                           "extra_headers": dspec.get("extra_headers") or {}}
                    ok_e = self._enqueue_detail_stable(source_key, dspec, mex, cfg.get("city_id"), det_prio)
                    if ok_e:
                        enq_details += 1
            # Stop deeper pagination on known reverse-chronological sources once an entire page is pre-2026
            cancelled_deep_lists = 0
            if stop_beyond_2026:
                cur_c = self.con.execute(
                    "UPDATE queue SET status='SKIPPED_PAST_2026_FRONTIER', note=? WHERE msg_source_key=? AND kind='msg_list' AND status='PENDING' "
                    "AND CAST(COALESCE(json_extract(msg_extra,'$.page'),0) AS INTEGER) > ?",
                    ("all_items_pre2026_on_desc_list_zero_network", source_key, int(page_num)),
                )
                cancelled_deep_lists = int(cur_c.rowcount or 0)
                cfg["pre2026_stop_at_page"] = int(page_num)
                self.con.commit()

            if skip_pre2026_det or skip_inline_complete_det or stop_beyond_2026:
                cfg["details_skipped_pre2026_total"] = int(cfg.get("details_skipped_pre2026_total") or 0) + skip_pre2026_det
                cfg["details_skipped_inline_complete_total"] = int(cfg.get("details_skipped_inline_complete_total") or 0) + skip_inline_complete_det
                self.save_source_cfg(source_key, cfg)

            # Enqueue next list page (disabled during isolated candidate probing until verified & enrolled)
            enq_next_list = False
            tp = parsed.get("total_pages")
            has_next = parsed.get("has_next")
            if not repeat_page and not probe_iso and not stop_beyond_2026 and has_next is not False and page_num < MAX_PAGES_HARD:
                if tp is None or page_num < tp:
                    lspec = build_list_task_spec(cfg, page_num + 1)
                    cat_next_l = "new_msg" if (cfg.get("priority_new_msg") or fam == "sz_hdjlpt") else "history_backfill"
                    mex_l = {"page": page_num + 1, "cycle_tag": cycle_tag, "extra_headers": lspec.get("extra_headers"), "p94_cat": cat_next_l}
                    enq_next_list = self.enqueue_msg_task(source_key, "msg_list", lspec, page_num + 1, PRIORITY_LIST, mex_l, cfg.get("city_id"))

            try:
                pending_l_cnt = self.con.execute(
                    "SELECT COUNT(*) FROM queue WHERE msg_source_key=? AND kind='msg_list' AND status IN ('PENDING','RUNNING')",
                    (source_key,),
                ).fetchone()[0]
            except Exception:
                pending_l_cnt = 0
            real_has_more = (has_next is not False) and (not repeat_page) and (tp is None or page_num < tp) and page_num < MAX_PAGES_HARD and not stop_beyond_2026
            if real_has_more and (enq_next_list or pending_l_cnt > 0):
                st_src = "PAGINATING"
            else:
                st_src = "EXHAUSTED_PAGES_DONE"
            if repeat_page or stop_beyond_2026:
                st_src = "EXHAUSTED_PAGES_DONE"
            self.con.execute("INSERT OR IGNORE INTO msg_pages(source_key, page_cursor, ids_digest, items_count, first_completed_at) VALUES (?,?,?,?,?)",
                             (source_key, str(page_num), ids_digest, len(items), utc_iso()))
            pages_done = self.con.execute("SELECT COUNT(DISTINCT page_cursor) FROM msg_pages WHERE source_key=?", (source_key,)).fetchone()[0]
            if probe_iso:
                self.con.execute(
                    "UPDATE msg_source_cfg SET pages_done=?, total_pages_hint=COALESCE(?, total_pages_hint), last_note=?, updated_at=? WHERE source_key=?",
                    (pages_done, tp, f"PROBE p{page_num} items={len(items)} new_clean+{stats['new_clean']} hist_dup+{stats['hist_dup']} piiq+{stats['pii_quar']} det_enq={enq_details}", utc_iso(), source_key),
                )
            else:
                self.con.execute(
                    "UPDATE msg_source_cfg SET status=?, pages_done=?, total_pages_hint=COALESCE(?, total_pages_hint), last_note=?, updated_at=? WHERE source_key=?",
                    (st_src, pages_done, tp, f"p{page_num} items={len(items)} new_clean+{stats['new_clean']} hist_dup+{stats['hist_dup']} piiq+{stats['pii_quar']}" + (" REPEAT_PAGE_STOP" if repeat_page else ""), utc_iso(), source_key),
                )
            self.con.commit()
            finish_queue("DONE_MSG_LIST", {**stats, "page": page_num, "items_on_page": len(items), "detail_enqueued": enq_details, "next_list_enqueued": enq_next_list, "repeat_page": repeat_page})
            return True

        # Detail task success
        fb = extra.get("fallback") or {}
        fb_non_text = {k: fb.get(k) for k in ("post_date", "reply_date", "publish_date", "category", "external_id")}
        det_raw = parse_family_detail(fam, body, final_url, ct, cfg, fb_non_text)
        det_raw["detail_url"] = extra.get("detail_key_url") or req_url
        det_raw["source_url"] = extra.get("detail_key_url") or req_url
        if not det_raw.get("external_id"):
            det_raw["external_id"] = fb.get("external_id") or ""
        stats = self.ingest_items([det_raw], source_key, cfg, is_list=False)
        finish_queue("DONE_MSG_DETAIL", stats)
        return True

    def _masked_fallback_for_extra(self, it: dict) -> dict:
        """Store ONLY redacted fallback strings in queue.msg_extra (never raw text on disk)."""
        t_m, _ = self.pg.redact_and_check(clean_html_text(it.get("title")))
        b_m, _ = self.pg.redact_and_check(clean_html_text(it.get("body")))
        r_m, _ = self.pg.redact_and_check(clean_html_text(it.get("reply")))
        d_m, _ = self.pg.redact_and_check(clean_html_text(it.get("dept")))
        return {
            "external_id": str(it.get("external_id") or ""), "title": t_m, "body": b_m, "reply": r_m, "dept": d_m,
            "category": clean_html_text(it.get("category")),
            "post_date": parse_date_iso(it.get("post_date")), "reply_date": parse_date_iso(it.get("reply_date")),
            "publish_date": parse_date_iso(it.get("publish_date")),
            "detail_url": it.get("detail_url") or "",
        }

    def _enqueue_detail_stable(self, source_key: str, dspec: dict, mex: dict, city_id: str | None, priority: float) -> bool:
        # Use stable detail URL for task_sig on GET; for POST wlwz detail include body in task_sig via enqueue_msg_task (already does).
        return self.enqueue_msg_task(source_key, "msg_detail", dspec, None, priority, mex, city_id, cycle_tag="detail_once")

    def enqueue_incremental_refreshes_due(self, now: float | None = None) -> int:
        now = now or time.time()
        rows = self.con.execute(
            "SELECT source_key, status, last_list_epoch, config_json FROM msg_source_cfg WHERE status IN ('EXHAUSTED_PAGES_DONE','STOPPED_EMPTY_NO_DATA')"
        ).fetchall()
        enq = 0
        for sk, st, last_ep, cj in rows:
            iv = INCREMENTAL_REFRESH_INTERVAL_S if st == "EXHAUSTED_PAGES_DONE" else 24 * 3600.0
            if last_ep is not None and (now - float(last_ep)) < iv:
                continue
            cfg = json.loads(cj)
            lspec = build_list_task_spec(cfg, 1)
            ct_tag = f"inc{int(now // 60)}"
            mex = {"page": 1, "cycle_tag": ct_tag, "extra_headers": lspec.get("extra_headers")}
            if self.enqueue_msg_task(sk, "msg_list", lspec, 1, PRIORITY_LIST, mex, cfg.get("city_id"), cycle_tag=ct_tag, allow_refetch_done_list=True):
                enq += 1
        if enq:
            self.con.commit()
        return enq

    def load_seeds(self, seeds: list[dict]) -> dict:
        created_sources = 0
        enqueued_probes = 0
        for s in seeds:
            sk = s["source_key"]
            cid, cn, pv, _, _ = self._city_resolve(s.get("city_name"), s.get("province"))
            if s.get("city_id") and str(s["city_id"]) in self.city_meta and not cid:
                cid = str(s["city_id"])
                cn = self.city_meta[cid]["city_name"]
                pv = self.city_meta[cid].get("province") or pv
            cfg = dict(s)
            cfg.pop("city_id", None)
            if s["family"] in ("km_leadmailbox_explicit", "km_config"):
                cfg["family"] = "km_config"
            cur = self.con.execute(
                """INSERT OR IGNORE INTO msg_source_cfg(source_key, family, city_name, province, city_id, config_json, status, updated_at)
                   VALUES (?,?,?,?,?,?, 'ACTIVE', ?)""",
                (sk, cfg["family"], cn, pv, cid, json.dumps(cfg, ensure_ascii=False), utc_iso()),
            )
            if cur.rowcount:
                created_sources += 1
            cfg_full, cur_st = self.get_source_cfg(sk)
            if cur_st == "BLOCKED_REFUSED":
                continue  # never re-seed a refused source
            lspec = build_list_task_spec(cfg_full, 1)
            mex = {"page": 1, "cycle_tag": "init", "extra_headers": lspec.get("extra_headers")}
            if self.enqueue_msg_task(sk, "msg_list", lspec, 1, PRIORITY_PROBE, mex, cid):
                enqueued_probes += 1
        self.con.commit()
        return {"seed_sources_input": len(seeds), "sources_newly_created": created_sources, "probes_enqueued": enqueued_probes}

    # ---------------- Snapshot export (masked rows only, per-source + unified canonical + membership bridge) ----------------

    def export_snapshots(self, out_dir: Path) -> dict:
        import pyarrow as pa
        import pyarrow.parquet as pq

        out_dir = Path(out_dir)
        out_dir.mkdir(parents=True, exist_ok=True)
        per_src_dir = out_dir / "per_source"
        per_src_dir.mkdir(exist_ok=True)

        rows_raw = self.con.execute(
            "SELECT record_id, msg_source_key, candidate_tier, detail_enriched, has_reply, masked_json FROM msg_records WHERE in_clean_candidates=1 AND in_historical=0 ORDER BY post_date, record_id"
        ).fetchall()
        recs = []
        for rid, sk, tier, denr, hrp, mj in rows_raw:
            d = json.loads(mj)
            d["msg_source_key"] = sk
            d["candidate_tier"] = tier
            d["detail_enriched"] = bool(denr)
            d["has_reply"] = bool(hrp)
            recs.append(d)

        # Cross-source / cross-file dedupe for unified canonical view:
        # 1) same content_date_hash -> keep first; 2) same norm_body_hash within +-7 days -> keep earliest post_date
        canon_by_cd: dict[str, str] = {}
        nb_groups: dict[str, list[tuple[dt.date, str]]] = {}
        unified_canon = []
        membership_rows = []
        for d in sorted(recs, key=lambda x: (x.get("post_date") or "9999", x["record_id"])):
            rid = d["record_id"]
            cd = d.get("content_date_hash")
            nb = d.get("norm_body_hash")
            pd_s = d.get("post_date")
            dup_of = None
            reason = None
            if cd and cd in canon_by_cd:
                dup_of = canon_by_cd[cd]
                reason = "SAME_CONTENT_DATE_HASH"
            elif nb and pd_s:
                try:
                    d0 = dt.date.fromisoformat(pd_s)
                    for dd, prev_rid in nb_groups.get(nb, []):
                        if abs((d0 - dd).days) <= 7:
                            dup_of = prev_rid
                            reason = "SAME_NORM_BODY_HASH_WITHIN_7D"
                            break
                except Exception:
                    pass
            is_canon = dup_of is None
            if is_canon:
                if cd:
                    canon_by_cd[cd] = rid
                if nb and pd_s:
                    try:
                        nb_groups.setdefault(nb, []).append((dt.date.fromisoformat(pd_s), rid))
                    except Exception:
                        pass
                unified_canon.append(d)
            d["is_canonical_in_unified"] = is_canon
            membership_rows.append({
                "record_id": rid, "msg_source_key": d.get("msg_source_key"), "source_id": d.get("source_id"),
                "city_name": d.get("city"), "province": d.get("province"), "post_date": d.get("post_date"),
                "content_date_hash": cd, "norm_body_hash": nb,
                "is_canonical_in_unified": is_canon, "duplicate_of_record_id": dup_of, "dedupe_reason": reason,
                "candidate_tier": d.get("candidate_tier"), "detail_enriched": bool(d.get("detail_enriched")),
                "has_reply": bool(d.get("has_reply")),
            })

        # Write per-source views (independent source views containing ALL clean rows of that source + is_canonical_in_unified flag)
        canon_ids = {d["record_id"] for d in unified_canon}
        src_groups: dict[str, list[dict]] = {}
        for d in recs:
            d2 = dict(d)
            d2["is_canonical_in_unified"] = (d["record_id"] in canon_ids)
            src_groups.setdefault(d.get("msg_source_key") or "unknown", []).append(d2)

        files_manifest = []

        def write_pq(path: Path, rows: list[dict]) -> None:
            if not rows:
                return
            table = pa.Table.from_pylist(rows)
            pq.write_table(table, str(path), compression="zstd")
            files_manifest.append({"file": path.relative_to(out_dir).as_posix(), "rows": len(rows), "bytes": path.stat().st_size,
                                   "sha256": hashlib.sha256(path.read_bytes()).hexdigest()})

        per_src_summary = {}
        for sk, rlist in sorted(src_groups.items()):
            safe_sk = re.sub(r"[^0-9A-Za-z_\u4e00-\u9fff-]", "_", sk)[:80]
            p = per_src_dir / f"{safe_sk}.parquet"
            write_pq(p, rlist)
            per_src_summary[sk] = {
                "clean_new_rows": len(rlist), "canonical_in_unified": sum(1 for r in rlist if r["is_canonical_in_unified"]),
                "with_reply_rows": sum(1 for r in rlist if r.get("has_reply")),
                "cities": sorted({str(r.get("city")) for r in rlist if r.get("city")})[:5],
            }

        write_pq(out_dir / "unified_candidates_all_clean_members.parquet", [dict(d, is_canonical_in_unified=(d["record_id"] in canon_ids)) for d in recs])
        write_pq(out_dir / "unified_candidates_canonical_deduped.parquet", unified_canon)
        write_pq(out_dir / "cross_source_dedupe_membership.parquet", membership_rows)

        # Also export source-level cumulative event accounting from msg_source_cfg (hist_dup, pii_quar etc.)
        src_cfg_stats = []
        for r in self.con.execute(
            "SELECT source_key, family, city_name, province, city_id, status, blocked_reason, pages_done, items_new_clean, items_detail_enriched, items_hist_dup, items_pii_quar, last_note FROM msg_source_cfg ORDER BY items_new_clean DESC"
        ).fetchall():
            src_cfg_stats.append({
                "source_key": r[0], "family": r[1], "city_name": r[2], "province": r[3], "city_id": r[4], "status": r[5],
                "blocked_reason": r[6], "pages_done": r[7], "items_new_clean_counter": r[8], "items_detail_enriched_counter": r[9],
                "items_hist_dup_counter": r[10], "items_pii_quar_counter": r[11], "last_note": r[12],
            })

        summary = {
            "exported_at": utc_iso(), "schema_version": SCHEMA_VERSION,
            "privacy_and_label_guarantees": {
                "all_text_columns_masked": True, "unmasked_text_in_export": False,
                "classification_status": "PENDING_ANNOTATION", "statistics_eligible": False,
                "excluded_from_formal_stats_and_online_reports": True,
                "residual_pii_quarantine_rows_excluded_from_clean": int(self.con.execute("SELECT COUNT(*) FROM msg_records WHERE candidate_tier='PII_RESIDUAL_QUARANTINE'").fetchone()[0]),
                "historical_marked_rows_excluded_from_clean": int(self.con.execute("SELECT COUNT(*) FROM msg_records WHERE in_historical=1").fetchone()[0]),
            },
            "clean_rows_total_all_sources": len(recs),
            "unified_canonical_deduped_rows": len(unified_canon),
            "cross_source_duplicate_rows_removed_in_unified": len(recs) - len(unified_canon),
            "unified_canonical_with_reply": sum(1 for d in unified_canon if d.get("has_reply")),
            "unified_canonical_body_len_ge10": sum(1 for d in unified_canon if len(d.get("content") or "") >= 10),
            "unified_canonical_cities_count": len({d.get("city") for d in unified_canon if d.get("city")}),
            "per_source_summary": per_src_summary,
            "source_status_counts": dict(self.con.execute("SELECT status, COUNT(*) FROM msg_source_cfg GROUP BY status").fetchall()),
            "source_accounting": src_cfg_stats,
            "files": files_manifest,
        }
        (out_dir / "manifest.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
        (self.msg_root / "exports").mkdir(exist_ok=True)
        return summary
