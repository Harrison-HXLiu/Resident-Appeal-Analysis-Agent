"""Phase 9.5 config-driven JSON/HTML list & detail mappers (pure offline parsing, ZERO network I/O).

Used by p92_message_collector.py via narrow adapter hooks. All items flow through the existing
ingest_items redaction, historical dedupe, PII quarantine and single-collector >=12.5s rate gate.
"""
from __future__ import annotations

import hashlib
import json
import re
import urllib.parse
from typing import Any

DEFAULT_ROWS_PATHS = [
    'page.data', 'obj.datas', 'data.rows', 'data.list', 'data.records', 'data.data',
    'pageInfo.data', 'result.rows', 'result.data', 'result.list',
    'rows', 'list', 'records', 'datas', 'items', 'data', 'obj', 'page', '',
]
TOTAL_PAGES_PATHS = [
    'pageInfo.totalPages', 'page.totalPages', 'page.pageCount', 'page.pageTotal',
    'obj.totalPage', 'obj.totalPages', 'obj.pageCount', 'data.totalPages', 'data.pageCount', 'data.pageTotal',
    'totalPages', 'totalPage', 'pageCount', 'pageTotal', 'total_page',
]
TOTAL_COUNT_PATHS = ['pageInfo.totalResults', 'page.totalCount', 'page.total', 'obj.totalCount', 'data.total', 'data.totalCount', 'total', 'totalCount']

DEFAULT_ID_KEYS = [
    'id', 'ID', 'mailId', 'mailNum', 'letterId', 'letterNum', 'letterNumber', 'infoId',
    'metadataId', 'METADATAID', 'uuid', 'docId', 'orderId', 'instId', 'serialNumber', 'rowId', 'docNum', 'caseId',
    'gid', 'guid', 'pkId', 'msgId', 'messageId', 'objectId', 'businessId', 'businessid', 'lxid', 'sjId', 'bh', 'proWoCode',
]
DEFAULT_TITLE_KEYS = [
    'title', 'subject', 'letterTitle', 'gkbt', 'theme', 'topic', 'requestTopic', 'orderTitle', 'TITLE',
    'mailTitle', 'lybt', 'bt', 'heading', 'questionTitle', 'appealTitle', 'matterName', 'titleStr', 'shortTitle',
]
DEFAULT_BODY_KEYS = [
    'askContent', 'messageBoardContent', 'letterContent', 'orderContent', 'content', 'body',
    'mailContent', 'contentText', 'questionContent', 'HTMLCONTENT', 'CONTENT', 'mailBody', 'letterBody',
    'messageContent', 'lyContent', 'xjnr', 'NR', 'nr', 'tsnr', 'zxnr', 'appContent', 'question', 'consultContent',
    'issueContent', 'reqContent', 'wtnr', 'sqnr', 'leaveContent', 'txtContent', 'mainContent', 'textContent', 'Content',
]
DEFAULT_REPLY_KEYS = [
    'replyContent', 'replyBody', 'answerContent', 'replyOpinion', 'handleResult', 'answer', 'reply', 'REPLYCONTENT',
    'replayContent', 'reply_content', 'hfContent', 'hf', 'bljg', 'handleResultContent', 'answerBody', 'responseContent',
    'replyInfo', 'lyReply', 'backContent', 'replyMessage', 'ansContent',
]
REPLY_CONTAINER_KEYS = ['replyVOList', 'replys', 'replyList', 'replyListVO', 'replyContents', 'REPLYS', 'replyInfoList', 'replyListMap']
DEFAULT_POST_DATE_KEYS = [
    'addDate', 'createDate', 'submitTime', 'createTime', 'postDate', 'sendTime', 'writeTime',
    'inputTime', 'registerDate', 'publishTime', 'addTime', 'SUBMITTIME', 'postDateStr', 'applyDate',
    'addtime', 'add_time', 'create_time', 'createDateStr', 'submitDate', 'lysj', 'wjsj', 'sendDate', 'inputdate',
    'input_date', 'writeDate', 'recordDate', 'registrationTime', 'sqrq', 'writeTimeStr', 'postTime', 'firstShTime', 'date', 'time',
]
DEFAULT_REPLY_DATE_KEYS = [
    'replyDate', 'replyTime', 'answerTime', 'answerDate', 'finishTime', 'handleTime',
    'completeTime', 'reply_date', 'REPLYTIME', 'FINISHTIME',
    'reply_time', 'answer_date', 'hfTime', 'hfsj', 'blsj', 'repliedAt', 'replyDateStr', 'answerTimeStr', 'dealTime', 'responseDate', 'endTime',
]
DEFAULT_DEPT_KEYS = [
    'replyDept', 'deptName', 'handleDeptName', 'replySite', 'receiveUnitName',
    'receiveName', 'dept', 'allName', 'DEALDEPTNAME', 'orgName', 'replyOrgName',
    'replyUnit', 'answerDept', 'replyOrgan', 'organName', 'unitName', 'undertakeDept', 'dealDept', 'handleUnit',
    'hfdw', 'bldw', 'dwmc', 'department', 'replyDepartment', 'replyDepartmentName', 'handleOrgName',
]
URL_KEYS = ['detailUrl', 'detail_url', 'url', 'linkUrl', 'viewUrl', 'href']

NAV_TITLES = {'首页', '上一页', '下一页', '尾页', '末页', '更多', '更多>>', 'More', '返回', '打印', '关闭'}


def _dig(obj: Any, path: str) -> Any:
    if path is None or path == '' or path == '$':
        return obj
    cur = obj
    for part in str(path).split('.'):
        if cur is None:
            return None
        if isinstance(cur, dict):
            cur = cur.get(part)
        elif isinstance(cur, list):
            if part.isdigit():
                idx = int(part)
                if 0 <= idx < len(cur):
                    cur = cur[idx]
                else:
                    return None
            else:
                # unwrap first dict in list
                first_d = next((x for x in cur if isinstance(x, dict)), None)
                if first_d is None:
                    return None
                cur = first_d.get(part)
        else:
            return None
    return cur


def _clean_str(v: Any, clean_fn) -> str:
    if v is None:
        return ''
    if isinstance(v, (dict, list)):
        return ''
    return clean_fn(str(v))


def _ordered_keys(keys_spec, defaults) -> list:
    cands = []
    if isinstance(keys_spec, str) and keys_spec:
        cands.append(keys_spec)
    elif isinstance(keys_spec, list):
        cands.extend(k for k in keys_spec if isinstance(k, str) and k)
    for k in defaults:
        if k not in cands:
            cands.append(k)
    return cands


def _pick_text(obj: dict, keys_spec, clean_fn, min_len: int = 1, max_len: int = 200000, defaults=None) -> str:
    cands = _ordered_keys(keys_spec, defaults or [])
    for k in cands:
        v = _dig(obj, k)
        if isinstance(v, (list, dict)):
            continue
        s = _clean_str(v, clean_fn)
        if s and min_len <= len(s) <= max_len:
            return s
    return ''


def _pick_date(obj: dict, keys_spec, parse_date_fn, defaults=None) -> str | None:
    cands = _ordered_keys(keys_spec, defaults or [])
    for k in cands:
        v = _dig(obj, k)
        if isinstance(v, (list, dict)):
            continue
        d = parse_date_fn(v)
        if d:
            return d
    return None


def extract_fields_from_obj(obj: dict, cfg: dict, clean_fn, parse_date_fn, is_detail: bool = False) -> dict:
    fmap_key = 'detail_field_map' if (is_detail and cfg.get('detail_field_map')) else 'field_map'
    fmap = dict(cfg.get(fmap_key) or {})

    title_keys = fmap.get('title') or DEFAULT_TITLE_KEYS
    body_keys = fmap.get('body') or DEFAULT_BODY_KEYS
    reply_keys = fmap.get('reply') or DEFAULT_REPLY_KEYS
    dept_keys = fmap.get('dept') or DEFAULT_DEPT_KEYS
    post_date_keys = fmap.get('post_date') or DEFAULT_POST_DATE_KEYS
    reply_date_keys = fmap.get('reply_date') or DEFAULT_REPLY_DATE_KEYS
    ext_id_keys = fmap.get('external_id') or DEFAULT_ID_KEYS

    title = _pick_text(obj, title_keys, clean_fn, min_len=1, max_len=300, defaults=DEFAULT_TITLE_KEYS)
    body = _pick_text(obj, body_keys, clean_fn, min_len=2, defaults=DEFAULT_BODY_KEYS)
    reply = _pick_text(obj, reply_keys, clean_fn, min_len=2, defaults=DEFAULT_REPLY_KEYS)
    dept = _pick_text(obj, dept_keys, clean_fn, min_len=2, max_len=80, defaults=DEFAULT_DEPT_KEYS)
    post_date = _pick_date(obj, post_date_keys, parse_date_fn, defaults=DEFAULT_POST_DATE_KEYS)
    reply_date = _pick_date(obj, reply_date_keys, parse_date_fn, defaults=DEFAULT_REPLY_DATE_KEYS)

    # Nested reply containers (replyVOList / replys etc.) for missing reply/reply_date/dept
    if (not reply or not reply_date) or (dept and len(dept) < 2):
        for ck in REPLY_CONTAINER_KEYS:
            lst = obj.get(ck)
            if isinstance(lst, list) and lst and isinstance(lst[0], dict):
                r0 = lst[-1] if ck in ('replyVOList', 'REPLYS') else lst[0]
                if not reply:
                    for rk in ('replyContent', 'replyBody', 'content', 'REPLYCONTENT'):
                        s = _clean_str(r0.get(rk), clean_fn)
                        if s and len(s) >= 2:
                            reply = s
                            break
                if not reply_date:
                    for dk in ('replyTime', 'replyDate', 'reply_date', 'createTime'):
                        d = parse_date_fn(r0.get(dk))
                        if d:
                            reply_date = d
                            break
                if not dept:
                    for kk in ('receiveName', 'deptName', 'replyDept', 'allName', 'replyUser', 'REPLYDEPT'):
                        s = _clean_str(r0.get(kk), clean_fn)
                        if s and 2 <= len(s) <= 80:
                            dept = s
                            break
                break
        # Also for any reply field spec that resolved to a list-of-dict container
    if not reply:
        for rk_spec in ([reply_keys] if isinstance(reply_keys, str) else list(reply_keys)):
            v = _dig(obj, rk_spec)
            if isinstance(v, list) and v and isinstance(v[0], dict):
                for rk in ('replyContent', 'replyBody', 'content'):
                    s = _clean_str(v[0].get(rk), clean_fn)
                    if s and len(s) >= 2:
                        reply = s
                        break
            if reply:
                break

    # Guard against field misassignment: dept should not be a date or huge body text
    if dept and (parse_date_fn(dept) or len(dept) > 60 or dept in ('无', '暂无', '匿名')):
        if parse_date_fn(dept) or len(dept) > 60:
            dept = ''

    ext_id = ''
    id_spec = cfg.get('id_key') or fmap.get('external_id')
    for ik_c in _ordered_keys(id_spec, []):
        v = _dig(obj, ik_c)
        if v is not None and not isinstance(v, (dict, list)) and str(v).strip() != '':
            ext_id = str(v).strip()
            break
    if not ext_id:
        for ik in DEFAULT_ID_KEYS:
            v = obj.get(ik)
            if v is not None and not isinstance(v, (dict, list)) and str(v).strip() != '':
                ext_id = str(v).strip()
                break

    cat_spec = fmap.get('category')
    category = _pick_text(obj, cat_spec, clean_fn, min_len=1, max_len=80) if cat_spec else ''
    if not category:
        category = _clean_str(obj.get('category') or obj.get('typeName') or obj.get('className') or obj.get('mailType') or '', clean_fn)
    pub_date = None
    fmap_eff = cfg.get('detail_field_map') if (is_detail and cfg.get('detail_field_map')) else fmap
    pub_keys_spec = (fmap_eff or {}).get('publish_date')
    if pub_keys_spec:
        pub_date = _pick_date(obj, pub_keys_spec, parse_date_fn, defaults=[])
    return {
        'title': title, 'body': body, 'reply': reply, 'dept': dept,
        'post_date': post_date, 'reply_date': reply_date, 'publish_date': pub_date,
        'category': category, 'external_id': ext_id,
    }


def compute_detail_key_url(cfg: dict, ext_id: str, du: str) -> str:
    """Stable detail identity URL shared between list ingest and detail ingest (so details merge into list rows)."""
    detail_api = cfg.get('detail_api')
    if detail_api and cfg.get('detail_method', 'POST').upper() == 'POST':
        base = cfg.get('detail_key_base') or detail_api
        return f"{base}{'&' if '?' in base else '?'}__dk=" + urllib.parse.quote(str(ext_id or du), safe='')
    return du or ''


def build_detail_url_for_item(cfg: dict, external_id: str, it: dict, final_url: str) -> str:
    # Explicit item URL if present and valid http(s) or root-relative
    for uk in URL_KEYS:
        v = it.get(uk)
        if isinstance(v, str) and v.strip().startswith(('http://', 'https://', '/')) and not v.lower().startswith('javascript:'):
            return urllib.parse.urljoin(final_url, v.strip())
    tpl = cfg.get('detail_url_template')
    if tpl and external_id:
        safe_id = urllib.parse.quote(str(external_id), safe='')
        return tpl.replace('{EXT_ID}', safe_id).replace('{ID}', safe_id)
    return ''


def parse_json_mapped_list(body: bytes, final_url: str, content_type: str, cfg: dict, page_num: int, clean_fn, parse_date_fn, decode_fn) -> dict:
    res = {"outcome": "parse_error", "items": [], "next_list_pages": [], "total_pages": None, "has_next": None, "info": "", "json_ok": False}
    try:
        payload = json.loads(decode_fn(body, content_type))
    except Exception as e:
        res["info"] = f"json_decode_error:{type(e).__name__}"
        return res
    res["json_ok"] = True

    if isinstance(payload, dict):
        msg = str(payload.get('message') or payload.get('msg') or payload.get('error') or '')
        code = payload.get('code')
        if code in (401, 403) or re.search(r"(登录|权限|验证|拒绝|非法|未授权|请先登录)", msg):
            if code in (401, 403) or re.search(r"(登录|权限|拒绝|非法|未授权)", msg):
                res["outcome"] = "refused"
                res["info"] = f"json_refusal code={code} msg={msg[:80]}"
                return res

    rows = None
    found_list_path = False
    rows_paths = list(cfg.get('rows_paths') or [])
    tried = set(rows_paths)
    ordered_paths = rows_paths + [p for p in DEFAULT_ROWS_PATHS if p not in tried]
    used_path = None
    for rp in ordered_paths:
        cand = _dig(payload, rp)
        if isinstance(cand, list) and (not cand or isinstance(cand[0], dict)):
            rows = cand
            found_list_path = True
            used_path = rp
            break
    if not found_list_path or rows is None:
        # Recursive bounded fallback: find largest list-of-dicts resembling letter records (not menus/trees)
        sig_keys = set(DEFAULT_TITLE_KEYS + DEFAULT_BODY_KEYS + DEFAULT_POST_DATE_KEYS + DEFAULT_ID_KEYS)
        best = (0, 0, None, None)

        def _walk(node, path_s, depth):
            nonlocal best
            if depth > 6:
                return
            if isinstance(node, dict):
                for k, v in node.items():
                    kp = f'{path_s}.{k}' if path_s else str(k)
                    if k.lower() in ('children', 'child', 'childrens', 'menu', 'menus'):
                        continue
                    _walk(v, kp, depth + 1)
            elif isinstance(node, list):
                dict_items = [x for x in node if isinstance(x, dict)]
                if dict_items and len(dict_items) == len(node):
                    sample = dict_items[:min(5, len(dict_items))]
                    key_hits = sum(1 for d in sample if (set(d.keys()) & sig_keys))
                    # Penalize pure key-value menus (id+name/text only)
                    menu_like = sum(1 for d in sample if set(d.keys()).issubset({'id', 'name', 'text', 'value', 'label', 'title', 'code', 'url'}) and not (set(d.keys()) & set(DEFAULT_BODY_KEYS + DEFAULT_POST_DATE_KEYS)))
                    score = (key_hits * 10 + min(len(dict_items), 50) - menu_like * 100) if key_hits > 0 else -9999
                    if score > best[0] and len(dict_items) >= 1:
                        best = (score, len(dict_items), node, path_s)
                for i, v in enumerate(node[:3]):
                    if isinstance(v, (dict, list)):
                        _walk(v, path_s, depth + 1)

        if isinstance(payload, (dict, list)):
            _walk(payload, '', 0)
        if best[2] is not None:
            rows = best[2]
            found_list_path = True
            used_path = best[3]
    if not found_list_path or rows is None:
        res["info"] = f"no_rows_list_found keys={list(payload.keys())[:8] if isinstance(payload, dict) else type(payload).__name__}"
        return res

    # Total pages inference
    tp = None
    tp_spec = cfg.get('total_pages_path')
    if tp_spec:
        v = _dig(payload, tp_spec)
        try:
            if v is not None and str(v).strip().isdigit():
                tp = int(str(v).strip())
        except Exception:
            pass
    if tp is None:
        for k in TOTAL_PAGES_PATHS:
            v = _dig(payload, k)
            if v is not None and str(v).strip().lstrip('-').isdigit():
                vv = int(str(v).strip())
                if 1 <= vv <= 1000000:
                    tp = vv
                    break
    ps_explicit = False
    ps = int(cfg.get('page_size') or 0)
    if ps > 0:
        ps_explicit = True
    if ps <= 0:
        for pk in ('pageSize', 'page_size', 'pagesize', 'limit', 'size', 'number', 'numPerPage'):
            bv = (cfg.get('body_template') or {}).get(pk)
            if isinstance(bv, (int, float)) and bv > 0:
                ps = int(bv)
                ps_explicit = True
                break
            if isinstance(bv, str) and bv.isdigit() and int(bv) > 0:
                ps = int(bv)
                ps_explicit = True
                break
    if ps <= 0:
        ps = len(rows) if rows else 20
    if tp is None:
        for tk in TOTAL_COUNT_PATHS:
            v = _dig(payload, tk)
            try:
                tot_i = int(v)
                if tot_i > 0 and ps > 0:
                    tp = max(1, (tot_i + ps - 1) // ps)
                    break
            except Exception:
                pass
    if tp is not None and tp < 1:
        tp = None
    res['total_pages'] = tp

    items = []
    for r in rows:
        if not isinstance(r, dict):
            continue
        f = extract_fields_from_obj(r, cfg, clean_fn, parse_date_fn, is_detail=False)
        ext_id = f['external_id']
        if not ext_id:
            seed_s = f"{f['title']}|{f['post_date']}|{f['body'][:60]}"
            ext_id = hashlib.sha1(seed_s.encode('utf-8')).hexdigest()[:24]
        du = build_detail_url_for_item(cfg, ext_id, r, final_url)
        dkey = compute_detail_key_url(cfg, ext_id, du) if (du or cfg.get('detail_api')) else ''
        # inline_complete ONLY when BOTH body and reply are already present with substance
        inline_complete = bool(f['body'] and len(f['body']) >= 4 and f['reply'] and len(f['reply']) >= 2)
        item = {
            'external_id': str(ext_id), 'detail_url': dkey or du or '', 'source_url': du or final_url,
            'title': f['title'], 'body': f['body'], 'reply': f['reply'], 'dept': f['dept'],
            'post_date': f['post_date'], 'reply_date': f['reply_date'], 'publish_date': f.get('publish_date'),
            'category': f['category'],
            'inline_complete': inline_complete,
        }
        items.append(item)

    has_next_path = cfg.get('has_next_path')
    if has_next_path:
        hv = _dig(payload, has_next_path)
        if isinstance(hv, bool):
            has_next = hv
        else:
            has_next = str(hv).lower() in ('1', 'true', 'yes')
    elif tp is not None:
        has_next = page_num < tp
    elif ps_explicit:
        has_next = bool(items) and (len(rows) >= ps)
    else:
        # No page size configured and no total pages: treat single returned list as non-paginated unless configured
        has_next = bool(cfg.get('assume_next_page_when_unknown')) and bool(items)
    res['has_next'] = has_next
    res['items'] = items
    res['outcome'] = 'items' if items else 'empty'
    res['info'] = f'json_mapped_items={len(items)} rows_found={len(rows)} path={used_path}'
    return res


def parse_html_mapped_list(body: bytes, final_url: str, content_type: str, cfg: dict, page_num: int, clean_fn, parse_date_fn, lxml_html) -> dict:
    res = {"outcome": "parse_error", "items": [], "next_list_pages": [], "total_pages": None, "has_next": None, "info": "", "json_ok": False}
    try:
        txt = body.decode('utf-8', errors='strict')
    except Exception:
        try:
            txt = body.decode('gb18030', errors='replace')
        except Exception:
            txt = body.decode('utf-8', errors='replace')
    if not (txt or '').strip():
        res['outcome'] = 'empty'
        res['has_next'] = False
        res['info'] = 'html_empty_body'
        return res
    try:
        doc = lxml_html.fromstring(txt)
    except Exception as e:
        res['info'] = f'html_parse_exc:{type(e).__name__}'
        return res

    host = (urllib.parse.urlparse(final_url).hostname or '').lower()
    allow_cross = bool(cfg.get('allow_cross_host_links', False))
    link_regex = cfg.get('link_regex')
    exclude_link_regex = cfg.get('exclude_link_regex')
    row_xpath = cfg.get('row_xpath') or ''
    max_items = int(cfg.get('max_items_per_page') or 60)
    seen = set()
    items = []

    anchors = []
    if row_xpath:
        try:
            nodes = doc.xpath(row_xpath)
        except Exception as e:
            res['info'] = f'bad_row_xpath:{type(e).__name__}'
            return res
        for nd in nodes:
            if getattr(nd, 'tag', None) == 'a' and nd.get('href'):
                anchors.append((nd, nd.getparent() if nd.getparent() is not None else nd))
            elif hasattr(nd, 'xpath'):
                aa = nd.xpath(cfg.get('link_xpath_in_row') or './/a[@href]')
                if aa:
                    anchors.append((aa[0], nd))
    else:
        lx = cfg.get('link_xpath') or '//a[@href]'
        try:
            for a in doc.xpath(lx):
                if hasattr(a, 'get'):
                    anchors.append((a, a.getparent() if a.getparent() is not None else a))
        except Exception as e:
            res['info'] = f'bad_link_xpath:{type(e).__name__}'
            return res

    for a, container in anchors:
        if len(items) >= max_items:
            break
        href = str(a.get('href') or '').strip()
        onclick_s = str(a.get('onclick') or '').strip()
        if cfg.get('prefer_onclick') or not href or href.lower().startswith(('javascript:', '#')):
            oc_re = cfg.get('link_onclick_regex') or r"(?:jumpToDetail|openDetail|viewDetail|toDetail)\s*\(\s*['\"]([^'\"]+)['\"]"
            mo = re.search(oc_re, onclick_s)
            if mo:
                href = mo.group(1).strip()
        if not href or href.lower().startswith(('javascript:', 'mailto:', 'tel:', '#')):
            continue
        u = urllib.parse.urljoin(final_url, href)
        uh = (urllib.parse.urlparse(u).hostname or '').lower()
        if not allow_cross and uh != host:
            continue
        if link_regex and not re.search(link_regex, u, re.I):
            continue
        if exclude_link_regex and re.search(exclude_link_regex, u, re.I):
            continue
        if u in seen:
            continue
        title_attr = clean_fn(a.get('title') or '')
        title_txt = clean_fn(a.text_content())
        title = title_attr or title_txt
        title = re.sub(r'\s*20\d{2}[-/.年]\d{1,2}[-/.月]\d{1,2}日?\s*$', '', title).strip()
        if len(title) < 4 or title in NAV_TITLES or re.search(r'^(第?\d+页|\d+)$', title):
            continue
        seen.add(u)
        row_txt = clean_fn(container.text_content() if hasattr(container, 'text_content') else '')
        dm = re.search(r'20\d{2}\s*[-/.年]\s*\d{1,2}\s*[-/.月]\s*\d{1,2}', row_txt or '')
        if not dm and hasattr(a, 'xpath'):
            for anc in (a.xpath('ancestor::tr[1]'), a.xpath('ancestor::li[1]')):
                if anc:
                    cand_txt = clean_fn(anc[0].text_content())
                    m2 = re.search(r'20\d{2}\s*[-/.年]\s*\d{1,2}\s*[-/.月]\s*\d{1,2}', cand_txt or '')
                    if m2:
                        row_txt, dm = cand_txt, m2
                        break
        pd_s = parse_date_fn(dm.group(0)) if dm else None
        items.append({
            'detail_url': u, 'external_id': u, 'title': title, 'body': '',
            'post_date': pd_s, 'source_url': final_url, 'inline_complete': False,
        })

    tp = None
    tp_re = cfg.get('total_pages_regex')
    if tp_re:
        m = re.search(tp_re, txt)
        if m:
            try:
                tv = int(m.group(1))
                if 1 <= tv <= 1000000:
                    tp = tv
            except Exception:
                pass
    res['total_pages'] = tp
    res['has_next'] = (page_num < tp) if tp is not None else bool(items)
    res['items'] = items
    res['outcome'] = 'items' if items else 'empty'
    res['info'] = f'html_mapped_items={len(items)}'
    return res


def build_mapped_detail_spec(cfg: dict, item: dict, origin_list_url: str) -> dict | None:
    """Return detail task spec for json_mapped/html_mapped/extended html_static_list configs."""
    if item.get('inline_complete') and not cfg.get('force_detail_even_if_inline'):
        return None
    ext_id = str(item.get('external_id') or '').strip()
    detail_api = cfg.get('detail_api')
    raw_item_du = item.get('detail_url') or ''
    du = raw_item_du
    if cfg.get('detail_url_template') and ext_id:
        safe_id = urllib.parse.quote(ext_id, safe='')
        du = cfg['detail_url_template'].replace('{EXT_ID}', safe_id).replace('{ID}', safe_id)

    if detail_api and cfg.get('detail_method', 'POST').upper() == 'POST':
        bt = cfg.get('detail_body_template') or {'mailNum': '{EXT_ID}'}
        ext_for_body = ext_id or (raw_item_du.split('__dk=')[-1] if '__dk=' in raw_item_du else '')
        if not ext_for_body and 'leadermailid=' in raw_item_du:
            ext_for_body = raw_item_du.split('leadermailid=')[-1].split('&')[0]
        if not ext_for_body:
            return None
        def _sub(v):
            if isinstance(v, str):
                return v.replace('{EXT_ID}', ext_for_body).replace('{ID}', ext_for_body)
            if isinstance(v, dict):
                return {k: _sub(x) for k, x in v.items()}
            if isinstance(v, list):
                return [_sub(x) for x in v]
            return v
        body_d = _sub(bt)
        dkey = compute_detail_key_url(cfg, ext_id or ext_for_body, du)
        eh = dict(cfg.get('detail_extra_headers') or {})
        if cfg.get('detail_xhr'):
            eh.setdefault('X-Requested-With', 'XMLHttpRequest')
        return {
            'req_url': detail_api, 'method': 'POST', 'body_form_str': json.dumps(body_d, ensure_ascii=False),
            'body_is_json': bool(cfg.get('detail_body_is_json')), 'referer': cfg.get('referer') or origin_list_url,
            'extra_headers': eh,
            'detail_key_url': dkey,
        }

    if not du or not du.lower().startswith(('http://', 'https://')):
        return None
    if '__dk=' in du:
        du = du.split('__dk=')[0].rstrip('?&')
    return {
        'req_url': du, 'method': 'GET', 'body_form_str': None, 'body_is_json': False,
        'referer': cfg.get('referer') or origin_list_url, 'extra_headers': dict(cfg.get('detail_extra_headers') or {}),
        'detail_key_url': compute_detail_key_url(cfg, ext_id, du),
    }


def parse_mapped_detail(family: str, body: bytes, final_url: str, content_type: str, cfg: dict, fb: dict | None, clean_fn, parse_date_fn, decode_fn, extract_label_pairs_fn) -> dict:
    fb = dict(fb or {})
    is_json_like = body.lstrip()[:1] in (b'{', b'[') or 'json' in (content_type or '').lower()
    if family == 'json_mapped' and is_json_like:
        try:
            payload = json.loads(decode_fn(body, content_type))
        except Exception:
            payload = None
        if isinstance(payload, (dict, list)):
            roots = cfg.get('detail_root_paths') or ['obj', 'data', 'datas', 'result', '']
            chosen_obj = None
            for rp in roots:
                cand = _dig(payload, rp)
                if isinstance(cand, dict) and len(cand) >= 2:
                    chosen_obj = cand
                    break
                if isinstance(cand, list) and cand and isinstance(cand[0], dict):
                    chosen_obj = cand[0]
                    break
            if chosen_obj is None and isinstance(payload, dict):
                chosen_obj = payload
            if isinstance(chosen_obj, dict):
                d = extract_fields_from_obj(chosen_obj, cfg, clean_fn, parse_date_fn, is_detail=True)
                merged = {**fb}
                for k in ('title', 'body', 'reply', 'dept', 'category'):
                    if d.get(k):
                        merged[k] = d[k]
                for k in ('post_date', 'reply_date', 'publish_date'):
                    if d.get(k):
                        merged[k] = d[k]
                if d.get('external_id'):
                    merged['external_id'] = d['external_id']
                elif fb.get('external_id'):
                    merged['external_id'] = fb['external_id']
                if cfg.get('post_date_caliber'):
                    merged['post_date_caliber'] = cfg['post_date_caliber']
                return merged
    # Fallback to label-pair HTML extraction with optional explicit label map
    exp_map = cfg.get('detail_label_map')
    d = extract_label_pairs_fn(body, content_type, explicit_map=exp_map) if exp_map else extract_label_pairs_fn(body, content_type)
    out = dict(fb)
    for k, v in d.items():
        if v:
            out[k] = v
    out['post_date'] = parse_date_fn(out.get('post_date')) or fb.get('post_date')
    out['reply_date'] = parse_date_fn(out.get('reply_date')) or fb.get('reply_date')
    id_map = cfg.get('detail_id_map') or {}
    if id_map and not is_json_like:
        try:
            import lxml.html as _lxml_html
            doc_id = _lxml_html.fromstring(decode_fn(body, content_type) or '<html></html>')
            for fld_k, el_id in id_map.items():
                if not el_id or fld_k not in ('title', 'body', 'reply', 'dept', 'category', 'post_date', 'reply_date'):
                    continue
                val = ''
                for one_id in [x.strip() for x in str(el_id).split('|') if x.strip()]:
                    safe_id = one_id.replace("'", '').replace('"', '')
                    if not safe_id:
                        continue
                    for nd in doc_id.xpath(f"//*[@id='{safe_id}']"):
                        t = clean_fn(nd.text_content())
                        if t:
                            val = t
                            break
                    if val:
                        break
                if val:
                    if fld_k in ('post_date', 'reply_date'):
                        dv = parse_date_fn(val)
                        if dv:
                            out[fld_k] = dv
                    else:
                        out[fld_k] = val
        except Exception:
            pass
    meta_map = cfg.get('detail_meta_map') or {}
    xp_map = cfg.get('detail_xpath_map') or {}
    if (meta_map or xp_map) and not is_json_like:
        try:
            import lxml.html as _lxml_html2
            doc_m = _lxml_html2.fromstring(decode_fn(body, content_type) or '<html></html>')
            for fld_k, meta_name in meta_map.items():
                mn = str(meta_name or '').replace("'", '')
                if not mn:
                    continue
                vals = doc_m.xpath(f"//meta[@name='{mn}']/@content | //meta[@property='{mn}']/@content")
                vals = [clean_fn(str(v)) for v in vals if clean_fn(str(v))]
                if vals:
                    if fld_k in ('post_date', 'reply_date', 'publish_date'):
                        dv = parse_date_fn(vals[0])
                        if dv:
                            out[fld_k] = dv
                    else:
                        out[fld_k] = vals[0]
            for fld_k, xp_spec in xp_map.items():
                xps = [xp_spec] if isinstance(xp_spec, str) else list(xp_spec or [])
                got = ''
                for one_xp in xps:
                    try:
                        nodes = doc_m.xpath(one_xp)
                    except Exception:
                        continue
                    for nd in nodes:
                        raw_t = nd if isinstance(nd, (str, bytes)) else (nd.text_content() if hasattr(nd, 'text_content') else '')
                        if isinstance(raw_t, bytes):
                            raw_t = raw_t.decode('utf-8', 'ignore')
                        t = clean_fn(str(raw_t or ''))
                        if t:
                            got = t
                            break
                    if got:
                        break
                if got:
                    if fld_k in ('post_date', 'reply_date', 'publish_date'):
                        dv = parse_date_fn(got)
                        if dv:
                            out[fld_k] = dv
                    else:
                        out[fld_k] = got
        except Exception:
            pass
    if cfg.get('dept_from_reply_regex') and out.get('reply'):
        try:
            mdr = re.search(cfg['dept_from_reply_regex'], out['reply'])
            if mdr and mdr.group(1):
                cand_d = clean_fn(mdr.group(1))[:60]
                if cand_d and not parse_date_fn(cand_d) and cand_d not in ('无', '匿名'):
                    out['dept'] = cand_d
        except Exception:
            pass
    if cfg.get('publish_date_is_post_date_substitute') and not out.get('publish_date') and out.get('post_date'):
        out['publish_date'] = out['post_date']
    if cfg.get('post_date_caliber'):
        out['post_date_caliber'] = cfg['post_date_caliber']
    return out


BEIJING_DETAIL_PATHS = {
    '1': '/hudong/hdjl/com.web.consult.consultDetail.flow',
    '2': '/hudong/hdjl/com.web.suggest.suggesDetail.flow',
    '3': '/hudong/hdjl/com.web.complain.complainDetail.flow',
}


def parse_beijing_list(body: bytes, final_url: str, content_type: str, cfg: dict, page_num: int, clean_fn, parse_date_fn, decode_fn) -> dict:
    """Beijing hdjl pseudo-JS object list ({originalId:'...', letterType:'1', ...}) -> standard item dicts."""
    res = {"outcome": "parse_error", "items": [], "next_list_pages": [], "total_pages": None, "has_next": None, "info": "", "json_ok": False}
    txt = decode_fn(body, content_type) or ''
    if not txt.strip():
        res['outcome'] = 'empty'
        res['has_next'] = False
        res['info'] = 'beijing_empty_body'
        return res
    dpaths = cfg.get('detail_paths') or BEIJING_DETAIL_PATHS
    origin = urllib.parse.urlparse(cfg.get('list_url') or final_url)
    base_root = f"{origin.scheme}://{origin.netloc}"
    seen = set()
    items = []
    for blk in re.findall(r"\{[^{}]{15,6000}\}", txt, re.S):
        if 'originalId' not in blk:
            continue
        pairs = re.findall(r"(\w+)\s*:\s*'((?:\\.|[^'\\])*)'", blk)
        if not pairs:
            pairs = re.findall(r'(\w+)\s*:\s*"([^"]*)"', blk)
        kv = {k: v.replace("\\'", "'").replace('\\"', '"').replace('\\/', '/') for k, v in pairs}
        oid = str(kv.get('originalId') or '').strip()
        if not oid:
            continue
        lt = str(kv.get('letterType') or '3').strip()
        du_path = dpaths.get(lt, dpaths.get('3', BEIJING_DETAIL_PATHS['3']))
        du = urllib.parse.urljoin(base_root, du_path) + '?originalId=' + urllib.parse.quote(oid, safe='')
        if du in seen:
            continue
        seen.add(du)
        title = clean_fn(kv.get('letterTitle') or kv.get('showLetterTitle') or '')
        pd_s = parse_date_fn(kv.get('writeDate'))
        rd_s = parse_date_fn(kv.get('replyDate'))
        items.append({
            'external_id': f"{lt}_{oid}", 'detail_url': du, 'source_url': du,
            'title': title, 'body': '', 'reply': '',
            'dept': clean_fn(kv.get('showOrgNames') or kv.get('orgNames') or ''),
            'post_date': pd_s, 'reply_date': rd_s,
            'category': clean_fn(kv.get('letterTypeName') or ''),
            'inline_complete': False,
        })
    m_tp = re.search(r'(?:totalPages|pageCount|totalPage)\s*[:=]\s*["\']?(\d+)', txt)
    tp = int(m_tp.group(1)) if m_tp and 1 <= int(m_tp.group(1)) <= 1000000 else None
    res['total_pages'] = tp
    res['has_next'] = bool(items) if tp is None else (page_num < tp and bool(items))
    res['items'] = items
    res['outcome'] = 'items' if items else 'empty'
    res['info'] = f'beijing_hdjl_items={len(items)}'
    return res


def parse_beijing_detail(body: bytes, final_url: str, content_type: str, cfg: dict, fb: dict | None, clean_fn, parse_date_fn, decode_fn, extract_label_pairs_fn) -> dict:
    fb = dict(fb or {})
    import lxml.html as _lxml_html
    try:
        doc = _lxml_html.fromstring(decode_fn(body, content_type) or '<html></html>')
    except Exception:
        doc = None
    b_txt, r_txt, dept_b, title_h = '', '', '', ''
    if doc is not None:
        blocks = doc.xpath("//div[contains(@class,'row') and contains(@class,'my-5')]") or doc.xpath("//div[contains(@class,'my-5')]")
        for blk in blocks:
            tfs = blk.xpath(".//*[contains(concat(' ', normalize-space(@class), ' '), ' text-format ')]")
            if not tfs:
                continue
            txt_b = clean_fn(" ".join(t.text_content() for t in tfs))
            if not txt_b:
                continue
            org = [clean_fn(x) for x in blk.xpath(".//strong/text()") if clean_fn(x)]
            if not b_txt:
                b_txt = txt_b
                if org:
                    dept_b = org[0]
            elif not r_txt:
                r_txt = txt_b
                if org:
                    dept_b = org[0]
        if not b_txt:
            tfs_all = doc.xpath("//*[contains(concat(' ', normalize-space(@class), ' '), ' text-format ')]")
            vals = [clean_fn(t.text_content()) for t in tfs_all]
            vals = [v for v in vals if v]
            if vals:
                b_txt = vals[0]
                if len(vals) > 1:
                    r_txt = vals[-1]
        hs = [clean_fn(x.text_content()) for x in doc.xpath("//h1|//h2") if clean_fn(x.text_content())]
        if hs:
            title_h = hs[0][:200]
    lbl = extract_label_pairs_fn(body, content_type) or {}
    pd_s = parse_date_fn(lbl.get('post_date')) or fb.get('post_date')
    rd_s = parse_date_fn(lbl.get('reply_date')) or fb.get('reply_date')
    return {
        'title': lbl.get('title') or title_h or fb.get('title') or '',
        'body': b_txt or lbl.get('body') or '',
        'reply': r_txt or lbl.get('reply') or fb.get('reply') or '',
        'dept': dept_b or lbl.get('dept') or fb.get('dept') or '',
        'post_date': pd_s, 'reply_date': rd_s,
        'category': lbl.get('category') or fb.get('category') or '',
        'external_id': fb.get('external_id') or '',
    }
