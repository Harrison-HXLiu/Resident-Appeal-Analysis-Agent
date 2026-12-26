"""Phase 10 post-probe selector refinement & offline discovery watcher (p10pc_ sources ONLY).

STRICTLY ZERO NETWORK I/O: never imports requests/urllib.request/socket/http clients.
Only reads SQLite and already-cached files on AutoDL disk (raw_path / raw_js / raw_html),
runs offline parser checks via M.parse_family_list, and performs native queue/config updates via:
  - SX.update_candidate_config + SX._insert_list_task_sql (one-time HTML refinement re-queue)
  - native non-msg bulletin_article rows at priority 705 (static JS -> raw_js)
  - native non-msg excel_attachment rows at priority 710 (anonymous CSV/XLSX files)
  - SX.register_candidate with source_key prefix p10pc_ (<=12 registrations per rolling 180s).

Runs detached with nice -n 19 for at most 2.5 hours. Updates watcher_status.json atomically every cycle (~60s)
and appends events to watcher_events.jsonl.
"""
import json
import os
import re
import signal
import sys
import time
import urllib.parse

os.environ.setdefault('NATIONAL_PRIVACY_RULES', '/ssd/rads_phase92_code/configs/privacy_rules.yaml')
for _p in ['/ssd/rads_phase91/deep_code', '/ssd/rads_phase92_code', '/home/ubuntu/rads_phase90_code_v2/data-pipeline/src']:
    if _p not in sys.path:
        sys.path.append(_p)

import lxml.html as LH

import p95_source_expansion as SX
import p92_message_collector as M
import pc_common as PC

WORK = PC.WORK_DIR
STATE_PATH = os.path.join(WORK, 'watcher_state.json')
EVENTS_PATH = os.path.join(WORK, 'watcher_events.jsonl')
STATUS_PATH = os.path.join(WORK, 'watcher_status.json')
INPUTS_PATH = os.path.join(WORK, 'watch_inputs.json')

MAX_LIFETIME_S = 2.5 * 3600.0
CYCLE_INTERVAL_S = 60.0

NAV_TITLES = {'首页', '上一页', '下一页', '尾页', '末页', '更多', '返回', '打印', '关闭', '登录', '注册', '写信', '我要写信', '查询', '查询评价'}
DATE_RE = re.compile(r'20\d{2}\s*[-/.年]\s*\d{1,2}\s*[-/.月]\s*\d{1,2}')
ARTICLE_URL_RE = re.compile(
    r'(/art/20\d{2}/\d{1,2}/\d{1,2}/art_\d+_\d+\.html|/t20\d{5}_\d+\.shtml|/content/content_\d+\.html|content_\d{12,}\.html'
    r'|viewPublic\.jsp\?[^#]*id=|msgDataId=|/info/\d+/\d+\.htm|/\d{16,}\.html|/[0-9a-f]{32}\.s?html)', re.I,
)
APPEAL_LABEL_RE = re.compile(
    r'(来信|信件|信箱|留言|办理公开|信件选登|来信选登|最新来信|历史信件|信件公开|公众监督|网络问政|网络理政'
    r'|政民互动|12345|工单|诉求|人民建议|领导信箱|市长信箱|区长信箱|局长信箱|网上信访|在线留言|在线咨询|互动交流)'
)
APP_JS_EXCLUDE_RE = re.compile(
    r'(jquery|bootstrap|jquery-migrate|layer\.js|layui|zepto|swiper|polyfill|moment|lodash|echarts|wza|aria\.js'
    r'|hm\.js|analytics|count\.js|ubas|accessib|media\.js|slider\.js|md5\.js|chinese\.js|commonJianFan)', re.I,
)
ENDPOINT_BAD_WORDS_RE = re.compile(
    r'(login|logout|signin|register|upload|save|insert|delete|update|edit|submit|create|send|write|auth|token|verify|captcha|password|pay|order/add)', re.I,
)
ENDPOINT_READ_WORDS_RE = re.compile(
    r'(api|ajax|\.do(\?|$)|\.action(\?|$)|\.ct(\?|$)|json|list|query|page|search|find|select|get)', re.I,
)
ENDPOINT_TOPIC_RE = re.compile(
    r'(12345|mail|letter|msg|message|order|appeal|ticket|hdjl|interact|consult|feedback|sx|ly|work|case|public|open|catalog|data)', re.I,
)


def atomic_write_json(path: str, obj) -> None:
    tmp = path + f'.{os.getpid()}.tmp'
    with open(tmp, 'w', encoding='utf-8') as f:
        json.dump(obj, f, ensure_ascii=False, indent=2)
        f.flush()
    os.replace(tmp, path)


def append_event(ev: dict) -> None:
    ev = dict(ev)
    ev.setdefault('at_utc', PC.utc_iso())
    with open(EVENTS_PATH, 'a', encoding='utf-8') as f:
        f.write(json.dumps(ev, ensure_ascii=False) + '\n')
        f.flush()


def load_state(inputs: dict) -> dict:
    if os.path.isfile(STATE_PATH):
        try:
            st = json.load(open(STATE_PATH, encoding='utf-8'))
            # Merge any newly added known task URLs from watch_inputs
            st['known_js_task_urls'] = list(dict.fromkeys(list(st.get('known_js_task_urls') or []) + list(inputs.get('known_js_task_urls') or [])))
            st['known_hub_task_urls'] = list(dict.fromkeys(list(st.get('known_hub_task_urls') or []) + list(inputs.get('known_hub_task_urls') or [])))
            return st
        except Exception:
            pass
    now = time.time()
    return {
        'started_epoch': now,
        'deadline_epoch': now + MAX_LIFETIME_S,
        'refined_once': {},
        'known_js_task_urls': list(inputs.get('known_js_task_urls') or []),
        'known_hub_task_urls': list(inputs.get('known_hub_task_urls') or []),
        'processed_js_raw': [],
        'processed_hub_raw': [],
        'processed_cand_list_raw': [],
        'js_json_per_city': {},
        'html_link_cand_per_city': {},
        'reg_timestamps': [],
        'js_insert_timestamps': [],
        'seen_list_urls': [],
        'backlog_candidates': [],
        'backlog_js_queue': [],
        'logged_clean': {},
        'logged_enrolled': {},
        'totals': {
            'html_refined_requeued': 0,
            'html_offline_check_failed_no_requeue': 0,
            'js_shell_scripts_queued': 0,
            'js_tasks_queued_by_watcher': 0,
            'js_files_mined': 0,
            'json_candidates_from_js_queued': 0,
            'link_candidates_from_html_queued': 0,
            'backlog_candidates_registered': 0,
            'xls_tasks_queued_by_watcher': 0,
            'hub_html_files_mined': 0,
            'candidate_list_html_scanned_for_links': 0,
            'duplicates_or_policy_skipped': 0,
            'registrations_by_city_from_watcher': {},
        },
    }


def prune_bounded_lists(st: dict) -> None:
    for k, lim in (('processed_js_raw', 5000), ('processed_hub_raw', 8000), ('processed_cand_list_raw', 8000), ('seen_list_urls', 20000)):
        if len(st.get(k) or []) > lim:
            st[k] = st[k][-lim:]


def can_register_candidate_now(st: dict, now: float) -> bool:
    st['reg_timestamps'] = [t for t in (st.get('reg_timestamps') or []) if now - float(t) < 180.0]
    return len(st['reg_timestamps']) < 12


def can_insert_js_now(st: dict, now: float) -> bool:
    st['js_insert_timestamps'] = [t for t in (st.get('js_insert_timestamps') or []) if now - float(t) < 60.0]
    return len(st['js_insert_timestamps']) < 8


def decode_bytes(raw: bytes, content_type_hint: str = '') -> str:
    enc = None
    m = re.search(rb'charset=["\']?([A-Za-z0-9-]+)', raw[:4096], re.I)
    if m:
        enc = m.group(1).decode('ascii', errors='ignore')
    for e in ([enc] if enc else []) + ['utf-8', 'gb18030']:
        if not e:
            continue
        try:
            txt = raw.decode(e)
            if txt.count('\ufffd') < 50 or e != 'utf-8':
                return txt
        except Exception:
            continue
    return raw.decode('utf-8', errors='replace')


def read_raw_safe(raw_path, limit=3_000_000):
    if not raw_path or not os.path.isfile(raw_path):
        return None
    try:
        sz = os.path.getsize(raw_path)
        if sz <= 0 or sz > 20_000_000:
            return None
        with open(raw_path, 'rb') as f:
            return f.read(limit)
    except Exception:
        return None


def is_detail_anchor_candidate(href: str, title: str, final_host: str, anchor_host: str) -> bool:
    if not href or href.lower().startswith(('javascript:', '#', 'mailto:', 'tel:')):
        return False
    if re.search(r'\.(css|js|png|jpg|jpeg|gif|svg|ico|pdf|docx?|xlsx?)(\?|$)', href, re.I):
        return False
    if PC.DEFAULT_HTML_EXCLUDE_RE and re.search(PC.DEFAULT_HTML_EXCLUDE_RE, href, re.I):
        return False
    if anchor_host and anchor_host != final_host:
        return False
    t = (title or '').strip()
    if len(t) < 4 or t in NAV_TITLES or re.fullmatch(r'(第?\d+页|\d+|\d+\.)', t):
        return False
    return True


def build_tight_html_config(old_cfg: dict, raw: bytes, final_url: str) -> tuple[dict | None, str]:
    txt = decode_bytes(raw)
    try:
        doc = LH.fromstring(txt)
    except Exception:
        return None, 'html_parse_failed'
    final_host = (urllib.parse.urlparse(final_url).hostname or '').lower()

    anchors_info = []
    total_href_a = 0
    for a in doc.xpath('//a[@href]'):
        total_href_a += 1
        href = str(a.get('href') or '').strip()
        u = urllib.parse.urljoin(final_url, href)
        ah = (urllib.parse.urlparse(u).hostname or '').lower()
        try:
            title = a.get('title') or a.text_content()
            title = re.sub(r'\s+', ' ', title or '').strip()
        except Exception:
            title = ''
        if not is_detail_anchor_candidate(href, title, final_host, ah):
            continue
        row_txt = ''
        try:
            row_txt = re.sub(r'\s+', ' ', (a.getparent().text_content() if a.getparent() is not None else title) or '')
            li_anc = a.xpath('ancestor::li[1] | ancestor::tr[1]')
            if li_anc:
                row_txt = row_txt + ' ' + re.sub(r'\s+', ' ', li_anc[0].text_content() or '')
        except Exception:
            pass
        has_date = bool(DATE_RE.search(row_txt))
        anchors_info.append((u, has_date))

    # Deduplicate URLs
    seen_u = set()
    uniq = []
    for u, hd in anchors_info:
        if u not in seen_u:
            seen_u.add(u)
            uniq.append((u, hd))

    dated_links = [u for u, hd in uniq if hd]
    pool = dated_links if len(dated_links) >= 5 else [u for u, _ in uniq]
    if len(uniq) < 1 and total_href_a == 0:
        return None, 'js_shell_zero_links'

    # Infer tight link_regex from observed URL structure
    paths_q = [urllib.parse.urlparse(u).path + ('?' + urllib.parse.urlparse(u).query if urllib.parse.urlparse(u).query else '') for u in pool]

    def frac(pred):
        if not paths_q:
            return 0.0
        return sum(1 for s in paths_q if pred(s)) / float(len(paths_q))

    lr = None
    if frac(lambda s: bool(re.search(r't20\d+_\d+\.shtml$', s))) >= 0.5:
        lr = r't20\d+_\d+\.shtml'
    elif frac(lambda s: bool(re.search(r'/art/20\d{2}/[^?]+\.html', s))) >= 0.5:
        lr = r'/art/20\d{2}/[^?]+\.html'
    elif frac(lambda s: bool(re.search(r'(?:[?&])(?:metadataId|infoId|msgDataId|publishguid|mailId|letterId|id)=\w{4,}', s, re.I))) >= 0.5:
        lr = r'(?:[?&])(?:metadataId|infoId|msgDataId|publishguid|mailId|letterId|id)=[\w-]{4,}'
    elif frac(lambda s: 'viewpublic.jsp' in s.lower()) >= 0.5:
        lr = r'viewPublic\.jsp\?[^"\'\s]*id='
    elif frac(lambda s: bool(re.search(r'/\d{6}/[a-zA-Z0-9_]+_\d+\.shtml$', s))) >= 0.5:
        lr = r'/\d{6}/[a-zA-Z0-9_]+_\d+\.shtml'
    elif frac(lambda s: bool(re.search(r'\.shtml$', s))) >= 0.6:
        lr = r'\d{4,}[^?#]*\.shtml'
    else:
        # Most common long digit substring length
        lr = PC.DEFAULT_HTML_LINK_RE

    excl = PC.DEFAULT_HTML_EXCLUDE_RE
    base = dict(old_cfg)
    base['link_regex'] = lr
    base['exclude_link_regex'] = excl
    base['probe_isolate'] = True
    base['probe_detail_sample_max'] = 8
    base['skip_details'] = False

    candidates = []
    # Prefer rows that explicitly contain a 2026 date so nav links in <li> without dates are never selected
    c0 = dict(base)
    c0['row_xpath'] = '//li[contains(.,"2026") and .//a[@href]]'
    c0['link_xpath_in_row'] = './/a[@href]'
    candidates.append(c0)
    c0b = dict(base)
    c0b['row_xpath'] = '//tr[contains(.,"2026") and .//a[@href]]'
    c0b['link_xpath_in_row'] = './/a[@href]'
    candidates.append(c0b)
    c1 = dict(base)
    c1['row_xpath'] = '//li[.//a[@href]]'
    c1['link_xpath_in_row'] = './/a[@href]'
    candidates.append(c1)
    c2 = dict(base)
    c2['row_xpath'] = '//tr[.//a[@href]]'
    c2['link_xpath_in_row'] = './/a[@href]'
    candidates.append(c2)
    c3 = dict(base)
    c3['row_xpath'] = ''
    c3['link_xpath'] = '//a[@href]'
    candidates.append(c3)
    # Also try a moderately broader link_regex on link_xpath if lr too narrow
    c4 = dict(base)
    c4['row_xpath'] = ''
    c4['link_xpath'] = '//a[@href]'
    c4['link_regex'] = PC.DEFAULT_HTML_LINK_RE
    candidates.append(c4)

    for tc in candidates:
        try:
            res = M.parse_family_list('html_mapped', raw, final_url, 'text/html', tc, 1)
        except Exception:
            continue
        items = res.get('items') or []
        n = len(items)
        if n >= 5:
            dated_n = sum(1 for it in items if it.get('post_date'))
            if dated_n >= (n / 2.0):
                tc['info_offline_verified'] = f'items={n} dated={dated_n}'
                return tc, f'ok items={n} dated={dated_n}'
    return None, f'offline_check_items_lt5_or_date_lt_half uniq_links={len(uniq)} dated_links={len(dated_links)}'


def queue_js_from_html_shell(conn, sk: str, old_cfg: dict, raw: bytes, final_url: str, city289_set: set, st: dict) -> list:
    txt = decode_bytes(raw)
    try:
        doc = LH.fromstring(txt)
    except Exception:
        return []
    final_host = (urllib.parse.urlparse(final_url).hostname or '').lower()
    js_candidates = []
    seen = set()
    for sc in doc.xpath('//script[@src]/@src'):
        jsu = urllib.parse.urljoin(final_url, str(sc).strip()).split('#')[0]
        if jsu in seen:
            continue
        seen.add(jsu)
        if APP_JS_EXCLUDE_RE.search(jsu):
            continue
        if not PC.lab_url_allowed(jsu):
            continue
        jh = (urllib.parse.urlparse(jsu).hostname or '').lower()
        if jh != final_host:
            continue
        # Prefer app-specific scripts (longer paths or names with index/main/app/mail/hd etc.)
        score = 5 if re.search(r'(app|main|index|mail|hd|msg|12345|list|interact|consult|portal|chunk)', jsu, re.I) else 1
        js_candidates.append((score, jsu))
    js_candidates.sort(key=lambda x: (-x[0], x[1]))

    queued_urls = []
    for _, jsu in js_candidates[:2]:
        if not can_insert_js_now(st, time.time()):
            # Put into backlog_js_queue so it gets queued next cycle within JS rate cap
            if jsu not in [x['url'] for x in st['backlog_js_queue']]:
                st['backlog_js_queue'].append({
                    'url': jsu, 'referer': final_url or old_cfg.get('list_url'), 'city_name': old_cfg.get('city_name'),
                    'city_id': old_cfg.get('city_id'), 'tag_extra': {'from_candidate': sk, 'reason': 'js_shell'},
                })
                queued_urls.append('backlogged:' + jsu)
            continue
        ok, res = PC.insert_static_js_task(
            conn, jsu, final_url or old_cfg.get('list_url'), old_cfg.get('city_name'), old_cfg.get('city_id'), city289_set,
            priority=705.0, tag_extra={'from_candidate': sk, 'reason': 'js_shell'},
        )
        if ok:
            queued_urls.append(res)
            st['known_js_task_urls'].append(res)
            st['js_insert_timestamps'].append(time.time())
            st['totals']['js_tasks_queued_by_watcher'] += 1
        append_event({'type': 'static_js_task_attempt', 'source_key': sk, 'js_url': jsu, 'inserted': ok, 'queue_url_or_reason': res, 'priority': 705.0})
    return queued_urls


def extract_links_and_scripts_from_html(conn, raw: bytes, final_url: str, default_city: str, default_cid: str | None, default_prov: str | None, st: dict, city_meta: dict) -> tuple[list, int]:
    """Offline extraction of same-host NEW list-like appeal links and app script URLs."""
    txt = decode_bytes(raw)
    try:
        doc = LH.fromstring(txt)
    except Exception:
        return [], 0
    page_host = (urllib.parse.urlparse(final_url).hostname or '').lower()

    # Script URLs into backlog_js_queue (app scripts only, max 2 per page)
    scripts_added = 0
    seen_s = set()
    for sc in doc.xpath('//script[@src]/@src'):
        if scripts_added >= 2:
            break
        jsu = urllib.parse.urljoin(final_url, str(sc).strip()).split('#')[0]
        if jsu in seen_s or APP_JS_EXCLUDE_RE.search(jsu) or not PC.lab_url_allowed(jsu):
            continue
        seen_s.add(jsu)
        jh = (urllib.parse.urlparse(jsu).hostname or '').lower()
        if jh != page_host:
            continue
        ok_h, _ = PC.get_host_safety(conn, jsu, check_block_refused=True)
        if not ok_h:
            continue
        if conn.execute('SELECT 1 FROM queue WHERE url=? OR req_url=? LIMIT 1', (jsu, jsu)).fetchone():
            continue
        if jsu in [x['url'] for x in st['backlog_js_queue']] or jsu in st['known_js_task_urls']:
            continue
        st['backlog_js_queue'].append({
            'url': jsu, 'referer': final_url, 'city_name': default_city, 'city_id': default_cid,
            'tag_extra': {'from_page': final_url[:120], 'reason': 'cached_html_script'},
        })
        scripts_added += 1

    link_best = {}
    for a in doc.xpath('//a[@href]'):
        href = str(a.get('href') or '').strip()
        if not href or href.lower().startswith(('javascript:', '#', 'mailto:', 'tel:')):
            continue
        hu = urllib.parse.urljoin(final_url, href).split('#')[0]
        if not hu or ARTICLE_URL_RE.search(hu):
            continue
        if re.search(r'\.(css|js|png|jpg|pdf|doc|xls|zip)(\?|$)', hu, re.I):
            continue
        hh = (urllib.parse.urlparse(hu).hostname or '').lower()
        if hh != page_host:
            continue  # strict same-host link mining (zero cross-city misattribution)
        try:
            label = re.sub(r'\s+', ' ', (a.get('title') or '') + ' ' + (a.text_content() or '')).strip()[:80]
        except Exception:
            label = ''
        has_label_kw = bool(APPEAL_LABEL_RE.search(label))
        has_url_kw = bool(re.search(r'(hdjl|lyfk|lxxd|jxxd|mail|letter|12345|zmhd|zxts|mailbox)', hu, re.I))
        if not has_label_kw and not has_url_kw:
            continue
        # Exclude obvious non-message nav links
        if label in NAV_TITLES or len(label) < 2:
            continue
        score = 0
        if re.search(r'(信件公开|来信选登|信件选登|办理公开|最新来信|历史信件|市长信箱|领导信箱|局长信箱|区长信箱|12345)', label):
            score += 20
        if re.search(r'(list|glist|index|more|col)', hu, re.I):
            score += 4
        if has_label_kw:
            score += 8
        if has_url_kw:
            score += 6
        if re.search(r'(hdjy|znxw|news|xwdt|tpxw)', hu, re.I) and not has_label_kw:
            score -= 10
        if score < 14:
            continue
        if hu not in link_best or score > link_best[hu]['score']:
            link_best[hu] = {'url': hu, 'score': score, 'label': label}

    out_items = []
    for hu, info in sorted(link_best.items(), key=lambda kv: -kv[1]['score']):
        ok_url, _ = SX.policy_url_allowed(hu)
        if not ok_url:
            continue
        if hu in st['seen_list_urls'] or any(x.get('url') == hu for x in st['backlog_candidates']):
            continue
        in_use, _ = PC.url_in_use(conn, hu)
        if in_use:
            continue
        ok_h, _ = PC.get_host_safety(conn, hu, check_block_refused=True)
        if not ok_h:
            continue
        item = {
            'url': hu, 'city_name': default_city, 'city_id': default_cid, 'province': default_prov,
            'kind_hint': 'html_list', 'discovery_mode': 'candidate', 'body_template': {},
            'link_regex': None, 'why': f"Offline cached HTML link '{info['label']}' from {final_url}",
            'source_search_title': info['label'], 'priority_rank': 20,
            '_watcher_origin': 'html_link',
        }
        out_items.append(item)
        if len(out_items) >= 8:
            break
    return out_items, scripts_added


def insert_excel_task(conn, file_url: str, city_name: str, city_id: str | None, city289_set: set) -> tuple[bool, str]:
    in_use, why = PC.url_in_use(conn, file_url)
    if in_use:
        return False, why
    ok_url, why_pol = SX.policy_url_allowed(file_url)
    if not ok_url:
        return False, 'policy:' + why_pol
    ok_h, reasons = PC.get_host_safety(conn, file_url, check_block_refused=True)
    if not ok_h:
        return False, 'host_safety:' + ','.join(reasons)
    task_sig = PC.sha256_hex(f'p10pc_xls|{file_url}|{time.time():.6f}')
    mex = json.dumps({'p10pc_excel_file': True, 'city_name': city_name}, ensure_ascii=False)
    conn.execute(
        "INSERT OR IGNORE INTO queue(url,kind,depth,priority,status,http_status,attempts,added_at,method,req_url,body_form,body_is_json,referer,msg_source_key,msg_extra,task_sig) "
        "VALUES (?, 'excel_attachment', 1, 710.0, 'PENDING', NULL, 0, ?, 'GET', ?, NULL, 0, ?, NULL, ?, ?)",
        (file_url, PC.utc_iso(), file_url, file_url, mex, task_sig),
    )
    if city_id and str(city_id) in city289_set:
        conn.execute('INSERT OR IGNORE INTO queue_city(url, city_id, priority) VALUES (?, ?, 710.0)', (file_url, str(city_id)))
    conn.commit()
    return True, file_url


def mine_js_text_for_apis_and_files(js_txt: str, js_final_url: str) -> tuple[list, list]:
    """Extract literal official JSON list API URLs and direct CSV/XLS file URLs from cached JS text."""
    jbase = js_final_url.split('__p92q=')[0]
    if '__p92q' in jbase:
        # strip query param __p92q cleanly
        pu = urllib.parse.urlparse(js_final_url)
        qs = urllib.parse.parse_qsl(pu.query, keep_blank_values=True)
        qs_clean = [(k, v) for k, v in qs if k != '__p92q']
        jbase = urllib.parse.urlunparse(pu._replace(query=urllib.parse.urlencode(qs_clean)))

    found_ep = {}
    found_files = {}
    for m in re.finditer(r'''['"`]([^'"`]{3,240})['"`]''', js_txt):
        s = m.group(1).strip()
        if any(ch in s for ch in (' ', '\n', '{', '}', '$', '<', '>')):
            continue
        if s.startswith(('javascript:', 'mailto:', 'data:')):
            continue
        # Skip CSS selectors / DOM ids / class names (must contain / or start http or look like file path)
        is_abs = s.startswith(('http://', 'https://'))
        is_root = s.startswith('/')
        is_rel_path = ('/' in s) and not s.startswith('./node_modules')
        if not (is_abs or is_root or is_rel_path):
            continue
        eu = urllib.parse.urljoin(jbase, s)
        pu = urllib.parse.urlparse(eu)
        low_path = pu.path.lower()
        if low_path.endswith(('.js', '.css', '.png', '.jpg', '.jpeg', '.gif', '.svg', '.ico', '.woff', '.ttf', '.map', '.html', '.htm', '.shtml', '.jsp', '.jsonp')):
            continue
        if len(eu) > 230:
            continue
        if re.search(r'\.(csv|xlsx?)(\?|$)', low_path):
            if re.search(r'(12345|data|open|export|download|file|attach|catalog|excel|csv)', low_path + s, re.I):
                found_files[eu] = True
            continue
        if ENDPOINT_BAD_WORDS_RE.search(eu):
            continue
        if not ENDPOINT_READ_WORDS_RE.search(pu.path):
            continue
        # Must look like an API/data endpoint (not a generic static page folder)
        api_signal = bool(re.search(r'(/api|api/|ajax|\.do(\?|$)|\.action(\?|$)|\.ct(\?|$)|json|query|list|search)', low_path))
        if not api_signal:
            continue
        score = 0
        if ENDPOINT_TOPIC_RE.search(eu):
            score += 5
        if re.search(r'list|page|query|search|find', low_path):
            score += 4
        if re.search(r'(/api|ajax|\.do|\.action|json)', low_path):
            score += 4
        found_ep[eu] = max(found_ep.get(eu, 0), score)

    eps_sorted = sorted(found_ep.keys(), key=lambda u: (-found_ep[u], u))[:20]
    files_sorted = sorted(found_files.keys())[:4]
    return eps_sorted, files_sorted


def build_json_item_for_endpoint(eu: str, city_name: str, city_id: str | None, province: str | None) -> dict:
    # Extract existing query params as body_template; mark page-like params with {PAGE}
    pu = urllib.parse.urlparse(eu)
    qsl = urllib.parse.parse_qsl(pu.query, keep_blank_values=True)
    bt = {}
    has_page_param = False
    for k, v in qsl:
        if re.fullmatch(r'(page|pageNum|pageNo|pageIndex|currentPage|page_no|page_num|PAGENUM)', k):
            bt[k] = '{PAGE}'
            has_page_param = True
        else:
            bt[k] = v
    if not has_page_param:
        bt['pageNum'] = '{PAGE}'
        bt['pageSize'] = 20
    return {
        'url': eu, 'city_name': city_name, 'city_id': city_id, 'province': province,
        'kind_hint': 'json_api', 'method': 'GET', 'body_template': bt,
        'discovery_mode': 'candidate',
        'source_search_title': f'JS-mined endpoint {pu.path[-40:]}',
        'why': 'Literal official JSON endpoint mined offline from cached static JS downloaded by native collector',
        '_watcher_origin': 'js_json',
    }


def try_register_spec(conn, spec_cfg: dict, city289_set: set, st: dict, origin_label: str, item_meta: dict | None = None) -> tuple[bool, str]:
    if not can_register_candidate_now(st, time.time()):
        return False, 'rate_cap_12_per_180s_reached'
    sk = spec_cfg['source_key']
    u = spec_cfg['list_url']
    if sk.startswith('p10pc_') is False:
        return False, 'source_key_prefix_guard_failed'
    if u in st['seen_list_urls']:
        return False, 'already_in_seen_list_urls'
    ok_url, why_pol = SX.policy_url_allowed(u)
    if not ok_url:
        st['seen_list_urls'].append(u)
        st['totals']['duplicates_or_policy_skipped'] += 1
        return False, 'policy:' + why_pol
    ok_h, h_reasons = PC.get_host_safety(conn, u, check_block_refused=True)
    if not ok_h:
        st['seen_list_urls'].append(u)
        st['totals']['duplicates_or_policy_skipped'] += 1
        return False, 'host_safety:' + ','.join(h_reasons)
    in_use, u_why = PC.url_in_use(conn, u)
    if in_use:
        st['seen_list_urls'].append(u)
        st['totals']['duplicates_or_policy_skipped'] += 1
        return False, u_why
    dup = SX.find_duplicate_source(conn, spec_cfg)
    if dup:
        st['seen_list_urls'].append(u)
        st['totals']['duplicates_or_policy_skipped'] += 1
        return False, f'duplicate_of:{dup}'
    if conn.execute('SELECT 1 FROM p95_source_candidates WHERE source_key=?', (sk,)).fetchone() or conn.execute('SELECT 1 FROM msg_source_cfg WHERE source_key=?', (sk,)).fetchone():
        st['seen_list_urls'].append(u)
        return False, 'source_key_already_in_db'
    # Never touch 433 registered_source_key
    if conn.execute('SELECT 1 FROM p10_excel_source_registry WHERE registered_source_key=?', (sk,)).fetchone():
        return False, 'collides_433_registered_source_key'

    try:
        sk_ret, st_assigned = SX.register_candidate(conn, spec_cfg, city289_set, time.time(), M.build_list_task_spec)
        assert sk_ret == sk, f'sk mismatch {sk_ret} vs {sk}'
        if st_assigned == 'CANDIDATE_QUEUED':
            st['reg_timestamps'].append(time.time())
            st['seen_list_urls'].append(u)
            cname = spec_cfg.get('city_name') or ''
            st['totals']['registrations_by_city_from_watcher'][cname] = st['totals']['registrations_by_city_from_watcher'].get(cname, 0) + 1
            append_event({
                'type': 'watcher_candidate_registered', 'source_key': sk, 'city_name': cname,
                'family': spec_cfg.get('family'), 'list_url': u, 'origin': origin_label, 'status_assigned': st_assigned,
            })
            return True, st_assigned
        else:
            st['seen_list_urls'].append(u)
            st['totals']['duplicates_or_policy_skipped'] += 1
            append_event({
                'type': 'watcher_candidate_register_skipped', 'source_key': sk, 'city_name': spec_cfg.get('city_name'),
                'list_url': u, 'status_assigned': st_assigned, 'origin': origin_label,
            })
            return False, f'register_status:{st_assigned}'
    except Exception as e:
        try:
            conn.rollback()
        except Exception:
            pass
        append_event({'type': 'watcher_candidate_register_exception', 'source_key': sk, 'list_url': u, 'error': f'{type(e).__name__}:{str(e)[:160]}'})
        return False, f'exc:{type(e).__name__}'


def requeue_html_refined(conn, sk: str, new_cfg: dict, st: dict) -> tuple[bool, str]:
    now = time.time()
    try:
        # update_candidate_config commits internally
        SX.update_candidate_config(conn, sk, new_cfg)
        u_q = SX._insert_list_task_sql(conn, new_cfg, sk, 1, now, M.build_list_task_spec, priority=715.0, cat='candidate_probe')
        cur = conn.execute(
            "UPDATE p95_source_candidates SET list_task_url=?, first_enqueued_epoch=?, last_eval_epoch=?, status='CANDIDATE_QUEUED', evaluation_note=? "
            "WHERE source_key=? AND status IN ('REJECTED_NO_DATA', 'REJECTED_PARSE_OR_GATE')",
            (u_q, now, now, f'refine_attempted=1 {new_cfg.get("info_offline_verified", "")}', sk),
        )
        if cur.rowcount != 1:
            conn.rollback()
            return False, 'candidate_status_changed_before_requeue_rolled_back'
        cur2 = conn.execute(
            "UPDATE msg_source_cfg SET status='CANDIDATE_PROBE', last_note=?, updated_at=? WHERE source_key=? AND (status IS NULL OR status NOT LIKE 'BLOCKED%')",
            ('p10pc offline selector refinement re-queued once', PC.utc_iso(now), sk),
        )
        if cur2.rowcount != 1:
            conn.rollback()
            return False, 'msg_source_cfg_blocked_or_missing_rolled_back'
        conn.commit()
        return True, u_q
    except Exception as e:
        try:
            conn.rollback()
        except Exception:
            pass
        return False, f'exc:{type(e).__name__}:{str(e)[:120]}'


def write_status(conn, st: dict, initial_report: dict) -> dict:
    now = time.time()
    by_st = dict(conn.execute("SELECT status, COUNT(*) FROM p95_source_candidates WHERE source_key LIKE 'p10pc_%' GROUP BY status").fetchall())
    src_by_st = dict(conn.execute("SELECT status, COUNT(*) FROM msg_source_cfg WHERE source_key LIKE 'p10pc_%' GROUP BY status").fetchall())

    rows = conn.execute(
        "SELECT c.source_key, c.city_name, c.status, c.clean_rows, c.items_on_first_list, c.family, "
        "(SELECT COUNT(*) FROM msg_records r WHERE r.msg_source_key=c.source_key AND r.in_clean_candidates=1 AND r.in_historical=0) AS clean_now, "
        "(SELECT COUNT(*) FROM msg_records r WHERE r.msg_source_key=c.source_key AND r.in_clean_candidates=1 AND r.in_historical=0 "
        " AND length(COALESCE(json_extract(r.masked_json,'$.content_masked'),''))>=4 AND r.post_date IS NOT NULL AND r.post_date!='') AS body_date_clean_now "
        "FROM p95_source_candidates c WHERE c.source_key LIKE 'p10pc_%' ORDER BY c.first_enqueued_epoch"
    ).fetchall()

    per_city = {}
    enrolled_or_clean = []
    clean_tot_all = 0
    clean_bd_tot_all = 0
    for sk, cname, cst, _cr_c, _ifo, fam, clean_now, bd_clean in rows:
        cname = cname or ''
        pc_d = per_city.setdefault(cname, {'candidates': 0, 'statuses': {}, 'verified_enrolled': 0, 'clean_rows_in_clean_candidates_1': 0, 'clean_body_date_rows': 0})
        pc_d['candidates'] += 1
        pc_d['statuses'][cst] = pc_d['statuses'].get(cst, 0) + 1
        pc_d['clean_rows_in_clean_candidates_1'] += int(clean_now or 0)
        pc_d['clean_body_date_rows'] += int(bd_clean or 0)
        if cst == 'VERIFIED_ENROLLED':
            pc_d['verified_enrolled'] += 1
        clean_tot_all += int(clean_now or 0)
        clean_bd_tot_all += int(bd_clean or 0)
        if cst == 'VERIFIED_ENROLLED' or int(clean_now or 0) > 0:
            src_st_row = conn.execute('SELECT status FROM msg_source_cfg WHERE source_key=?', (sk,)).fetchone()
            enrolled_or_clean.append({
                'source_key': sk, 'city_name': cname, 'family': fam, 'candidate_status': cst,
                'msg_source_cfg_status': src_st_row[0] if src_st_row else None,
                'clean_rows_in_clean_candidates_1': int(clean_now or 0), 'clean_body_date_rows': int(bd_clean or 0),
            })

    # JS tasks progress
    js_stats = {'queued_total': len(st['known_js_task_urls']), 'saved_ready': 0, 'pending': 0, 'other_statuses': {}}
    hub_stats = {'queued_total': len(st['known_hub_task_urls']), 'done_html': 0, 'pending': 0, 'other_statuses': {}}
    for u in st['known_js_task_urls']:
        r = conn.execute('SELECT status FROM queue WHERE url=?', (u,)).fetchone()
        stq = r[0] if r else 'MISSING'
        if stq == 'SAVED_STATIC_JS_FOR_ENDPOINT_READ':
            js_stats['saved_ready'] += 1
        elif stq in ('PENDING', 'RUNNING'):
            js_stats['pending'] += 1
        else:
            js_stats['other_statuses'][stq] = js_stats['other_statuses'].get(stq, 0) + 1
    for u in st['known_hub_task_urls']:
        r = conn.execute('SELECT status FROM queue WHERE url=?', (u,)).fetchone()
        stq = r[0] if r else 'MISSING'
        if stq == 'DONE_HTML':
            hub_stats['done_html'] += 1
        elif stq in ('PENDING', 'RUNNING'):
            hub_stats['pending'] += 1
        else:
            hub_stats['other_statuses'][stq] = hub_stats['other_statuses'].get(stq, 0) + 1

    for cname in initial_report.get('websearch_discovered_urls_by_city', {}):
        pc_d = per_city.setdefault(cname, {'candidates': 0, 'statuses': {}, 'verified_enrolled': 0, 'clean_rows_in_clean_candidates_1': 0, 'clean_body_date_rows': 0})
        pc_d['websearch_discovered_urls'] = initial_report['websearch_discovered_urls_by_city'].get(cname, 0)
        pc_d['static_js_tasks_initial_queued'] = initial_report.get('static_js_by_city_initial', {}).get(cname, 0)
        pc_d['hub_html_tasks_initial_queued'] = initial_report.get('hub_tasks_by_city', {}).get(cname, 0)

    summary = {
        'state': 'RUNNING' if now < st['deadline_epoch'] else 'FINISHED_MAX_LIFETIME',
        'pid': os.getpid(),
        'updated_at_utc': PC.utc_iso(now),
        'started_at_utc': PC.utc_iso(st['started_epoch']),
        'deadline_epoch': st['deadline_epoch'],
        'remaining_seconds': max(0, int(st['deadline_epoch'] - now)),
        'network_io_by_watcher_requests': 0,
        'p10pc_candidate_counts_by_status': by_st,
        'p10pc_msg_source_cfg_status_counts': src_by_st,
        'p10pc_clean_rows_in_clean_candidates_1_total': clean_tot_all,
        'p10pc_clean_body_and_date_rows_total': clean_bd_tot_all,
        'p10pc_sources_enrolled_or_with_clean_rows': enrolled_or_clean,
        'per_city': per_city,
        'initial_registration_report': initial_report,
        'watcher_totals': st['totals'],
        'refined_once_count': len(st['refined_once']),
        'js_tasks_progress': js_stats,
        'hub_html_tasks_progress': hub_stats,
        'backlog_candidates_pending': len(st['backlog_candidates']),
        'backlog_js_pending': len(st['backlog_js_queue']),
        'js_json_per_city_from_watcher': st['js_json_per_city'],
        'html_link_cand_per_city_from_watcher': st['html_link_cand_per_city'],
    }
    atomic_write_json(STATUS_PATH, summary)
    return summary


def run_cycle(conn, st: dict, city289_set: set, city_meta: dict, initial_report: dict) -> None:
    now = time.time()
    # 1. Log clean-row production & VERIFIED_ENROLLED milestones for all p10pc_ sources
    p_rows = conn.execute(
        "SELECT c.source_key, c.city_name, c.status, c.list_task_url, c.config_json, c.evaluation_note, "
        "(SELECT COUNT(*) FROM msg_records r WHERE r.msg_source_key=c.source_key AND r.in_clean_candidates=1) AS clean_ic, "
        "(SELECT COUNT(*) FROM msg_records r WHERE r.msg_source_key=c.source_key AND r.in_clean_candidates=1 AND r.in_historical=0) AS clean_now "
        "FROM p95_source_candidates c WHERE c.source_key LIKE 'p10pc_%'"
    ).fetchall()

    for sk, cname, cst, lq_url, cj_s, enote, clean_ic, clean_now in p_rows:
        clean_now = int(clean_now or 0)
        prev_logged = int(st['logged_clean'].get(sk, 0))
        if clean_now > prev_logged:
            append_event({
                'type': 'p10pc_clean_rows_observed', 'source_key': sk, 'city_name': cname,
                'candidate_status': cst, 'clean_rows_in_clean_candidates_1_and_not_hist': clean_now,
                'clean_rows_in_clean_candidates_1_total_incl_hist': int(clean_ic or 0),
                'delta': clean_now - prev_logged,
            })
            st['logged_clean'][sk] = clean_now
        if cst == 'VERIFIED_ENROLLED' and sk not in st['logged_enrolled']:
            st['logged_enrolled'][sk] = {'at_utc': PC.utc_iso(now), 'city_name': cname, 'clean_rows': clean_now}
            append_event({
                'type': 'p10pc_VERIFIED_ENROLLED', 'source_key': sk, 'city_name': cname, 'clean_rows': clean_now,
                'enrolled_epoch_utc': PC.utc_iso(now),
            })

    # 2. One-time refinement for REJECTED_NO_DATA / REJECTED_PARSE_OR_GATE candidates (never BLOCKED_*)
    cand_status_map = {r[0]: (r[1], r[2], r[3], r[4]) for r in p_rows}  # sk -> (cname, cst, lq_url, config_json_text)
    for sk, (cname, cst, lq_url, cj_local_s) in list(cand_status_map.items()):
        if cst not in ('REJECTED_NO_DATA', 'REJECTED_PARSE_OR_GATE'):
            continue
        if sk in st['refined_once']:
            continue
        if not lq_url:
            continue
        # Verify msg_source_cfg not BLOCKED_* and host-level safety (no host with any BLOCKED_REFUSED source)
        src_r = conn.execute('SELECT status, config_json FROM msg_source_cfg WHERE source_key=?', (sk,)).fetchone()
        src_st = src_r[0] if src_r else None
        if src_st and str(src_st).startswith('BLOCKED_'):
            st['refined_once'][sk] = {'at_utc': PC.utc_iso(now), 'skipped_reason': f'msg_source_cfg_status={src_st}'}
            atomic_write_json(STATE_PATH, st)
            continue
        try:
            cfg_tmp = json.loads(cj_local_s or '{}')
        except Exception:
            cfg_tmp = json.loads(src_r[1]) if src_r and src_r[1] else {}
        ok_hs, hs_reasons = PC.get_host_safety(conn, cfg_tmp.get('list_url') or '', check_block_refused=True)
        if not ok_hs:
            st['refined_once'][sk] = {'at_utc': PC.utc_iso(now), 'skipped_reason': 'host_safety_guard:' + ','.join(hs_reasons)}
            atomic_write_json(STATE_PATH, st)
            continue
        qrow = conn.execute('SELECT status, http_status, raw_path, final_url FROM queue WHERE url=?', (lq_url,)).fetchone()
        if not qrow:
            continue
        qst, http_st, raw_p, final_u = qrow
        if qst in ('PENDING', 'RUNNING'):
            continue
        if not (str(qst).startswith('DONE_') and http_st == 200):
            # Blocked/HTTP error/timeouts: never refine/retry, mark handled so never looped
            st['refined_once'][sk] = {'at_utc': PC.utc_iso(now), 'skipped_reason': f'non_refineable_qst={qst} http={http_st}'}
            atomic_write_json(STATE_PATH, st)
            continue
        # Extra guard: never refine WAF/captcha cached pages
        if SX._raw_is_waf_or_block(raw_p):
            st['refined_once'][sk] = {'at_utc': PC.utc_iso(now), 'skipped_reason': 'raw_is_waf_or_block'}
            atomic_write_json(STATE_PATH, st)
            continue

        # Mark refined_once BEFORE any side effects so crash/restart can never cause a loop
        st['refined_once'][sk] = {'at_utc': PC.utc_iso(now), 'kind': 'started', 'lq_url': lq_url}
        atomic_write_json(STATE_PATH, st)

        raw = read_raw_safe(raw_p)
        if raw is None:
            st['refined_once'][sk] = {'at_utc': PC.utc_iso(now), 'kind': 'no_raw_file_or_unreadable'}
            atomic_write_json(STATE_PATH, st)
            continue
        try:
            old_cfg = json.loads(cj_local_s or '{}')
        except Exception:
            old_cfg = (json.loads(src_r[1]) if src_r and src_r[1] else {}) or {}
        # Hard guard: never carry another candidate's list_url/city_name into this sk
        old_cfg['city_name'] = cname
        final_url_eff = final_u or old_cfg.get('list_url') or lq_url

        tight_cfg, why = build_tight_html_config(old_cfg, raw, final_url_eff)
        if tight_cfg is not None:
            # Never change the candidate's list_url during HTML selector refinement: keep its own URL and city
            orig_list_url = old_cfg.get('list_url')
            if orig_list_url:
                tight_cfg['list_url'] = orig_list_url
            tight_cfg['city_name'] = cname
            ok_r, res_r = requeue_html_refined(conn, sk, tight_cfg, st)
            st['refined_once'][sk] = {'at_utc': PC.utc_iso(now), 'kind': 'html_tightened', 'requeued': ok_r, 'result': res_r, 'why': why}
            if ok_r:
                st['totals']['html_refined_requeued'] += 1
            append_event({
                'type': 'p10pc_html_selector_refinement', 'source_key': sk, 'city_name': cname,
                'requeued': ok_r, 'detail': res_r, 'offline_check': why, 'new_link_regex': tight_cfg.get('link_regex'),
                'new_row_xpath': tight_cfg.get('row_xpath'),
            })
        else:
            # JS shell check: 0 detail links (build_tight_html_config returns None for <5 valid dated links; check script src)
            q_urls_js = queue_js_from_html_shell(conn, sk, old_cfg, raw, final_url_eff, city289_set, st)
            st['refined_once'][sk] = {
                'at_utc': PC.utc_iso(now), 'kind': 'no_tight_html_config',
                'offline_reason': why, 'js_scripts_queued_or_backlogged': q_urls_js,
            }
            if q_urls_js:
                st['totals']['js_shell_scripts_queued'] += len(q_urls_js)
            else:
                st['totals']['html_offline_check_failed_no_requeue'] += 1
            append_event({
                'type': 'p10pc_no_html_requeue', 'source_key': sk, 'city_name': cname,
                'offline_reason': why, 'js_scripts_queued_or_backlogged': q_urls_js,
            })
        atomic_write_json(STATE_PATH, st)

    # 3. Scan cached p10pc_ candidate list HTML (each raw_path once) for NEW same-host list links -> backlog candidates
    cand_html_rows = conn.execute(
        "SELECT c.source_key, c.city_name, q.raw_path, q.final_url, c.list_task_url, q.status FROM p95_source_candidates c "
        "JOIN queue q ON q.url=c.list_task_url WHERE c.source_key LIKE 'p10pc_%' AND q.status LIKE 'DONE_%' AND q.http_status=200 AND q.raw_path IS NOT NULL LIMIT 400"
    ).fetchall()
    scanned_this_cycle = 0
    for sk, cname, raw_p, final_u, lq_u, qst in cand_html_rows:
        if scanned_this_cycle >= 8:
            break
        if raw_p in st['processed_cand_list_raw']:
            continue
        st['processed_cand_list_raw'].append(raw_p)
        scanned_this_cycle += 1
        raw = read_raw_safe(raw_p)
        if raw is None:
            continue
        cfg_row = conn.execute('SELECT config_json, province FROM p95_source_candidates WHERE source_key=?', (sk,)).fetchone()
        mcfg_row = conn.execute('SELECT city_id, province FROM msg_source_cfg WHERE source_key=?', (sk,)).fetchone()
        prov = mcfg_row[1] if (mcfg_row and mcfg_row[1]) else (cfg_row[1] if cfg_row else None)
        cid = mcfg_row[0] if mcfg_row else None
        if not prov and cfg_row and cfg_row[0]:
            try:
                prov = json.loads(cfg_row[0]).get('province')
            except Exception:
                pass
        new_items, _js_added = extract_links_and_scripts_from_html(conn, raw, final_u or lq_u, cname, cid, prov, st, city_meta)
        added_here = 0
        for it in new_items:
            cur_n = st['html_link_cand_per_city'].get(cname, 0)
            if cur_n >= 12:
                break
            st['html_link_cand_per_city'][cname] = cur_n + 1
            st['backlog_candidates'].append(it)
            added_here += 1
        st['totals']['candidate_list_html_scanned_for_links'] += 1
        if added_here:
            st['totals']['link_candidates_from_html_queued'] += added_here
            append_event({'type': 'p10pc_candidate_html_links_mined', 'source_key': sk, 'city_name': cname, 'new_list_links_backlogged': added_here})

    # 4. Mine non-msg official hub HTML discovery tasks (DONE_HTML) once each -> backlogged candidates + JS tasks
    hub_urls = st['known_hub_task_urls']
    if hub_urls:
        done_hubs = []
        for u in hub_urls:
            r = conn.execute("SELECT status, raw_path, final_url, msg_extra FROM queue WHERE url=?", (u,)).fetchone()
            if r and r[0] == 'DONE_HTML' and r[1] and r[1] not in st['processed_hub_raw']:
                done_hubs.append((u, r[1], r[2], r[3]))
        mined_h = 0
        for u, raw_p, final_u, mex_s in done_hubs:
            if mined_h >= 8:
                break
            st['processed_hub_raw'].append(raw_p)
            mined_h += 1
            raw = read_raw_safe(raw_p)
            if raw is None:
                continue
            cname = ''
            mex = {}
            try:
                mex = json.loads(mex_s) if mex_s else {}
                cname = mex.get('city_name') or ''
            except Exception:
                pass
            if not cname:
                # fallback from queue_city -> city289_meta
                cr = conn.execute('SELECT city_id FROM queue_city WHERE url=? LIMIT 1', (u,)).fetchone()
                if cr and cr[0] in city_meta:
                    cname = city_meta[cr[0]]['city_name']
            cid = None
            prov = None
            for ccid, cm in city_meta.items():
                if cm.get('city_name') == cname:
                    cid = ccid
                    prov = cm.get('province')
                    break
            if not cname:
                continue
            new_items, js_added = extract_links_and_scripts_from_html(conn, raw, final_u or u, cname, cid, prov, st, city_meta)
            added_here = 0
            for it in new_items:
                cur_n = st['html_link_cand_per_city'].get(cname, 0)
                if cur_n >= 12:
                    break
                st['html_link_cand_per_city'][cname] = cur_n + 1
                st['backlog_candidates'].append(it)
                added_here += 1
            st['totals']['hub_html_files_mined'] += 1
            st['totals']['link_candidates_from_html_queued'] += added_here
            append_event({
                'type': 'hub_html_mined_offline', 'hub_url': u, 'city_name': cname,
                'new_list_links_backlogged': added_here, 'script_urls_added_to_js_backlog': js_added,
            })

    # 5. Mine cached static JS files (SAVED_STATIC_JS_FOR_ENDPOINT_READ) for literal JSON list endpoints & direct CSV/XLS
    js_urls = st['known_js_task_urls']
    mined_js = 0
    for u in js_urls:
        if mined_js >= 8:
            break
        r = conn.execute("SELECT status, raw_path, final_url, msg_extra FROM queue WHERE url=?", (u,)).fetchone()
        if not r or r[0] != 'SAVED_STATIC_JS_FOR_ENDPOINT_READ' or not r[1] or r[1] in st['processed_js_raw']:
            continue
        raw_p, final_u, mex_s = r[1], r[2], r[3]
        st['processed_js_raw'].append(raw_p)
        mined_js += 1
        raw = read_raw_safe(raw_p, limit=2_000_000)
        if raw is None:
            continue
        js_txt = raw.decode('utf-8', errors='ignore')
        mex = {}
        try:
            mex = json.loads(mex_s) if mex_s else {}
        except Exception:
            pass
        cname = mex.get('city_name') or ''
        cid = mex.get('city_id') or None
        if not cname and mex.get('from_candidate'):
            fsk = mex['from_candidate']
            cr = conn.execute('SELECT city_name FROM p95_source_candidates WHERE source_key=?', (fsk,)).fetchone()
            if cr:
                cname = cr[0]
            cjr = conn.execute('SELECT config_json FROM msg_source_cfg WHERE source_key=?', (fsk,)).fetchone()
            if cjr:
                try:
                    cj_d = json.loads(cjr[0])
                    cid = cid or cj_d.get('city_id')
                except Exception:
                    pass
        prov = None
        for ccid, cm in city_meta.items():
            if cm.get('city_name') == cname:
                prov = cm.get('province')
                if not cid:
                    cid = ccid
                break
        eps, files = mine_js_text_for_apis_and_files(js_txt, final_u or u)
        eps_added_b = 0
        xls_added_b = 0
        if cname:
            for eu in eps:
                if st['js_json_per_city'].get(cname, 0) >= 3:
                    break
                if eu in st['seen_list_urls'] or any(x.get('url') == eu for x in st['backlog_candidates']):
                    continue
                # Pre-screen host & policy before reserving city cap
                ok_p, _ = SX.policy_url_allowed(eu)
                if not ok_p:
                    continue
                ok_h, _ = PC.get_host_safety(conn, eu, check_block_refused=True)
                if not ok_h:
                    continue
                in_u, _ = PC.url_in_use(conn, eu)
                if in_u:
                    continue
                st['js_json_per_city'][cname] = st['js_json_per_city'].get(cname, 0) + 1
                st['backlog_candidates'].append(build_json_item_for_endpoint(eu, cname, cid, prov))
                eps_added_b += 1
            # Queue anonymous direct CSV/XLS file URLs natively via excel_attachment (priority 710), max 4 per JS, global watcher cap 20
            if st['totals']['xls_tasks_queued_by_watcher'] < 20:
                for fu in files:
                    if st['totals']['xls_tasks_queued_by_watcher'] >= 20:
                        break
                    ok_x, xres = insert_excel_task(conn, fu, cname, cid, city289_set)
                    append_event({'type': 'excel_attachment_task_attempt', 'city_name': cname, 'file_url': fu, 'inserted': ok_x, 'detail': xres, 'priority': 710.0, 'source_js': u})
                    if ok_x:
                        st['totals']['xls_tasks_queued_by_watcher'] += 1
                        xls_added_b += 1
        st['totals']['js_files_mined'] += 1
        append_event({
            'type': 'static_js_mined_offline', 'js_url': u, 'city_name': cname,
            'endpoints_found_top': len(eps), 'json_endpoints_reserved_for_backlog': eps_added_b,
            'xls_tasks_queued': xls_added_b,
        })

    # 6. Drain backlog_js_queue within <=8 JS task insertions per rolling 60s
    js_budget_guard = 0
    while st['backlog_js_queue'] and js_budget_guard < 8:
        js_budget_guard += 1
        now_b = time.time()
        if not can_insert_js_now(st, now_b):
            break
        job = st['backlog_js_queue'].pop(0)
        ok, res = PC.insert_static_js_task(
            conn, job['url'], job.get('referer'), job.get('city_name'), job.get('city_id'), city289_set,
            priority=705.0, tag_extra=job.get('tag_extra'),
        )
        if ok:
            st['known_js_task_urls'].append(res)
            st['js_insert_timestamps'].append(time.time())
            st['totals']['js_tasks_queued_by_watcher'] += 1
            append_event({'type': 'static_js_task_queued_by_watcher', 'js_url': job['url'], 'queue_url': res, 'city_name': job.get('city_name'), 'priority': 705.0})

    # 7. Drain backlog_candidates within <=12 candidate registrations per rolling 180s (JS JSON cap already enforced via js_json_per_city)
    drain_guard = 0
    while st['backlog_candidates'] and drain_guard < 12:
        if not can_register_candidate_now(st, time.time()):
            break
        item = st['backlog_candidates'].pop(0)
        drain_guard += 1
        fam = 'json_mapped' if item.get('kind_hint') == 'json_api' else 'html_mapped'
        spec_cfg = PC.build_json_spec(item) if fam == 'json_mapped' else PC.build_html_spec(item)
        ok_reg, why_reg = try_register_spec(conn, spec_cfg, city289_set, st, item.get('_watcher_origin') or 'watcher_backlog', item)
        if ok_reg:
            if item.get('_watcher_origin') == 'js_json':
                st['totals']['json_candidates_from_js_queued'] += 1
            elif item.get('_watcher_origin') == 'html_link':
                st['totals']['backlog_candidates_registered'] += 1
        # else skip gracefully (seen_list_urls already updated inside on policy/dup/registered skip; on rate cap push back)
        elif why_reg == 'rate_cap_12_per_180s_reached':
            st['backlog_candidates'].insert(0, item)
            break

    prune_bounded_lists(st)
    atomic_write_json(STATE_PATH, st)
    write_status(conn, st, initial_report)


def main():
    inputs = json.load(open(INPUTS_PATH, encoding='utf-8'))
    initial_report = inputs.get('initial_report') or {}
    city_meta = json.load(open('/ssd/rads_phase91/deep_code/city289_meta.json', encoding='utf-8'))
    city289_set = set(str(k) for k in city_meta.keys())

    st = load_state(inputs)
    atomic_write_json(STATE_PATH, st)
    append_event({
        'type': 'watcher_started', 'pid': os.getpid(), 'max_lifetime_hours': 2.5,
        'network_requests_made_by_watcher': 0,
        'initial_p10pc_registered': initial_report.get('p10pc_candidates_registered'),
        'initial_js_task_urls_tracked': len(st['known_js_task_urls']),
        'initial_hub_task_urls_tracked': len(st['known_hub_task_urls']),
    })

    conn = PC.open_db(readonly=False)
    deadline = float(st['deadline_epoch'])

    while True:
        now = time.time()
        if now >= deadline:
            break
        t0 = time.time()
        try:
            run_cycle(conn, st, city289_set, city_meta, initial_report)
        except Exception as e:
            try:
                conn.rollback()
            except Exception:
                pass
            append_event({'type': 'watcher_cycle_exception', 'error': f'{type(e).__name__}: {str(e)[:250]}'})
            # Try to keep status fresh even after an error
            try:
                write_status(conn, st, initial_report)
            except Exception:
                pass
        # Sleep remaining part of 60s cycle (bounded, never busy-poll)
        elapsed = time.time() - t0
        sleep_s = max(5.0, min(CYCLE_INTERVAL_S - elapsed, CYCLE_INTERVAL_S))
        # Never oversleep beyond deadline
        sleep_s = min(sleep_s, max(1.0, deadline - time.time()))
        time.sleep(sleep_s)

    # Final status update
    try:
        summary = write_status(conn, st, initial_report)
        summary['state'] = 'FINISHED_MAX_LIFETIME'
        atomic_write_json(STATUS_PATH, summary)
        append_event({'type': 'watcher_finished_2_5h_lifetime', 'final_p10pc_status_counts': summary.get('p10pc_candidate_counts_by_status')})
    except Exception:
        pass


if __name__ == '__main__':
    main()
