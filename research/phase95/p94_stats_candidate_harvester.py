"""Phase 9.4 autonomous offline harvester: saved official bulletins -> verified six-dim candidate rows.

ZERO network I/O. Reads saved raw HTML/PDF files from AutoDL disk and crawl_state.sqlite in read-only mode.
Stores incremental page fingerprints & per-page candidates in its own small SQLite DB (never touches collector DB writes).
Publishes a cumulative verified candidate table JSON for local convergence QA (never deploys to Tencent by itself).
"""
from __future__ import annotations

import html
import json
import os
import re
import sqlite3
import time
from collections import Counter, defaultdict
from pathlib import Path

FN = r'(?:\[\d{1,2}\])?'
RE_INC = re.compile(r'城镇(?:常住)?居民人均可支配收入' + FN + r'(?:为|达到|约|是|：|:)?(\d[\d,]{3,}(?:\.\d+)?)元')
RE_GDPPC = re.compile(r'人均(?:地区)?生产总值' + FN + r'(?:为|达到|约|是|：|:)?(\d[\d,]{3,}(?:\.\d+)?)元')
RE_PERM = re.compile(r'常住(?:总)?人口(?:（([^）]{0,20})）)?' + FN + r'(?:为|达到|约|有|共有|是|：|:)?(\d{2,4}(?:\.\d+)?)万人')
RE_REG_W = re.compile(r'户籍(?:总)?人口(?:（([^）]{0,20})）)?' + FN + r'(?:为|达到|约|有|共有|是|：|:)?(\d{2,4}(?:\.\d+)?)万人')
RE_REG_R = re.compile(r'户籍(?:总)?人口(?:（([^）]{0,20})）)?' + FN + r'(?:为|达到|约|有|共有|是|：|:)?(\d{6,7})人(?![\d\.])')
RE_GDP_YI = re.compile(r'地区生产总值(?:（GDP）)?' + FN + r'(?:为|达到|约|是|：|:)?(\d[\d,]{3,}(?:\.\d+)?)亿元')

SHORT_SUFFIX = [
    '布依族苗族自治州', '蒙古族藏族自治州', '藏族羌族自治州', '藏族自治州', '蒙古自治州', '回族自治州', '彝族苗族自治州',
    '维吾尔自治州', '哈萨克自治州', '柯尔克孜自治州', '苗族侗族自治州', '土家族苗族自治州', '壮族苗族自治州', '傣族景颇族自治州',
    '傈僳族自治州', '白族自治州', '哈尼族彝族自治州', '朝鲜族自治州', '自治州', '地区', '盟', '市',
]

HARVEST_KINDS = ('bulletin_article', 'bulletin_pdf_attachment', 'doc_attachment', 'yearbook_link')
POOL_COLUMNS = [
    'city_id', 'metric', 'reference_year', 'value', 'unit', 'scope', 'source_org', 'source_url', 'source_title',
    'evidence_snippet', 'extraction_method', 'year_basis', 'score', 'retrieved_at', 'task_id',
]


def short_name(cn: str) -> str:
    for suf in SHORT_SUFFIX:
        if cn.endswith(suf) and len(cn) > len(suf):
            return cn[:-len(suf)]
    return cn


def build_city_list(meta: dict) -> list:
    out = []
    for k, v in meta.items():
        if not isinstance(v, dict):
            continue
        cid = str(k) if (str(k).isdigit() and len(str(k)) == 6) else str(v.get('city_id') or '').zfill(6)
        cn = v.get('city_name') or ''
        if not cid or len(cid) != 6 or not cid.isdigit() or not cn:
            continue
        org = v.get('source_org_hint') or (cn + '统计局')
        out.append({'cid': cid, 'cn': cn, 'sn': short_name(cn), 'province': v.get('province') or '', 'org': org})
    out.sort(key=lambda c: c['cid'])
    return out


def clean_html_text(raw_bytes: bytes):
    s = None
    for enc in ('utf-8', 'gb18030'):
        try:
            s = raw_bytes.decode(enc)
            break
        except Exception:
            continue
    if s is None:
        s = raw_bytes.decode('utf-8', errors='replace')
    mt = re.search(r'<title>(.*?)</title>', s, re.S | re.I)
    title = html.unescape(re.sub(r'\s+', '', mt.group(1))) if mt else ''
    s2 = re.sub(r'<script[\s\S]*?</script>', ' ', s, flags=re.I)
    s2 = re.sub(r'<style[\s\S]*?</style>', ' ', s2, flags=re.I)
    txt = html.unescape(re.sub(r'<[^>]+>', '', s2))
    comp = re.sub(r'[\s\u00a0\u2000-\u200b\u3000]+', '', txt)
    comp = re.sub(r'&[a-zA-Z0-9]+;', '', comp)
    return title, comp


def own_year(text: str, metric_start: int, ref_year):
    win = text[max(0, metric_start - 14):metric_start]
    m_y = re.findall(r'(20[12]\d)年', win)
    if m_y:
        return int(m_y[-1]), True
    return ref_year, False


def clean_window(text: str, s_pos: int, e_pos: int, left_max: int = 130, right_max: int = 80) -> str:
    lp = text.rfind('。', max(0, s_pos - left_max), s_pos)
    start = (lp + 1) if lp >= 0 else max(0, s_pos - 30)
    rp = text.find('。', e_pos, min(len(text), e_pos + right_max))
    end = (rp + 1) if rp >= 0 else min(len(text), e_pos + 20)
    return text[start:end]


def attribute_bulletin_city(title: str, comp: str, all_cities: list, queue_city_ids=None):
    qset = set(str(c).zfill(6) for c in (queue_city_ids or []) if c)
    title_main = re.split(r'[_\-—|]', title or '')[0]
    head_txt = (title or '')[:200] + ' ' + comp[:2600]

    def find_match(src_text: str, c: dict):
        cn, sn = c['cn'], c['sn']
        pats = [
            re.compile(rf'(?:20[12]\d年{re.escape(cn)}|{re.escape(cn)}20[12]\d年)[^。；]{{0,22}}统计公报'),
        ]
        if sn and sn != cn:
            pats.append(re.compile(rf'(?:20[12]\d年{re.escape(sn)}|{re.escape(sn)}20[12]\d年)(?:州|地区|盟)?国民经济和社会发展统计公报'))
        best = None
        for pat in pats:
            for m in pat.finditer(src_text):
                frag = src_text[max(0, m.start() - 60):min(len(src_text), m.end() + 80)]
                if frag.count('统计公报') > 2:
                    continue
                ym = re.search(r'(20[12]\d)年', m.group(0))
                ry = int(ym.group(1)) if ym else None
                cand = (m.start(), ry, m.group(0))
                if best is None or cand[0] < best[0]:
                    best = cand
        if best is not None:
            return (best[0], best[1], best[2], False)
        # Official annual population-change sample survey bulletin (permanent population ONLY, never hukou)
        best_ps = None
        ps_pat = re.compile(rf'(?:20[12]\d年{re.escape(cn)}|{re.escape(cn)}20[12]\d年)人口变动情况抽样调查(?:主要数据)?公报')
        for m in ps_pat.finditer(src_text):
            ym = re.search(r'(20[12]\d)年', m.group(0))
            ry = int(ym.group(1)) if ym else None
            if ry and 2023 <= ry <= 2025:
                cand = (m.start(), ry, m.group(0))
                if best_ps is None or cand[0] < best_ps[0]:
                    best_ps = cand
        if best_ps is not None:
            return (best_ps[0], best_ps[1], best_ps[2], True)
        return None

    # 1. Prefer title_main (before CMS suffix) match
    tm_matches = []
    for c in all_cities:
        bm = find_match(title_main, c)
        if bm:
            meth = 'pop_survey_full_title' if bm[3] else 'title_main_full_bulletin_name'
            tm_matches.append((bm[0], c, bm, meth))
    if tm_matches:
        tm_matches.sort(key=lambda x: (0 if x[1]['cid'] in qset else 1, x[0], -len(x[1]['cn'])))
        pos, c, bm, meth = tm_matches[0]
        return c['cid'], bm[1], meth

    # 2. Body H1 / lead full bulletin heading (avoid link-list clusters)
    body_matches = []
    for c in all_cities:
        bm = find_match(head_txt, c)
        if bm:
            meth = 'pop_survey_full_title' if bm[3] else 'body_lead_full_bulletin_name'
            body_matches.append((bm[0], c, bm, meth))
    if body_matches:
        body_matches.sort(key=lambda x: (0 if x[1]['cid'] in qset else 1, x[0], -len(x[1]['cn'])))
        pos, c, bm, meth = body_matches[0]
        return c['cid'], bm[1], meth

    return None, None, 'unattributed_strict_title'


def extract_metrics_from_text(cid: str, ref_year, text: str, url: str, source_title: str, org: str, now_iso: str, method_prefix='p94_offline_bulletin', allow_reg: bool = True, require_year_end_perm: bool = False) -> list:
    out = []
    task_id = f'p94harv_{hashlib_md5_short(cid + url)}'
    is_diqu = ('地区' in source_title or cid[:4] in ('5425', '5328', '6528', '6530', '6540', '6527', '6542', '6532'))
    allow_quanqu = source_title.strip().startswith('阿里') or cid == '542500'

    def add(metric, year, value, unit, scope, snippet, yb, extra_score=0):
        snip = snippet.strip(' 。') if len(snippet.strip()) < 8 else snippet
        if len(snip) < 6:
            return
        score = (80 if scope == '全市' else 70) + (5 if '年末' in snip else 0) + (3 if yb == 'explicit_year_in_sentence' else 0) + extra_score
        row = {
            'city_id': str(cid).zfill(6), 'metric': metric, 'reference_year': int(year), 'value': round(float(value), 4) if unit == '万人' else value,
            'unit': unit, 'scope': scope, 'source_org': org, 'source_url': url, 'source_title': (source_title or '统计公报')[:150],
            'evidence_snippet': snip, 'extraction_method': method_prefix, 'year_basis': yb, 'score': score,
            'retrieved_at': now_iso, 'task_id': task_id,
        }
        rank = (1 if scope == '全市' else 0, 1 if '年末' in snip else 0, 1 if yb == 'explicit_year_in_sentence' else 0, score, -len(snip))
        out.append((rank, (metric, int(year)), row))

    for m in RE_INC.finditer(text):
        val = float(m.group(1).replace(',', ''))
        if not (15000 <= val <= 150000):
            continue
        snip = clean_window(text, m.start(), m.end())
        if '全省' in snip or '指数' in snip[max(0, snip.find('可支配') - 6):snip.find('可支配')]:
            continue
        if '全区' in snip and not allow_quanqu:
            continue
        yy, exp_y = own_year(text, m.start(), ref_year)
        if not yy or not (2021 <= yy <= 2025):
            continue
        yb = 'explicit_year_in_sentence' if exp_y else 'bulletin_full_title_year'
        add('urban_income_yuan', yy, int(val) if val == int(val) else val, '元', '全市', snip, yb)

    for m in RE_GDPPC.finditer(text):
        val = float(m.group(1).replace(',', ''))
        if not (5000 <= val <= 600000):
            continue
        snip = clean_window(text, m.start(), m.end())
        if '全省' in snip or '州直' in snip or '直属县市' in snip:
            continue
        if '全区' in snip and not allow_quanqu:
            continue
        yy, exp_y = own_year(text, m.start(), ref_year)
        if not yy or not (2021 <= yy <= 2025):
            continue
        yb = 'explicit_year_in_sentence' if exp_y else 'bulletin_full_title_year'
        add('gdp_per_capita_yuan', yy, int(val) if val == int(val) else val, '元', '全市', snip, yb)

    for m in RE_PERM.finditer(text):
        paren = m.group(1) or ''
        val = float(m.group(2))
        if not (1.0 <= val <= 4000):
            continue
        before = text[max(0, m.start() - 10):m.start()]
        if any(b in before for b in ('城镇', '乡村', '城区', '市辖')):
            continue
        if any(b in paren for b in ('不含', '州直', '市辖')):
            continue
        snip = clean_window(text, m.start(), m.end())
        yy, exp_y = own_year(text, m.start(), ref_year)
        if not yy or not (2022 <= yy <= 2025):
            continue
        if require_year_end_perm and '年末' not in snip:
            continue
        scope = '全市' if any(k in before for k in ('全市', '全州', '全区')) else '全市常住（公报人口段口径）'
        yb = 'explicit_year_in_sentence' if exp_y else 'bulletin_full_title_year'
        add('permanent_pop_wan', yy, val, '万人', scope, snip, yb)

    for regex, unit_kind in ((RE_REG_W, 'wan'), (RE_REG_R, 'ren')) if allow_reg else ():
        for m in regex.finditer(text):
            paren = m.group(1) or ''
            num_s = m.group(2)
            before = text[max(0, m.start() - 10):m.start()]
            if any(b in before for b in ('城镇', '城区', '市辖', '乡村')):
                continue
            if any(b in paren for b in ('不含', '市辖')):
                continue
            snip = clean_window(text, m.start(), m.end())
            yy, exp_y = own_year(text, m.start(), ref_year)
            if not yy or not (2023 <= yy <= 2025):
                continue
            if unit_kind == 'wan':
                val = float(num_s)
                unit_note = None
            else:
                val = round(int(num_s) / 10000.0, 4)
                unit_note = f'原文单位{num_s}人，按1万人=10000人精确换算'
            if not (1.0 <= val <= 4000):
                continue
            scope = '全市' if any(k in before for k in ('全市', '全州', '全区')) else ('全州户籍' if '全州' in before else '全市户籍（公报人口段口径）')
            if exp_y:
                yb = 'explicit_year_in_sentence'
            elif '年末' in snip:
                yb = 'bulletin_year_nianmo_in_text'
            else:
                yb = 'verified_year_from_full_bulletin_title'
            before_len = len(out)
            add('registered_pop_wan', yy, val, '万人', scope, snip, yb, extra_score=(3 if unit_note else 0))
            if unit_note and len(out) > before_len:
                out[-1][2]['unit_conversion_note'] = unit_note

    for m in RE_GDP_YI.finditer(text):
        before = text[max(0, m.start() - 10):m.start()]
        if '人均' in before:
            continue
        val = float(m.group(1).replace(',', ''))
        if not (30 <= val <= 100000):
            continue
        snip = clean_window(text, m.start(), m.end())
        if '人均' in snip[:snip.find('地区生产总值') if '地区生产总值' in snip else 0]:
            continue
        yy, exp_y = own_year(text, m.start(), ref_year)
        if not yy or not (2022 <= yy <= 2025):
            continue
        scope = '全市' if any(k in snip for k in ('全市', '全州', '全年')) else '全市（公报GDP口径）'
        yb = 'explicit_year_in_sentence' if exp_y else 'bulletin_full_title_year'
        add('gdp_yi', yy, val, '亿元', scope, snip, yb)

    best_by_key = {}
    for rank, key, row in out:
        if key not in best_by_key or rank > best_by_key[key][0]:
            best_by_key[key] = (rank, row)
    return [v[1] for v in best_by_key.values()]


def hashlib_md5_short(s: str) -> str:
    import hashlib
    return hashlib.md5(s.encode('utf-8')).hexdigest()[:16]


def ensure_harvest_db(hdb: sqlite3.Connection) -> None:
    hdb.execute('PRAGMA journal_mode=WAL')
    hdb.execute(
        'CREATE TABLE IF NOT EXISTS processed_files('
        'url TEXT PRIMARY KEY, fp TEXT, processed_epoch REAL, cid TEXT, ref_year INTEGER, attribution TEXT, n_rows INTEGER)'
    )
    hdb.execute(
        'CREATE TABLE IF NOT EXISTS page_candidates('
        'page_url TEXT, city_id TEXT, metric TEXT, reference_year INTEGER, value REAL, row_json TEXT, '
        'PRIMARY KEY(page_url, city_id, metric, reference_year, value))'
    )
    hdb.commit()


def run_harvest_cycle(work, out_dir, max_files_per_cycle: int = 600, cities=None, now: float | None = None) -> dict:
    t0 = time.time()
    now_f = float(now if now is not None else t0)
    now_iso = time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime(now_f))
    work_p = Path(work)
    out_p = Path(out_dir)
    out_p.mkdir(parents=True, exist_ok=True)
    try:
        import shutil as _sh
        if _sh.disk_usage(str(out_p)).free < 5 * 1024**3:
            return {'skipped': 'low_disk_space_below_5GiB_floor', 'network_io_performed': False}
    except Exception:
        pass
    lock_p = out_p / '.harvest.lock'
    lock_fd = os.open(str(lock_p), os.O_CREAT | os.O_RDWR, 0o644)
    try:
        import fcntl
        try:
            fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return {'skipped': 'another_harvest_cycle_running', 'network_io': False}
    except ImportError:
        pass

    try:
        if cities is None:
            for cand_m in (work_p / 'city289_meta.json', Path('/ssd/rads_phase91/deep_code/city289_meta.json'), Path('/ssd/rads_phase91/online_crawl/city289_meta.json')):
                if cand_m.is_file():
                    meta = json.loads(cand_m.read_text(encoding='utf-8'))
                    break
            else:
                raise FileNotFoundError('city289_meta.json not found in expected AutoDL paths')
            cities = build_city_list(meta)
        hdb = sqlite3.connect(str(out_p / 'harvest_state.sqlite'), timeout=30)
        hdb.row_factory = sqlite3.Row
        try:
            ensure_harvest_db(hdb)
            processed_map = {r['url']: r['fp'] for r in hdb.execute('SELECT url, fp FROM processed_files').fetchall()}
            con = sqlite3.connect(f"file:{work_p / 'crawl_state.sqlite'}?mode=ro", uri=True, timeout=20)
            try:
                qrows = con.execute(
                    "SELECT url, raw_path, kind, final_url FROM queue WHERE raw_path IS NOT NULL "
                    f"AND kind IN ({','.join('?' * len(HARVEST_KINDS))}) ORDER BY COALESCE(fetched_at,'') DESC LIMIT ?",
                    list(HARVEST_KINDS) + [int(max_files_per_cycle)],
                ).fetchall()
                qcity = defaultdict(set)
                for u, cid in con.execute('SELECT url, city_id FROM queue_city').fetchall():
                    if cid:
                        qcity[u].add(str(cid))
            finally:
                con.close()

            files_read = 0
            files_new_or_changed = 0
            parse_errors = 0
            pages_with_hits = 0
            batch = 0
            for u, rp, kind, fu in qrows:
                try:
                    from urllib.parse import urlparse
                    host = (urlparse(u).hostname or '').lower()
                    if not host.endswith('.gov.cn'):
                        continue
                    p = Path(rp)
                    if not p.is_file():
                        continue
                    st = p.stat()
                    if st.st_size < 200 or st.st_size > 40 * 1024 * 1024:
                        continue
                    fp = f'{st.st_size}:{st.st_mtime_ns}'
                    files_read += 1
                    if processed_map.get(u) == fp:
                        continue
                    files_new_or_changed += 1
                    if str(rp).lower().endswith('.pdf'):
                        import fitz
                        doc = fitz.open(str(p))
                        parts = [re.sub(r'\s+', '', doc[i].get_text('text')) for i in range(min(doc.page_count, 160))]
                        comp = ''.join(parts)
                        doc.close()
                        title = Path(u.split('?')[0]).name
                        if '%' in title:
                            from urllib.parse import unquote
                            title = unquote(title)
                    else:
                        title, comp = clean_html_text(p.read_bytes())
                    if not comp:
                        hdb.execute(
                            'INSERT OR REPLACE INTO processed_files VALUES (?,?,?,?,?,?,?)',
                            (u, fp, now_f, None, None, 'empty_text', 0),
                        )
                        continue
                    qc_list = sorted(qcity.get(u, set()))
                    cid, ref_year, attr = attribute_bulletin_city(title, comp, cities, qc_list)
                    rows_out = []
                    if cid:
                        city_info = next((c for c in cities if c['cid'] == cid), None)
                        org = (city_info['org'] if city_info else '') or '统计局'
                        src_title = title if '公报' in (title or '') else (Path(u.split('?')[0]).name if '公报' in u else '官方统计公报')
                        src_url = u
                        is_ps = (attr == "pop_survey_full_title")
                        rows_out = extract_metrics_from_text(cid, ref_year, comp, src_url, src_title, org, now_iso, allow_reg=(not is_ps), require_year_end_perm=is_ps)
                    hdb.execute('DELETE FROM page_candidates WHERE page_url=?', (u,))
                    for r in rows_out:
                        hdb.execute(
                            'INSERT OR REPLACE INTO page_candidates VALUES (?,?,?,?,?,?)',
                            (u, r['city_id'], r['metric'], r['reference_year'], float(r['value']), json.dumps(r, ensure_ascii=False)),
                        )
                    hdb.execute(
                        'INSERT OR REPLACE INTO processed_files VALUES (?,?,?,?,?,?,?)',
                        (u, fp, now_f, cid, ref_year, attr, len(rows_out)),
                    )
                    if rows_out:
                        pages_with_hits += 1
                    batch += 1
                    if batch >= 40:
                        hdb.commit()
                        batch = 0
                except Exception as e:
                    parse_errors += 1
                    try:
                        hdb.execute(
                            'INSERT OR REPLACE INTO processed_files VALUES (?,?,?,?,?,?,?)',
                            (u, 'ERROR', now_f, None, None, f'error:{type(e).__name__}', 0),
                        )
                    except Exception:
                        pass
            hdb.commit()

            # Materialize cumulative best per (city_id, metric, reference_year)
            best_map = {}
            for (rj,) in hdb.execute('SELECT row_json FROM page_candidates').fetchall():
                r = json.loads(rj)
                k = (r['city_id'], r['metric'], r['reference_year'])
                rank = (r['score'], r['evidence_snippet'])
                if k not in best_map or rank > (best_map[k]['score'], best_map[k]['evidence_snippet']):
                    best_map[k] = r
            all_rows = sorted(best_map.values(), key=lambda r: (r['city_id'], r['metric'], -r['reference_year'], -r['score']))

            metric_counts = Counter(r['metric'] for r in all_rows)
            metric_city_sets = defaultdict(set)
            for r in all_rows:
                metric_city_sets[r['metric']].add(r['city_id'])
            attr_counts = Counter(r['attribution'] for r in hdb.execute('SELECT attribution, COUNT(*) c FROM processed_files GROUP BY attribution').fetchall())

            payload = {
                'schema_version': 'p94-verified-official-sixdim-candidates-1',
                'generated_at_utc': now_iso,
                'network_io_performed': False,
                'pool_columns': POOL_COLUMNS,
                'candidate_rows_count': len(all_rows),
                'candidates_by_metric': dict(metric_counts),
                'distinct_cities_by_metric': {m: len(s) for m, s in metric_city_sets.items()},
                'attribution_counts_all_processed': dict(attr_counts),
                'note': 'Autonomous offline extraction from saved official .gov.cn bulletins on AutoDL. Candidates for local amv convergence QA only; NOT deployed to Tencent automatically.',
                'rows': all_rows,
            }
            tmp_j = out_p / 'verified_official_candidates_latest.json.tmp'
            tmp_j.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding='utf-8')
            os.replace(str(tmp_j), str(out_p / 'verified_official_candidates_latest.json'))

            status = {
                'last_run_started_utc': time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime(t0)),
                'last_run_duration_s': round(time.time() - t0, 2),
                'network_io_performed': False,
                'queue_raw_files_seen_this_cycle': files_read,
                'files_newly_processed_or_changed': files_new_or_changed,
                'parse_errors_this_cycle': parse_errors,
                'pages_with_new_hits_this_cycle': pages_with_hits,
                'cumulative_processed_files': hdb.execute('SELECT COUNT(*) FROM processed_files').fetchone()[0],
                'cumulative_candidate_rows': len(all_rows),
                'candidates_by_metric': dict(metric_counts),
                'distinct_cities_by_metric': {m: len(s) for m, s in metric_city_sets.items()},
            }
            tmp_s = out_p / 'HARVEST_STATUS.json.tmp'
            tmp_s.write_text(json.dumps(status, ensure_ascii=False, indent=2), encoding='utf-8')
            os.replace(str(tmp_s), str(out_p / 'HARVEST_STATUS.json'))
            return status
        finally:
            hdb.close()
    finally:
        try:
            import fcntl
            fcntl.flock(lock_fd, fcntl.LOCK_UN)
        except Exception:
            pass
        os.close(lock_fd)


if __name__ == '__main__':
    import sys
    w = sys.argv[1] if len(sys.argv) > 1 else '/ssd/rads_phase91/online_crawl'
    o = sys.argv[2] if len(sys.argv) > 2 else '/root/autodl-tmp/p93_persistent/sixdim_candidates'
    mx = int(sys.argv[3]) if len(sys.argv) > 3 else 800
    print(json.dumps(run_harvest_cycle(w, o, max_files_per_cycle=mx), ensure_ascii=False, indent=2))
