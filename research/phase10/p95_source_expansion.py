"""Phase 9.5 candidate message source pool manager (SQLite queue/config writer ONLY, ZERO network I/O).

All HTTP is performed exclusively by the single running GlobalCollector via msg_ext.run_task under
global flock, robots fail-closed, TLS verify=True and >=12.5s wire rate gate.

Strict formal enrollment standard (counted as a new source ONLY if ALL hold):
- Real HTTP 200 list response verified not to be WAF/captcha/login page;
- >=3 genuine clean non-historical records in msg_records (in_clean_candidates=1 AND in_historical=0)
  with non-empty body and valid ISO post_date, redaction passed;
- Native detail sampling run without systemic parser failure (details pending may continue post-enrollment);
- Source moved to msg_source_cfg.status='PAGINATING' so existing background Band 143 history backfill and
  Band 144 frontier chains automatically sustain it.
"""
from __future__ import annotations

import hashlib
import json
import os
import re
import time
import urllib.parse
from pathlib import Path

ACTIVE_STATUSES = ('CANDIDATE_QUEUED', 'CANDIDATE_DETAIL_PROBE')
MIN_CLEAN_TO_ENROLL = 3


def utc_iso(ts: float | None = None) -> str:
    return time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime(ts if ts is not None else time.time()))


def ensure_expansion_tables(conn) -> None:
    conn.execute(
        'CREATE TABLE IF NOT EXISTS p95_source_candidates ('
        'source_key TEXT PRIMARY KEY, name TEXT, province TEXT, city_name TEXT, family TEXT, origin_kind TEXT, '
        'config_json TEXT NOT NULL, status TEXT NOT NULL, first_enqueued_epoch REAL, last_eval_epoch REAL, '
        'list_task_url TEXT, items_on_first_list INTEGER DEFAULT 0, clean_rows INTEGER DEFAULT 0, '
        'rows_with_reply INTEGER DEFAULT 0, rows_with_reply_date INTEGER DEFAULT 0, triplet_rows INTEGER DEFAULT 0, '
        'pii_quar_count INTEGER DEFAULT 0, hist_dup_count INTEGER DEFAULT 0, detail_probe_enqueued INTEGER DEFAULT 0, '
        'detail_probe_completed INTEGER DEFAULT 0, evaluation_note TEXT, enrolled_epoch REAL, identity_sig TEXT)'
    )
    conn.execute('CREATE INDEX IF NOT EXISTS idx_p95_cand_status ON p95_source_candidates(status)')


def policy_url_allowed(u: str) -> tuple[bool, str]:
    """Mirror live collector url_allowed policy for candidate pre-screening (never relax live policy)."""
    try:
        p = urllib.parse.urlparse(str(u or '').strip())
    except Exception:
        return False, 'bad_url'
    if p.scheme not in ('http', 'https') or not p.hostname:
        return False, 'scheme_or_host_invalid'
    host = p.hostname.lower()
    if 'people.com.cn' in host or 'liuyan' in host:
        return False, 'people_liuyan_reserved_policy'
    if not host.endswith('.gov.cn'):
        return False, 'non_gov_cn_host_policy'
    lowp = p.path.lower()
    if lowp.endswith(('.rar', '.7z', '.exe', '.mp4', '.wmv', '.avi', '.css', '.ico', '.mp3', '.wps', '.js')):
        return False, 'disallowed_extension_policy'
    return True, 'ok'


def canonical_source_identity(cfg: dict) -> str:
    fam = str(cfg.get('family') or '')
    u = str(cfg.get('list_url') or '')
    p = urllib.parse.urlparse(u)
    h = (p.hostname or '').lower()
    if h.startswith('www.'):
        h = h[4:]
    path = (p.path or '/').rstrip('/')
    bt = cfg.get('body_template') or {}
    if fam == 'igi':
        key_part = f"siteId={bt.get('siteId')}|appId={bt.get('appId', bt.get('appID'))}"
    elif fam == 'jpaas':
        key_part = f"platformUid={bt.get('platformUid')}"
    else:
        # Strip page placeholder params before hashing template signature
        clean_bt = {k: v for k, v in bt.items() if k not in ('page', 'pageNum', 'pagenum', 'page_num', 'pageIndex', 'currentPage', 'pageNo', 'PAGENUM', 'offset', 'limit', 'size', 'pageSize')}
        key_part = json.dumps(clean_bt, sort_keys=True, ensure_ascii=False)[:240]
    return hashlib.sha1(f'{fam}|{h}|{path}|{key_part}'.encode('utf-8')).hexdigest()


def find_duplicate_source(conn, cfg: dict) -> str | None:
    sig = canonical_source_identity(cfg)
    # Compare against existing msg_source_cfg (live sources)
    for sk, cj, mst in conn.execute('SELECT source_key, config_json, status FROM msg_source_cfg').fetchall():
        try:
            ocfg = json.loads(cj)
        except Exception:
            continue
        if ocfg.get('candidate_p95_source_key'):
            if mst != 'PAGINATING' or ocfg.get('candidate_p95_source_key') == cfg.get('source_key'):
                # Non-enrolled P95 candidates are handled in candidate table loop below with exact active status filter
                continue
        elif mst == 'CANDIDATE_REJECTED':
            continue
        if canonical_source_identity(ocfg) == sig:
            if (urllib.parse.urlparse(ocfg.get('list_url', '')).hostname or '').lower().lstrip('www.') == (urllib.parse.urlparse(cfg.get('list_url', '')).hostname or '').lower().lstrip('www.'):
                return str(sk)
    # Also compare against other already-registered candidates in p95_source_candidates
    try:
        for sk, osig, st in conn.execute('SELECT source_key, identity_sig, status FROM p95_source_candidates').fetchall():
            if sk != cfg.get('source_key') and osig == sig and st in ('CANDIDATE_QUEUED', 'CANDIDATE_DETAIL_PROBE', 'VERIFIED_ENROLLED'):
                return str(sk)
    except Exception:
        pass
    return None


def update_candidate_config(conn, source_key: str, new_cfg: dict) -> str:
    """Update an unexecuted/non-running candidate's config and keep identity_sig cache consistent (returns new identity_sig)."""
    new_cfg = dict(new_cfg)
    new_cfg['source_key'] = source_key
    new_cfg['candidate_p95_source_key'] = source_key
    sig = canonical_source_identity(new_cfg)
    cj = json.dumps(new_cfg, ensure_ascii=False)
    conn.execute('UPDATE p95_source_candidates SET config_json=?, identity_sig=? WHERE source_key=?', (cj, sig, source_key))
    conn.execute('UPDATE msg_source_cfg SET config_json=?, updated_at=? WHERE source_key=?', (cj, utc_iso(time.time()), source_key))
    conn.commit()
    return sig


def _insert_list_task_sql(conn, cfg: dict, source_key: str, page_num: int, now: float, build_spec_fn, priority: float = 715.0, cat: str = 'candidate_probe') -> str:
    spec = build_spec_fn(cfg, page_num)
    req_url = spec['req_url']
    method = (spec.get('method') or 'GET').upper()
    body_str = spec.get('body_form_str')
    task_sig = hashlib.sha256(f'p95cand|{source_key}|{page_num}|{now:.6f}'.encode()).hexdigest()
    u_q = f"{req_url}{'&' if '?' in req_url else '?'}__p92q={task_sig[:24]}"
    mex = {
        'page': int(page_num), 'cycle_tag': f'p95probe_{int(now)}', 'extra_headers': spec.get('extra_headers') or {},
        'p94_cat': cat,
    }
    conn.execute(
        'INSERT OR IGNORE INTO queue(url,kind,depth,priority,status,http_status,attempts,added_at,method,req_url,body_form,body_is_json,referer,msg_source_key,msg_extra,task_sig) '
        "VALUES (?, 'msg_list', 0, ?, 'PENDING', NULL, 0, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        (u_q, float(priority), f'{now:.6f}', method, req_url, body_str, 1 if spec.get('body_is_json') else 0,
         spec.get('referer') or cfg.get('list_url'), source_key, json.dumps(mex, ensure_ascii=False), task_sig),
    )
    return u_q


def register_candidate(conn, spec: dict, city289_set: set, now: float, build_spec_fn) -> tuple[str, str]:
    """Returns (source_key, status_assigned)."""
    ensure_expansion_tables(conn)
    now = float(now)
    sk = str(spec.get('source_key') or '').strip()
    if not sk:
        sk = 'p95_' + hashlib.sha1(json.dumps(spec, sort_keys=True, ensure_ascii=False).encode()).hexdigest()[:10]

    cfg = dict(spec)
    cfg['source_key'] = sk
    cfg.setdefault('method', 'GET')
    cfg.setdefault('body_template', {})
    cfg.setdefault('body_is_json', False)
    cfg.setdefault('skip_details', False)
    cfg.setdefault('probe_isolate', True)

    fam = str(cfg.get('family') or '')
    # Pre-screen by policy
    ok_url, why = policy_url_allowed(cfg.get('list_url', ''))
    raw_s = json.dumps(cfg, ensure_ascii=False)
    has_secret = ('client_secret' in raw_s or 'oauth2/token' in str(cfg.get('list_url', '')) or 'sign=' in str(cfg.get('list_url', '')).lower())
    dup_sk = find_duplicate_source(conn, cfg)

    if sk in (r[0] for r in conn.execute('SELECT source_key FROM msg_source_cfg').fetchall()):
        # Never overwrite an existing live 69 source config with a candidate registration
        return sk, 'SKIPPED_COLLIDES_WITH_EXISTING_LIVE_SOURCE_KEY'

    status_init = 'CANDIDATE_QUEUED'
    note_init = ''
    if not ok_url:
        status_init = 'REJECTED_BY_POLICY_PRECHECK'
        note_init = f'policy_precheck:{why}'
    elif has_secret:
        status_init = 'REJECTED_BY_POLICY_PRECHECK'
        note_init = 'token_or_signature_auth_required_boundary'
    elif dup_sk:
        status_init = 'DUPLICATE_OF_EXISTING'
        note_init = f'duplicate_of_source:{dup_sk}'

    cfg['candidate_p95_source_key'] = sk
    cname = cfg.get('city_name')
    cid = cfg.get('city_id')
    cid_str = str(cid) if cid is not None else ''
    if cid_str not in city289_set:
        # Try exact match by city_name in 289 mapping via provided set lookup callback if passed dict
        cid_val = None
    else:
        cid_val = cid_str

    sig = canonical_source_identity(cfg)
    conn.execute(
        'INSERT OR REPLACE INTO p95_source_candidates('
        'source_key,name,province,city_name,family,origin_kind,config_json,status,identity_sig,evaluation_note) '
        'VALUES (?,?,?,?,?,?,?,?,?,?)',
        (sk, spec.get('name') or spec.get('city_name') or sk, spec.get('province'), cname, fam,
         spec.get('origin_kind') or 'offline_script_ast', json.dumps(cfg, ensure_ascii=False), status_init, sig, note_init),
    )

    if status_init == 'CANDIDATE_QUEUED':
        conn.execute(
            'INSERT OR REPLACE INTO msg_source_cfg(source_key,family,city_name,province,city_id,config_json,status,last_note,updated_at) '
            'VALUES (?,?,?,?,?,?,?,?,?)',
            (sk, fam, cname, spec.get('province'), cid_val, json.dumps(cfg, ensure_ascii=False), 'CANDIDATE_PROBE', 'p95 candidate probe registered', utc_iso(now)),
        )
        u_q = _insert_list_task_sql(conn, cfg, sk, 1, now, build_spec_fn, priority=715.0)
        conn.execute(
            'UPDATE p95_source_candidates SET list_task_url=?, first_enqueued_epoch=?, status=? WHERE source_key=?',
            (u_q, now, 'CANDIDATE_QUEUED', sk),
        )
    conn.commit()
    return sk, status_init


def _stats_of_candidate(conn, sk: str) -> dict:
    r = conn.execute(
        "SELECT COUNT(*), COALESCE(SUM(CASE WHEN has_reply=1 THEN 1 ELSE 0 END),0), "
        "COALESCE(SUM(CASE WHEN json_extract(masked_json,'$.reply_date') IS NOT NULL AND json_extract(masked_json,'$.reply_date')!='' THEN 1 ELSE 0 END),0), "
        "COALESCE(SUM(CASE WHEN has_reply=1 AND json_extract(masked_json,'$.reply_date') IS NOT NULL AND json_extract(masked_json,'$.reply_date')!='' AND json_extract(masked_json,'$.department_masked') IS NOT NULL AND json_extract(masked_json,'$.department_masked')!='' THEN 1 ELSE 0 END),0) "
        'FROM msg_records WHERE msg_source_key=? AND in_clean_candidates=1 AND in_historical=0',
        (sk,),
    ).fetchone()
    tot, wr, wrd, trip = [int(x or 0) for x in r]
    # rows with body>=4 check via SQL length of masked content
    rb = conn.execute(
        "SELECT COUNT(*) FROM msg_records WHERE msg_source_key=? AND in_clean_candidates=1 AND in_historical=0 AND length(COALESCE(json_extract(masked_json,'$.content_masked'),'')) >= 4 AND post_date IS NOT NULL AND post_date != ''",
        (sk,),
    ).fetchone()[0]
    return {'clean_rows': int(tot), 'rows_with_reply': int(wr), 'rows_with_reply_date': int(wrd), 'triplet_rows': int(trip), 'body_and_date_valid_rows': int(rb or 0)}


def _parse_note_metrics(note_s: str | None) -> dict:
    if not note_s:
        return {}
    try:
        return json.loads(note_s)
    except Exception:
        out = {}
        for k in ('new_clean', 'items_on_page', 'pii_quar', 'hist_dup', 'skipped_tiny_or_nodate'):
            m = re.search(rf'"{k}"\s*:\s*(-?\d+)', note_s)
            if m:
                out[k] = int(m.group(1))
        return out


def _raw_is_waf_or_block(raw_path: str | None) -> bool:
    if not raw_path:
        return False
    p = Path(raw_path)
    if not p.is_file():
        return False
    try:
        head = p.read_bytes()[:60000].decode('utf-8', errors='ignore').lower()
    except Exception:
        return False
    return ('http-equiv="server" content="waf"' in head or 'please enable javascript and cookie' in head or '安全验证' in head or '滑块验证' in head)


def get_probe_pool_urls(conn, limit: int = 32, now: float | None = None) -> list:
    """Return ordered PENDING queue URLs for candidate probes: p10 user-Excel candidates first, list/detail interleaved and source-diverse."""
    ensure_expansion_tables(conn)
    rows_l = conn.execute(
        "SELECT c.source_key, c.first_enqueued_epoch, q.url FROM p95_source_candidates c "
        "JOIN queue q ON q.msg_source_key=c.source_key AND q.kind='msg_list' AND q.status='PENDING' "
        "WHERE c.status='CANDIDATE_QUEUED' "
        "ORDER BY (CASE WHEN c.source_key LIKE 'p10_%' THEN 0 ELSE 1 END), COALESCE(c.first_enqueued_epoch, 0) ASC LIMIT 120"
    ).fetchall()
    list_dedup = []
    src_used = set()
    for sk, _, u in rows_l:
        if sk in src_used:
            continue
        src_used.add(sk)
        list_dedup.append((sk, u))
        if len(list_dedup) >= max(16, int(limit)):
            break

    rows_d = conn.execute(
        "SELECT c.source_key, q.url FROM queue q JOIN p95_source_candidates c ON c.source_key=q.msg_source_key "
        "WHERE c.status='CANDIDATE_DETAIL_PROBE' AND q.kind='msg_detail' AND q.status='PENDING' "
        "ORDER BY (CASE WHEN c.source_key LIKE 'p10_%' THEN 0 ELSE 1 END), COALESCE(c.clean_rows,0) DESC, q.added_at ASC LIMIT 600"
    ).fetchall()
    det_rr_lists = []
    det_src_to_idx = {}
    for sk, u in rows_d:
        if sk not in det_src_to_idx:
            det_src_to_idx[sk] = len(det_rr_lists)
            det_rr_lists.append([])
        det_rr_lists[det_src_to_idx[sk]].append(u)
    det_dedup = []
    rem_lists = det_rr_lists
    while any(rem_lists):
        nxt = []
        for lst in rem_lists:
            det_dedup.append(lst[0])
            if len(lst) > 1:
                nxt.append(lst[1:])
        rem_lists = nxt

    out = []
    seen = set()
    i_l, i_d = 0, 0
    while len(out) < int(limit) and (i_l < len(list_dedup) or i_d < len(det_dedup)):
        if i_l < len(list_dedup) and (i_d >= len(det_dedup) or len(out) % 2 == 0):
            u = list_dedup[i_l][1]
            i_l += 1
        else:
            u = det_dedup[i_d]
            i_d += 1
        if u not in seen:
            seen.add(u)
            out.append(u)
    return out


def _enroll_candidate(conn, sk: str, now: float, st_stats: dict, note_prefix: str, build_spec_fn=None) -> bool:
    # Final pre-enrollment assertions (hard contract)
    fresh = _stats_of_candidate(conn, sk)
    if fresh['body_and_date_valid_rows'] < MIN_CLEAN_TO_ENROLL:
        return False
    cfg_row = conn.execute('SELECT config_json, city_id FROM msg_source_cfg WHERE source_key=?', (sk,)).fetchone()
    if not cfg_row:
        return False
    cfg = json.loads(cfg_row[0])
    cfg['probe_isolate'] = False
    conn.execute("UPDATE msg_source_cfg SET status='PAGINATING', config_json=?, updated_at=?, last_note=? WHERE source_key=?", (json.dumps(cfg, ensure_ascii=False), utc_iso(now), f'P95_VERIFIED_ENROLLED clean={fresh["clean_rows"]} reply_body={fresh["rows_with_reply"]}', sk))
    first_due = now + 900.0 + (int(hashlib.sha1(sk.encode()).hexdigest()[:6], 16) % 1800)
    conn.execute(
        'INSERT OR IGNORE INTO p94_source_cycle_state(source_key, next_new_due_epoch, net_error_streak, cycles_completed) VALUES (?, ?, 0, 0)',
        (sk, first_due),
    )
    conn.execute(
        'UPDATE p94_source_cycle_state SET next_new_due_epoch=? WHERE source_key=? AND (next_new_due_epoch IS NULL OR next_new_due_epoch > ?)',
        (first_due, sk, first_due),
    )
    # Seed historical backfill from page 2 (page 1 was already ingested by probe) so native pagination continues
    bfn = build_spec_fn
    if bfn is None:
        import p92_message_collector as _MC
        bfn = _MC.build_list_task_spec
    try:
        pages_done_now = conn.execute('SELECT COUNT(*) FROM msg_pages WHERE source_key=?', (sk,)).fetchone()[0]
    except Exception:
        pages_done_now = 0
    if int(pages_done_now or 0) < 2:
        u2 = _insert_list_task_sql(conn, cfg, sk, 2, now, bfn, priority=715.0, cat='history_backfill')
        conn.execute("INSERT OR REPLACE INTO p94_band_members(queue_url, band_no, category, assigned_epoch) VALUES (?, 143, 'history_backfill', ?)", (u2, now))
    note_f = f'{note_prefix} ENROLLED: valid_body_date_clean={fresh["body_and_date_valid_rows"]}, clean_total={fresh["clean_rows"]}, with_reply_body={fresh["rows_with_reply"]}, triplet={fresh["triplet_rows"]}'
    conn.execute(
        'UPDATE p95_source_candidates SET status=?, enrolled_epoch=?, last_eval_epoch=?, clean_rows=?, rows_with_reply=?, rows_with_reply_date=?, triplet_rows=?, evaluation_note=? WHERE source_key=?',
        ('VERIFIED_ENROLLED', now, now, fresh['clean_rows'], fresh['rows_with_reply'], fresh['rows_with_reply_date'], fresh['triplet_rows'], note_f, sk),
    )
    return True


def _mark_candidate_rejected(conn, sk: str, now_f: float, cand_status: str, note_r: str, extra_sets: str = '', extra_vals: tuple = ()) -> None:
    """Terminal rejection of a non-enrolled candidate: cancel its PENDING tasks and remove it from active source pools."""
    conn.execute("UPDATE queue SET status='CANCELLED_SOURCE_REJECTED', priority=700.0 WHERE msg_source_key=? AND status='PENDING'", (sk,))
    conn.execute("UPDATE msg_source_cfg SET status='CANDIDATE_REJECTED', updated_at=?, last_note=? WHERE source_key=? AND status='CANDIDATE_PROBE'", (utc_iso(now_f), f'P95_CANDIDATE_REJECTED {cand_status}', sk))
    set_sql = f', {extra_sets}' if extra_sets else ''
    conn.execute(f'UPDATE p95_source_candidates SET status=?, last_eval_epoch=?, evaluation_note=?{set_sql} WHERE source_key=?', (cand_status, now_f, note_r, *extra_vals, sk))
    conn.commit()


def tick(conn, now: float | None = None, build_spec_fn=None) -> dict:
    now_f = float(now if now is not None else time.time())
    ensure_expansion_tables(conn)

    # A. List probe completion checks
    q_rows = conn.execute(
        "SELECT c.source_key, c.list_task_url, q.status, q.http_status, q.note, q.raw_path, c.detail_probe_enqueued "
        'FROM p95_source_candidates c LEFT JOIN queue q ON q.url=c.list_task_url WHERE c.status=?',
        ('CANDIDATE_QUEUED',),
    ).fetchall()
    for sk, lq_url, qst, http_st, note_s, raw_p, dp_enq in q_rows:
        if lq_url and qst in ('PENDING', 'RUNNING'):
            continue
        src_r = conn.execute('SELECT status FROM msg_source_cfg WHERE source_key=?', (sk,)).fetchone()
        src_st = src_r[0] if src_r else None
        if (qst in ('SKIPPED_ROBOTS', 'BLOCKED_SOURCE_WAF', 'SKIPPED_SOURCE_BLOCKED', 'SKIPPED_SOURCE_REFUSED') or src_st == 'BLOCKED_REFUSED' or _raw_is_waf_or_block(raw_p)):
            _mark_candidate_rejected(conn, sk, now_f, 'REJECTED_BLOCKED_OR_WAF', f'blocked boundary respected q={qst} src={src_st} http={http_st}')
            # Keep BLOCKED_REFUSED if set by robots/WAF guard so source is never retried
            conn.execute("UPDATE msg_source_cfg SET status='BLOCKED_REFUSED', blocked_reason=COALESCE(blocked_reason,'p95_robots_or_waf_refusal') WHERE source_key=? AND status='CANDIDATE_REJECTED' AND (?='SKIPPED_ROBOTS' OR ?='BLOCKED_SOURCE_WAF')", (sk, str(qst), str(qst)))
            conn.commit()
            continue
        nd = _parse_note_metrics(note_s)
        st_stats = _stats_of_candidate(conn, sk)
        pend_det = conn.execute("SELECT COUNT(*) FROM queue WHERE msg_source_key=? AND kind='msg_detail' AND status='PENDING'", (sk,)).fetchone()[0]
        it_on_page = int(nd.get('items_on_page') or nd.get('items') or 0)
        pii_q = int(nd.get('pii_quar') or 0)
        hist_d = int(nd.get('hist_dup') or 0)

        if qst in ('DONE_MSG_LIST', 'DONE_MSG_LIST_EXHAUSTED', 'DONE_MSG_LIST_EMPTY') or st_stats['clean_rows'] > 0 or pend_det > 0:
            if (st_stats['body_and_date_valid_rows'] >= MIN_CLEAN_TO_ENROLL and pend_det == 0) or (st_stats['clean_rows'] >= 2 and pend_det > 0):
                # Enroll immediately if inline-complete records already verified; else verify details first
                if pend_det == 0 and st_stats['body_and_date_valid_rows'] >= MIN_CLEAN_TO_ENROLL:
                    _enroll_candidate(conn, sk, now_f, st_stats, f'LIST_VERIFIED http={http_st} items={it_on_page}', build_spec_fn)
                else:
                    conn.execute(
                        'UPDATE p95_source_candidates SET status=?, last_eval_epoch=?, items_on_first_list=?, clean_rows=?, rows_with_reply=?, rows_with_reply_date=?, triplet_rows=?, pii_quar_count=?, hist_dup_count=?, detail_probe_enqueued=?, evaluation_note=? WHERE source_key=?',
                        ('CANDIDATE_DETAIL_PROBE', now_f, it_on_page, st_stats['clean_rows'], st_stats['rows_with_reply'], st_stats['rows_with_reply_date'],
                         st_stats['triplet_rows'], pii_q, hist_d, int(pend_det), f'list_ok http={http_st} clean_so_far={st_stats["clean_rows"]} pend_detail={pend_det}', sk),
                    )
                    conn.commit()
            elif pend_det > 0 and (it_on_page > 0 or st_stats['clean_rows'] > 0):
                # items on page lacked inline body/date -> let sampled details try to supply them
                conn.execute(
                    'UPDATE p95_source_candidates SET status=?, last_eval_epoch=?, items_on_first_list=?, detail_probe_enqueued=?, clean_rows=?, evaluation_note=? WHERE source_key=?',
                    ('CANDIDATE_DETAIL_PROBE', now_f, it_on_page, int(pend_det), st_stats['clean_rows'], f'await_detail_items items_on_page={it_on_page} clean_inline={st_stats["clean_rows"]} pend_detail={pend_det}', sk),
                )
                conn.commit()
            else:
                note_r = f'no_clean_records qst={qst} http={http_st} items_on_page={it_on_page} hist_dup={hist_d} pii_quar={pii_q} clean={st_stats["clean_rows"]}'
                st_rej = 'VERIFIED_PAGE_OK_BUT_HISTORICAL_OR_NO_NET_CLEAN' if (http_st == 200 and (it_on_page > 0 or hist_d > 0)) else 'REJECTED_NO_DATA'
                _mark_candidate_rejected(conn, sk, now_f, st_rej, note_r, 'items_on_first_list=?, clean_rows=?, hist_dup_count=?', (it_on_page, st_stats['clean_rows'], hist_d))
        else:
            # HTTP error, timeout, parser mismatch
            _mark_candidate_rejected(conn, sk, now_f, 'REJECTED_PARSE_OR_GATE', f'qst={qst} http={http_st} src_status={src_st} note={str(note_s)[:160]}')

    # B. Detail probe progress & enrollment decision
    d_rows = conn.execute("SELECT source_key, detail_probe_enqueued, first_enqueued_epoch, last_eval_epoch, evaluation_note FROM p95_source_candidates WHERE status=?", ('CANDIDATE_DETAIL_PROBE',)).fetchall()
    for sk, dp_enq, fe_ep, le_ep, old_note in d_rows:
        cnts = conn.execute("SELECT SUM(CASE WHEN status LIKE 'DONE%' THEN 1 ELSE 0 END), SUM(CASE WHEN status='PENDING' THEN 1 ELSE 0 END), COUNT(*) FROM queue WHERE msg_source_key=? AND kind='msg_detail'", (sk,)).fetchone()
        det_done = int(cnts[0] or 0)
        det_pend = int(cnts[1] or 0)
        st_stats = _stats_of_candidate(conn, sk)
        pii_rows = conn.execute("SELECT COUNT(*) FROM msg_records WHERE msg_source_key=? AND in_clean_candidates=0 AND candidate_tier='PII_RESIDUAL_QUARANTINE'", (sk,)).fetchone()[0]
        clean = st_stats['body_and_date_valid_rows']
        elapsed_after_list = now_f - float(le_ep or fe_ep or now_f)
        need_sample = min(2, max(1, int(dp_enq or 0)))
        if clean >= MIN_CLEAN_TO_ENROLL and (det_done >= need_sample or det_pend == 0 or elapsed_after_list > 900.0):
            if pii_rows <= max(10, st_stats['clean_rows'] * 2) or clean >= 6:
                _enroll_candidate(conn, sk, now_f, st_stats, f'DETAIL_VERIFIED det_done={det_done}', build_spec_fn)
                conn.commit()
                continue
        if (det_pend == 0 and elapsed_after_list > 300.0) or elapsed_after_list > 5400.0:
            note_r = f'detail_probe_insufficient_clean valid_body_date={clean} det_done={det_done} det_pend={det_pend} pii_q_rows={pii_rows}'
            st_rej = 'VERIFIED_PAGE_OK_BUT_INSUFFICIENT_NET_CLEAN' if clean >= 1 else 'REJECTED_NO_DATA'
            _mark_candidate_rejected(conn, sk, now_f, st_rej, note_r, 'clean_rows=?, rows_with_reply=?, triplet_rows=?, detail_probe_completed=?', (st_stats['clean_rows'], st_stats['rows_with_reply'], st_stats['triplet_rows'], det_done))

    # Summary for heartbeat/status file
    by_st = dict(conn.execute('SELECT status, COUNT(*) FROM p95_source_candidates GROUP BY status').fetchall())
    enrolled_list = [
        {'source_key': r[0], 'name': r[1], 'city': r[2], 'province': r[3], 'family': r[4], 'clean_rows': r[5], 'reply_body_rows': r[6], 'triplet_rows': r[7], 'enrolled_at_utc': utc_iso(r[8]) if r[8] else None}
        for r in conn.execute("SELECT source_key, name, city_name, province, family, clean_rows, rows_with_reply, triplet_rows, enrolled_epoch FROM p95_source_candidates WHERE status='VERIFIED_ENROLLED' ORDER BY enrolled_epoch DESC").fetchall()
    ]
    return {
        'at_utc': utc_iso(now_f), 'counts_by_status': by_st, 'verified_enrolled_count': len(enrolled_list),
        'verified_enrolled_sources': enrolled_list, 'network_io_by_this_module': False,
    }


def write_status_file(work_dir: Path | str, summary: dict) -> None:
    p = Path(work_dir) / 'P95_SOURCE_EXPANSION_STATUS.json'
    tmp = p.with_suffix('.json.tmp')
    tmp.write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding='utf-8')
    os.replace(str(tmp), str(p))
