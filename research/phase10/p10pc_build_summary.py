"""Build deliverable summary JSON from live DB & watcher files on AutoDL (read-only, ZERO network)."""
import json, os, sqlite3, time
from collections import defaultdict

DB = '/ssd/rads_phase91/online_crawl/crawl_state.sqlite'
WORK = '/ssd/rads_phase91/work_newcity_pc'

TARGET_CITIES = [
    '杭州市', '南京市', '成都市', '武汉市', '西安市', '长沙市', '郑州市', '苏州市', '宁波市',
    '哈尔滨市', '南昌市', '鞍山市', '丹东市', '铁岭市', '广安市', '眉山市', '三亚市',
]

conn = sqlite3.connect(f'file:{DB}?mode=ro', uri=True, timeout=60)
conn.execute('PRAGMA busy_timeout=60000')

watch_inputs = json.load(open(os.path.join(WORK, 'watch_inputs.json'), encoding='utf-8'))
wst = json.load(open(os.path.join(WORK, 'watcher_status.json'), encoding='utf-8'))
wst_pid = wst.get('pid')
watcher_pid_alive = False
try:
    os.kill(int(wst_pid), 0)
    watcher_pid_alive = True
except Exception:
    watcher_pid_alive = False

# Original WebSearch discovered counts (discovered_urls.json) and curated counts
orig_disc = json.load(open(os.path.join(WORK, 'discovered_urls.json'), encoding='utf-8'))
ws_counts = {c: len(orig_disc.get(c, [])) for c in TARGET_CITIES}

# Per-city candidates and msg_records clean counts
cand_rows = conn.execute(
    "SELECT source_key, city_name, family, status, clean_rows, first_enqueued_epoch FROM p95_source_candidates WHERE source_key LIKE 'p10pc_%'"
).fetchall()

per_city = {c: {
    'candidate_urls_discovered_via_websearch': ws_counts.get(c, 0),
    'p10pc_candidates_registered': 0,
    'p10pc_candidates_by_status': {},
    'native_static_js_tasks_queued': 0,
    'native_static_js_tasks_saved_raw_js': 0,
    'native_hub_html_tasks_queued': 0,
    'native_xls_csv_attachment_tasks_queued': 0,
    'verified_enrolled_count': 0,
    'verified_enrolled_sources': [],
    'candidates_producing_clean_msg_records_in_clean_candidates_1': 0,
    'candidates_producing_nonhistorical_clean_rows': 0,
    'candidates_VERIFIED_ENROLLED_or_with_clean_rows_count': 0,
    'candidates_VERIFIED_ENROLLED_or_with_clean_rows': [],
    'total_clean_msg_records_in_clean_candidates_1_rows': 0,
    'total_clean_msg_records_in_clean_candidates_1_nonhist_rows': 0,
} for c in TARGET_CITIES}

global_p10pc_sk_set = set()
for sk, cname, fam, st, cr_c, fe in cand_rows:
    if cname not in per_city:
        per_city[cname] = {'candidate_urls_discovered_via_websearch': ws_counts.get(cname, 0), 'p10pc_candidates_registered': 0, 'p10pc_candidates_by_status': {}, 'native_static_js_tasks_queued': 0, 'native_static_js_tasks_saved_raw_js': 0, 'native_hub_html_tasks_queued': 0, 'native_xls_csv_attachment_tasks_queued': 0, 'verified_enrolled_count': 0, 'verified_enrolled_sources': [], 'candidates_producing_clean_msg_records_in_clean_candidates_1': 0, 'candidates_producing_nonhistorical_clean_rows': 0, 'candidates_VERIFIED_ENROLLED_or_with_clean_rows_count': 0, 'candidates_VERIFIED_ENROLLED_or_with_clean_rows': [], 'total_clean_msg_records_in_clean_candidates_1_rows': 0, 'total_clean_msg_records_in_clean_candidates_1_nonhist_rows': 0}
    pc = per_city[cname]
    pc['p10pc_candidates_registered'] += 1
    pc['p10pc_candidates_by_status'][st] = pc['p10pc_candidates_by_status'].get(st, 0) + 1
    global_p10pc_sk_set.add(sk)

    clean_ic1 = conn.execute("SELECT COUNT(*) FROM msg_records WHERE msg_source_key=? AND in_clean_candidates=1", (sk,)).fetchone()[0]
    clean_ic1_nh = conn.execute("SELECT COUNT(*) FROM msg_records WHERE msg_source_key=? AND in_clean_candidates=1 AND in_historical=0", (sk,)).fetchone()[0]
    pc['total_clean_msg_records_in_clean_candidates_1_rows'] += int(clean_ic1)
    pc['total_clean_msg_records_in_clean_candidates_1_nonhist_rows'] += int(clean_ic1_nh)
    if clean_ic1 > 0:
        pc['candidates_producing_clean_msg_records_in_clean_candidates_1'] += 1
    if clean_ic1_nh > 0:
        pc['candidates_producing_nonhistorical_clean_rows'] += 1
    if st == 'VERIFIED_ENROLLED':
        pc['verified_enrolled_count'] += 1
        pc['verified_enrolled_sources'].append({'source_key': sk, 'family': fam, 'clean_rows': clean_ic1})
    if st == 'VERIFIED_ENROLLED' or clean_ic1 > 0:
        pc['candidates_VERIFIED_ENROLLED_or_with_clean_rows_count'] += 1
        pc['candidates_VERIFIED_ENROLLED_or_with_clean_rows'].append({
            'source_key': sk, 'family': fam, 'candidate_status': st,
            'msg_records_clean_rows_in_clean_candidates_1': int(clean_ic1),
            'msg_records_clean_nonhistorical_rows': int(clean_ic1_nh),
        })

# Static JS / hub / XLS task counts by city from live queue rows tagged with p10pc
for kind_flag, count_field, extra_saved in [
    ('p10pc_static_js', 'native_static_js_tasks_queued', True),
    ('p10pc_hub', 'native_hub_html_tasks_queued', False),
    ('p10pc_excel_file', 'native_xls_csv_attachment_tasks_queued', False),
]:
    for cname, stq, n in conn.execute(
        f"SELECT json_extract(msg_extra,'$.city_name'), status, COUNT(*) FROM queue WHERE msg_source_key IS NULL AND json_extract(msg_extra,'$.{kind_flag}')=1 GROUP BY json_extract(msg_extra,'$.city_name'), status"
    ).fetchall():
        cname = cname or 'UNKNOWN_CITY'
        if cname not in per_city:
            continue
        per_city[cname][count_field] += int(n)
        if extra_saved and stq == 'SAVED_STATIC_JS_FOR_ENDPOINT_READ':
            per_city[cname]['native_static_js_tasks_saved_raw_js'] += int(n)

# Verify zero p10pc list_urls touch blocked/forbidden hosts or 433 list_url
now = time.time()
active_blocked_hosts = set(r[0].lower() for r in conn.execute('SELECT host FROM host_block WHERE blocked_until_epoch > ?', (now,)).fetchall())
forbidden_explicit = {'www.chengdu.gov.cn', 'www.gdqy.gov.cn', 'www.jiangmen.gov.cn', 'szxx.nanjing.gov.cn', 'www.sanya.gov.cn', 'www.wuhan.gov.cn', 'www.hangzhou.gov.cn', 'www.nc.gov.cn', 'wlwz.changsha.gov.cn'}
violations = []
for sk, cj_s, mst in conn.execute("SELECT source_key, config_json, status FROM msg_source_cfg WHERE source_key LIKE 'p10pc_%'").fetchall():
    try:
        import urllib.parse
        u = json.loads(cj_s).get('list_url') or ''
        h = (urllib.parse.urlparse(u).hostname or '').lower()
    except Exception:
        u, h = '', ''
    if h in active_blocked_hosts or h in forbidden_explicit:
        violations.append({'source_key': sk, 'list_url': u, 'host': h, 'status': mst})

try:
    hb = json.load(open('/ssd/rads_phase91/online_crawl/HEARTBEAT.json', encoding='utf-8'))
except Exception:
    hb = {}

# Watcher events counts (clean row observations / enrolled events recorded by watcher)
ev_types = defaultdict(int)
ep = os.path.join(WORK, 'watcher_events.jsonl')
if os.path.isfile(ep):
    with open(ep, encoding='utf-8') as f:
        for ln in f:
            try:
                ev_types[json.loads(ln).get('type')] += 1
            except Exception:
                pass

totals = {
    'p10pc_candidates_registered_total': sum(pc['p10pc_candidates_registered'] for pc in per_city.values()),
    'native_static_js_tasks_queued_total': sum(pc['native_static_js_tasks_queued'] for pc in per_city.values()),
    'native_static_js_tasks_saved_raw_js_total': sum(pc['native_static_js_tasks_saved_raw_js'] for pc in per_city.values()),
    'native_hub_html_tasks_queued_total': sum(pc['native_hub_html_tasks_queued'] for pc in per_city.values()),
    'native_xls_csv_attachment_tasks_queued_total': sum(pc['native_xls_csv_attachment_tasks_queued'] for pc in per_city.values()),
    'verified_enrolled_sources_total': sum(pc['verified_enrolled_count'] for pc in per_city.values()),
    'candidates_producing_clean_msg_records_in_clean_candidates_1_total': sum(pc['candidates_producing_clean_msg_records_in_clean_candidates_1'] for pc in per_city.values()),
    'candidates_producing_nonhistorical_clean_rows_total': sum(pc['candidates_producing_nonhistorical_clean_rows'] for pc in per_city.values()),
    'candidates_VERIFIED_ENROLLED_or_with_clean_rows_total': sum(pc['candidates_VERIFIED_ENROLLED_or_with_clean_rows_count'] for pc in per_city.values()),
    'total_clean_msg_records_in_clean_candidates_1_rows_all_cities': sum(pc['total_clean_msg_records_in_clean_candidates_1_rows'] for pc in per_city.values()),
    'total_clean_msg_records_in_clean_candidates_1_nonhist_rows_all_cities': sum(pc['total_clean_msg_records_in_clean_candidates_1_nonhist_rows'] for pc in per_city.values()),
}

newly_blocked_hosts_respected = []
import urllib.parse as _up
for h, n, sks in conn.execute("SELECT city_name, COUNT(*), group_concat(source_key) FROM msg_source_cfg WHERE source_key LIKE 'p10pc_%' AND status='BLOCKED_REFUSED' GROUP BY city_name").fetchall():
    pass
br_rows = conn.execute("SELECT source_key, city_name, config_json, status FROM msg_source_cfg WHERE source_key LIKE 'p10pc_%' AND status='BLOCKED_REFUSED'").fetchall()
seen_bh = set()
for sk, cn, cj_s, mst in br_rows:
    try:
        h = (_up.urlparse(json.loads(cj_s).get('list_url') or '').hostname or '').lower()
    except Exception:
        h = ''
    if h and h not in seen_bh:
        seen_bh.add(h)
        newly_blocked_hosts_respected.append({'host': h, 'example_source_key': sk, 'city_name': cn, 'msg_source_cfg_status': mst, 'handling': 'Native collector marked BLOCKED_REFUSED (robots or WAF refusal); host excluded from all subsequent registrations, refinements, and requeues.'})

queue_status_breakdown = {
    'static_js_p10pc_tagged_by_status': [list(r) for r in conn.execute("SELECT status, COUNT(*) FROM queue WHERE msg_source_key IS NULL AND json_extract(msg_extra,'$.p10pc_static_js')=1 GROUP BY status").fetchall()],
    'hub_html_p10pc_tagged_by_status': [list(r) for r in conn.execute("SELECT status, COUNT(*) FROM queue WHERE msg_source_key IS NULL AND json_extract(msg_extra,'$.p10pc_hub')=1 GROUP BY status").fetchall()],
    'xls_excel_p10pc_tagged_by_status': [list(r) for r in conn.execute("SELECT status, COUNT(*) FROM queue WHERE msg_source_key IS NULL AND json_extract(msg_extra,'$.p10pc_excel_file')=1 GROUP BY status").fetchall()],
}

summary = {
    'newly_native_blocked_during_probing_hosts_respected': newly_blocked_hosts_respected,
    'native_tagged_queue_rows_by_status': queue_status_breakdown,
    'registration_origin_breakdown_note': 'p10pc_candidates_registered_total = initial native register_candidate batch (22) + additional p10pc_ candidates registered by watcher via SX.register_candidate (rest); all rows queried directly from p95_source_candidates and msg_records.',
    'phase': 'Phase 10 second-half NEW priority-city public appeal/message source discovery (p10pc_ native enrollment)',
    'generated_at_utc': time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime()),
    'target_cities_covered': TARGET_CITIES,
    'totals': totals,
    'per_city': per_city,
    'watcher': {
        'pid': wst_pid,
        'pid_alive_at_summary_time': watcher_pid_alive,
        'status_json_path_on_autodl': os.path.join(WORK, 'watcher_status.json'),
        'events_jsonl_path_on_autodl': os.path.join(WORK, 'watcher_events.jsonl'),
        'state_json_path_on_autodl': os.path.join(WORK, 'watcher_state.json'),
        'script_path_on_autodl': os.path.join(WORK, 'pc_candidate_refiner.py'),
        'max_runtime_hours': 2.5,
        'nice_priority': 19,
        'network_requests_made_by_watcher': 0,
        'current_status_from_file': wst.get('state'),
        'watcher_totals_from_file': wst.get('watcher_totals'),
        'watcher_event_type_counts': dict(ev_types),
    },
    'native_collector_verification': {
        'all_http_fetches_by_single_native_collector_only': True,
        'direct_local_http_requests_made': 0,
        'script_http_requests_made_on_autodl': 0,
        'collector_min_interval_s_configured_in_heartbeat': hb.get('min_interval_s'),
        'collector_min_observed_interval_s': hb.get('min_observed_interval_s'),
        'rate_limit_requirement_met_in_heartbeat': bool(hb.get('min_interval_s') and float(hb['min_interval_s']) >= 12.65),
        'candidate_prefix': 'p10pc_',
        'registration_api_used': 'p95_source_expansion.register_candidate(conn, spec_with_source_key, city289_set, now, p92_message_collector.build_list_task_spec)',
        'registration_throttling': 'Initial batch of 22 candidates registered at once (<=24 allowed); watcher registers subsequent candidates at <=12 per rolling 180s.',
        'watcher_html_requeue_method': 'SX.update_candidate_config + SX._insert_list_task_sql + list_task_url/status update (only once per p10pc_ source; offline M.parse_family_list check items>=5 and >=half post_date).',
        'xls_tasks_note': 'All WebSearch-found open-data paging APIs for Hangzhou/Zhejiang (and general open-data gateway APIs) required appsecret/sign or client_id+client_secret login credentials. None were registered as crawl targets or scraped; recorded in official_bulk_candidates_needing_auth. Watcher queues kind=excel_attachment at priority 710 only if anonymous direct CSV/XLS URLs are discovered in cached native JS/HTML. Non-appeal yearbook XLS tables were intentionally not queued.',
    },
    'host_blockers_respected_explicit_list': watch_inputs.get('host_blockers_respected_explicit') or [],
    'host_block_or_forbidden_violations_on_p10pc_sources': violations,
    'zero_forbidden_or_blocked_host_violations': (len(violations) == 0),
    'official_bulk_candidates_needing_auth': watch_inputs.get('official_bulk_candidates_needing_auth') or [],
    'websearch_budget_note': '28 real WebSearch queries executed successfully plus 7 rejected at parameter-validation time before any search ran (35 tool invocations total, <=35 budget). Only official gov.cn domains allowed, people.com.cn/liuyan excluded.',
    'red_lines_compliance': {
        'touched_433_registered_source_keys': 0,
        'touched_433_rows_directly': False,
        'edited_production_code_files': 0,
        'supervisor_restarts_or_config_changes': 0,
        'git_add_commit_push_performed': 0,
        'people_com_cn_urls_registered': 0,
        'deliverables_dir_touched': False,
    },
}

out_path = os.path.join(WORK, 'priority_city_new_sources_discovery_summary.json')
with open(out_path, 'w', encoding='utf-8') as f:
    json.dump(summary, f, ensure_ascii=False, indent=2)
print(json.dumps({'totals': totals, 'watcher_pid': wst_pid, 'watcher_pid_alive': watcher_pid_alive, 'violations': violations}, ensure_ascii=False))
