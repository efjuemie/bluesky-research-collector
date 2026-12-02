"""Offline, explicit review of the historical declared-time ordering stop only."""
import hashlib
import json
import re

from .storage import cursor_hash, now
from .parser import parse_time
from .planner import normalize_config, preview_plan, split_window

DECLARED_ORDER = {'nonmonotonic_declared_time','nonmonotonic_declared_time_across_pages'}
BLOCKING_ERRORS = {'authentication_401','access_denied_403','rate_limited_429','access_challenge',
                   'invalid_cursor','invalid_parameters_400','unsafe_authentication_target',
                   'malformed_or_unknown_response'}
EVENT = 'legacy_declared_time_review_approved'


def _plan_blockers(conn, task):
    """Check the current window against the independent frozen run and its tree."""
    original = conn.execute('SELECT c.snapshot_json FROM runs r JOIN config_versions c USING(config_id) WHERE r.run_id=?',(task['run_id'],)).fetchone()
    control = conn.execute('SELECT config_json FROM run_control WHERE run_id=?',(task['run_id'],)).fetchone()
    if not original or not control:
        return ['missing_frozen_research_plan']
    try:
        frozen, current = normalize_config(json.loads(original[0])), normalize_config(json.loads(control[0]))
        for value in (frozen,current):
            for name in ('max_search_requests','max_unique_posts','max_runtime_minutes'):
                value.pop(name,None)
        if frozen != current:
            return ['frozen_research_plan_mismatch']
        keywords = {kw['id']:kw['q'] for kw in frozen['keywords']}
        stored = conn.execute('SELECT q FROM keywords WHERE keyword_id=?',(task['keyword_id'],)).fetchone()
        if keywords.get(task['keyword_id']) != task['q'] or not stored or stored[0] != task['q'] or task['lang'] is not None:
            return ['frozen_keyword_identity_mismatch']
        metadata = conn.execute('SELECT * FROM task_plans WHERE task_id=?',(task['task_id'],)).fetchone()
        if metadata is None:
            return ['missing_task_plan_identity']
        expected = next((root for root in preview_plan(frozen)['roots'] if root['keyword_id']==task['keyword_id'] and root['local_date']==metadata['local_date']),None)
        day = conn.execute('SELECT * FROM daily_plans WHERE run_id=? AND keyword_id=? AND local_date=?',(task['run_id'],task['keyword_id'],metadata['local_date'])).fetchone()
        if not expected or not day or day['since'] != expected['since'] or day['until'] != expected['until']:
            return ['frozen_natural_day_mismatch']
        if conn.execute('SELECT 1 FROM task_plans WHERE parent_task_id=?',(task['task_id'],)).fetchone():
            return ['review_target_is_not_a_leaf']
        seen, node, meta = set(), task, dict(metadata)
        while True:
            if node['task_id'] in seen:
                return ['task_plan_cycle']
            seen.add(node['task_id'])
            if (node['run_id'],node['keyword_id'],node['q'],node['lang'],meta['local_date']) != (task['run_id'],task['keyword_id'],task['q'],task['lang'],metadata['local_date']):
                return ['task_parent_identity_mismatch']
            if meta['parent_task_id'] is None:
                if node['task_id'] != day['root_task_id'] or meta['depth'] != 0 or node['since'] != expected['since'] or node['until'] != expected['until'] or meta['initial_minutes'] != expected['initial_minutes']:
                    return ['frozen_root_window_mismatch']
                break
            parent_row = conn.execute('SELECT * FROM tasks WHERE task_id=?',(meta['parent_task_id'],)).fetchone()
            parent_meta = conn.execute('SELECT * FROM task_plans WHERE task_id=?',(meta['parent_task_id'],)).fetchone()
            if not parent_row or not parent_meta or meta['depth'] != parent_meta['depth']+1 or meta['initial_minutes'] is not None:
                return ['task_parent_metadata_mismatch']
            parent = dict(parent_row)
            if parent['state'] != 'partitioned':
                return ['task_parent_not_partitioned']
            siblings = [dict(row) for row in conn.execute('SELECT t.*,p.depth,p.local_date FROM tasks t JOIN task_plans p USING(task_id) WHERE p.parent_task_id=? ORDER BY t.since',(parent['task_id'],))]
            if any((s['run_id'],s['keyword_id'],s['q'],s['lang'],s['local_date'],s['depth']) != (task['run_id'],task['keyword_id'],task['q'],task['lang'],metadata['local_date'],meta['depth']) for s in siblings):
                return ['task_sibling_identity_mismatch']
            grain = parent_meta['initial_minutes']
            if not grain:
                duration = (parse_time(parent['until'])-parse_time(parent['since'])).total_seconds()/60
                grain = next((m for m in frozen['slice_hierarchy_minutes'] if m < duration),None)
                if frozen['mode']=='fixed' or frozen['mode']=='daily_uniform' and parent_meta['depth']>0:
                    grain = None
            if not grain or [(s['since'],s['until']) for s in siblings] != split_window(parent['since'],parent['until'],grain):
                return ['frozen_child_partition_mismatch']
            node, meta = parent, dict(parent_meta)
        return []
    except (ValueError,TypeError,KeyError):
        return ['invalid_frozen_plan_evidence']


def _evidence(conn, task):
    pages = [dict(row) for row in conn.execute('SELECT page_id,page_number,input_cursor_hash,output_cursor_hash,fingerprint,returned_count,task_new,hits_total,anomaly FROM page_audit WHERE task_id=? ORDER BY page_id',(task['task_id'],))]
    frozen = {key: task[key] for key in ('task_id','run_id','keyword_id','q','since','until','lang','page_count','hits_first','hits_last')}
    frozen['cursor_hash'] = cursor_hash(task['cursor'])
    frozen['pages'] = pages
    frozen['observed_page_fingerprints'] = [_observed_fingerprint(conn,page) for page in pages]
    control = conn.execute('SELECT config_json FROM run_control WHERE run_id=?',(task['run_id'],)).fetchone()
    config = json.loads(control[0]) if control else None
    if config:
        for name in ('max_search_requests','max_unique_posts','max_runtime_minutes'):
            config.pop(name,None)
    frozen['config_hash'] = hashlib.sha256(json.dumps(config,sort_keys=True).encode()).hexdigest() if config else None
    return frozen, pages


def _observed_fingerprint(conn, page):
    has_records = conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='page_records'").fetchone()
    rows = []
    if has_records:
        rows = conn.execute('SELECT record_index,post_uri FROM page_records WHERE page_id=? ORDER BY record_index',(page['page_id'],)).fetchall()
    if rows:
        if [row['record_index'] for row in rows] != list(range(page['returned_count'])):
            return None
        uris = [row['post_uri'] for row in rows]
    else:
        # Legacy first-hit row order is usable only when every returned record was new.
        # The independently recomputed SHA must still match; rowid order is never assumed correct.
        if page['task_new'] != page['returned_count']:
            return None
        uris = [row[0] for row in conn.execute('SELECT post_uri FROM post_hits WHERE page_id=? ORDER BY rowid',(page['page_id'],))]
        if len(uris) != page['returned_count']:
            return None
    return hashlib.sha256('\n'.join(str(uri) for uri in uris).encode()).hexdigest()


def inspect_task(store_or_connection, task_id, access_status=None):
    conn = getattr(store_or_connection,'conn',store_or_connection)
    row = conn.execute('SELECT * FROM tasks WHERE task_id=?',(task_id,)).fetchone()
    if row is None:
        raise ValueError('未知窗口')
    task = dict(row)
    evidence, pages = _evidence(conn,task)
    blockers = _plan_blockers(conn,task)
    if access_status is None:
        blockers.append('global_access_status_not_checked')
    elif access_status.get('reason'):
        blockers.append('global_access_pause_active')
    if task['state'] != 'incomplete' or task['reason'] not in DECLARED_ORDER:
        blockers.append('not_a_legacy_declared_time_stop')
    if not pages or not any(p['anomaly'] in DECLARED_ORDER for p in pages):
        blockers.append('missing_legacy_page_evidence')
    if len(pages) != task['page_count'] or [p['page_number'] for p in pages] != list(range(1,len(pages)+1)):
        blockers.append('page_count_or_sequence_mismatch')
    if any(p['anomaly'] and p['anomaly'] not in DECLARED_ORDER for p in pages):
        blockers.append('other_pagination_anomaly')
    fingerprints = [p['fingerprint'] for p in pages]
    if any(not isinstance(x,str) or not re.fullmatch('[0-9a-f]{64}',x) for x in fingerprints) or len(set(fingerprints)) != len(fingerprints):
        blockers.append('invalid_or_repeated_page_fingerprint')
    observed = evidence['observed_page_fingerprints']
    if any(value is None for value in observed):
        blockers.append('page_sequence_evidence_unavailable')
    elif any(actual != saved for actual,saved in zip(observed,fingerprints)):
        blockers.append('page_fingerprint_does_not_match_saved_records')
    outputs = [p['output_cursor_hash'] for p in pages if p['output_cursor_hash'] is not None]
    if len(outputs) != len(set(outputs)):
        blockers.append('repeated_cursor')
    if pages:
        if pages[0]['input_cursor_hash'] is not None or any(b['input_cursor_hash'] != a['output_cursor_hash'] or a['output_cursor_hash'] is None for a,b in zip(pages,pages[1:])):
            blockers.append('cursor_chain_mismatch')
        if pages[-1]['output_cursor_hash'] != cursor_hash(task['cursor']):
            blockers.append('saved_cursor_hash_mismatch')
        if task['hits_first'] != pages[0]['hits_total'] or task['hits_last'] != pages[-1]['hits_total']:
            blockers.append('stored_reported_count_mismatch')
    for page in pages:
        if any(isinstance(page[key],bool) or not isinstance(page[key],int) or page[key]<0 for key in ('returned_count','task_new')):
            blockers.append('invalid_page_counts')
            break
        if page['task_new'] > page['returned_count'] or (page['hits_total'] is not None and (isinstance(page['hits_total'],bool) or not isinstance(page['hits_total'],int) or page['hits_total']<0)):
            blockers.append('invalid_page_counts')
            break
    unique = conn.execute('SELECT COUNT(*) FROM post_hits WHERE task_id=?',(task_id,)).fetchone()[0]
    if sum(p['task_new'] or 0 for p in pages) != unique:
        blockers.append('task_uri_count_mismatch')
    errors = conn.execute('SELECT kind FROM errors WHERE task_id=? OR (run_id=? AND task_id IS NULL)',(task_id,task['run_id'])).fetchall()
    if any(row[0] in BLOCKING_ERRORS for row in errors):
        blockers.append('other_access_or_parameter_error')
    run = conn.execute('SELECT state,reason FROM runs WHERE run_id=?',(task['run_id'],)).fetchone()
    if run['state'] == 'paused_access' or run['reason'] in BLOCKING_ERRORS:
        blockers.append('run_access_pause_requires_separate_review')
    if run['state'] not in ('coverage_requires_review','paused_manual') and not (run['state']=='failed' and run['reason'] in DECLARED_ORDER):
        blockers.append('independent_run_state_requires_separate_review')
    if run['reason'] in ('timeout','network','dns','tls','proxy','temporary_server','local_exception_requires_review'):
        blockers.append('independent_run_failure_requires_separate_review')
    requests = conn.execute('SELECT search_requests FROM runs WHERE run_id=?',(task['run_id'],)).fetchone()[0]
    metrics = conn.execute('SELECT logical_search_calls FROM request_metrics WHERE run_id=?',(task['run_id'],)).fetchone()
    if requests < len(pages) or metrics and metrics[0] != requests:
        blockers.append('run_search_count_mismatch')
    if evidence['config_hash'] is None:
        blockers.append('missing_frozen_research_plan')
    digest = hashlib.sha256(json.dumps(evidence,sort_keys=True,separators=(',',':')).encode()).hexdigest()
    return {'task_id':task_id,'run_id':task['run_id'],'eligible':not blockers,'blockers':sorted(set(blockers)),
            'page_count':len(pages),'unique_uris':unique,'cursor_present':task['cursor'] is not None,
            'page_fingerprints_verified':all(actual is not None and actual == saved for actual,saved in zip(observed,fingerprints)),
            'reported_first':task['hits_first'],'reported_last':task['hits_last'],
            'task_state':task['state'],'task_reason':task['reason'],'run_search_requests':requests,
            'expected_action':'continue_saved_cursor' if task['cursor'] else 'finish_from_committed_pages_locally',
            'evidence_digest':digest,'last_page_id':pages[-1]['page_id'] if pages else None,
            'coverage_warning':'人工复核仅解除旧声明时间逆序误停；不证明游标远端有效、报告完整或主题相关性'}


def review_task(store, task_id, confirmed=False, access_status=None):
    if confirmed is not True:
        raise ValueError('需要明确人工确认已检查旧错误、保存游标及正常访问条件')
    with store.transaction():
        result = inspect_task(store,task_id,access_status)
        if not result['eligible']:
            raise ValueError('此窗口不能仅凭声明时间复核恢复：'+','.join(result['blockers']))
        store.conn.execute('INSERT INTO run_events(run_id,kind,created_at,details_json) VALUES(?,?,?,?)',
                           (result['run_id'],EVENT,now(),json.dumps(result,ensure_ascii=False)))
        store.conn.execute("UPDATE tasks SET state='partial',reason='resumed_declared_time_review' WHERE task_id=?",(task_id,))
        store.conn.execute("UPDATE runs SET state='paused_manual',reason='legacy_declared_time_review_approved' WHERE run_id=?",(result['run_id'],))
    return dict(result,approved=True)


def declared_time_review_approved(store_or_connection, task_id, page_id):
    conn = getattr(store_or_connection,'conn',store_or_connection)
    task = conn.execute('SELECT * FROM tasks WHERE task_id=?',(task_id,)).fetchone()
    if task is None:
        return False
    if _plan_blockers(conn,dict(task)):
        return False
    evidence,pages = _evidence(conn,dict(task))
    digest = hashlib.sha256(json.dumps(evidence,sort_keys=True,separators=(',',':')).encode()).hexdigest()
    for row in conn.execute('SELECT details_json FROM run_events WHERE run_id=? AND kind=? ORDER BY event_id DESC',(task['run_id'],EVENT)):
        detail = json.loads(row[0])
        if detail.get('task_id') == task_id:
            return detail.get('last_page_id') == page_id and detail.get('evidence_digest') == digest
    return False
