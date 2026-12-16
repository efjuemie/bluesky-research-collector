"""Offline, explicit review of the historical declared-time ordering stop only."""
import hashlib
import json
import re

from .storage import cursor_hash, now, public_post
from .parser import parse_time
from .planner import normalize_config, preview_plan, split_window

DECLARED_ORDER = {'nonmonotonic_declared_time','nonmonotonic_declared_time_across_pages'}
BLOCKING_ERRORS = {'authentication_401','access_denied_403','rate_limited_429','access_challenge',
                   'invalid_cursor','invalid_parameters_400','unsafe_authentication_target',
                   'malformed_or_unknown_response'}
EVENT = 'legacy_declared_time_review_approved'
RUN_RECOVERY_EVENT = 'same_run_recovery_preflight_approved'
RECOVERY_ATTEMPT_EVENT = 'same_run_recovery_attempt_started'
RECOVERY_RELEASED_EVENT = 'same_run_recovery_attempt_released'
RECOVERY_RESOLVED_EVENT = 'same_run_recovery_error_resolved'
RECOVERY_DISPOSITION_EVENT = 'same_run_recovery_error_disposition'
DEFERRED_ERROR_KINDS = {'invalid_cursor','invalid_parameters_400','malformed_response',
                        'malformed_posts','malformed_hits_total','malformed_post'}


class RecoveryPermitError(ValueError):
    """A one-time continuation permit is missing, changed, or already consumed."""

    def __init__(self, safe_reason='recovery_permit_invalid'):
        self.safe_reason=safe_reason
        super().__init__(safe_reason)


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


def _evidence(conn, task, pages_override=None, cursor_hash_override=None):
    pages = pages_override if pages_override is not None else [dict(row) for row in conn.execute('SELECT page_id,page_number,input_cursor_hash,output_cursor_hash,fingerprint,returned_count,task_new,hits_total,anomaly FROM page_audit WHERE task_id=? ORDER BY page_id',(task['task_id'],))]
    frozen = {key: task[key] for key in ('task_id','run_id','keyword_id','q','since','until','lang','page_count','hits_first','hits_last')}
    frozen['cursor_hash'] = cursor_hash_override if cursor_hash_override is not None else cursor_hash(task['cursor'])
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
    for row in conn.execute('SELECT details_json FROM run_events WHERE run_id=? AND kind=? ORDER BY event_id DESC',(task['run_id'],EVENT)):
        detail = json.loads(row[0])
        if detail.get('task_id') != task_id or not isinstance(detail.get('last_page_id'),int):
            continue
        pages=[dict(page) for page in conn.execute('''SELECT page_id,page_number,input_cursor_hash,output_cursor_hash,
            fingerprint,returned_count,task_new,hits_total,anomaly FROM page_audit
            WHERE task_id=? AND page_id<=? ORDER BY page_id''',(task_id,detail['last_page_id']))]
        approved_ids={page['page_id'] for page in pages if page['anomaly'] in DECLARED_ORDER}
        if page_id not in approved_ids or len(pages)!=detail.get('page_count') or not pages:
            continue
        historical=dict(task)
        historical['page_count']=len(pages)
        historical['hits_first']=pages[0]['hits_total']
        historical['hits_last']=pages[-1]['hits_total']
        evidence,_=_evidence(conn,historical,pages_override=pages,
                             cursor_hash_override=pages[-1]['output_cursor_hash'])
        digest=hashlib.sha256(json.dumps(evidence,sort_keys=True,separators=(',',':')).encode()).hexdigest()
        if digest==detail.get('evidence_digest'):
            return True
    return False


def _run_frozen_plan_blockers(conn, run_id):
    original=conn.execute('SELECT c.snapshot_json FROM runs r JOIN config_versions c USING(config_id) WHERE r.run_id=?',(run_id,)).fetchone()
    current=conn.execute('SELECT config_json FROM run_control WHERE run_id=?',(run_id,)).fetchone()
    if not original or not current:
        return ['missing_frozen_research_plan']
    try:
        frozen=normalize_config(json.loads(original[0]))
        saved=normalize_config(json.loads(current[0]))
        for config in (frozen,saved):
            for key in ('max_search_requests','max_unique_posts','max_runtime_minutes'):
                config.pop(key,None)
        if frozen!=saved:
            return ['frozen_research_plan_mismatch']
        preview=preview_plan(frozen)
        expected_roots={(root['keyword_id'],root['local_date']):root for root in preview['roots']}
        days={(row['keyword_id'],row['local_date']):dict(row) for row in conn.execute('SELECT * FROM daily_plans WHERE run_id=?',(run_id,))}
        if set(days)!=set(expected_roots):
            return ['frozen_daily_plan_set_mismatch']
        roots=set()
        for key,expected in expected_roots.items():
            day=days[key]
            if (day['since'],day['until'])!=(expected['since'],expected['until']):
                return ['frozen_natural_day_mismatch']
            root=conn.execute('SELECT * FROM tasks WHERE task_id=? AND run_id=?',(day['root_task_id'],run_id)).fetchone()
            metadata=conn.execute('SELECT * FROM task_plans WHERE task_id=?',(day['root_task_id'],)).fetchone()
            if not root or not metadata:
                return ['missing_frozen_root_task']
            if (root['keyword_id'],root['q'],root['since'],root['until'],root['lang'])!=(expected['keyword_id'],expected['q'],expected['since'],expected['until'],None):
                return ['frozen_root_window_mismatch']
            if (metadata['parent_task_id'],metadata['local_date'],metadata['depth'],metadata['initial_minutes'])!=(None,expected['local_date'],0,expected['initial_minutes']):
                return ['frozen_root_metadata_mismatch']
            roots.add(root['task_id'])
        tasks={row['task_id']:dict(row) for row in conn.execute('SELECT * FROM tasks WHERE run_id=?',(run_id,))}
        metadata={row['task_id']:dict(row) for row in conn.execute('SELECT p.* FROM task_plans p JOIN tasks t USING(task_id) WHERE t.run_id=?',(run_id,))}
        if set(tasks)!=set(metadata):
            return ['task_plan_identity_set_mismatch']
        children_by_parent={}
        for child_id,plan in metadata.items():
            if plan['parent_task_id'] is not None:
                children_by_parent.setdefault(plan['parent_task_id'],[]).append(tasks[child_id])
        for task_id,task in tasks.items():
            plan=metadata[task_id]
            if task['lang'] is not None:
                return ['frozen_language_mismatch']
            if plan['local_date'] not in {date for keyword,date in expected_roots}:
                return ['task_local_date_mismatch']
            if plan['parent_task_id'] is None:
                if task_id not in roots or plan['depth']!=0:
                    return ['unexpected_frozen_root_task']
                continue
            parent=tasks.get(plan['parent_task_id'])
            parent_plan=metadata.get(plan['parent_task_id'])
            if not parent or not parent_plan:
                return ['task_parent_missing']
            if (task['keyword_id'],task['q'],task['lang'],plan['local_date'])!=(parent['keyword_id'],parent['q'],parent['lang'],parent_plan['local_date']):
                return ['task_parent_identity_mismatch']
            if parent['state']!='partitioned' or plan['depth']!=parent_plan['depth']+1 or plan['initial_minutes'] is not None:
                return ['task_parent_metadata_mismatch']
        for task_id,task in tasks.items():
            children=children_by_parent.get(task_id,[])
            if not children:
                if task['state']=='partitioned':
                    return ['partitioned_parent_missing_children']
                continue
            if task['state']!='partitioned':
                return ['task_parent_not_partitioned']
            task_plan=metadata[task_id]
            if task_plan['probe_source']!=int(task['page_count']>0):
                return ['task_probe_source_mismatch']
            grain=task_plan['initial_minutes']
            if not grain:
                duration=(parse_time(task['until'])-parse_time(task['since'])).total_seconds()/60
                grain=next((minutes for minutes in frozen['slice_hierarchy_minutes'] if minutes<duration),None)
                if frozen['mode']=='fixed' or frozen['mode']=='daily_uniform' and task_plan['depth']>0:
                    grain=None
            actual=sorted(((child['since'],child['until']) for child in children),key=lambda item:item[0])
            if not grain or actual!=split_window(task['since'],task['until'],grain):
                return ['frozen_child_partition_mismatch']
        return []
    except (ValueError,TypeError,KeyError):
        return ['invalid_frozen_plan_evidence']


def _page_source_blockers(conn, run_id):
    """Verify every saved page against its captured source and post-hit rows."""
    blockers=[]
    quarantined_indexes={(row['page_id'],row['record_index']) for row in conn.execute('''SELECT q.page_id,q.record_index FROM quarantine_records q
        JOIN page_audit a USING(page_id) WHERE a.run_id=?''',(run_id,))}
    for task_row in conn.execute('SELECT t.*,k.q stored_keyword_q FROM tasks t LEFT JOIN keywords k USING(keyword_id) WHERE t.run_id=? ORDER BY t.task_id',(run_id,)):
        task=dict(task_row)
        all_pages=[dict(row) for row in conn.execute('SELECT * FROM page_audit WHERE task_id=? ORDER BY chain_generation,page_number',(task['task_id'],))]
        groups={}
        for page in all_pages:
            groups.setdefault(page['chain_generation'] or 0,[]).append(page)
        current=groups.get(task.get('chain_generation',0),[])
        if len(current)!=task['page_count']:
            blockers.append('task_page_count_mismatch')
        for generation,pages in groups.items():
            if [page['page_number'] for page in pages]!=list(range(1,len(pages)+1)):
                blockers.append('page_sequence_mismatch')
                continue
            if pages and pages[0]['input_cursor_hash'] is not None:
                blockers.append('page_cursor_chain_mismatch')
            for previous,page in zip(pages,pages[1:]):
                if previous['output_cursor_hash'] is None or page['input_cursor_hash']!=previous['output_cursor_hash']:
                    blockers.append('page_cursor_chain_mismatch')
                    break
            outputs=[page['output_cursor_hash'] for page in pages if page['output_cursor_hash'] is not None]
            if len(outputs)!=len(set(outputs)):
                blockers.append('repeated_page_cursor')
            if pages and generation==task.get('chain_generation',0):
                if cursor_hash(task['cursor'])!=pages[-1]['output_cursor_hash']:
                    blockers.append('task_cursor_does_not_match_page_chain')
        # The existing hits_task index supports one lookup per task. A page-only
        # lookup would scan the entire project's hits for every saved page.
        hits_by_page={}
        hit_count=0
        for hit in conn.execute('SELECT post_uri,run_id,page_id FROM post_hits WHERE task_id=?',(task['task_id'],)):
            hit_count+=1
            if hit['run_id']!=run_id:
                blockers.append('page_hit_identity_mismatch')
            hits_by_page.setdefault(hit['page_id'],set()).add(hit['post_uri'])
        seen=set()
        for page in all_pages:
            capture=conn.execute('SELECT raw_count FROM page_captures WHERE page_id=?',(page['page_id'],)).fetchone()
            if not capture or capture[0]!=page['returned_count']:
                blockers.append('page_source_count_mismatch')
                continue
            records=conn.execute('SELECT record_index,post_uri,created_at_raw,indexed_at,record_json FROM page_records WHERE page_id=? ORDER BY record_index',(page['page_id'],)).fetchall()
            if [row['record_index'] for row in records]!=list(range(capture[0])):
                blockers.append('page_source_sequence_mismatch')
                continue
            parts=[]
            page_uris=[]
            for record in records:
                try:
                    raw=json.loads(record['record_json'])
                except (TypeError,ValueError):
                    blockers.append('page_source_record_invalid')
                    parts=[]
                    break
                source_uri=raw.get('uri') if isinstance(raw,dict) and isinstance(raw.get('uri'),str) else None
                uri=source_uri if source_uri else None
                record_value=raw.get('record') if isinstance(raw,dict) and isinstance(raw.get('record'),dict) else {}
                expected_created=record_value.get('createdAt') if isinstance(record_value.get('createdAt'),str) else None
                expected_indexed=raw.get('indexedAt') if isinstance(raw,dict) and isinstance(raw.get('indexedAt'),str) else None
                if (record['post_uri'],record['created_at_raw'],record['indexed_at'])!=(source_uri,expected_created,expected_indexed):
                    blockers.append('page_source_columns_mismatch')
                parts.append(uri or 'missing:'+json.dumps(public_post(raw),ensure_ascii=False,separators=(',',':')))
                quarantined=(page['page_id'],record['record_index']) in quarantined_indexes
                if uri and not quarantined:
                    page_uris.append(uri)
            if len(parts)!=capture[0]:
                continue
            fingerprint=hashlib.sha256('\n'.join(parts).encode()).hexdigest()
            if fingerprint!=page['fingerprint']:
                blockers.append('page_fingerprint_does_not_match_source')
            fresh=set(page_uris)-seen
            if len(fresh)!=page['task_new']:
                blockers.append('page_task_new_count_mismatch')
            actual=hits_by_page.pop(page['page_id'],set())
            if fresh!=actual:
                blockers.append('page_hit_rows_do_not_match_source')
            seen.update(page_uris)
            if page['raw_count'] is not None and page['parsed_count'] is not None and page['quarantined_count'] is not None:
                if page['raw_count']!=capture[0] or page['raw_count']!=page['parsed_count']+page['quarantined_count']:
                    blockers.append('page_parse_quarantine_counts_mismatch')
            if page['attempt_id']:
                attempt=conn.execute('SELECT committed_page_id,outcome,task_id,run_id,page_number,chain_generation FROM request_attempts WHERE attempt_id=?',(page['attempt_id'],)).fetchone()
                if not attempt or attempt['committed_page_id']!=page['page_id'] or attempt['outcome']!='committed' or (attempt['task_id'],attempt['run_id'],attempt['page_number'],attempt['chain_generation'])!=(page['task_id'],page['run_id'],page['page_number'],page['chain_generation']):
                    blockers.append('page_attempt_link_mismatch')
        if hits_by_page:
            blockers.append('page_hit_identity_mismatch')
        if sum(page['task_new'] or 0 for page in all_pages)!=hit_count:
            blockers.append('task_hit_count_mismatch')
        if task['stored_keyword_q']!=task['q']:
            blockers.append('task_keyword_row_mismatch')
    identities=conn.execute('''SELECT h.task_id,h.run_id,h.page_id,p.task_id page_task,p.run_id page_run,t.run_id task_run
        FROM post_hits h LEFT JOIN page_audit p USING(page_id) LEFT JOIN tasks t USING(task_id)
        WHERE h.run_id=? OR t.run_id=? OR p.run_id=?''',(run_id,run_id,run_id))
    if any(row['page_id'] is None or row['task_id']!=row['page_task'] or row['run_id']!=row['page_run'] or row['run_id']!=row['task_run'] for row in identities):
        blockers.append('post_hit_run_task_page_identity_mismatch')
    missing_keyword=conn.execute('''SELECT 1 FROM post_hits h JOIN tasks t USING(task_id)
        LEFT JOIN post_keyword p ON p.post_uri=h.post_uri AND p.keyword_id=t.keyword_id
        WHERE h.run_id=? AND (p.post_uri IS NULL OR p.first_run>h.run_id OR p.last_run<h.run_id) LIMIT 1''',(run_id,)).fetchone()
    if missing_keyword:
        blockers.append('post_keyword_source_mismatch')
    return sorted(set(blockers))


def _run_recovery_evidence_digest(conn, run_id, bind_attempts=False):
    digest=hashlib.sha256()
    released_attempts=_released_recovery_attempt_ids(conn,run_id)
    config=conn.execute('SELECT c.hash,r.config_id,rc.config_json FROM runs r LEFT JOIN config_versions c USING(config_id) LEFT JOIN run_control rc USING(run_id) WHERE r.run_id=?',(run_id,)).fetchone()
    digest.update(json.dumps(tuple(config) if config else None,sort_keys=True,default=str).encode())
    for task in conn.execute('SELECT task_id,keyword_id,q,since,until,lang,page_count,cursor,hits_first,hits_last,chain_generation FROM tasks WHERE run_id=? ORDER BY task_id',(run_id,)):
        values=list(task)
        values[7]=cursor_hash(values[7])
        digest.update(json.dumps(values,ensure_ascii=False,separators=(',',':')).encode())
    for page in conn.execute('SELECT page_id,task_id,page_number,chain_generation,input_cursor_hash,output_cursor_hash,fingerprint,returned_count,task_new,global_new,hits_total,anomaly,attempt_id,raw_count,parsed_count,quarantined_count FROM page_audit WHERE run_id=? ORDER BY page_id',(run_id,)):
        digest.update(json.dumps(tuple(page),ensure_ascii=False,separators=(',',':'),default=str).encode())
        source=hashlib.sha256()
        for record in conn.execute('SELECT record_index,record_json FROM page_records WHERE page_id=? ORDER BY record_index',(page['page_id'],)):
            source.update(str(record['record_index']).encode())
            source.update(b'\0')
            source.update(record['record_json'].encode())
            source.update(b'\n')
        digest.update(source.digest())
    # Keep existing permits compatible. New historical-pause permits also bind
    # each error to the exact attempt used to classify separate deferred pages.
    fields='error_id,task_id,kind,created_at'+(',attempt_id' if bind_attempts else '')
    for error in conn.execute('SELECT '+fields+' FROM errors WHERE run_id=? ORDER BY error_id',(run_id,)):
        row=dict(error)
        detail=conn.execute('SELECT diagnostic_json FROM error_details WHERE error_id=?',(error['error_id'],)).fetchone()
        try:
            diagnostic=json.loads(detail[0]) if detail else {}
        except (TypeError,ValueError):
            diagnostic={}
        if not isinstance(diagnostic,dict):
            diagnostic={}
        # A proven pre-HTTP session lock conflict cannot change the saved task page.
        # Excluding only this exact diagnostic keeps an existing page permit usable.
        if error['task_id'] is None and error['kind']=='local_lock' and _session_lock_error(diagnostic):
            continue
        row['diagnostic']={key:diagnostic.get(key) for key in ('stage','safe_error_kind','http_status','request_category','request_path','exception_class','field_path','error_type','response_bytes','content_type_class','http_attempt_count','search_http_attempt_count','refresh_http_attempt_count','login_http_attempt_count','phase','disposition','exception_chain','frames')}
        digest.update(json.dumps(row,sort_keys=True,separators=(',',':'),default=str).encode())
    for attempt in conn.execute('''SELECT attempt_id,task_id,page_number,chain_generation,attempt_number,cursor_hash,
            request_category,started_at,completed_at,http_status,outcome,error_kind,disposition,response_bytes,
            http_attempt_count,exception_class,field_path,error_type,retry_allowed,retry_count,next_retry_at,committed_page_id
        FROM request_attempts WHERE run_id=? ORDER BY started_at,attempt_number,attempt_id''',(run_id,)):
        if attempt['attempt_id'] in released_attempts:
            continue
        digest.update(json.dumps(tuple(attempt),sort_keys=True,separators=(',',':'),default=str).encode())
    for event in conn.execute('''SELECT event_id,kind,created_at,details_json FROM run_events
        WHERE run_id=? AND kind IN (?,?,?,?) ORDER BY event_id''',
        (run_id,RECOVERY_ATTEMPT_EVENT,RECOVERY_RELEASED_EVENT,RECOVERY_RESOLVED_EVENT,RECOVERY_DISPOSITION_EVENT)):
        if event['kind'] in (RECOVERY_ATTEMPT_EVENT,RECOVERY_RELEASED_EVENT):
            try:
                details=json.loads(event['details_json'])
            except (TypeError,ValueError):
                details={}
            if isinstance(details,dict) and details.get('attempt_id') in released_attempts:
                continue
        digest.update(json.dumps(tuple(event),sort_keys=True,separators=(',',':'),default=str).encode())
    return digest.hexdigest()


def _resolved_error_evidence(conn, run_id):
    """Return persisted dispositions and later-page commit evidence without changing state."""
    resolved={}
    for event in conn.execute('SELECT details_json FROM run_events WHERE run_id=? AND kind=? ORDER BY event_id',(run_id,RECOVERY_RESOLVED_EVENT)):
        try:
            details=json.loads(event['details_json'])
        except (TypeError,ValueError):
            continue
        if not isinstance(details,dict):
            continue
        error_id=details.get('error_id')
        if isinstance(error_id,int) and not isinstance(error_id,bool):
            resolved[error_id]=details
    for error in conn.execute('SELECT error_id,task_id,attempt_id,created_at FROM errors WHERE run_id=? AND task_id IS NOT NULL ORDER BY error_id',(run_id,)):
        if error['error_id'] in resolved:
            continue
        source=None
        if error['attempt_id']:
            source=conn.execute('SELECT chain_generation,page_number FROM request_attempts WHERE attempt_id=? AND run_id=? AND task_id=?',
                                (error['attempt_id'],run_id,error['task_id'])).fetchone()
        if source:
            commit=conn.execute('''SELECT attempt_id,committed_page_id,page_number,chain_generation FROM request_attempts
                WHERE run_id=? AND task_id=? AND chain_generation=? AND page_number>=? AND outcome='committed'
                AND committed_page_id IS NOT NULL AND completed_at>=? ORDER BY page_number,completed_at LIMIT 1''',
                (run_id,error['task_id'],source['chain_generation'],source['page_number'],error['created_at'])).fetchone()
        else:
            commit=conn.execute('''SELECT attempt_id,committed_page_id,page_number,chain_generation FROM request_attempts
                WHERE run_id=? AND task_id=? AND outcome='committed' AND committed_page_id IS NOT NULL
                AND completed_at>=? ORDER BY page_number,completed_at LIMIT 1''',
                (run_id,error['task_id'],error['created_at'])).fetchone()
        if commit:
            resolved[error['error_id']]={'error_id':error['error_id'],'disposition':'resolved_by_later_page_commit',
                'attempt_id':error['attempt_id'],'page_id':commit['committed_page_id'],
                'committing_attempt_id':commit['attempt_id'],'page_number':commit['page_number'],
                'chain_generation':commit['chain_generation']}
    return resolved


def _recovery_page_was_consumed(conn, run_id, task_id, generation, page_number, cursor_digest):
    released=_released_recovery_attempt_ids(conn,run_id)
    for event in conn.execute('SELECT details_json FROM run_events WHERE run_id=? AND kind=? ORDER BY event_id',(run_id,RECOVERY_ATTEMPT_EVENT)):
        try:
            details=json.loads(event['details_json'])
        except (TypeError,ValueError):
            continue
        if not isinstance(details,dict):
            continue
        target=details.get('target')
        if not isinstance(target,dict):
            continue
        if (target.get('task_id'),target.get('chain_generation'),target.get('page_number'),target.get('cursor_hash')) == (task_id,generation,page_number,cursor_digest):
            if details.get('attempt_id') in released:
                continue
            return True
    return False


def _pause_release_diagnostic_valid(diagnostic):
    if not isinstance(diagnostic,dict):
        return False
    from .diagnostics import is_pause_before_http_diagnostic
    if (diagnostic.get('stage')!='search' or diagnostic.get('safe_error_kind')!='paused_by_user' or
            not is_pause_before_http_diagnostic(diagnostic) or not _last_pause_gate_frame(diagnostic)):
        return False
    if diagnostic.get('exception_chain') not in (None,['CollectorError']):
        return False
    if any(diagnostic.get(key) is not None for key in ('request_category','request_host','request_path')):
        return False
    return all(value is None or type(value) is int and value>=0 for value in
               (diagnostic.get('refresh_http_attempt_count'),diagnostic.get('login_http_attempt_count')))


def _last_pause_gate_frame(diagnostic):
    frames=diagnostic.get('frames') if isinstance(diagnostic,dict) else None
    if not isinstance(frames,list) or not frames or not isinstance(frames[-1],dict):
        return False
    frame=frames[-1]
    line=frame.get('line')
    return (frame.get('module')=='collector.api' and frame.get('function')=='before' and
            ('line' not in frame or type(line) is int and line>0))


def _event_rows_for_attempt(conn, run_id, kind, attempt_id):
    return conn.execute('''SELECT event_id,details_json FROM run_events WHERE run_id=? AND kind=?
        AND CASE WHEN json_valid(details_json) THEN json_extract(details_json,'$.attempt_id') END=? ORDER BY event_id''',
        (run_id,kind,attempt_id)).fetchall()


def _released_pause_matches(conn, run_id, start, release):
    try:
        started=json.loads(start['details_json'])
    except (TypeError,ValueError):
        return False
    if isinstance(release,dict):
        released=release
        release_event_id=None
    else:
        try:
            released=json.loads(release['details_json'])
        except (TypeError,ValueError):
            return False
        release_event_id=release['event_id']
    if (not isinstance(started,dict) or set(started)!={'approval_event_id','attempt_id','target'} or
            not isinstance(released,dict) or set(released)!={'attempt_id','diagnostic'} or
            not isinstance(started.get('attempt_id'),str) or released.get('attempt_id')!=started['attempt_id']):
        return False
    approval_id,target=started.get('approval_event_id'),started.get('target')
    if (type(approval_id) is not int or approval_id>=start['event_id'] or
            release_event_id is not None and start['event_id']>=release_event_id or
            not isinstance(target,dict)):
        return False
    approval=conn.execute('SELECT details_json FROM run_events WHERE run_id=? AND event_id=? AND kind=?',
                          (run_id,approval_id,RUN_RECOVERY_EVENT)).fetchone()
    try:
        approved=json.loads(approval['details_json']) if approval else {}
    except (TypeError,ValueError):
        approved={}
    if not isinstance(approved,dict) or approved.get('target')!=target:
        return False
    attempt=conn.execute('SELECT * FROM request_attempts WHERE attempt_id=? AND run_id=?',
                         (started['attempt_id'],run_id)).fetchone()
    task_id,page,generation,digest=(target.get(key) for key in ('task_id','page_number','chain_generation','cursor_hash'))
    if (not attempt or type(task_id) is not int or type(page) is not int or type(generation) is not int or
            (attempt['task_id'],attempt['page_number'],attempt['chain_generation'],attempt['cursor_hash'])!=
            (task_id,page,generation,digest) or attempt['request_category']!='search' or
            attempt['outcome']!='paused' or attempt['error_kind']!='paused_by_user' or
            attempt['disposition']!='paused_by_user' or attempt['exception_class']!='CollectorError' or
            attempt['http_status'] is not None or type(attempt['http_attempt_count']) is not int or
            attempt['http_attempt_count']!=0 or attempt['response_bytes'] not in (None,0) or
            attempt['committed_page_id'] is not None):
        return False
    current=conn.execute('SELECT page_count,cursor,chain_generation FROM tasks WHERE task_id=? AND run_id=?',
                         (task_id,run_id)).fetchone()
    if (not current or current['page_count']+1!=page or current['chain_generation']!=generation or
            cursor_hash(current['cursor'])!=digest or
            conn.execute('SELECT 1 FROM page_audit WHERE task_id=? AND chain_generation=? AND page_number=? LIMIT 1',
                         (task_id,generation,page)).fetchone() or
            conn.execute('SELECT 1 FROM errors WHERE attempt_id=? LIMIT 1',(started['attempt_id'],)).fetchone()):
        return False
    return _pause_release_diagnostic_valid(released.get('diagnostic'))


def _released_recovery_attempt_ids(conn, run_id):
    releases=conn.execute('SELECT event_id,details_json FROM run_events WHERE run_id=? AND kind=? ORDER BY event_id',
                          (run_id,RECOVERY_RELEASED_EVENT)).fetchall()
    if not releases:
        return set()
    valid=set()
    counts={}
    for row in releases:
        try:
            attempt_id=json.loads(row['details_json']).get('attempt_id')
        except (TypeError,ValueError,AttributeError):
            continue
        if isinstance(attempt_id,str):
            counts[attempt_id]=counts.get(attempt_id,0)+1
            if counts[attempt_id]>1:
                valid.discard(attempt_id)
                continue
            starts=_event_rows_for_attempt(conn,run_id,RECOVERY_ATTEMPT_EVENT,attempt_id)
            if len(starts)==1 and _released_pause_matches(conn,run_id,starts[0],row):
                valid.add(attempt_id)
    return valid


def _latest_unreleased_search_attempt(conn, run_id, task_id, generation, page_number):
    released=_released_recovery_attempt_ids(conn,run_id)
    for row in conn.execute('''SELECT attempt_id FROM request_attempts WHERE run_id=? AND task_id=?
        AND chain_generation=? AND page_number=? AND request_category='search'
        ORDER BY started_at DESC,attempt_number DESC''',(run_id,task_id,generation,page_number)):
        if row['attempt_id'] not in released:
            return row['attempt_id']
    return None


def release_recovery_attempt(conn, attempt_id, diagnostic):
    """Release an approved page permit only for a verified pause before HTTP."""
    attempt=conn.execute('SELECT run_id FROM request_attempts WHERE attempt_id=?',(attempt_id,)).fetchone()
    if not attempt or not _pause_release_diagnostic_valid(diagnostic):
        return False
    run_id=attempt['run_id']
    starts=_event_rows_for_attempt(conn,run_id,RECOVERY_ATTEMPT_EVENT,attempt_id)
    if _event_rows_for_attempt(conn,run_id,RECOVERY_RELEASED_EVENT,attempt_id):
        return attempt_id in _released_recovery_attempt_ids(conn,run_id)
    if len(starts)!=1:
        return False
    # Keep only safe, stable fields from the diagnostic in the event.
    fields=('stage','safe_error_kind','http_status','request_category','request_host','request_path',
            'exception_class','phase','http_attempt_count','search_http_attempt_count','response_bytes',
            'refresh_http_attempt_count','login_http_attempt_count','exception_chain')
    saved={key:diagnostic[key] for key in fields if key in diagnostic}
    frames=[]
    for frame in diagnostic['frames'][-8:]:
        if not isinstance(frame,dict):
            continue
        module,function=frame.get('module'),frame.get('function')
        if (not isinstance(module,str) or not re.fullmatch(r'[A-Za-z0-9_.]{1,100}',module) or
                not isinstance(function,str) or not re.fullmatch(r'[A-Za-z0-9_]{1,80}',function)):
            continue
        item={'module':module,'function':function}
        if type(frame.get('line')) is int and frame['line']>0:
            item['line']=frame['line']
        frames.append(item)
    saved['frames']=frames
    release={'attempt_id':attempt_id,'diagnostic':saved}
    start=starts[0]
    try:
        started=json.loads(start['details_json'])
    except (TypeError,ValueError):
        return False
    approval_id=started.get('approval_event_id') if isinstance(started,dict) else None
    if type(approval_id) is not int or approval_id>=start['event_id']:
        return False
    if not _released_pause_matches(conn,run_id,start,release):
        return False
    conn.execute('INSERT INTO run_events(run_id,kind,created_at,details_json) VALUES(?,?,?,?)',
                 (run_id,RECOVERY_RELEASED_EVENT,now(),json.dumps(release,sort_keys=True,separators=(',',':'))))
    return True


def _session_lock_error(diagnostic):
    return (diagnostic.get('safe_error_kind')=='local_lock' and
            diagnostic.get('stage')=='auth_session_lock' and
            diagnostic.get('phase')=='session_lock' and
            diagnostic.get('exception_class')=='FileLockBusyError' and
            diagnostic.get('http_attempt_count')==0 and
            diagnostic.get('search_http_attempt_count')==0 and
            diagnostic.get('refresh_http_attempt_count')==0 and
            diagnostic.get('login_http_attempt_count')==0 and
            diagnostic.get('request_category') is None and
            diagnostic.get('http_status') is None)


def is_session_lock_error(diagnostic):
    return isinstance(diagnostic,dict) and _session_lock_error(diagnostic)


def _legacy_stream_consumed_for_error(conn, run_id, task, error, diagnostic):
    """Recognize the historical StreamConsumed misclassification on one saved page."""
    if (error['kind']!='local_lock' or diagnostic.get('safe_error_kind')!='local_lock' or
            diagnostic.get('stage')!='search' or diagnostic.get('exception_class')!='StreamConsumed' or
            diagnostic.get('phase')!='http_response' or diagnostic.get('http_status')!=200 or
            diagnostic.get('request_category')!='search' or
            diagnostic.get('request_path')!='/xrpc/app.bsky.feed.searchPosts' or
            diagnostic.get('http_attempt_count')!=1 or diagnostic.get('search_http_attempt_count')!=1 or
            diagnostic.get('login_http_attempt_count')!=0 or diagnostic.get('refresh_http_attempt_count')!=0 or
            diagnostic.get('response_bytes')!=0):
        return None
    if not error['attempt_id']:
        return None
    attempt=conn.execute('SELECT * FROM request_attempts WHERE attempt_id=?',(error['attempt_id'],)).fetchone()
    page_number=task['page_count']+1
    generation=task.get('chain_generation',0)
    digest=cursor_hash(task['cursor'])
    if (not isinstance(task.get('cursor'),str) or not task['cursor'] or not attempt or
            (attempt['run_id'],attempt['task_id'])!=(run_id,task['task_id']) or
            attempt['request_category']!='search' or attempt['page_number']!=page_number or
            attempt['chain_generation']!=generation or attempt['cursor_hash']!=digest or
            attempt['outcome']!='failed' or attempt['error_kind']!='local_lock' or
            attempt['exception_class']!='StreamConsumed' or attempt['http_status']!=200 or
            attempt['http_attempt_count']!=1 or attempt['response_bytes']!=0 or
            attempt['committed_page_id'] is not None):
        return None
    if _recovery_page_was_consumed(conn,run_id,task['task_id'],generation,page_number,digest):
        return None
    latest=_latest_unreleased_search_attempt(conn,run_id,task['task_id'],generation,page_number)
    if latest!=attempt['attempt_id']:
        return None
    return dict(source_type='historical_stream_consumed',source_attempt_id=attempt['attempt_id'],
                source_error_id=error['error_id'],chain_generation=generation,page_number=page_number,
                cursor_hash=digest,attempt_number=attempt['attempt_number'])


def _recovery_approval_for_page(conn, task):
    page_number=task['page_count']+1
    for row in conn.execute('SELECT event_id,details_json FROM run_events WHERE run_id=? AND kind=? ORDER BY event_id DESC',
                             (task['run_id'],RUN_RECOVERY_EVENT)):
        try:
            details=json.loads(row['details_json'])
        except (TypeError,ValueError):
            continue
        if not isinstance(details,dict):
            continue
        target=details.get('target')
        if isinstance(target,dict) and (target.get('task_id'),target.get('page_number')) == (task['task_id'],page_number):
            return row,details
    return None


def _unresolved_recovery_source_for_page(conn, task):
    resolved=_resolved_error_evidence(conn,task['run_id'])
    for error in conn.execute('''SELECT e.error_id,e.task_id,e.kind,e.created_at,e.attempt_id,d.diagnostic_json
        FROM errors e LEFT JOIN error_details d USING(error_id)
        WHERE e.run_id=? AND e.task_id=? ORDER BY e.error_id DESC''',(task['run_id'],task['task_id'])):
        if error['error_id'] in resolved or error['kind'] not in ('malformed_or_unknown_response','local_lock'):
            continue
        try:
            diagnostic=json.loads(error['diagnostic_json']) if error['diagnostic_json'] else {}
        except (TypeError,ValueError):
            diagnostic={}
        if not isinstance(diagnostic,dict):
            diagnostic={}
        source=_recovery_attempt_for_error(conn,task['run_id'],task,error,diagnostic)
        if source and (source['chain_generation'],source['page_number'],source['cursor_hash']) == (
                task.get('chain_generation',0),task['page_count']+1,cursor_hash(task['cursor'])):
            return source
        if error['attempt_id']:
            attempt=conn.execute('SELECT run_id,task_id,chain_generation,page_number FROM request_attempts WHERE attempt_id=?',
                                 (error['attempt_id'],)).fetchone()
            if attempt and (attempt['run_id'],attempt['task_id'],attempt['chain_generation'],attempt['page_number']) == (
                    task['run_id'],task['task_id'],task.get('chain_generation',0),task['page_count']+1):
                return {'source_type':'evidence_mismatch'}
        elif _legacy_http200_for_error(task['run_id'],task,error,diagnostic):
            return {'source_type':'legacy_http200'}
    return None


def _legacy_http200_for_error(run_id, task, error, diagnostic):
    """Accept the older unlinked HTTP 200 error record under the same page identity."""
    if error['kind']!='malformed_or_unknown_response' or error['attempt_id'] is not None:
        return None
    if (diagnostic.get('stage')!='search' or diagnostic.get('http_status')!=200 or
            diagnostic.get('safe_error_kind') not in (None,'malformed_or_unknown_response') or
            diagnostic.get('request_category') not in (None,'search') or
            diagnostic.get('request_path') not in (None,'/xrpc/app.bsky.feed.searchPosts') or
            diagnostic.get('exception_chain') not in (None,[])):
        return None
    return dict(source_type='legacy_http200',source_attempt_id=None,source_error_id=error['error_id'],
                chain_generation=task.get('chain_generation',0),page_number=task['page_count']+1,
                cursor_hash=cursor_hash(task['cursor']),attempt_number=None)


def _historical_pause_before_http_for_error(conn, run_id, task, error, diagnostic, attempt):
    """Recognize one historical user pause recorded under an unknown-response error."""
    if (not isinstance(diagnostic,dict) or error['kind']!='malformed_or_unknown_response' or
            not error['attempt_id']):
        return None
    from .diagnostics import is_pause_before_http_diagnostic
    if (diagnostic.get('stage')!='search' or
            diagnostic.get('safe_error_kind')!='malformed_or_unknown_response' or
            diagnostic.get('exception_class')!='CollectorError' or
            not is_pause_before_http_diagnostic(diagnostic) or not _last_pause_gate_frame(diagnostic)):
        return None
    exception_chain=diagnostic.get('exception_chain')
    if exception_chain is not None and exception_chain!=['CollectorError']:
        return None
    for key in ('refresh_http_attempt_count','login_http_attempt_count'):
        value=diagnostic.get(key)
        if value is not None and (type(value) is not int or value!=0):
            return None
    if any(diagnostic.get(key) is not None for key in ('request_category','request_host','request_path')):
        return None
    page_number=task['page_count']+1
    generation=task.get('chain_generation',0)
    digest=cursor_hash(task['cursor'])
    if (not attempt or (attempt['run_id'],attempt['task_id'])!=(run_id,task['task_id']) or
            attempt['request_category']!='search' or attempt['page_number']!=page_number or
            attempt['chain_generation']!=generation or attempt['cursor_hash']!=digest or
            attempt['outcome']!='failed' or attempt['error_kind']!='paused_by_user' or
            attempt['exception_class']!='CollectorError' or attempt['http_status'] is not None or
            type(attempt['http_attempt_count']) is not int or attempt['http_attempt_count']!=0 or
            not (attempt['response_bytes'] is None or type(attempt['response_bytes']) is int and attempt['response_bytes']==0) or
            attempt['committed_page_id'] is not None):
        return None
    if conn.execute('''SELECT 1 FROM page_audit WHERE run_id=? AND task_id=?
        AND chain_generation=? AND page_number=? LIMIT 1''',
        (run_id,task['task_id'],generation,page_number)).fetchone():
        return None
    if _recovery_page_was_consumed(conn,run_id,task['task_id'],generation,page_number,digest):
        return None
    latest=_latest_unreleased_search_attempt(conn,run_id,task['task_id'],generation,page_number)
    if latest!=attempt['attempt_id']:
        return None
    return dict(source_type='historical_pause_before_http',source_attempt_id=attempt['attempt_id'],
                source_error_id=error['error_id'],chain_generation=generation,page_number=page_number,
                cursor_hash=digest,attempt_number=attempt['attempt_number'])


def _recovery_attempt_for_error(conn, run_id, task, error, diagnostic):
    """Match one latest, unobserved error to the exact uncommitted cursor."""
    if not isinstance(diagnostic,dict):
        return None
    if error['kind']=='local_lock':
        return _legacy_stream_consumed_for_error(conn,run_id,task,error,diagnostic)
    if error['kind']!='malformed_or_unknown_response':
        return None
    if not error['attempt_id']:
        return _legacy_http200_for_error(run_id,task,error,diagnostic)
    attempt=conn.execute('SELECT * FROM request_attempts WHERE attempt_id=?',(error['attempt_id'],)).fetchone()
    if not attempt or (attempt['run_id'],attempt['task_id'])!=(run_id,task['task_id']):
        return None
    if attempt['error_kind']=='paused_by_user':
        return _historical_pause_before_http_for_error(conn,run_id,task,error,diagnostic,attempt)
    page_number=task['page_count']+1
    if (attempt['request_category']!='search' or attempt['page_number']!=page_number or
            attempt['chain_generation']!=task['chain_generation'] or
            attempt['cursor_hash']!=cursor_hash(task['cursor']) or attempt['outcome']!='failed' or
            attempt['error_kind']!='malformed_or_unknown_response' or attempt['http_status'] is not None or
            attempt['http_attempt_count']!=0 or attempt['response_bytes']!=0 or
            attempt['exception_class']!='ValueError'):
        return None
    if _recovery_page_was_consumed(conn,run_id,task['task_id'],task['chain_generation'],page_number,cursor_hash(task['cursor'])):
        return None
    latest=_latest_unreleased_search_attempt(conn,run_id,task['task_id'],task['chain_generation'],page_number)
    if latest!=attempt['attempt_id']:
        return None
    if (diagnostic.get('stage')!='search' or diagnostic.get('safe_error_kind')!='malformed_or_unknown_response' or
            diagnostic.get('exception_class')!='ValueError' or diagnostic.get('http_status') is not None or
            diagnostic.get('http_attempt_count') not in (None,0) or diagnostic.get('response_bytes') not in (None,0) or
            diagnostic.get('exception_chain') not in (None,[],['ValueError']) or
            diagnostic.get('request_category') not in (None,'search') or
            diagnostic.get('request_path') not in (None,'/xrpc/app.bsky.feed.searchPosts')):
        return None
    return dict(source_type='unknown_zero_value_error',source_attempt_id=attempt['attempt_id'],source_error_id=error['error_id'],
                chain_generation=attempt['chain_generation'],page_number=attempt['page_number'],
                cursor_hash=attempt['cursor_hash'],attempt_number=attempt['attempt_number'])


def _separate_deferred_transport_error(conn, run_id, error):
    """Leave independently deferred windows pending for their own bounded tail review."""
    if error['kind'] not in ('timeout','network') or not error['attempt_id']:
        return False
    task=conn.execute("""SELECT t.* FROM tasks t JOIN request_attempts a USING(run_id,task_id)
        WHERE t.run_id=? AND t.task_id=? AND t.state='window_deferred'
        AND t.reason IN ('timeout','network') AND t.reason=(
            SELECT error_kind FROM request_attempts WHERE run_id=t.run_id AND task_id=t.task_id
            AND chain_generation=t.chain_generation AND page_number=t.page_count+1
            AND outcome='failed' ORDER BY attempt_number DESC LIMIT 1)
        AND a.attempt_id=? AND a.error_kind=? AND a.chain_generation=t.chain_generation
        AND a.page_number=t.page_count+1 AND a.committed_page_id IS NULL""",
        (run_id,error['task_id'],error['attempt_id'],error['kind'])).fetchone()
    from .worker import transient_tail_page_eligible
    return task is not None and transient_tail_page_eligible(conn,dict(task))


def inspect_run_recovery(store_or_connection, run_id, access_status=None):
    """Local-only preflight for retrying a task stopped by a verified saved-page error."""
    conn=getattr(store_or_connection,'conn',store_or_connection)
    run_row=conn.execute('SELECT * FROM runs WHERE run_id=?',(run_id,)).fetchone()
    if not run_row:
        raise ValueError('未知运行ID')
    run=dict(run_row)
    blockers=[]
    integrity=conn.execute('PRAGMA integrity_check').fetchone()[0]
    if integrity!='ok':
        blockers.append('sqlite_integrity_failure')
    if conn.execute('PRAGMA foreign_key_check').fetchone():
        blockers.append('sqlite_foreign_key_failure')
    blockers.extend(_run_frozen_plan_blockers(conn,run_id))
    blockers.extend(_page_source_blockers(conn,run_id))
    if access_status is None:
        blockers.append('global_access_status_not_checked')
    elif access_status.get('reason'):
        blockers.append('global_access_pause_active')
    if access_status is not None and access_status.get('session_lock_available') is False:
        blockers.append('session_lock_still_busy')
    resolved=_resolved_error_evidence(conn,run_id)
    errors=conn.execute('''SELECT e.error_id,e.task_id,e.kind,e.created_at,e.attempt_id,d.diagnostic_json
        FROM errors e LEFT JOIN error_details d USING(error_id) WHERE e.run_id=? ORDER BY e.error_id''',(run_id,)).fetchall()
    candidates=[]
    task_cache={}
    errors_by_task={}
    for error in errors:
        if error['task_id'] is None:
            blockers.append('run_level_error_present')
            continue
        errors_by_task.setdefault(error['task_id'],[]).append(error)
        if error['error_id'] in resolved:
            continue
        if (run['reason']=='recovery_approval_required' and
                _separate_deferred_transport_error(conn,run_id,error)):
            continue
        if error['kind'] in DEFERRED_ERROR_KINDS:
            continue
        if error['kind'] not in ('malformed_or_unknown_response','local_lock'):
            blockers.append('unresolved_error_requires_review')
            continue
        task_row=conn.execute('SELECT * FROM tasks WHERE task_id=? AND run_id=?',(error['task_id'],run_id)).fetchone()
        if not task_row:
            blockers.append('error_task_identity_missing')
            continue
        task=task_cache.setdefault(error['task_id'],dict(task_row))
        try:
            diagnostic=json.loads(error['diagnostic_json']) if error['diagnostic_json'] else {}
        except (TypeError,ValueError):
            diagnostic={}
        if not isinstance(diagnostic,dict):
            diagnostic={}
        source=_recovery_attempt_for_error(conn,run_id,task,error,diagnostic)
        if source and source.get('source_type')=='historical_pause_before_http':
            failed_source=(task['state']=='failed' and task['reason']=='recovery_approval_required')
        else:
            failed_source=(task['state']=='failed' and task['reason']==error['kind'])
        if not failed_source or source is None:
            blockers.append('unresolved_error_requires_review')
            continue
        candidates.append({'task':task,'error':error,'source':source})
    for task_row in conn.execute("SELECT task_id FROM tasks WHERE run_id=? AND state='failed' AND reason IN ('malformed_or_unknown_response','local_lock','recovery_approval_required')",(run_id,)):
        task_id=task_row['task_id']
        if not any(candidate['task']['task_id']==task_id for candidate in candidates):
            blockers.append('failed_unknown_task_attempt_not_verified')
    if len(candidates)>1:
        blockers.append('ambiguous_unknown_failure_candidates')
    target=None
    if len(candidates)==1:
        candidate=candidates[0]
        task,error,source=candidate['task'],candidate['error'],candidate['source']
        for other in errors_by_task.get(task['task_id'],[]):
            if other['error_id']==error['error_id'] or other['error_id'] in resolved:
                continue
            other_attempt=conn.execute('SELECT page_number,chain_generation FROM request_attempts WHERE attempt_id=?',(other['attempt_id'],)).fetchone() if other['attempt_id'] else None
            if other_attempt and (other_attempt['page_number'],other_attempt['chain_generation'])==(source['page_number'],source['chain_generation']):
                blockers.append('target_page_has_other_unresolved_error')
        blockers.extend(_plan_blockers(conn,task))
        if source.get('source_type')=='historical_pause_before_http' and (
                access_status is None or access_status.get('session_lock_available') is not True):
            blockers.append('session_lock_status_not_confirmed')
        pages=[dict(row) for row in conn.execute('SELECT page_number,input_cursor_hash,output_cursor_hash,anomaly FROM page_audit WHERE task_id=? AND chain_generation=? ORDER BY page_number',(task['task_id'],task['chain_generation']))]
        if len(pages)!=task['page_count'] or [p['page_number'] for p in pages]!=list(range(1,len(pages)+1)):
            blockers.append('task_page_count_or_sequence_mismatch')
        if pages and (pages[0]['input_cursor_hash'] is not None or any(a['output_cursor_hash'] is None or b['input_cursor_hash']!=a['output_cursor_hash'] for a,b in zip(pages,pages[1:]))):
            blockers.append('task_cursor_chain_mismatch')
        if pages and cursor_hash(task['cursor'])!=pages[-1]['output_cursor_hash']:
            blockers.append('task_saved_cursor_mismatch')
        if not pages:
            blockers.append('task_has_no_resumable_pages')
        elif task['cursor'] is None and pages[-1]['output_cursor_hash'] is not None:
            blockers.append('task_saved_cursor_missing')
        if any(page['anomaly'] for page in pages):
            blockers.append('task_page_has_blocking_anomaly')
        target={'task_id':task['task_id'],'page_count':task['page_count'],
                'next_page_number':task['page_count']+1,'page_number':source['page_number'],'cursor_present':task['cursor'] is not None,
                'cursor_hash':cursor_hash(task['cursor']),'state':task['state'],'reason':task['reason'],
                'chain_generation':source['chain_generation'],'source_attempt_id':source['source_attempt_id'],
                'source_error_id':source['source_error_id'],'source_type':source['source_type'],
                'expected_action':'continue_saved_cursor' if task['cursor'] is not None else 'finish_from_committed_pages_locally'}
    if not candidates:
        blockers.append('expected_one_recoverable_task')
    requests=conn.execute('SELECT search_requests FROM runs WHERE run_id=?',(run_id,)).fetchone()[0]
    metrics=conn.execute('SELECT logical_search_calls FROM request_metrics WHERE run_id=?',(run_id,)).fetchone()
    saved_pages=conn.execute('SELECT COUNT(*) FROM page_audit WHERE run_id=?',(run_id,)).fetchone()[0]
    if requests<saved_pages or metrics is None or metrics[0]!=requests:
        blockers.append('run_search_count_mismatch')
    failure_matches_target=(run['state']=='failed' and target is not None and (
        run['reason']=='malformed_or_unknown_response' and target.get('source_type') in ('legacy_http200','unknown_zero_value_error') or
        run['reason']=='recovery_approval_required' and target.get('source_type')=='historical_pause_before_http' or
        run['reason']=='local_lock' and target.get('source_type')=='historical_stream_consumed'))
    if not failure_matches_target:
        blockers.append('run_failure_not_local_search_response')
    digest=_run_recovery_evidence_digest(conn,run_id, bool(target and target['source_type']=='historical_pause_before_http'))
    return {'run_id':run_id,'eligible':not blockers,'blockers':sorted(set(blockers)),
            'target':target,'recovery_mode':'saved_page_retry',
            'deferred_task_count':sum(1 for row in conn.execute("SELECT state,reason FROM tasks WHERE run_id=?",(run_id,)) if row['state']=='failed' and row['reason'] in DEFERRED_ERROR_KINDS),
            'page_count':conn.execute('SELECT COUNT(*) FROM page_audit WHERE run_id=?',(run_id,)).fetchone()[0],
            'task_count':conn.execute('SELECT COUNT(*) FROM tasks WHERE run_id=?',(run_id,)).fetchone()[0],
            'evidence_digest':digest,'mode':'local_only_no_login_no_network'}


def approved_run_recovery(store_or_connection, run_id):
    """Return an approved task only while its persisted local evidence is unchanged."""
    conn=getattr(store_or_connection,'conn',store_or_connection)
    event=conn.execute('SELECT event_id,details_json FROM run_events WHERE run_id=? AND kind=? ORDER BY event_id DESC LIMIT 1',(run_id,RUN_RECOVERY_EVENT)).fetchone()
    if not event:
        return None
    try:
        approved=json.loads(event['details_json'])
    except (TypeError,ValueError):
        return None
    if not isinstance(approved,dict):
        return None
    target=approved.get('target')
    if not isinstance(target,dict) or type(target.get('task_id')) is not int:
        return None
    if _recovery_page_was_consumed(conn,run_id,target['task_id'],target.get('chain_generation'),
                                   target.get('page_number'),target.get('cursor_hash')):
        return None
    task=conn.execute('SELECT run_id,task_id,state,reason,page_count,cursor,chain_generation FROM tasks WHERE task_id=? AND run_id=?',(target['task_id'],run_id)).fetchone()
    if not task or task['state']!='partial' or task['reason'] not in (
            'resumed_after_recovery_preflight','paused_by_user','budget_exhausted'):
        return None
    if (task['page_count']!=target.get('page_count') or cursor_hash(task['cursor'])!=target.get('cursor_hash') or
            target.get('page_number')!=task['page_count']+1):
        return None
    # Only a still-usable permit needs the full raw-page evidence digest.
    if approved.get('evidence_digest')!=_run_recovery_evidence_digest(conn,run_id,target.get('source_type')=='historical_pause_before_http'):
        return None
    if target.get('source_type')=='legacy_http200':
        error=conn.execute('''SELECT e.error_id,e.task_id,e.kind,e.attempt_id,d.diagnostic_json
            FROM errors e LEFT JOIN error_details d USING(error_id)
            WHERE e.error_id=? AND e.run_id=? AND e.task_id=?''',
            (target.get('source_error_id'),run_id,target['task_id'])).fetchone()
        try:
            diagnostic=json.loads(error['diagnostic_json']) if error and error['diagnostic_json'] else {}
        except (TypeError,ValueError):
            diagnostic={}
        if not isinstance(diagnostic,dict):
            diagnostic={}
        legacy=_legacy_http200_for_error(run_id,dict(task),error,diagnostic) if error else None
        if (not legacy or target.get('source_attempt_id') is not None or
                (legacy['page_number'],legacy['chain_generation'],legacy['cursor_hash']) !=
                (target.get('page_number'),target.get('chain_generation'),target.get('cursor_hash'))):
            return None
    elif target.get('source_type')=='historical_stream_consumed':
        error=conn.execute('''SELECT e.error_id,e.task_id,e.kind,e.attempt_id,d.diagnostic_json
            FROM errors e LEFT JOIN error_details d USING(error_id)
            WHERE e.error_id=? AND e.run_id=? AND e.task_id=?''',
            (target.get('source_error_id'),run_id,target['task_id'])).fetchone()
        try:
            diagnostic=json.loads(error['diagnostic_json']) if error and error['diagnostic_json'] else {}
        except (TypeError,ValueError):
            diagnostic={}
        if not isinstance(diagnostic,dict):
            diagnostic={}
        source=_legacy_stream_consumed_for_error(conn,run_id,dict(task),error,diagnostic) if error else None
        if (not source or source['source_attempt_id']!=target.get('source_attempt_id') or
                (source['page_number'],source['chain_generation'],source['cursor_hash']) !=
                (target.get('page_number'),target.get('chain_generation'),target.get('cursor_hash'))):
            return None
    elif target.get('source_type')=='historical_pause_before_http':
        error=conn.execute('''SELECT e.error_id,e.task_id,e.kind,e.attempt_id,d.diagnostic_json
            FROM errors e LEFT JOIN error_details d USING(error_id)
            WHERE e.error_id=? AND e.run_id=? AND e.task_id=?''',
            (target.get('source_error_id'),run_id,target['task_id'])).fetchone()
        try:
            diagnostic=json.loads(error['diagnostic_json']) if error and error['diagnostic_json'] else {}
        except (TypeError,ValueError):
            diagnostic={}
        if not isinstance(diagnostic,dict):
            diagnostic={}
        source_attempt=conn.execute('SELECT * FROM request_attempts WHERE attempt_id=?',
                                    (target.get('source_attempt_id'),)).fetchone()
        source=_historical_pause_before_http_for_error(conn,run_id,dict(task),error,diagnostic,source_attempt) if error else None
        if (not source or error['attempt_id']!=target.get('source_attempt_id') or
                source['source_error_id']!=target.get('source_error_id') or
                (source['page_number'],source['chain_generation'],source['cursor_hash']) !=
                (target.get('page_number'),target.get('chain_generation'),target.get('cursor_hash'))):
            return None
    else:
        source=conn.execute('''SELECT a.run_id,a.task_id,a.page_number,a.chain_generation,a.cursor_hash,a.request_category,
            a.outcome,a.http_status,a.http_attempt_count,a.response_bytes,a.exception_class,e.error_id,e.kind
            FROM request_attempts a JOIN errors e ON e.attempt_id=a.attempt_id
            WHERE a.attempt_id=? AND e.error_id=? AND a.run_id=? AND a.task_id=?''',
            (target.get('source_attempt_id'),target.get('source_error_id'),run_id,target['task_id'])).fetchone()
        if not source or (source['page_number'],source['chain_generation'],source['cursor_hash'],source['request_category'],
                source['outcome'],source['http_status'],source['http_attempt_count'],source['response_bytes'],
                source['exception_class'],source['kind']) != (target.get('page_number'),target.get('chain_generation'),
                target.get('cursor_hash'),'search','failed',None,0,0,'ValueError','malformed_or_unknown_response'):
            return None
    if _run_frozen_plan_blockers(conn,run_id) or _page_source_blockers(conn,run_id):
        return None
    return target['task_id']


def recovery_ticket_for_attempt(conn, task, recovery_continuation=False):
    """Validate a permit or same-process retry immediately before persisting an attempt."""
    page_number=task['page_count']+1
    digest=cursor_hash(task['cursor'])
    consumed=_recovery_page_was_consumed(conn,task['run_id'],task['task_id'],task['chain_generation'],page_number,digest)
    if consumed:
        if recovery_continuation:
            return {'continuation':True,'target':{'task_id':task['task_id'],'chain_generation':task['chain_generation'],
                'page_number':page_number,'cursor_hash':digest}}
        raise RecoveryPermitError('recovery_attempt_already_consumed')
    if recovery_continuation:
        raise RecoveryPermitError('recovery_continuation_not_consumed')
    approval=_recovery_approval_for_page(conn,task)
    source=_unresolved_recovery_source_for_page(conn,task)
    if approval:
        row,details=approval
        target=details.get('target')
        if not isinstance(target,dict) or target.get('cursor_hash')!=digest or target.get('chain_generation')!=task.get('chain_generation',0):
            raise RecoveryPermitError('recovery_evidence_changed')
        if approved_run_recovery(conn,task['run_id'])!=task['task_id']:
            raise RecoveryPermitError('recovery_evidence_changed')
        return {'approval_event_id':row['event_id'],'target':target,'continuation':False}
    if source or task.get('reason')=='resumed_after_recovery_preflight':
        raise RecoveryPermitError('recovery_approval_required')
    return None


def _persist_resolved_error_dispositions(conn, run_id):
    existing=set()
    for row in conn.execute('SELECT details_json FROM run_events WHERE run_id=? AND kind=?',(run_id,RECOVERY_RESOLVED_EVENT)):
        try:
            value=json.loads(row['details_json']).get('error_id')
        except (TypeError,ValueError,AttributeError):
            continue
        if isinstance(value,int) and not isinstance(value,bool):
            existing.add(value)
    for error_id,details in _resolved_error_evidence(conn,run_id).items():
        if error_id in existing:
            continue
        conn.execute('INSERT INTO run_events(run_id,kind,created_at,details_json) VALUES(?,?,?,?)',
                     (run_id,RECOVERY_RESOLVED_EVENT,now(),json.dumps(details,sort_keys=True,separators=(',',':'))))


def prepare_run_recovery(store, run_id, confirmed=False, access_status=None):
    """Persist explicit authorization only after the same-run local evidence passes."""
    if confirmed is not True:
        raise ValueError('继续原运行需要明确确认')
    with store.transaction():
        _persist_resolved_error_dispositions(store.conn,run_id)
        result=inspect_run_recovery(store,run_id,access_status)
        if not result['eligible']:
            raise ValueError('原运行恢复预检不通过：'+','.join(result['blockers']))
        details=json.dumps(result,ensure_ascii=False,sort_keys=True)
        store.conn.execute('INSERT INTO run_events(run_id,kind,created_at,details_json) VALUES(?,?,?,?)',
                           (run_id,RUN_RECOVERY_EVENT,now(),details))
        task_id=result['target']['task_id']
        store.conn.execute("UPDATE tasks SET state='partial',reason='resumed_after_recovery_preflight' WHERE task_id=?",(task_id,))
        store.conn.execute("UPDATE runs SET state='paused_manual',reason='recovery_preflight_approved' WHERE run_id=?",(run_id,))
        store._refresh_task_quality(task_id)
    return dict(result,approved=True)
