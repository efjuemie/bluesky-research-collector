"""Bounded sequential task pagination; no network occurs during import."""
import hashlib
import json
import re
import time
from datetime import datetime
from importlib.metadata import PackageNotFoundError, version
from uuid import uuid4
from datetime import timezone as utc_timezone

from .api import CollectorError, error_kind, retry_deadline
from .diagnostics import exception_details, safe_diagnostic, is_pause_before_http_diagnostic
from .parser import URI, normalize_post, parse_time
from .storage import (cursor_hash, now, public_post, is_zero_http_user_pause,
                      real_search_attempt_count, active_transient_tail_reviews,
                      transient_tail_review_was_released)
from .parser import json_value

TERMINAL = {'complete_reported','empty_reported','exhausted_unverified','incomplete'}
PARSE_RETRY_FAILURES = {'malformed_response','malformed_posts','malformed_hits_total',
                       'sdk_validation_error','response_decode_error'}
TRANSIENT_TAIL_FAILURES = {'timeout','network','temporary_server','server_retry_wait'}
TRANSIENT_TAIL_REVIEW_LIMIT_PER_RUN = 20
TRANSIENT_TAIL_ATTEMPTS = 3
DEFAULT_RUN_POLICY = {
    'schema': 2,
    'max_search_attempts': 3,
    'max_parse_retries': 1,
    'automatic_temporary_wait_recovery': False,
    'max_temporary_wait_attempts': 3,
    'global_hourly_wait_limit': 5,
    'structure_failure_streak_limit': 3,
    'unresolved_window_streak_limit': 5,
}


def normalize_run_policy(value):
    """Load the independent run policy; legacy defaults never enable auto-wait."""
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except (TypeError, ValueError):
            value = {}
    policy = dict(DEFAULT_RUN_POLICY)
    if not isinstance(value, dict) or value.get('schema') != DEFAULT_RUN_POLICY['schema']:
        return policy
    for key in ('max_search_attempts','max_parse_retries','max_temporary_wait_attempts',
                'global_hourly_wait_limit','structure_failure_streak_limit',
                'unresolved_window_streak_limit'):
        item = value.get(key)
        if type(item) is int and 0 <= item <= 100:
            policy[key] = item
    policy['max_search_attempts'] = max(1, policy['max_search_attempts'])
    policy['structure_failure_streak_limit'] = max(1, policy['structure_failure_streak_limit'])
    policy['unresolved_window_streak_limit'] = max(1, policy['unresolved_window_streak_limit'])
    policy['automatic_temporary_wait_recovery'] = value.get('automatic_temporary_wait_recovery') is True
    return policy


def transient_tail_page_eligible(conn, task):
    """A transient tail may reuse only a page whose three saved attempts were transient."""
    page_number = task['page_count'] + 1
    saved = conn.execute('''SELECT * FROM request_attempts
        WHERE run_id=? AND task_id=? AND chain_generation=? AND page_number=? ORDER BY attempt_number''',
        (task['run_id'], task['task_id'], task.get('chain_generation', 0), page_number)).fetchall()
    rows = [row for row in saved if not is_zero_http_user_pause(conn,row)]
    return (bool(saved) and
            [row['attempt_number'] for row in saved] == list(range(1,len(saved)+1)) and
            len(rows) == TRANSIENT_TAIL_ATTEMPTS and
            all(row['cursor_hash'] == cursor_hash(task.get('cursor')) and row['request_category'] == 'search'
                for row in rows) and
            all(row['error_kind'] in TRANSIENT_TAIL_FAILURES and
                row['outcome'] == 'retry_wait' for row in rows[:-1]) and
            rows[-1]['error_kind'] in TRANSIENT_TAIL_FAILURES and rows[-1]['outcome'] == 'failed')


def _has_current_circuit_continuation(conn, run_id):
    if not conn.execute("SELECT 1 FROM runs WHERE run_id=? AND state='running'", (run_id,)).fetchone():
        return False
    resumed = conn.execute('''SELECT event_id,details_json FROM run_events
        WHERE run_id=? AND kind IN ('circuit_breaker_resumed','unresolved_windows_resumed') ORDER BY event_id DESC LIMIT 1''',
        (run_id,)).fetchone()
    started = conn.execute('''SELECT details_json FROM run_events
        WHERE run_id=? AND kind='circuit_breaker_resume_started' ORDER BY event_id DESC LIMIT 1''',
        (run_id,)).fetchone()
    if not resumed or not started:
        return False
    try:
        authorization = json.loads(resumed['details_json'] or '{}')
        consumed = json.loads(started['details_json'] or '{}')
    except (TypeError, ValueError):
        return False
    return (authorization.get('authorization') == 'explicit' and
            authorization.get('previous_state') == 'finished_with_unresolved_windows' and
            consumed.get('resume_event_id') == resumed['event_id'])


def _version(name):
    try:
        return version(name)
    except PackageNotFoundError:
        return None


def _attempt_diagnostic(api, exc=None):
    diagnostic = getattr(exc, 'diagnostic', None) if exc is not None else getattr(api, 'last_search_diagnostic', None)
    diagnostic = diagnostic if isinstance(diagnostic, dict) else {}
    guard = getattr(api, 'guard', None)
    fields = {
        'http_status': diagnostic.get('http_status'),
        'exception_class': diagnostic.get('exception_class') or (type(exc).__name__ if exc is not None else None),
        'error_kind': error_kind(exc) if exc is not None else diagnostic.get('safe_error_kind'),
        'sdk_version': diagnostic.get('sdk_version') or _version('atproto'),
        'pydantic_version': diagnostic.get('pydantic_version') or _version('pydantic'),
        'field_path': diagnostic.get('field_path'),
        'error_type': diagnostic.get('error_type'),
        'content_type_class': diagnostic.get('content_type_class'),
        'response_bytes': diagnostic.get('response_bytes'),
        'http_attempt_count': diagnostic.get('http_attempt_count'),
        'retry_allowed': diagnostic.get('retry_allowed') is True,
        'disposition': diagnostic.get('disposition'),
    }
    if guard is not None:
        if fields['http_status'] is None:
            fields['http_status'] = getattr(guard, 'last_status', None)
        if fields['content_type_class'] is None:
            fields['content_type_class'] = getattr(guard, 'last_content_type_class', None)
        if fields['response_bytes'] is None:
            fields['response_bytes'] = getattr(guard, 'last_response_bytes', None)
        if fields['http_attempt_count'] is None:
            fields['http_attempt_count'] = getattr(guard, 'search_http_attempt_count', None)
    return {key:value for key,value in fields.items() if value is not None}


def _exception_diagnostic(api, exc, kind):
    base=getattr(exc,'diagnostic',None)
    base=base if isinstance(base,dict) else {}
    guard=getattr(api,'guard',None)
    request=base.get('request')
    if not isinstance(request,dict):
        request=getattr(guard,'last_request',None)
    status=base.get('http_status')
    if status is None and guard is not None:
        status=getattr(guard,'last_status',None)
    http_attempt_count=base.get('http_attempt_count')
    if http_attempt_count is None and guard is not None:
        http_attempt_count=getattr(guard,'search_http_attempt_count',None)
    response_bytes=base.get('response_bytes')
    if response_bytes is None and guard is not None:
        response_bytes=getattr(guard,'last_response_bytes',None)
    content_type=base.get('content_type_class')
    if content_type is None and guard is not None:
        content_type=getattr(guard,'last_content_type_class',None)
    operation_counts=getattr(guard,'operation_http_counts',{})
    details=exception_details(exc)
    return safe_diagnostic(kind,base.get('stage') or 'search',status,base.get('official_error_code'),request,
        base.get('wait_until_epoch'),content_type_class=content_type,response_bytes=response_bytes,
        http_attempt_count=http_attempt_count,phase=base.get('phase') or getattr(guard,'phase',None),
        search_http_attempt_count=base.get('search_http_attempt_count',operation_counts.get('search')),
        refresh_http_attempt_count=base.get('refresh_http_attempt_count',operation_counts.get('refresh')),
        login_http_attempt_count=base.get('login_http_attempt_count',operation_counts.get('login')),
        exception_class=base.get('exception_class') or details.get('exception_class'),
        sdk_version=base.get('sdk_version') or details.get('sdk_version'),
        pydantic_version=base.get('pydantic_version') or details.get('pydantic_version'),
        field_path=base.get('field_path') or details.get('field_path'),
        error_type=base.get('error_type') or details.get('error_type'),
        exception_chain=base.get('exception_chain') or details.get('exception_chain'),
        frames=base.get('frames') or details.get('frames'))


def _post_digest(raw):
    return hashlib.sha256(json_value(public_post(raw)).encode()).hexdigest()


def declared_time_key(value):
    """Exact ordering for declared timestamps, independent of datetime precision.

    UTC whole seconds handle equivalent offsets; canonical fractional digits keep
    every input digit. Removing trailing zeroes makes .1 and .100 equivalent.
    """
    utc_second=parse_time(value).replace(microsecond=0)
    fraction=re.search(r'[T ]\d{2}:\d{2}:\d{2}[.,](\d+)',value)
    return utc_second, fraction.group(1).rstrip('0') if fraction else ''


def collect_task(store, api, task_id, study_start, study_end, timezone='America/New_York', max_search_requests=None, max_unique_posts=None, max_runtime_minutes=None, should_stop=lambda:False, page_size=100, sleep=time.sleep, max_pages=None, on_page=lambda:None, gate_should_stop=None, policy=None, recovery_continuation=None, allow_transient_tail=False):
    if not 1 <= page_size <= 100:
        raise ValueError('page_size 必须在1–100')
    for budget in (max_search_requests,max_unique_posts,max_runtime_minutes):
        if budget is not None and budget <= 0:
            raise ValueError('预算须为正数或null')
    if max_unique_posts is not None:
        if store.merge_mode == 'deferred':
            raise ValueError('启用独立有效数量预算时须使用实时归并')
        store.drain_pending()
        store.enable_valid_count_cache(store.task(task_id)['run_id'])
    task = store.task(task_id)
    if task['state'] in TERMINAL:
        return task
    from .recovery import approved_run_recovery
    recovery_target=(task.get('reason')=='resumed_after_recovery_preflight' or
                     approved_run_recovery(store,task['run_id'])==task_id)
    recovery_identity=(task.get('chain_generation',0),task['page_count']+1,cursor_hash(task['cursor'])) if recovery_target else None
    recovery_attempt_started=False
    if (isinstance(recovery_continuation,(tuple,list)) and len(recovery_continuation)==3 and
            tuple(recovery_continuation)==(task.get('chain_generation',0),task['page_count']+1,cursor_hash(task['cursor']))):
        recovery_target=True
        recovery_identity=tuple(recovery_continuation)
        recovery_attempt_started=True
    # A process can die after page commit but before the summary state update.
    # The committed final cursor/anomaly is authoritative; never search again.
    last = store.conn.execute('SELECT * FROM page_audit WHERE task_id=? ORDER BY page_id DESC LIMIT 1',(task_id,)).fetchone()
    approved_legacy=False
    if last and last['anomaly'] in ('nonmonotonic_declared_time','nonmonotonic_declared_time_across_pages'):
        from .recovery import declared_time_review_approved
        approved_legacy=declared_time_review_approved(store,task_id,last['page_id'])
    if last and last['anomaly'] and not approved_legacy:
        store.set_state(task_id,'incomplete',last['anomaly'])
        return store.task(task_id)
    if last and last['output_cursor_hash'] is None:
        finish_task(store, task_id)
        return store.task(task_id)
    run_id = task['run_id']
    if policy is None:
        policy_row=store.conn.execute('SELECT policy_json FROM run_control WHERE run_id=?',(run_id,)).fetchone()
        policy=normalize_run_policy(policy_row[0] if policy_row else None)
    else:
        policy=normalize_run_policy(policy)
    transient_tail_identity=None
    if allow_transient_tail:
        tail_reviews=active_transient_tail_reviews(store.conn,run_id)
        tail_event_count=len(tail_reviews)
        tail_used=any(review.get('task_id')==task_id for review in tail_reviews)
        policy_attempt_limit=policy['max_search_attempts']
        released_pause=(task['state']=='partial' and task['reason']=='paused_by_user' and
            transient_tail_review_was_released(store.conn,run_id,task_id,task.get('chain_generation',0),
                task['page_count']+1,cursor_hash(task['cursor'])))
        if (max_pages != 1 or task['state'] != 'window_deferred' and not released_pause or
                policy_attempt_limit not in (3,4) or
                task['reason'] not in TRANSIENT_TAIL_FAILURES | {'search_attempt_limit_requires_review'} and not released_pause or
                not _has_current_circuit_continuation(store.conn,run_id) or
                not transient_tail_page_eligible(store.conn,task) or tail_used or
                tail_event_count >= TRANSIENT_TAIL_REVIEW_LIMIT_PER_RUN):
            return store.task(task_id)
        transient_tail_identity=(task.get('chain_generation',0),task['page_count']+1,cursor_hash(task['cursor']))
        policy=dict(policy,max_search_attempts=max(policy['max_search_attempts'],TRANSIENT_TAIL_ATTEMPTS+1))
    guard = getattr(api,'guard',None)
    if guard:
        guard.should_stop = gate_should_stop or should_stop
    seen_cursors = {r[0] for r in store.conn.execute('SELECT output_cursor_hash FROM page_audit WHERE task_id=? AND output_cursor_hash IS NOT NULL',(task_id,))}
    seen_pages = {r[0] for r in store.conn.execute('SELECT fingerprint FROM page_audit WHERE task_id=?',(task_id,))}
    previous = store.conn.execute('SELECT b.last_created_at FROM page_time_bounds b JOIN page_audit a USING(page_id) WHERE a.task_id=? AND b.last_created_at IS NOT NULL ORDER BY page_id DESC LIMIT 1',(task_id,)).fetchone()
    previous_last_time = previous[0] if previous else None
    stagnant = 0
    for prior_page in store.conn.execute('SELECT task_new FROM page_audit WHERE task_id=? ORDER BY page_id DESC',(task_id,)):
        if prior_page[0] != 0:
            break
        stagnant += 1
        if stagnant >= 2:
            break
    if stagnant >= 2 and task['cursor']:
        store.set_state(task_id,'incomplete','no_task_new_uris')
        return store.task(task_id)
    committed = 0
    while True:
        task = store.task(task_id)
        parse_retries=store.conn.execute('''SELECT COUNT(*) FROM request_attempts
            WHERE run_id=? AND task_id=? AND chain_generation=? AND page_number=?
            AND disposition='parse_retry_scheduled' AND error_kind IN ('malformed_response','malformed_posts',
                'malformed_hits_total','sdk_validation_error','response_decode_error')''',
            (run_id,task_id,task.get('chain_generation',0),task['page_count']+1)).fetchone()[0]
        run = dict(store.conn.execute('SELECT * FROM runs WHERE run_id=?',(run_id,)).fetchone())
        age = (datetime.now(utc_timezone.utc) - parse_time(run['started_at'])).total_seconds()
        exhausted = (max_search_requests is not None and run['search_requests'] >= max_search_requests) or (max_unique_posts is not None and store.valid_count(run_id) >= max_unique_posts) or (max_runtime_minutes is not None and age >= 60*max_runtime_minutes)
        if should_stop() or exhausted:
            if transient_tail_identity and not committed:
                break  # No attempt was reserved. Keep the deferred page eligible.
            store.set_state(task_id,'partial','budget_exhausted' if exhausted else 'paused_by_user')
            break
        params = dict(q=task['q'],since=task['since'],until=task['until'],sort='latest',limit=page_size)
        if task['cursor']:
            params['cursor'] = task['cursor']
        if task['lang']:
            params['lang'] = task['lang']
        prior_attempts=real_search_attempt_count(store.conn,run_id,task_id,
            task.get('chain_generation',0),task['page_count']+1)
        if prior_attempts >= policy['max_search_attempts']:
            store.set_state(task_id,'failed','search_attempt_limit_requires_review')
            break
        attempt_id=uuid4().hex
        current_recovery_identity=(task.get('chain_generation',0),task['page_count']+1,cursor_hash(task['cursor']))
        same_recovery_page=recovery_target and current_recovery_identity==recovery_identity
        from .recovery import RecoveryPermitError
        try:
            if transient_tail_identity == current_recovery_identity and prior_attempts == TRANSIENT_TAIL_ATTEMPTS:
                with store.transaction():
                    active_tail_reviews=active_transient_tail_reviews(store.conn,run_id)
                    if (not _has_current_circuit_continuation(store.conn,run_id) or
                            not transient_tail_page_eligible(store.conn,task) or
                            any(review.get('task_id')==task_id for review in active_tail_reviews) or
                            len(active_tail_reviews) >= TRANSIENT_TAIL_REVIEW_LIMIT_PER_RUN):
                        return store.task(task_id)
                    details=dict(task_id=task_id,reason=task['reason'],
                                 chain_generation=task.get('chain_generation',0),page_number=task['page_count']+1,
                                 cursor_hash=cursor_hash(task['cursor']),prior_attempt_count=prior_attempts)
                    details['attempt_id']=attempt_id
                    store.conn.execute('INSERT INTO run_events(run_id,kind,created_at,details_json) VALUES(?,?,?,?)',
                                       (run_id,'transient_tail_review_started',now(),json.dumps(details,sort_keys=True)))
                    attempt=store.begin_attempt(task_id,attempt_id,
                                                recovery_continuation=same_recovery_page and recovery_attempt_started,
                                                real_prior_attempts=prior_attempts)
            else:
                attempt=store.begin_attempt(task_id,attempt_id,
                                            recovery_continuation=same_recovery_page and recovery_attempt_started,
                                            real_prior_attempts=prior_attempts)
        except RecoveryPermitError as exc:
            store.set_state(task_id,'failed',exc.safe_reason)
            break
        if same_recovery_page:
            recovery_attempt_started=True
        real_attempt_number=prior_attempts+1
        store.set_state(task_id,'running','resumed_after_recovery_preflight' if same_recovery_page else None)
        started = time.monotonic()
        try:
            response = api.search(params)
        except Exception as exc:
            kind = error_kind(exc)
            diagnostic=_attempt_diagnostic(api,exc)
            attempt_fields=dict(diagnostic)
            attempt_fields.pop('error_kind',None)
            attempt_fields.pop('disposition',None)
            attempt_fields['retry_count']=prior_attempts
            attempt_fields['retry_allowed']=diagnostic.get('retry_allowed') is True
            if kind == 'paused_by_user':
                pause_diagnostic=_exception_diagnostic(api,exc,kind)
                zero_http_pause=is_pause_before_http_diagnostic(pause_diagnostic)
                with store.transaction():
                    if zero_http_pause:
                        store.pause_attempt_before_http(attempt_id,error_kind=kind,
                            disposition='paused_by_user',**attempt_fields)
                    else:
                        store.update_attempt(attempt_id,'paused',error_kind=kind,
                                             disposition='paused_by_user',**attempt_fields)
                    if same_recovery_page and zero_http_pause:
                        from .recovery import release_recovery_attempt
                        release_recovery_attempt(store.conn,attempt_id,pause_diagnostic)
                    if transient_tail_identity==current_recovery_identity and zero_http_pause:
                        details=json.dumps(dict(attempt_id=attempt_id,diagnostic=pause_diagnostic),sort_keys=True)
                        store.conn.execute('INSERT INTO run_events(run_id,kind,created_at,details_json) VALUES(?,?,?,?)',
                            (run_id,'transient_tail_review_released',now(),details))
                    store.conn.execute("UPDATE tasks SET state='partial',reason='paused_by_user' WHERE task_id=?",(task_id,))
                    store._refresh_task_quality(task_id)
                break
            parse_retry=(kind in PARSE_RETRY_FAILURES and diagnostic.get('http_status')==200 and
                         parse_retries<policy['max_parse_retries'] and
                         real_attempt_number<policy['max_search_attempts'])
            if parse_retry:
                attempt_fields['retry_allowed']=True
                store.update_attempt(attempt_id,'failed',error_kind=kind,
                                     disposition='parse_retry_scheduled',**attempt_fields)
                store.record_error(run_id,task_id,kind,_exception_diagnostic(api,exc,kind),attempt_id=attempt_id)
                with store.conn:
                    store.conn.execute('UPDATE request_metrics SET application_parse_failures=COALESCE(application_parse_failures,0)+1 WHERE run_id=?',(run_id,))
                parse_retries+=1
                continue
            wait_id=None
            transient_retry=False
            wait=0
            deadline=diagnostic.get('wait_until_epoch')
            if deadline is None and guard:
                deadline=guard.state.get('until') or retry_deadline(guard.last_headers)
            temporary_wait=(kind=='rate_limited_429' or
                             kind in ('server_retry_wait','temporary_server') and deadline is not None)
            if temporary_wait:
                automatic=policy.get('automatic_temporary_wait_recovery') is True
                wait_id=store.begin_access_wait(run_id,kind,deadline,automatic and deadline is not None,task_id,attempt_id,real_attempt_number)
                attempt_fields['next_retry_at']=datetime.fromtimestamp(deadline,utc_timezone.utc).isoformat() if isinstance(deadline,(int,float)) and not isinstance(deadline,bool) else None
                attempt_fields['disposition']='retry_wait' if automatic and deadline is not None else 'manual_review'
                attempt_fields['retry_allowed']=automatic and deadline is not None
                store.update_attempt(attempt_id,'retry_wait' if automatic and deadline is not None else 'paused',error_kind=kind,**attempt_fields)
                if kind=='rate_limited_429':
                    with store.conn:
                        store.conn.execute('UPDATE request_metrics SET rate_limit_events=COALESCE(rate_limit_events,0)+1 WHERE run_id=?',(run_id,))
            else:
                transient_retry=kind in ('timeout','network','server_retry_wait','temporary_server') and real_attempt_number<policy['max_search_attempts']
                if transient_retry:
                    retry_deadline_epoch=retry_deadline(guard.last_headers) if guard else None
                    wait=max(2**min(real_attempt_number,6),(retry_deadline_epoch-time.time()) if retry_deadline_epoch else 0)
                    attempt_fields['next_retry_at']=datetime.fromtimestamp(time.time()+wait,utc_timezone.utc).isoformat()
                    attempt_fields['retry_allowed']=True
                    attempt_fields['disposition']='retry_scheduled'
                store.update_attempt(attempt_id,'retry_wait' if transient_retry else 'failed',error_kind=kind,
                                     disposition=attempt_fields.pop('disposition',None) or ('global_pause' if kind=='malformed_or_unknown_response' else 'window_deferred'),
                                     **attempt_fields)
            store.record_error(run_id,task_id,kind,_exception_diagnostic(api,exc,kind),attempt_id=attempt_id)
            if transient_retry:
                # Polling makes a pause responsive during backoff.
                for _ in range(int(wait*10)+1):
                    if should_stop():
                        break
                    sleep(0.1)
                if should_stop():
                    store.set_state(task_id,'partial','paused_by_user')
                    break
                continue
            state = 'paused_access' if wait_id is not None or kind in ('access_denied_403','rate_limited_429','authentication_401','access_challenge') else 'partial' if kind == 'paused_by_user' else 'failed'
            store.set_state(task_id,state,kind)
            break
        if not isinstance(response,dict) or not isinstance(response.get('posts'),list) or (response.get('cursor') is not None and not isinstance(response['cursor'],str)):
            kind='malformed_response'
            diagnostic=safe_diagnostic(kind,'search',getattr(guard,'last_status',None),request=getattr(guard,'last_request',None))
            fields=_attempt_diagnostic(api)
            fields.pop('error_kind',None)
            fields['retry_count']=prior_attempts
            parse_retry=parse_retries<policy['max_parse_retries'] and real_attempt_number<policy['max_search_attempts']
            fields['retry_allowed']=parse_retry
            store.update_attempt(attempt_id,'failed',error_kind=kind,
                                 disposition='parse_retry_scheduled' if parse_retry else 'window_deferred',
                                 **fields)
            store.record_error(run_id,task_id,kind,diagnostic,attempt_id=attempt_id)
            if parse_retry:
                parse_retries+=1
                continue
            store.set_state(task_id,'failed','malformed_response')
            break
        posts, cursor = response['posts'], response.get('cursor') or None
        hits = response.get('hitsTotal')
        if hits is not None and (not isinstance(hits,int) or isinstance(hits,bool) or hits < 0):
            kind='malformed_hits_total'
            diagnostic=safe_diagnostic(kind,'search',getattr(guard,'last_status',None),request=getattr(guard,'last_request',None),field_path='hitsTotal',error_type='int_type')
            fields=_attempt_diagnostic(api)
            fields.pop('error_kind',None)
            fields['retry_count']=prior_attempts
            parse_retry=parse_retries<policy['max_parse_retries'] and real_attempt_number<policy['max_search_attempts']
            fields['retry_allowed']=parse_retry
            store.update_attempt(attempt_id,'failed',error_kind=kind,
                                 disposition='parse_retry_scheduled' if parse_retry else 'window_deferred',
                                 **fields)
            store.record_error(run_id,task_id,kind,diagnostic,attempt_id=attempt_id)
            if parse_retry:
                parse_retries+=1
                continue
            store.set_state(task_id,'failed','malformed_hits_total')
            break
        fallback=getattr(api,'last_search_diagnostic',None)
        fields=_attempt_diagnostic(api)
        fields.pop('error_kind',None)
        fields.pop('disposition',None)
        fields['retry_count']=prior_attempts
        fallback_kind=fallback.get('safe_error_kind') if isinstance(fallback,dict) else None
        fallback_disposition=fallback.get('disposition') if isinstance(fallback,dict) else None
        if fallback_kind in ('sdk_validation_error','response_decode_error'):
            metric='sdk_validation_failures' if fallback_kind=='sdk_validation_error' else 'response_decode_failures'
            with store.conn:
                store.conn.execute('UPDATE request_metrics SET '+metric+'=COALESCE('+metric+',0)+1 WHERE run_id=?',(run_id,))
        store.update_attempt(attempt_id,'response_received',error_kind=fallback_kind,
                             disposition=fallback_disposition,**fields)
        fingerprint = hashlib.sha256('\n'.join(p.get('uri') if isinstance(p,dict) and isinstance(p.get('uri'),str) and p.get('uri') else 'missing:'+json_value(public_post(p)) for p in posts).encode()).hexdigest()
        anomaly = None
        if cursor and cursor_hash(cursor) in seen_cursors:
            anomaly = 'repeated_cursor'
        elif fingerprint in seen_pages:
            anomaly = 'repeated_page'
        elif not posts and cursor:
            anomaly = 'empty_page_with_cursor'
        records=[]
        warnings={}
        def warn(kind, index=None, pair=None, previous_page=None):
            item=warnings.setdefault(kind,dict(kind=kind,count=0,details={'record_indexes':[]}))
            item['count']+=1
            if index is not None:
                item['details']['record_indexes'].append(index)
            if pair is not None:
                item['details'].setdefault('pairs',[]).append(pair)
            if previous_page is not None:
                item['details']['previous_page_id']=previous_page
        valid_times=[]
        quarantine=[]
        for index, raw in enumerate(posts):
            uri=raw.get('uri') if isinstance(raw,dict) else None
            if not isinstance(uri,str) or not URI.fullmatch(uri):
                normalized=dict(post_uri=None,author_did=None,created_at_raw=None,created_at_utc=None,
                                text=None,valid=0,text_valid=0,time_quality='invalid_uri')
                quarantine.append(dict(record_index=index,reason_kind='malformed_post' if not isinstance(raw,dict) else 'invalid_post_uri',
                                       field_path='post.uri',record_sha256=_post_digest(raw)))
                warn('quarantined_record',index)
                records.append(normalized)
                continue
            try:
                normalized=normalize_post(raw,study_start,study_end,timezone)
            except (ValueError,TypeError,AttributeError):
                # A valid URI keeps this post identity; missing optional fields become unknown.
                normalized=dict(post_uri=uri,author_did=None,created_at_raw=None,created_at_utc=None,
                                text=None,valid=0,text_valid=0,time_quality='malformed_optional_fields')
                warn('malformed_optional_fields',index)
            if normalized.get('time_quality')!='ok' and 'malformed_optional_fields' not in normalized.get('time_quality',''):
                warn('malformed_optional_fields',index)
            stamp=normalized.get('created_at_utc')
            if stamp:
                normalized['query_time_quality']='inside_query' if parse_time(task['since'])<=parse_time(stamp)<parse_time(task['until']) else 'outside_query'
                if normalized['query_time_quality']=='outside_query':
                    warn('outside_query',index)
                valid_times.append((index,stamp))
            else:
                normalized['query_time_quality']='unknown'
            for flag in normalized.get('time_quality','ok').split(','):
                if flag != 'ok' and flag != 'malformed_optional_fields':
                    warn(flag,index)
            for flag in normalized.get('quality_warnings',[]):
                if flag != 'invalid_indexed_at':
                    warn(flag,index)
            indexed=raw.get('indexedAt') if isinstance(raw,dict) else None
            try:
                parse_time(indexed)
            except (ValueError,TypeError):
                warn('missing_indexed_at' if indexed is None else 'invalid_indexed_at',index)
            records.append(normalized)
        for previous,current in zip(valid_times,valid_times[1:]):
            if declared_time_key(previous[1])<declared_time_key(current[1]):
                warn('nonmonotonic_declared_time',pair=[previous[0],current[0]])
        if previous_last_time and valid_times and declared_time_key(previous_last_time)<declared_time_key(valid_times[0][1]):
            prior=store.conn.execute('SELECT a.page_id FROM page_audit a JOIN page_time_bounds b USING(page_id) WHERE a.task_id=? AND b.last_created_at IS NOT NULL ORDER BY a.page_id DESC LIMIT 1',(task_id,)).fetchone()
            warn('nonmonotonic_declared_time_across_pages',index=valid_times[0][0],previous_page=prior[0] if prior else None)
        if stagnant and cursor:
            meaningful_uris={record['post_uri'] for record in records if isinstance(record.get('post_uri'),str) and record['post_uri']}
            if not meaningful_uris-store.known_task_uris(task_id,meaningful_uris):
                anomaly=anomaly or 'no_task_new_uris'
        if isinstance(fallback,dict) and fallback.get('disposition')=='fallback_recovered':
            warn('sdk_fallback_recovered')
        task_new,_=store.record_page(task_id,records,cursor,hits,fingerprint,time.monotonic()-started,anomaly,
                                     raw_posts=posts,warnings=list(warnings.values()),attempt_id=attempt_id,quarantine=quarantine)
        stagnant=stagnant+1 if task_new==0 else 0
        committed += 1
        on_page()
        if valid_times:
            previous_last_time = valid_times[-1][1]
        if anomaly or (stagnant >= 2 and cursor):
            store.set_state(task_id,'incomplete',anomaly or 'no_task_new_uris')
            break
        if not cursor:
            finish_task(store, task_id)
            break
        if max_pages is not None and committed >= max_pages:
            store.set_state(task_id,'partial','probe_ready')
            break
        seen_pages.add(fingerprint)
        seen_cursors.add(cursor_hash(cursor))
    result=store.task(task_id)
    if result['state']=='paused_access' and recovery_target and recovery_attempt_started and recovery_identity is not None:
        result['_recovery_continuation']={'identity':recovery_identity,'attempt_id':attempt_id}
    return result


def finish_task(store, task_id):
    count = store.task_hit_count(task_id)
    totals = [r[0] for r in store.conn.execute('SELECT hits_total FROM page_audit WHERE task_id=? ORDER BY page_id',(task_id,))]
    if all(v == 0 for v in totals) and count == 0:
        state,reason = 'empty_reported',None
    elif any(v is None for v in totals):
        state,reason = 'exhausted_unverified','hits_total_missing'
    elif len(set(totals)) > 1:
        state,reason = 'exhausted_unverified','hits_total_changed'
    elif count != totals[-1]:
        state,reason = 'incomplete','reported_count_discrepancy'
    else:
        state,reason = 'complete_reported',None
    store.set_state(task_id,state,reason)
