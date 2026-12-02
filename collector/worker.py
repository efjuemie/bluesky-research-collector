"""Bounded sequential task pagination; no network occurs during import."""
import hashlib
import re
import time
from datetime import datetime, timezone as utc_timezone

from .api import error_kind, retry_deadline
from .parser import normalize_post, parse_time
from .storage import cursor_hash, public_post
from .parser import json_value

TERMINAL = {'complete_reported','empty_reported','exhausted_unverified','incomplete'}


def declared_time_key(value):
    """Exact ordering for declared timestamps, independent of datetime precision.

    UTC whole seconds handle equivalent offsets; canonical fractional digits keep
    every input digit. Removing trailing zeroes makes .1 and .100 equivalent.
    """
    utc_second=parse_time(value).replace(microsecond=0)
    fraction=re.search(r'[T ]\d{2}:\d{2}:\d{2}[.,](\d+)',value)
    return utc_second, fraction.group(1).rstrip('0') if fraction else ''


def collect_task(store, api, task_id, study_start, study_end, timezone='America/New_York', max_search_requests=None, max_unique_posts=None, max_runtime_minutes=None, should_stop=lambda:False, page_size=100, sleep=time.sleep, max_pages=None, on_page=lambda:None, gate_should_stop=None):
    if not 1 <= page_size <= 100:
        raise ValueError('page_size 必须在1–100')
    for budget in (max_search_requests,max_unique_posts,max_runtime_minutes):
        if budget is not None and budget <= 0:
            raise ValueError('预算须为正数或null')
    task = store.task(task_id)
    if task['state'] in TERMINAL:
        return task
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
    retry = 0
    committed = 0
    while True:
        task = store.task(task_id)
        run = dict(store.conn.execute('SELECT * FROM runs WHERE run_id=?',(run_id,)).fetchone())
        age = (datetime.now(utc_timezone.utc) - parse_time(run['started_at'])).total_seconds()
        exhausted = (max_search_requests is not None and run['search_requests'] >= max_search_requests) or (max_unique_posts is not None and store.valid_count(run_id) >= max_unique_posts) or (max_runtime_minutes is not None and age >= 60*max_runtime_minutes)
        if should_stop() or exhausted:
            store.set_state(task_id,'partial','budget_exhausted' if exhausted else 'paused_by_user')
            break
        params = dict(q=task['q'],since=task['since'],until=task['until'],sort='latest',limit=page_size)
        if task['cursor']:
            params['cursor'] = task['cursor']
        if task['lang']:
            params['lang'] = task['lang']
        store.set_state(task_id,'running')
        with store.conn:
            store.conn.execute('UPDATE runs SET search_requests=search_requests+1 WHERE run_id=?',(run_id,))
            category = 'probe_search_calls' if task['page_count'] == 0 else 'pagination_search_calls'
            store.conn.execute('UPDATE request_metrics SET logical_search_calls=logical_search_calls+1,' + category + '=' + category + '+1 WHERE run_id=?',(run_id,))
        started = time.monotonic()
        try:
            response = api.search(params)
        except Exception as exc:
            kind = error_kind(exc)
            store.record_error(run_id,task_id,kind,getattr(exc,'diagnostic',None))
            if kind in ('timeout','network','temporary_server') and retry < 2:
                retry += 1
                # Polling makes a pause responsive during backoff.
                deadline = retry_deadline(guard.last_headers) if guard else None
                wait = max(2**retry, (deadline-time.time()) if deadline else 0)
                for _ in range(int(wait*10)+1):
                    if should_stop():
                        break
                    sleep(0.1)
                continue
            state = 'paused_access' if kind in ('access_denied_403','rate_limited_429','authentication_401','access_challenge','server_retry_wait') else 'partial' if kind == 'paused_by_user' else 'failed'
            store.set_state(task_id,state,kind)
            break
        retry = 0
        if not isinstance(response,dict) or not isinstance(response.get('posts'),list) or (response.get('cursor') is not None and not isinstance(response['cursor'],str)):
            store.set_state(task_id,'failed','malformed_response')
            break
        posts, cursor = response['posts'], response.get('cursor') or None
        hits = response.get('hitsTotal')
        if hits is not None and (not isinstance(hits,int) or isinstance(hits,bool) or hits < 0):
            store.set_state(task_id,'failed','malformed_hits_total')
            break
        fingerprint = hashlib.sha256('\n'.join(p.get('uri') if isinstance(p,dict) and isinstance(p.get('uri'),str) and p.get('uri') else 'missing:'+json_value(public_post(p)) for p in posts).encode()).hexdigest()
        anomaly = None
        if any(not isinstance(p,dict) for p in posts):
            anomaly='malformed_posts'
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
        for index, raw in enumerate(posts):
            try:
                normalized=normalize_post(raw,study_start,study_end,timezone)
            except (ValueError,TypeError,AttributeError):
                normalized=dict(post_uri=None,author_did=None,created_at_raw=None,created_at_utc=None,
                                text=None,valid=0,text_valid=0,time_quality='malformed_optional_fields')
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
        meaningful_uris={record['post_uri'] for record in records if isinstance(record.get('post_uri'),str) and record['post_uri']}
        has_task_new=any(not store.conn.execute('SELECT 1 FROM post_hits WHERE task_id=? AND post_uri=?',(task_id,uri)).fetchone() for uri in meaningful_uris)
        stagnant=stagnant+1 if not has_task_new else 0
        if stagnant>=2 and cursor:
            anomaly=anomaly or 'no_task_new_uris'
        task_new,_=store.record_page(task_id,records,cursor,hits,fingerprint,time.monotonic()-started,anomaly,
                                     raw_posts=posts,warnings=list(warnings.values()))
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
    return store.task(task_id)


def finish_task(store, task_id):
    count = store.conn.execute('SELECT count(*) FROM post_hits WHERE task_id=?',(task_id,)).fetchone()[0]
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
