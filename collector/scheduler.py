"""Single-worker durable coordination; callers own login and explicit authorization."""
import json
import sqlite3
import time

from .parser import parse_time
from .planner import normalize_config, preview_plan, split_window, positive, research_phase
from .storage import (cursor_hash, now, merge_status, real_search_attempt_count,
                      active_transient_tail_reviews, transient_tail_attempt_released,
                      transient_tail_review_was_released)
from .worker import (DEFAULT_RUN_POLICY, TRANSIENT_TAIL_FAILURES,
                     TRANSIENT_TAIL_REVIEW_LIMIT_PER_RUN, collect_task,
                     normalize_run_policy, transient_tail_page_eligible)

VERIFIED = {'complete_reported', 'empty_reported'}
LOCAL_FAILURES = {'invalid_cursor','invalid_parameters_400','malformed_response','malformed_posts',
                  'malformed_hits_total','malformed_post','sdk_validation_error','response_decode_error',
                  'search_attempt_limit_requires_review','timeout','network','temporary_server','server_retry_wait'}
STRUCTURE_FAILURES = {'malformed_response','malformed_posts','malformed_hits_total','malformed_post',
                      'sdk_validation_error','response_decode_error'}
TAIL_REVIEW_FAILURES = STRUCTURE_FAILURES | {'timeout','network','temporary_server','server_retry_wait'}
CIRCUIT_BREAKER_REASONS = {'consecutive_structure_failures','consecutive_local_window_failures'}
UNRESOLVED_RESUME_EVENTS = {'circuit_breaker_resumed','unresolved_windows_resumed'}
NORMAL_DENSITY_REASONS = {None,'probe_ready','interrupted',
                         'max_search_requests','max_runtime_minutes','max_unique_posts',
                         'saturation_pending','resumed_after_access_review','resumed_declared_time_review'}
DEFAULT_POLICY = DEFAULT_RUN_POLICY


def _canonical_wait_reason(reason):
    return 'temporary_server' if reason in ('temporary_server', 'server_retry_wait') else reason


def initialize_run(store, config):
    plan = preview_plan(config)
    with store.transaction():
        run_id = store.create_run(dict(plan['config'], study_start=plan['study_start'], study_end=plan['study_end']))
        store.seed_plan(run_id, plan)
        store.conn.execute('UPDATE run_control SET policy_json=? WHERE run_id=?',(json.dumps(DEFAULT_POLICY,sort_keys=True),run_id))
        store.conn.execute("UPDATE runs SET state='pending' WHERE run_id=?", (run_id,))
    return run_id


def extend_budget(store, run_id, **totals):
    """Explicit additional authorization only; never change the frozen research plan."""
    allowed = {'max_search_requests', 'max_unique_posts', 'max_runtime_minutes'}
    if not totals or not set(totals) <= allowed:
        raise ValueError('仅允许显式更新三个运行总预算')
    row = store.conn.execute('SELECT * FROM run_control WHERE run_id=?', (run_id,)).fetchone()
    if not row:
        raise ValueError('未知正式运行')
    config = json.loads(row['config_json'])
    previous = {key: config[key] for key in totals}
    for key, value in totals.items():
        if value is not None:
            positive(value, key, key != 'max_runtime_minutes')
            if config[key] is not None and value < config[key]:
                raise ValueError('扩大授权不能减小已有总预算')
        config[key] = value
    with store.conn:
        store.conn.execute('UPDATE run_control SET config_json=? WHERE run_id=?', (json.dumps(config,ensure_ascii=False), run_id))
        store.conn.execute('INSERT INTO run_events(run_id,kind,created_at,details_json) VALUES(?,?,?,?)',
                           (run_id,'explicit_budget_authorization',now(),json.dumps({'previous':previous,'new':totals})))
    return config


def _leaves(conn, run_id):
    return [dict(row) for row in conn.execute('''SELECT t.*,p.parent_task_id,p.local_date,p.depth,p.initial_minutes
        FROM tasks t JOIN task_plans p USING(task_id)
        JOIN daily_plans d ON d.run_id=t.run_id AND d.keyword_id=t.keyword_id AND d.local_date=p.local_date
        WHERE t.run_id=? AND NOT EXISTS(SELECT 1 FROM task_plans child WHERE child.parent_task_id=t.task_id)
        ORDER BY d.root_task_id,t.since,t.task_id''', (run_id,))]


def _covered_seconds(tasks, predicate, start, end):
    low, high = parse_time(start), parse_time(end)
    intervals = []
    for task in tasks:
        if not predicate(task):
            continue
        first, last = max(low, parse_time(task['since'])), min(high, parse_time(task['until']))
        if first < last:
            intervals.append((first, last))
    intervals.sort()
    merged = []
    for first, last in intervals:
        if merged and first <= merged[-1][1]:
            merged[-1] = (merged[-1][0], max(merged[-1][1], last))
        else:
            merged.append((first, last))
    return sum((last-first).total_seconds() for first, last in merged)


def _failure_streaks(conn, run_id):
    local=structure=0
    structure_open=True
    seen_tasks=set()
    for row in conn.execute('SELECT event_id,kind,details_json FROM run_events WHERE run_id=? ORDER BY event_id DESC',(run_id,)):
        if row['kind'] in ('window_processed',*UNRESOLVED_RESUME_EVENTS):
            break
        if row['kind']!='window_deferred':
            continue
        details=json.loads(row['details_json'] or '{}')
        task_id=details.get('task_id')
        if not isinstance(task_id,int) or isinstance(task_id,bool):
            task_id=('event',row['event_id'])
        if task_id in seen_tasks:
            continue
        seen_tasks.add(task_id)
        local+=1
        if structure_open and details.get('category')=='structure':
            structure+=1
        else:
            structure_open=False
    return local,structure


def _circuit_resume_eligibility(conn, run_id, leaves=None):
    run=conn.execute('SELECT state FROM runs WHERE run_id=?',(run_id,)).fetchone()
    if not run:
        raise ValueError('未知运行ID')
    leaves=_leaves(conn,run_id) if leaves is None else leaves
    control=conn.execute('SELECT policy_json FROM run_control WHERE run_id=?',(run_id,)).fetchone()
    policy=normalize_run_policy(control['policy_json'] if control else None)
    reviewed=set()
    for row in conn.execute("SELECT details_json FROM run_events WHERE run_id=? AND kind='deferred_tail_review_started'",(run_id,)):
        try:
            task_id=json.loads(row['details_json'] or '{}').get('task_id')
        except (TypeError,ValueError):
            task_id=None
        if isinstance(task_id,int) and not isinstance(task_id,bool):
            reviewed.add(task_id)
    active_tail_reviews=active_transient_tail_reviews(conn,run_id)
    transient_reviewed=set()
    transient_review_count=len(active_tail_reviews)
    for details in active_tail_reviews:
        task_id=details.get('task_id')
        if isinstance(task_id,int) and not isinstance(task_id,bool):
            transient_reviewed.add(task_id)
    structural_candidates=[]
    transient_candidates=[]
    for task in leaves:
        if task['state']!='window_deferred':
            continue
        attempts=real_search_attempt_count(conn,run_id,task['task_id'],
            task.get('chain_generation',0),task['page_count']+1)
        if task['reason'] in STRUCTURE_FAILURES:
            if task['task_id'] not in reviewed and attempts < policy['max_search_attempts']:
                structural_candidates.append(task['task_id'])
        elif task['reason'] in TRANSIENT_TAIL_FAILURES | {'search_attempt_limit_requires_review'}:
            if (policy['max_search_attempts'] in (3,4) and task['task_id'] not in transient_reviewed and
                    transient_tail_page_eligible(conn,task)):
                transient_candidates.append(task['task_id'])
    transient_remaining=max(0,TRANSIENT_TAIL_REVIEW_LIMIT_PER_RUN-transient_review_count)
    transient_eligible=min(len(transient_candidates),transient_remaining)
    tail_windows=len(structural_candidates)+transient_eligible
    pending=sum(task['state']=='pending' for task in leaves)
    partial=sum(task['state']=='partial' for task in leaves)
    blockers=[]
    if run['state']!='finished_with_unresolved_windows':
        blockers.append('run_state_not_finished_with_unresolved_windows')
    if not (pending or partial or tail_windows):
        blockers.append('no_resumable_windows')
    return {'eligible':not blockers,'pending_windows':pending,'partial_windows':partial,
            'tail_review_windows':tail_windows,'transient_tail_windows':transient_eligible,
            'transient_tail_run_remaining':transient_remaining,
            'transient_tail_review_limit_per_run':TRANSIENT_TAIL_REVIEW_LIMIT_PER_RUN,
            'blockers':blockers}


def circuit_resume_eligibility(store_or_connection, run_id):
    """Shared local gate for resuming an unresolved run; it never examines page payloads."""
    conn=getattr(store_or_connection, 'conn', store_or_connection)
    return _circuit_resume_eligibility(conn,run_id)


def snapshot(store_or_connection, run_id, exact=True):
    conn = getattr(store_or_connection, 'conn', store_or_connection)
    run = conn.execute('SELECT * FROM runs WHERE run_id=?', (run_id,)).fetchone()
    if not run:
        raise ValueError('未知运行ID')
    run = dict(run)
    control = conn.execute('SELECT * FROM run_control WHERE run_id=?', (run_id,)).fetchone()
    config = json.loads(control['config_json']) if control else {}
    def verified_task(task):
        hits = task['hits_first']
        ceiling = config.get('validated_max_hits') or config.get('candidate_max_hits', 9999)
        return task['coverage_quality'] in ('report_matched','empty_reported') and (hits is None or hits <= ceiling and hits < config.get('reported_saturation_threshold',10000))
    def exhausted_task(task):
        return task['execution_state'] == 'cursor_exhausted'
    leaves = _leaves(conn, run_id)
    days, total, verified = [], 0, 0
    states = {}
    grouped = {}
    for task in leaves:
        states[task['state']] = states.get(task['state'], 0) + 1
        grouped.setdefault((task['keyword_id'],task['local_date']), []).append(task)
    for row in conn.execute('SELECT * FROM daily_plans WHERE run_id=? ORDER BY local_date,keyword_id', (run_id,)):
        day = dict(row)
        tasks = grouped.get((day['keyword_id'], day['local_date']), [])
        duration = (parse_time(day['until']) - parse_time(day['since'])).total_seconds()
        contiguous = bool(tasks) and tasks[0]['since'] == day['since'] and tasks[-1]['until'] == day['until'] and all(a['until'] == b['since'] for a,b in zip(tasks,tasks[1:]))
        execution_seconds = _covered_seconds(tasks, exhausted_task, day['since'], day['until'])
        seconds = _covered_seconds(tasks, verified_task, day['since'], day['until'])
        status = 'reported_verified' if contiguous and seconds == duration else 'coverage_unknown'
        days.append(dict(day, total_seconds=duration, execution_seconds=execution_seconds,
                         execution_fraction=execution_seconds/duration if duration else 0,
                         verified_seconds=seconds, plan_contiguous=contiguous,
                         status=status, research_phase=research_phase(config,day['local_date']) if config else None))
        total += duration
        verified += seconds
    execution = sum(day['execution_seconds'] for day in days)
    merge=merge_status(conn,run_id,lightweight=not exact)
    counts={'returned':merge['returned']}
    if not exact or merge['pending_pages']:
        for key in ('unique_posts','valid_posts','text_valid_posts','authors','associations','duplicate_fraction'):
            counts[key]=None
    else:
        counts.update(dict(conn.execute('''SELECT COUNT(*) unique_posts,COALESCE(SUM(q.valid),0) valid_posts,
            COALESCE(SUM(q.text_valid),0) text_valid_posts FROM post_run_quality q WHERE q.run_id=?''', (run_id,)).fetchone()))
        counts['authors']=(conn.execute('''SELECT COUNT(DISTINCT p.author_did) FROM posts p
            JOIN post_run_quality q USING(post_uri) WHERE q.run_id=?''',(run_id,)).fetchone()[0]
            if not merge['project_pending_pages'] else None)
        counts['associations'] = conn.execute('SELECT COUNT(*) FROM (SELECT DISTINCT h.post_uri,t.keyword_id FROM post_hits h JOIN tasks t USING(task_id) WHERE h.run_id=?)', (run_id,)).fetchone()[0]
        counts['duplicate_fraction'] = (counts['returned']-counts['unique_posts'])/counts['returned'] if counts['returned'] else None
    if not exact or merge['project_pending_pages']:
        counts['project_unique_posts']=None
    else:
        counts['project_unique_posts'] = conn.execute('SELECT COUNT(*) FROM posts').fetchone()[0]
    metrics = conn.execute('SELECT * FROM request_metrics WHERE run_id=?', (run_id,)).fetchone()
    current = next((dict(t) for t in leaves if t['state'] in ('running','partial','paused_budget','paused_manual','window_deferred')), None)
    if current is not None:
        from .storage import cursor_hash
        cursor=current.pop('cursor',None)
        current['cursor_present']=cursor is not None
        current['cursor_hash']=cursor_hash(cursor)
    resume_eligibility=_circuit_resume_eligibility(conn,run_id,leaves)
    local_streak,structure_streak=_failure_streaks(conn,run_id)
    transient_tail_used=len(active_transient_tail_reviews(conn,run_id))
    last_resume=conn.execute("SELECT event_id,kind,created_at,details_json FROM run_events WHERE run_id=? AND kind IN ('circuit_breaker_resumed','unresolved_windows_resumed') ORDER BY event_id DESC LIMIT 1",(run_id,)).fetchone()
    last_resume_details={}
    if last_resume:
        try:
            last_resume_details=json.loads(last_resume['details_json'] or '{}')
        except (TypeError,ValueError):
            pass
    circuit_diagnostic={
        'tripped':run['state']=='finished_with_unresolved_windows' and run['reason'] in CIRCUIT_BREAKER_REASONS,
        'reason':run['reason'] if run['reason'] in CIRCUIT_BREAKER_REASONS else None,
        'local_failure_streak':local_streak,
        'structure_failure_streak':structure_streak,
        'transient_tail_reviews_used':transient_tail_used,
        'transient_tail_review_limit_per_run':TRANSIENT_TAIL_REVIEW_LIMIT_PER_RUN,
        'transient_tail_run_remaining':resume_eligibility['transient_tail_run_remaining'],
        'last_resume_event':({'kind':last_resume['kind'],'created_at':last_resume['created_at'],
                              'previous_reason':last_resume_details.get('previous_reason')} if last_resume else None),
    }
    active_wait=conn.execute('''SELECT wait_id,reason,deadline_utc,attempt_number,status
        FROM access_waits WHERE run_id=? AND status='waiting' ORDER BY wait_id DESC LIMIT 1''',(run_id,)).fetchone()
    diagnostic = None
    if (run['state'] in ('failed','paused_access') or
            run['state']=='finished_with_unresolved_windows' and run['reason'] in CIRCUIT_BREAKER_REASONS):
        diagnostic = conn.execute('SELECT d.diagnostic_json FROM error_details d JOIN errors e USING(error_id) WHERE e.run_id=? ORDER BY error_id DESC LIMIT 1',(run_id,)).fetchone()
    page_total = conn.execute('SELECT COUNT(*) FROM page_audit WHERE run_id=?',(run_id,)).fetchone()[0]
    warnings = {'evidence':'legacy_unknown' if page_total else 'not_observed','known_pages':0,
                'unknown_pages':page_total,'known_event_counts':None}
    warning_tables = {row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table' AND name IN ('page_captures','page_warnings')")}
    if len(warning_tables) == 2:
        scanned = conn.execute('SELECT COUNT(*) FROM page_captures c JOIN page_audit a USING(page_id) WHERE a.run_id=? AND c.warning_scan_version>=1',(run_id,)).fetchone()[0]
        events = {row['kind']:row['events'] for row in conn.execute('SELECT w.kind,SUM(w.count) events FROM page_warnings w JOIN page_captures c USING(page_id) JOIN page_audit a USING(page_id) WHERE a.run_id=? AND c.warning_scan_version>=1 GROUP BY w.kind',(run_id,))}
        warnings.update(known_pages=scanned,unknown_pages=page_total-scanned,
                        known_event_counts=events if scanned else None,
                        evidence='complete_scan' if scanned == page_total and page_total else 'partial_scan' if scanned else warnings['evidence'])
    return {'run_id': run_id, 'state': run['state'], 'reason': run['reason'], 'started_at': run['started_at'],
            'merge':merge,
            'counts': counts, 'metrics': dict(metrics) if metrics else {}, 'active_seconds': control['active_seconds'] if control else 0,
            'daily_coverage': days, 'total_seconds': total, 'execution_seconds': execution,
            'execution_fraction': execution/total if total else 0,
            'verified_seconds': verified, 'strict_verified_seconds': verified,
            'verified_fraction': verified/total if total else 0,
            'strict_verified_fraction': verified/total if total else 0,
            'task_states': states, 'current_task': current,
            'circuit_resume':resume_eligibility,'circuit_breaker':circuit_diagnostic,
            'current_wait': dict(active_wait) if active_wait else None,
            'run_policy': normalize_run_policy(control['policy_json']) if control else dict(DEFAULT_POLICY),
            'coverage_definition': '执行进度按叶窗口游标耗尽时长；严格核验按API报告匹配时长；均不是平台全量召回率',
            'diagnostic': json.loads(diagnostic[0]) if diagnostic else None,
            'time_warnings': warnings,
            'validated_max_hits': json.loads(control['config_json']).get('validated_max_hits') if control else None}


def run_collection(store, api, run_id, should_stop=lambda:False, on_update=None,
                   clock=time.monotonic, sleep=time.sleep, wall=time.time, return_snapshot=True):
    control = store.conn.execute('SELECT * FROM run_control WHERE run_id=?', (run_id,)).fetchone()
    if not control:
        raise ValueError('该运行无正式计划；不能把预实验静默转换为正式项目')
    config = normalize_config(json.loads(control['config_json']))
    if store.merge_mode not in ('realtime','deferred') or store.merge_trigger not in ('manual','paused','idle'):
        raise ValueError('未知归并设置')
    if store.merge_mode=='deferred' and config['max_unique_posts'] is not None:
        raise ValueError('启用独立有效数量预算时须使用实时归并')
    initial_run=store.conn.execute('SELECT state,reason FROM runs WHERE run_id=?',(run_id,)).fetchone()
    initial_state=initial_run['state'] if initial_run else None
    initial_reason=initial_run['reason'] if initial_run else None
    resumed_event_id=None
    explicit_transient_tail_round=False
    resumable_states=('finished_with_unresolved_windows','paused_manual','paused_budget','paused_access','stopped','running')
    retrying_authentication=initial_state=='failed' and initial_reason=='authentication_401'
    if initial_state in resumable_states or retrying_authentication:
        row=store.conn.execute("SELECT event_id,details_json FROM run_events WHERE run_id=? AND kind IN ('circuit_breaker_resumed','unresolved_windows_resumed') ORDER BY event_id DESC LIMIT 1",(run_id,)).fetchone()
        if initial_state=='finished_with_unresolved_windows' and not row:
            return snapshot(store,run_id) if return_snapshot else None
        if row:
            try:
                details=json.loads(row['details_json'] or '{}')
            except (TypeError,ValueError):
                details={}
            consumed=store.conn.execute("SELECT details_json FROM run_events WHERE run_id=? AND kind='circuit_breaker_resume_started' ORDER BY event_id DESC LIMIT 1",(run_id,)).fetchone()
            try:
                consumed_id=json.loads(consumed['details_json'] or '{}').get('resume_event_id') if consumed else None
            except (TypeError,ValueError):
                consumed_id=None
            explicit_authorization=(details.get('authorization')=='explicit' and
                                    details.get('previous_state')=='finished_with_unresolved_windows')
            if initial_state=='finished_with_unresolved_windows':
                if explicit_authorization and consumed_id!=row['event_id']:
                    resumed_event_id=row['event_id']
                    explicit_transient_tail_round=True
                else:
                    return snapshot(store,run_id) if return_snapshot else None
            elif explicit_authorization:
                if consumed_id==row['event_id']:
                    explicit_transient_tail_round=True
                else:
                    resumed_event_id=row['event_id']
                    explicit_transient_tail_round=True
    if store.merge_mode=='realtime':
        while not should_stop() and store.materialize_pending(5):
            pass
    if config['max_unique_posts'] is not None:
        store.enable_valid_count_cache(run_id)
    plan = preview_plan(config)
    policy=normalize_run_policy(control['policy_json'])
    from .recovery import _recovery_page_was_consumed, approved_run_recovery
    recovery_task_id=approved_run_recovery(store,run_id)
    recovery_continuation_identity=None
    tail_reviewed=set()
    for row in store.conn.execute("SELECT details_json FROM run_events WHERE run_id=? AND kind='deferred_tail_review_started'",(run_id,)):
        try:
            task_id=json.loads(row['details_json'] or '{}').get('task_id')
        except (TypeError,ValueError):
            task_id=None
        if isinstance(task_id,int) and not isinstance(task_id,bool):
            tail_reviewed.add(str(task_id))
    transient_tail_reviewed=set()
    for details in active_transient_tail_reviews(store.conn,run_id):
        task_id=details.get('task_id')
        if isinstance(task_id,int) and not isinstance(task_id,bool):
            transient_tail_reviewed.add(task_id)
    started, base_active = clock(), control['active_seconds']
    prior_counters = dict(http=0,login=0,refresh=0,failed=0)
    last_emitted = [None]
    last_merge = [clock()]
    guard = getattr(api, 'guard', None)
    def dense(task):
        hits = task['hits_first']
        return hits is not None and (hits > (config['validated_max_hits'] or config['candidate_max_hits']) or hits >= config['reported_saturation_threshold'])
    def strict_verified(task):
        return task['coverage_quality'] in ('report_matched','empty_reported') and not dense(task)
    def needs_work(task):
        if task['state'] == 'window_deferred' or task['state'] == 'failed' and task['reason'] in LOCAL_FAILURES:
            return False
        if task['state'] in ('incomplete','exhausted_unverified'):
            if task.get('execution_state')=='cursor_exhausted' or task['reason']=='reported_count_discrepancy':
                return False
            return dense(task) and task['reason'] in NORMAL_DENSITY_REASONS
        return task['state'] not in VERIFIED or dense(task)
    def budget_reason(include_search=True):
        row = store.conn.execute('SELECT search_requests FROM runs WHERE run_id=?', (run_id,)).fetchone()
        if include_search and config['max_search_requests'] is not None and row[0] >= config['max_search_requests']:
            return 'max_search_requests'
        if config['max_unique_posts'] is not None and store.valid_count(run_id) >= config['max_unique_posts']:
            return 'max_unique_posts'
        if config['max_runtime_minutes'] is not None and base_active+clock()-started >= config['max_runtime_minutes']*60:
            return 'max_runtime_minutes'
        return None
    def stopped():
        return store.last_materialization_error is not None or should_stop() or budget_reason() is not None
    def gate_stopped():
        return store.last_materialization_error is not None or should_stop() or budget_reason(include_search=False) is not None
    def checkpoint(force=False):
        counters = getattr(guard, 'counters', {})
        with store.conn:
            store.conn.execute('UPDATE run_control SET active_seconds=?,last_active_at=? WHERE run_id=?', (base_active+clock()-started, now(), run_id))
            for category, field in [('http','http_calls'),('login','login_calls'),('refresh','refresh_calls'),('failed','failed_calls')]:
                value = counters.get(category, 0)
                increment = max(0, value-prior_counters[category])
                store.conn.execute('UPDATE request_metrics SET '+field+'='+field+'+? WHERE run_id=?', (increment,run_id))
                prior_counters[category] = value
        if store.merge_mode=='deferred' and store.merge_trigger=='idle' and not store.last_materialization_error and clock()-last_merge[0]>=30:
            try:
                store.materialize_pending(1)
            except (sqlite3.Error,OSError) as exc:
                store.last_materialization_error=type(exc).__name__
            last_merge[0]=clock()
        if on_update is not None and (force or last_emitted[0] is None or clock()-last_emitted[0] >= 2):
            on_update(snapshot(store, run_id))
            last_emitted[0] = clock()
    def event(kind, task_id, reason=None, category=None):
        details={'task_id':task_id}
        if reason is not None:
            details['reason']=reason
        if category is not None:
            details['category']=category
        if kind=='window_processed':
            previous=store.conn.execute('SELECT kind,details_json FROM run_events WHERE run_id=? ORDER BY event_id DESC LIMIT 1',(run_id,)).fetchone()
            if previous and previous['kind']=='window_processed':
                try:
                    if json.loads(previous['details_json'] or '{}').get('task_id')==task_id:
                        return
                except (TypeError,ValueError):
                    pass
        with store.conn:
            store.conn.execute('INSERT INTO run_events(run_id,kind,created_at,details_json) VALUES(?,?,?,?)',
                               (run_id,kind,now(),json.dumps(details,sort_keys=True)))
    def transient_tail_outcome(task_id, generation, page_number):
        row=store.conn.execute("""SELECT details_json FROM run_events WHERE run_id=?
            AND kind='transient_tail_review_started' AND json_valid(details_json)
            AND json_extract(details_json,'$.task_id')=?
            AND json_extract(details_json,'$.chain_generation')=?
            AND json_extract(details_json,'$.page_number')=? ORDER BY event_id DESC LIMIT 1""",
            (run_id,task_id,generation,page_number)).fetchone()
        if not row:
            return 'not_started'
        try:
            attempt_id=json.loads(row['details_json'] or '{}').get('attempt_id')
        except (TypeError,ValueError):
            attempt_id=None
        if isinstance(attempt_id,str) and transient_tail_attempt_released(store.conn,run_id,attempt_id):
            return 'not_sent'
        return 'attempted'
    def failure_streaks():
        return _failure_streaks(store.conn,run_id)
    def page_attempt_count(task):
        return real_search_attempt_count(store.conn,run_id,task['task_id'],
            task.get('chain_generation',0),task['page_count']+1)
    def tail_budget_skipped(task, reason):
        store.set_state(task['task_id'],'window_deferred',reason)
        event('deferred_tail_review_skipped_budget',task['task_id'],reason,'budget')
        checkpoint()
    def defer_local(task_id, reason):
        category='structure' if reason in STRUCTURE_FAILURES else 'local'
        store.set_state(task_id,'window_deferred',reason)
        event('window_deferred',task_id,reason,category)
        local,structure=failure_streaks()
        if structure>=policy['structure_failure_streak_limit']:
            return 'consecutive_structure_failures'
        if local>=policy['unresolved_window_streak_limit']:
            return 'consecutive_local_window_failures'
        return None
    def finish(state, reason=None):
        if store.last_materialization_error:
            state,reason='paused_manual','materialization_failed'
        with store.conn:
            store.conn.execute('UPDATE runs SET state=?,reason=? WHERE run_id=?', (state,reason,run_id))
        checkpoint(force=True)
        if store.merge_mode=='deferred' and store.merge_trigger=='paused' and not store.last_materialization_error:
            try:
                store.materialize_pending(5)
            except (sqlite3.Error,OSError) as exc:
                store.last_materialization_error=type(exc).__name__
        return snapshot(store, run_id) if return_snapshot else None
    def cancel_waits():
        for row in store.conn.execute("SELECT wait_id FROM access_waits WHERE run_id=? AND status='waiting'",(run_id,)).fetchall():
            store.finish_access_wait(row['wait_id'],'cancelled','paused_manual')
    def wait_for_temporary(wait, authorized, user_paused=False):
        if not wait or not guard or not hasattr(guard,'recover_temporary_wait') or not authorized:
            return 'paused_access'
        wait_started=clock()
        while True:
            if user_paused or should_stop():
                if wait['status']=='waiting':
                    store.finish_access_wait(wait['wait_id'],'cancelled','paused_manual')
                elapsed=max(0,int(clock()-wait_started))
                with store.conn:
                    store.conn.execute('UPDATE request_metrics SET waiting_seconds=COALESCE(waiting_seconds,0)+? WHERE run_id=?',(elapsed,run_id))
                return 'paused_budget' if budget_reason() else 'paused_manual'
            recovered=guard.recover_temporary_wait(
                store,wait['wait_id'],authorized=True,user_paused=False,
                max_attempts=policy['max_temporary_wait_attempts'],
                global_hourly_limit=policy['global_hourly_wait_limit'])
            if recovered:
                if wait['task_id'] is not None:
                    store.set_state(wait['task_id'],'partial','resumed_after_temporary_wait')
                elapsed=max(0,int(clock()-wait_started))
                with store.conn:
                    store.conn.execute('UPDATE request_metrics SET waiting_seconds=COALESCE(waiting_seconds,0)+? WHERE run_id=?',(elapsed,run_id))
                return 'recovered'
            saved=store.conn.execute('SELECT status,deadline_utc,reason FROM access_waits WHERE wait_id=?',(wait['wait_id'],)).fetchone()
            status=guard.status() if hasattr(guard,'status') else guard.state
            if (saved is None or saved['status']!='waiting' or
                    _canonical_wait_reason(status.get('reason'))!=_canonical_wait_reason(saved['reason']) or
                    status.get('until')!=saved['deadline_utc']):
                elapsed=max(0,int(clock()-wait_started))
                with store.conn:
                    store.conn.execute('UPDATE request_metrics SET waiting_seconds=COALESCE(waiting_seconds,0)+? WHERE run_id=?',(elapsed,run_id))
                return 'paused_access'
            checkpoint()
            sleep(0.1)
    with store.conn:
        store.conn.execute("UPDATE runs SET state='running',reason=NULL WHERE run_id=?", (run_id,))
        if resumed_event_id is not None:
            store.conn.execute('INSERT INTO run_events(run_id,kind,created_at,details_json) VALUES(?,?,?,?)',
                (run_id,'circuit_breaker_resume_started',now(),json.dumps({'resume_event_id':resumed_event_id},sort_keys=True)))
    try:
        while True:
            leaves = _leaves(store.conn, run_id)
            partition_candidate=lambda task: task['state'] in VERIFIED and dense(task) and task['reason'] in NORMAL_DENSITY_REASONS
            if leaves and all(t['execution_state']=='cursor_exhausted' for t in leaves) and not any(partition_candidate(t) for t in leaves):
                # A completed last page may consume the final authorized request.
                strict=all(strict_verified(t) for t in leaves)
                has_warnings=bool(store.conn.execute('''SELECT 1 FROM page_warnings w JOIN page_audit a USING(page_id)
                    WHERE a.run_id=? LIMIT 1''',(run_id,)).fetchone())
                quarantined=bool(store.conn.execute('SELECT 1 FROM quarantine_records q JOIN page_audit a USING(page_id) WHERE a.run_id=? LIMIT 1',(run_id,)).fetchone())
                if strict and not has_warnings and not quarantined:
                    return finish('completed_reported','API报告匹配；平台全量与主题相关性仍待独立核验')
                return finish('completed_with_quality_warnings','窗口游标已耗尽；报告差异或质量警告需复核')
            if stopped():
                reason = budget_reason()
                if should_stop():
                    cancel_waits()
                return finish('paused_budget' if reason else 'paused_manual', reason or 'user_requested')
            if guard:
                status = guard.status() if hasattr(guard, 'status') else guard.state
                if status.get('reason'):
                    temporary=status['reason'] in ('rate_limited_429','server_retry_wait','temporary_server')
                    wait=store.conn.execute("SELECT * FROM access_waits WHERE run_id=? AND status='waiting' ORDER BY wait_id DESC LIMIT 1",(run_id,)).fetchone() if temporary else None
                    if wait:
                        authorized=(policy.get('automatic_temporary_wait_recovery') is True and wait['automatic_authorized']==1)
                        waited=wait_for_temporary(wait,authorized,
                            user_paused=initial_state=='paused_manual' or should_stop())
                        if waited=='recovered':
                            pass
                        elif waited in ('paused_manual','paused_budget'):
                            return finish(waited,'user_requested' if waited=='paused_manual' else budget_reason())
                        else:
                            return finish('paused_access',status['reason'])
                    else:
                        return finish('paused_access', status['reason'])
            task = next((t for t in leaves if t['task_id']==recovery_task_id and needs_work(t)),None)
            if task is None:
                task = next((t for t in leaves if needs_work(t)), None)
            controlled_transient_tail=False
            controlled_tail_identity=None
            if (task is not None and explicit_transient_tail_round and
                    policy['max_search_attempts'] in (3,4) and task['state']=='partial' and
                    task['reason']=='paused_by_user' and transient_tail_page_eligible(store.conn,task) and
                    transient_tail_review_was_released(store.conn,run_id,task['task_id'],
                        task.get('chain_generation',0),task['page_count']+1,cursor_hash(task.get('cursor')))):
                controlled_transient_tail=True
                controlled_tail_identity=(task['task_id'],task.get('chain_generation',0),task['page_count']+1)
            if task is None:
                tail_task=next((t for t in leaves if t['state']=='window_deferred' and
                                t['reason'] in STRUCTURE_FAILURES and str(t['task_id']) not in tail_reviewed),None)
                if tail_task is None and explicit_transient_tail_round and policy['max_search_attempts'] in (3,4):
                    tail_used=len(active_transient_tail_reviews(store.conn,run_id))
                    if tail_used < TRANSIENT_TAIL_REVIEW_LIMIT_PER_RUN:
                        tail_task=next((t for t in leaves if t['state']=='window_deferred' and
                            t['reason'] in TRANSIENT_TAIL_FAILURES | {'search_attempt_limit_requires_review'} and
                            t['task_id'] not in transient_tail_reviewed and transient_tail_page_eligible(store.conn,t)),None)
                        controlled_transient_tail=tail_task is not None
                if tail_task is not None:
                    if controlled_transient_tail:
                        transient_tail_reviewed.add(tail_task['task_id'])
                        controlled_tail_identity=(tail_task['task_id'],tail_task.get('chain_generation',0),
                                                  tail_task['page_count']+1)
                    else:
                        tail_reviewed.add(str(tail_task['task_id']))
                        details={'task_id':tail_task['task_id'],'reason':tail_task['reason'],
                                 'chain_generation':tail_task.get('chain_generation',0),
                                 'page_number':tail_task['page_count']+1,
                                 'cursor_hash':cursor_hash(tail_task.get('cursor'))}
                        with store.conn:
                            store.conn.execute('INSERT INTO run_events(run_id,kind,created_at,details_json) VALUES(?,?,?,?)',
                                (run_id,'deferred_tail_review_started',now(),json.dumps(details,sort_keys=True)))
                    checkpoint()
                    task=tail_task
                else:
                    if leaves and all(t['execution_state']=='cursor_exhausted' for t in leaves):
                        return finish('completed_with_quality_warnings','窗口游标已耗尽；报告差异或质量警告需复核')
                    return finish('finished_with_unresolved_windows','其余计划已处理；未完成窗口保留待复核')
            tail_review=(task['state']=='window_deferred' or str(task['task_id']) in tail_reviewed)
            if task['state'] == 'failed':
                return finish('failed', task['reason'])
            if task['state'] == 'paused_access':
                # Caller explicitly resumed this run; the shared gate above must already allow it.
                store.set_state(task['task_id'], 'partial', 'resumed_after_access_review')
                task['state'], task['reason'] = 'partial', 'resumed_after_access_review'
            # Rules specify initial granularity before any network call.
            if task['page_count'] == 0 and task['initial_minutes']:
                children = split_window(task['since'], task['until'], task['initial_minutes'])
                if len(children) > 1:
                    store.partition_task(task['task_id'], children)
                    event('window_processed',task['task_id'],'partitioned')
                    checkpoint()
                    continue
            if task['page_count'] == 0:
                attempts_before=page_attempt_count(task)
                collect_task(store, api, task['task_id'], plan['study_start'], plan['study_end'],
                             timezone=config['timezone'], page_size=config['page_size'], should_stop=stopped,
                             max_pages=1, on_page=checkpoint, gate_should_stop=gate_stopped,policy=policy,
                             allow_transient_tail=controlled_transient_tail)
                task = dict(store.task(task['task_id']), **{k: task[k] for k in ('depth','local_date','parent_task_id','initial_minutes')})
                if controlled_transient_tail:
                    tail_outcome=transient_tail_outcome(*controlled_tail_identity)
                    event('transient_tail_review_finished',task['task_id'],task['reason'],
                          tail_outcome)
                    controlled_transient_tail=False
                    if tail_outcome!='attempted':
                        checkpoint()
                        continue
            if task['state'] in ('failed','paused_access'):
                if task['state'] == 'failed' and task['reason'] in LOCAL_FAILURES:
                    if tail_review and page_attempt_count(task)==attempts_before:
                        tail_budget_skipped(task,task['reason'])
                        continue
                    circuit=defer_local(task['task_id'],task['reason'])
                    checkpoint()
                    if circuit:
                        return finish('finished_with_unresolved_windows',circuit)
                    continue
                if task['state']=='paused_access' and task['reason'] in ('rate_limited_429','server_retry_wait','temporary_server'):
                    wait=store.conn.execute("SELECT * FROM access_waits WHERE run_id=? AND status='waiting' ORDER BY wait_id DESC LIMIT 1",(run_id,)).fetchone()
                    authorized=policy['automatic_temporary_wait_recovery'] is True and wait is not None and wait['automatic_authorized']==1
                    waited=wait_for_temporary(wait,authorized,user_paused=should_stop())
                    if waited=='recovered':
                        continue
                    if waited in ('paused_manual','paused_budget'):
                        return finish(waited,'user_requested' if waited=='paused_manual' else budget_reason())
                    return finish('paused_access',task['reason'])
                if should_stop() and task['state']=='paused_access':
                    cancel_waits()
                    return finish('paused_manual','user_requested')
                return finish(task['state'], task['reason'])
            if task['state'] in VERIFIED or task['execution_state']=='cursor_exhausted':
                event('window_processed',task['task_id'],task.get('reason') or task.get('coverage_quality'))
            limit = config['validated_max_hits'] or config['candidate_max_hits']
            density = task['hits_first'] is not None and (task['hits_first'] > limit or task['hits_first'] >= config['reported_saturation_threshold'])
            normal_density = task['reason'] in NORMAL_DENSITY_REASONS
            if density and normal_density:
                if stopped():
                    store.set_state(task['task_id'], 'incomplete', 'saturation_pending')
                    return finish('paused_budget' if budget_reason() else 'paused_manual', budget_reason() or 'user_requested')
                duration = (parse_time(task['until'])-parse_time(task['since'])).total_seconds()/60
                finer = next((m for m in config['slice_hierarchy_minutes'] if m < duration), None)
                if finer is not None and config['mode'] != 'fixed' and not (config['mode']=='daily_uniform' and task['depth'] > 0):
                    store.partition_task(task['task_id'], split_window(task['since'], task['until'], finer))
                    event('window_processed',task['task_id'],'density_partitioned')
                    checkpoint()
                    continue
                store.set_state(task['task_id'], 'incomplete', 'saturation_or_density_requires_review')
                event('window_processed',task['task_id'],'density_requires_review')
                checkpoint()
                continue
            if task['state'] in ('incomplete','exhausted_unverified'):
                checkpoint()
                continue
            if task['state'] not in VERIFIED:
                attempts_before=page_attempt_count(task)
                current_identity=(task.get('chain_generation',0),task['page_count']+1,cursor_hash(task.get('cursor')))
                continuation_identity=(recovery_continuation_identity if task['task_id']==recovery_task_id else None)
                if continuation_identity is not None and tuple(continuation_identity)!=current_identity:
                    recovery_continuation_identity=None
                    continuation_identity=None
                result = collect_task(store, api, task['task_id'], plan['study_start'], plan['study_end'],
                                      timezone=config['timezone'], page_size=config['page_size'],
                                      should_stop=stopped, on_page=checkpoint, gate_should_stop=gate_stopped,
                                      policy=policy,recovery_continuation=continuation_identity,
                                      max_pages=1 if controlled_transient_tail else None,
                                      allow_transient_tail=controlled_transient_tail)
                if controlled_transient_tail:
                    tail_outcome=transient_tail_outcome(*controlled_tail_identity)
                    event('transient_tail_review_finished',task['task_id'],result['reason'],
                          tail_outcome)
                    controlled_transient_tail=False
                    if tail_outcome!='attempted':
                        checkpoint()
                        continue
                wait_continuation=result.pop('_recovery_continuation',None)
                if result['state']!='paused_access' and continuation_identity is not None:
                    recovery_continuation_identity=None
                if result['state'] in ('failed','paused_access'):
                    if result['state']=='paused_access' and result['reason'] in ('rate_limited_429','server_retry_wait','temporary_server'):
                        wait=store.conn.execute("SELECT * FROM access_waits WHERE run_id=? AND status='waiting' ORDER BY wait_id DESC LIMIT 1",(run_id,)).fetchone()
                        authorized=policy['automatic_temporary_wait_recovery'] is True and wait is not None and wait['automatic_authorized']==1
                        waited=wait_for_temporary(wait,authorized,user_paused=should_stop())
                        if waited=='recovered':
                            continuation_page=tuple(wait_continuation.get('identity',())) if isinstance(wait_continuation,dict) else ()
                            continuation_attempt=wait_continuation.get('attempt_id') if isinstance(wait_continuation,dict) else None
                            if (recovery_task_id==task['task_id'] and wait is not None and
                                    wait['task_id']==task['task_id'] and
                                    wait['attempt_id']==continuation_attempt and
                                    continuation_page==current_identity and
                                    _recovery_page_was_consumed(store.conn,run_id,task['task_id'],current_identity[0],current_identity[1],current_identity[2])):
                                recovery_continuation_identity=current_identity
                            continue
                        if waited in ('paused_manual','paused_budget'):
                            return finish(waited,'user_requested' if waited=='paused_manual' else budget_reason())
                        return finish('paused_access',result['reason'])
                    if result['state'] == 'failed' and result['reason'] in LOCAL_FAILURES:
                        if tail_review:
                            if page_attempt_count(task)==attempts_before:
                                tail_budget_skipped(task,result['reason'])
                                continue
                            circuit=defer_local(task['task_id'],result['reason'])
                            event('deferred_tail_review_finished',task['task_id'],result['reason'],'failed_new_attempt')
                            checkpoint()
                            if circuit:
                                return finish('finished_with_unresolved_windows',circuit)
                            continue
                        circuit=defer_local(task['task_id'],result['reason'])
                        checkpoint()
                        if circuit:
                            return finish('finished_with_unresolved_windows',circuit)
                        continue
                    if should_stop() and result['state']=='paused_access':
                        cancel_waits()
                        return finish('paused_manual','user_requested')
                    return finish(result['state'], result['reason'])
                if result['state'] in ('incomplete','exhausted_unverified'):
                    latest=store.task(task['task_id'])
                    if latest['execution_state']=='cursor_exhausted':
                        event('window_processed',task['task_id'],latest['reason'] or latest['coverage_quality'])
                    checkpoint()
                    continue
                if result['state'] in VERIFIED:
                    event('window_processed',task['task_id'],result.get('reason'))
                if stopped() and result['state'] not in VERIFIED:
                    reason = budget_reason()
                    if result.get('reason') != 'paused_by_user':
                        store.set_state(task['task_id'], 'paused_budget' if reason else 'paused_manual', reason)
                    return finish('paused_budget' if reason else 'paused_manual', reason or 'user_requested')
            checkpoint()
    except (sqlite3.Error,OSError):
        try:
            with store.conn:
                store.conn.execute("UPDATE runs SET state='paused_manual',reason='local_write_failed' WHERE run_id=?",(run_id,))
        except sqlite3.Error:
            pass
        raise
    except BaseException:
        try:
            finish('failed', 'local_exception_requires_review')
        except (sqlite3.Error,OSError):
            pass
        raise
