"""Single-worker durable coordination; callers own login and explicit authorization."""
import json
import time

from .parser import parse_time
from .planner import normalize_config, preview_plan, split_window, positive, research_phase
from .storage import now
from .worker import collect_task

VERIFIED = {'complete_reported', 'empty_reported'}
LOCAL_FAILURES = {'invalid_cursor','invalid_parameters_400','malformed_response','malformed_posts',
                  'malformed_hits_total','malformed_post'}
NORMAL_DENSITY_REASONS = {None,'probe_ready','reported_count_discrepancy','interrupted',
                         'max_search_requests','max_runtime_minutes','max_unique_posts',
                         'saturation_pending','resumed_after_access_review','resumed_declared_time_review'}


def initialize_run(store, config):
    plan = preview_plan(config)
    with store.transaction():
        run_id = store.create_run(dict(plan['config'], study_start=plan['study_start'], study_end=plan['study_end']))
        store.seed_plan(run_id, plan)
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


def snapshot(store_or_connection, run_id):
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
        return task['state'] in VERIFIED and (hits is None or hits <= ceiling and hits < config.get('reported_saturation_threshold',10000))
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
        seconds = sum((parse_time(t['until']) - parse_time(t['since'])).total_seconds() for t in tasks if verified_task(t))
        status = 'reported_verified' if contiguous and seconds == duration else 'coverage_unknown'
        days.append(dict(day, total_seconds=duration, verified_seconds=seconds, plan_contiguous=contiguous,
                         status=status, research_phase=research_phase(config,day['local_date']) if config else None))
        total += duration
        verified += seconds
    counts = dict(conn.execute('''SELECT COUNT(*) unique_posts,COALESCE(SUM(q.valid),0) valid_posts,
        COALESCE(SUM(q.text_valid),0) text_valid_posts,COUNT(DISTINCT p.author_did) authors
        FROM posts p JOIN post_run_quality q USING(post_uri) WHERE q.run_id=?''', (run_id,)).fetchone())
    counts['returned'] = conn.execute('SELECT COALESCE(SUM(returned_count),0) FROM page_audit WHERE run_id=?', (run_id,)).fetchone()[0]
    counts['associations'] = conn.execute('SELECT COUNT(*) FROM (SELECT DISTINCT h.post_uri,t.keyword_id FROM post_hits h JOIN tasks t USING(task_id) WHERE h.run_id=?)', (run_id,)).fetchone()[0]
    counts['project_unique_posts'] = conn.execute('SELECT COUNT(*) FROM posts').fetchone()[0]
    counts['duplicate_fraction'] = (counts['returned']-counts['unique_posts'])/counts['returned'] if counts['returned'] else None
    metrics = conn.execute('SELECT * FROM request_metrics WHERE run_id=?', (run_id,)).fetchone()
    current = next((t for t in leaves if t['state'] in ('running','partial','paused_budget','paused_manual')), None)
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
            'counts': counts, 'metrics': dict(metrics) if metrics else {}, 'active_seconds': control['active_seconds'] if control else 0,
            'daily_coverage': days, 'total_seconds': total, 'verified_seconds': verified,
            'verified_fraction': verified/total if total else 0, 'task_states': states, 'current_task': current,
            'coverage_definition': '叶窗口API报告核验时长；不是平台全量召回率',
            'diagnostic': json.loads(diagnostic[0]) if diagnostic and run['state'] in ('failed','paused_access') else None,
            'time_warnings': warnings,
            'validated_max_hits': json.loads(control['config_json']).get('validated_max_hits') if control else None}


def run_collection(store, api, run_id, should_stop=lambda:False, on_update=lambda state:None, clock=time.monotonic):
    control = store.conn.execute('SELECT * FROM run_control WHERE run_id=?', (run_id,)).fetchone()
    if not control:
        raise ValueError('该运行无正式计划；不能把预实验静默转换为正式项目')
    config = normalize_config(json.loads(control['config_json']))
    plan = preview_plan(config)
    started, base_active = clock(), control['active_seconds']
    prior_counters = dict(http=0,login=0,refresh=0,failed=0)
    last_emitted = [None]
    guard = getattr(api, 'guard', None)
    def dense(task):
        hits = task['hits_first']
        return hits is not None and (hits > (config['validated_max_hits'] or config['candidate_max_hits']) or hits >= config['reported_saturation_threshold'])
    def needs_work(task):
        if task['state'] == 'failed' and task['reason'] in LOCAL_FAILURES:
            return False
        if task['state'] in ('incomplete','exhausted_unverified'):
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
        return should_stop() or budget_reason() is not None
    def gate_stopped():
        return should_stop() or budget_reason(include_search=False) is not None
    def checkpoint(force=False):
        counters = getattr(guard, 'counters', {})
        with store.conn:
            store.conn.execute('UPDATE run_control SET active_seconds=?,last_active_at=? WHERE run_id=?', (base_active+clock()-started, now(), run_id))
            for category, field in [('http','http_calls'),('login','login_calls'),('refresh','refresh_calls'),('failed','failed_calls')]:
                value = counters.get(category, 0)
                increment = max(0, value-prior_counters[category])
                store.conn.execute('UPDATE request_metrics SET '+field+'='+field+'+? WHERE run_id=?', (increment,run_id))
                prior_counters[category] = value
        if force or last_emitted[0] is None or clock()-last_emitted[0] >= 2:
            on_update(snapshot(store, run_id))
            last_emitted[0] = clock()
    def finish(state, reason=None):
        with store.conn:
            store.conn.execute('UPDATE runs SET state=?,reason=? WHERE run_id=?', (state,reason,run_id))
        checkpoint(force=True)
        return snapshot(store, run_id)
    with store.conn:
        store.conn.execute("UPDATE runs SET state='running',reason=NULL WHERE run_id=?", (run_id,))
    try:
        while True:
            leaves = _leaves(store.conn, run_id)
            if leaves and all(t['state'] in VERIFIED and not dense(t) for t in leaves):
                # A completed last page may consume the final authorized request.
                return finish('completed_reported', 'API报告匹配；平台全量与主题相关性仍待独立核验')
            if stopped():
                reason = budget_reason()
                return finish('paused_budget' if reason else 'paused_manual', reason or 'user_requested')
            if guard:
                status = guard.status() if hasattr(guard, 'status') else guard.state
                if status.get('reason'):
                    # No partitioning or network operation may bypass persisted access state.
                    if status['reason'] != 'server_retry_wait' or not status.get('until') or time.time() < status['until']:
                        return finish('paused_access', status['reason'])
            task = next((t for t in leaves if needs_work(t)), None)
            if task is None:
                return finish('coverage_requires_review', '已处理其余正常计划；异常/未知窗口保留，需逐窗人工复核')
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
                    checkpoint()
                    continue
            if task['page_count'] == 0:
                collect_task(store, api, task['task_id'], plan['study_start'], plan['study_end'],
                             timezone=config['timezone'], page_size=config['page_size'], should_stop=stopped,
                             max_pages=1, on_page=checkpoint, gate_should_stop=gate_stopped)
                task = dict(store.task(task['task_id']), **{k: task[k] for k in ('depth','local_date','parent_task_id','initial_minutes')})
            if task['state'] in ('failed','paused_access'):
                if task['state'] == 'failed' and task['reason'] in LOCAL_FAILURES:
                    checkpoint()
                    continue
                return finish(task['state'], task['reason'])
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
                    checkpoint()
                    continue
                store.set_state(task['task_id'], 'incomplete', 'saturation_or_density_requires_review')
                checkpoint()
                continue
            if task['state'] in ('incomplete','exhausted_unverified'):
                checkpoint()
                continue
            if task['state'] not in VERIFIED:
                result = collect_task(store, api, task['task_id'], plan['study_start'], plan['study_end'],
                                      timezone=config['timezone'], page_size=config['page_size'],
                                      should_stop=stopped, on_page=checkpoint, gate_should_stop=gate_stopped)
                if result['state'] in ('failed','paused_access'):
                    if result['state'] == 'failed' and result['reason'] in LOCAL_FAILURES:
                        checkpoint()
                        continue
                    return finish(result['state'], result['reason'])
                if result['state'] in ('incomplete','exhausted_unverified'):
                    checkpoint()
                    continue
                if stopped() and result['state'] not in VERIFIED:
                    reason = budget_reason()
                    store.set_state(task['task_id'], 'paused_budget' if reason else 'paused_manual', reason)
                    return finish('paused_budget' if reason else 'paused_manual', reason or 'user_requested')
            checkpoint()
    except BaseException:
        finish('failed', 'local_exception_requires_review')
        raise
