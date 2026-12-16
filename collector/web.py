"""Loopback UI. Polling/export are local; only explicit start/configure may network."""
import hashlib
import errno
from collections import OrderedDict
import json
from pathlib import Path
import re
import secrets
import shutil
import sqlite3
import subprocess
import threading
import time
from datetime import datetime, timedelta, timezone
from urllib.parse import urlsplit
from uuid import uuid4

from flask import Flask, abort, jsonify, render_template, request

from .auth import FileLock, atomic_json
from .planner import normalize_config, preview_plan


def create_app(root=None, api_factory=None):
    root = Path(root or Path(__file__).resolve().parents[1]).resolve()
    app = Flask(__name__, template_folder=str(Path(__file__).resolve().parents[1] / 'templates'),
                static_folder=str(Path(__file__).resolve().parents[1] / 'static'))
    app.config.update(MAX_CONTENT_LENGTH=1024 * 1024, JSON_AS_ASCII=False)
    app.json.ensure_ascii = False
    csrf = secrets.token_urlsafe(32)
    projects = root / 'projects' / 'web'
    private = root / 'config'
    state = {'thread': None, 'project': None, 'run_id': None, 'error': None, 'action': None,
             'maintenance': False, 'export': None, 'export_thread': None}
    lock, stop = threading.Lock(), threading.Event()
    cache_lock = threading.Lock()
    snapshots, flights = OrderedDict(), {}
    export_cancel = threading.Event()
    app.extensions['export_cancel'] = export_cancel
    defaults = {'stats_interval': 30, 'exact_policy': 'auto', 'merge_mode': 'realtime',
                'merge_trigger': 'paused', 'resources': False}
    app.extensions['collector_state'] = state
    app.extensions['collector_stop'] = stop

    def active():
        return state['thread'] is not None and state['thread'].is_alive()

    def directory(identity):
        if not re.fullmatch(r'[0-9a-f]{32}', identity):
            abort(404)
        result = projects / identity
        if not (result / 'project.json').is_file():
            abort(404)
        return result

    def metadata(identity):
        return json.loads((directory(identity) / 'project.json').read_text(encoding='utf-8'))

    def payload():
        value = request.get_json(silent=True)
        if not isinstance(value, dict):
            abort(400, '需要 JSON 对象')
        return value

    def idle():
        if active() or state['maintenance'] or (state['export'] and state['export']['status'] == 'running'):
            abort(409, '请先暂停当前采集或等待操作完成')

    def preferences(identity):
        path = directory(identity) / 'performance.json'
        return dict(defaults, **(json.loads(path.read_text(encoding='utf-8')) if path.exists() else {}))

    @app.route('/api/projects/<identity>/performance', methods=['GET', 'POST'])
    def performance(identity):
        if request.method == 'GET':
            return jsonify(preferences(identity))
        data = payload()
        options = {'stats_interval': (2, 5, 10, 20, 30, 60, 300, 600, None),
                   'exact_policy': ('auto', 'manual'), 'merge_mode': ('realtime', 'deferred'),
                   'merge_trigger': ('manual', 'paused', 'idle'), 'resources': (True, False)}
        with lock:
            prefs = preferences(identity)
            for key, value in data.items():
                if key not in options or value not in options[key] or (key == 'stats_interval' and isinstance(value, bool)):
                    raise ValueError('未知性能设置或设置值')
                prefs[key] = value
            atomic_json(directory(identity) / 'performance.json', prefs)
        return jsonify(prefs)

    def connect(identity):
        path = directory(identity) / 'research.sqlite3'
        if not path.exists():
            return None
        conn = sqlite3.connect(path.as_uri() + '?mode=ro', uri=True, timeout=5)
        conn.row_factory = sqlite3.Row
        conn.execute('PRAGMA busy_timeout=5000')
        conn.execute('BEGIN')
        return conn

    def session_lock_available():
        try:
            return not FileLock.is_locked(private / 'session.lock')
        except Exception:
            return False

    def network(value):
        mode = value.get('proxy_mode', 'environment')
        if mode not in ('direct', 'environment', 'manual'):
            raise ValueError('未知代理模式')
        url = value.get('proxy_url', 'http://127.0.0.1:7890')
        if mode == 'manual':
            parsed = urlsplit(url)
            if parsed.scheme not in ('http', 'https') or not parsed.hostname or parsed.username or parsed.password:
                raise ValueError('请输入不含账号密码的 HTTP/HTTPS 代理 URL')
        return {'proxy_mode': mode, 'proxy_url': url if mode == 'manual' else None}

    @app.before_request
    def protect():
        if request.host.split(':')[0] not in ('127.0.0.1', 'localhost'):
            abort(403)
        origin = request.headers.get('Origin')
        if origin and origin != request.host_url.rstrip('/'):
            abort(403)
        if request.method not in ('GET', 'HEAD', 'OPTIONS') and request.headers.get('X-CSRF-Token') != csrf:
            abort(403)

    @app.after_request
    def headers(response):
        response.headers['Cache-Control'] = 'no-store'
        response.headers['X-Content-Type-Options'] = 'nosniff'
        response.headers['Content-Security-Policy'] = "default-src 'self'; script-src 'self'; style-src 'self'; img-src 'self' data:; frame-ancestors 'none'; base-uri 'none'; form-action 'self'"
        return response

    @app.errorhandler(Exception)
    def error(exc):
        from werkzeug.exceptions import HTTPException
        from .api import CollectorError
        if isinstance(exc, CollectorError):
            return jsonify(diagnostic=exc.diagnostic), 409
        if isinstance(exc, HTTPException):
            return jsonify(error=exc.description), exc.code
        if isinstance(exc, (ValueError, FileNotFoundError)):
            return jsonify(error=str(exc)), 400
        if isinstance(exc, PermissionError):
            return jsonify(error='本地文件权限不合规；私有目录0700、文件0600'), 400
        return jsonify(error='本地操作失败；已保留数据库，请查看安全诊断'), 500

    @app.get('/')
    def index():
        return render_template('index.html', csrf=csrf)

    @app.get('/api/projects')
    def list_projects():
        result = []
        for path in sorted(projects.glob('*/project.json')):
            item = json.loads(path.read_text(encoding='utf-8'))
            item['database'] = str(path.parent / 'research.sqlite3')
            result.append(item)
        return jsonify(result)

    @app.post('/api/projects')
    def new_project():
        with lock:
            idle()
            data = payload()
            name = str(data.get('name', '')).strip()
            if not name or len(name) > 100:
                raise ValueError('项目名需为1至100字符')
            raw_config = dict(data.get('config', {}))
            if data.get('environment', 'test') == 'test':
                raw_config.setdefault('max_search_requests', 20)
                raw_config.setdefault('max_runtime_minutes', 10)
            config = normalize_config(raw_config)
            identity = uuid4().hex
            item = dict(id=identity, name=name, environment=data.get('environment', 'test'),
                        archived=False, config=config, network=network(data.get('network', {})))
            if item['environment'] not in ('test', 'production'):
                raise ValueError('项目环境需为test或production')
            atomic_json(projects / identity / 'project.json', item)
            return jsonify(item), 201

    @app.post('/api/projects/<identity>/save')
    def save_project(identity):
        with lock:
            idle()
            item, data = metadata(identity), payload()
            if 'name' in data:
                name = str(data['name']).strip()
                if not name or len(name) > 100:
                    raise ValueError('项目名需为1至100字符')
                item['name'] = name
            if 'config' in data:
                item['config'] = normalize_config(data['config'])
            if 'network' in data:
                item['network'] = network(data['network'])
            if 'archived' in data:
                item['archived'] = bool(data['archived'])
            atomic_json(directory(identity) / 'project.json', item)
            return jsonify(item)

    @app.post('/api/preview')
    def preview():
        result = preview_plan(payload().get('config', {}))
        result['confirmation'] = hashlib.sha256(json.dumps(result['config'], sort_keys=True).encode()).hexdigest()
        return jsonify(result)

    def background(identity, run_id, config, net, prefs, confirmed_continue=False):
        from .api import BlueskyAPI, NetworkGate, CollectorError, AccessPaused
        from .storage import Store
        from .scheduler import run_collection
        from .diagnostics import safe_diagnostic
        api = None
        try:
            with Store(directory(identity) / 'research.sqlite3') as store:
                state['store'] = store
                store.merge_mode = prefs['merge_mode']
                store.merge_trigger = prefs['merge_trigger']
                collecting = False
                state['materialization_error'] = None
                auth_started = time.monotonic()
                control = store.conn.execute('SELECT active_seconds,policy_json FROM run_control WHERE run_id=?', (run_id,)).fetchone()
                run_state = store.conn.execute('SELECT state FROM runs WHERE run_id=?',(run_id,)).fetchone()
                base_active = control[0]
                def budget_hit():
                    searches = store.conn.execute('SELECT search_requests FROM runs WHERE run_id=?', (run_id,)).fetchone()[0]
                    return ((config['max_search_requests'] is not None and searches >= config['max_search_requests']) or
                            (config['max_unique_posts'] is not None and store.valid_count(run_id) >= config['max_unique_posts']) or
                            (config['max_runtime_minutes'] is not None and base_active + time.monotonic()-auth_started >= config['max_runtime_minutes']*60))
                def auth_stop():
                    return stop.is_set() or budget_hit()
                try:
                    if store.merge_mode == 'realtime':
                        while not stop.is_set() and store.materialize_pending(max_pages=5):
                            pass
                    if budget_hit():
                        raise CollectorError('local_budget_exhausted')
                    if stop.is_set():
                        raise CollectorError('paused_by_user')
                    api = (api_factory or BlueskyAPI)(private, dict(net, request_interval_seconds=config['request_interval_seconds']))
                    api.guard.should_stop = auth_stop
                    access_guard=api.guard if hasattr(api.guard,'status') else NetworkGate(private/'access.local.json')
                    pause = access_guard.status()
                    if pause.get('reason'):
                        temporary=pause['reason'] in ('rate_limited_429','server_retry_wait','temporary_server')
                        wait=store.conn.execute("SELECT * FROM access_waits WHERE run_id=? AND status='waiting' ORDER BY wait_id DESC LIMIT 1",(run_id,)).fetchone() if temporary else None
                        if wait:
                            from .worker import normalize_run_policy
                            policy=normalize_run_policy(control['policy_json'])
                            recovered=access_guard.recover_temporary_wait(
                                store,wait['wait_id'],
                                authorized=policy.get('automatic_temporary_wait_recovery') is True,
                                user_paused=bool(stop.is_set() or run_state and run_state['state']=='paused_manual'),
                                max_attempts=policy['max_temporary_wait_attempts'],
                                global_hourly_limit=policy['global_hourly_wait_limit'],
                                confirmed_after_restart=confirmed_continue)
                            if not recovered:
                                raise AccessPaused(pause['reason'])
                        else:
                            raise AccessPaused(pause['reason'])
                    api.login()
                    if budget_hit():
                        raise CollectorError('local_budget_exhausted')
                    if stop.is_set():
                        raise CollectorError('paused_by_user')
                    with store.conn:
                        store.conn.execute('UPDATE run_control SET active_seconds=? WHERE run_id=?', (base_active+time.monotonic()-auth_started,run_id))
                    collecting = True
                    run_collection(store, api, run_id, should_stop=stop.is_set, return_snapshot=False)
                    if state['action'] == 'stop':
                        with store.conn:
                            store.conn.execute("UPDATE runs SET state='stopped',reason='stopped_by_user' WHERE run_id=?", (run_id,))
                except Exception as exc:
                    disk_error = isinstance(exc, sqlite3.Error) or (isinstance(exc, OSError) and
                        exc.errno in {errno.ENOSPC, errno.EIO, errno.EROFS, errno.EACCES, errno.EPERM, errno.EFBIG, getattr(errno, 'EDQUOT', -1)})
                    if disk_error:
                        diagnostic = safe_diagnostic('local_write_failed', 'collection', exception_class=type(exc).__name__)
                        state['error'] = diagnostic
                        try:
                            with store.conn:
                                store.conn.execute("UPDATE runs SET state='paused_manual',reason='local_write_failed' WHERE run_id=?", (run_id,))
                        except sqlite3.Error:
                            pass  # The last committed page remains the recovery boundary.
                        try:
                            atomic_json(directory(identity) / ('run-%s.diagnostic.json' % run_id), diagnostic)
                        except OSError:
                            pass
                        return
                    diagnostic = getattr(exc, 'diagnostic', safe_diagnostic('local_error', 'collection'))
                    state['error'] = diagnostic
                    kind = diagnostic['safe_error_kind']
                    from .recovery import is_session_lock_error
                    if kind=='local_budget_exhausted' or (kind=='paused_by_user' and budget_hit()):
                        phase='paused_budget'
                    elif kind=='paused_by_user' or is_session_lock_error(diagnostic):
                        phase='paused_manual'
                    elif kind.startswith(('access_', 'rate_limited', 'server_wait', 'server_retry_wait')):
                        phase='paused_access'
                    else:
                        phase='failed'
                    with store.conn:
                        store.conn.execute('UPDATE runs SET state=?,reason=? WHERE run_id=?', (phase, kind, run_id))
                        if not collecting and kind in ('paused_by_user','local_budget_exhausted'):
                            # A control event before search must not invalidate an unused page permit.
                            store.conn.execute('INSERT INTO run_events(run_id,kind,created_at,details_json) VALUES(?,?,?,?)',
                                               (run_id,kind,datetime.now(timezone.utc).isoformat(),'{}'))
                        else:
                            store.record_error(run_id,None,kind,diagnostic)
                        if not collecting:
                            store.conn.execute('UPDATE run_control SET active_seconds=? WHERE run_id=?', (base_active+time.monotonic()-auth_started,run_id))
                        if not collecting and api is not None:
                            for category, field in [('http','http_calls'),('login','login_calls'),('refresh','refresh_calls'),('failed','failed_calls')]:
                                store.conn.execute('UPDATE request_metrics SET '+field+'='+field+'+? WHERE run_id=?', (api.guard.counters.get(category,0),run_id))
                    atomic_json(directory(identity) / ('run-%s.diagnostic.json' % run_id), diagnostic)
                finally:
                    if api:
                        api.close()
        except Exception as exc:
            # Lock acquisition failure must never write through an unlocked connection.
            diagnostic=getattr(exc,'diagnostic',None)
            state['error']=diagnostic if isinstance(diagnostic,dict) else safe_diagnostic('local_error','open_project',exception_class=type(exc).__name__)
        finally:
            store = state.get('store')
            if store:
                state['materialization_error'] = getattr(store, 'last_materialization_error', None)
                state['last_commit_seconds'] = getattr(store, 'last_commit_seconds', None)
                if state['materialization_error'] and not state['error']:
                    state['error'] = safe_diagnostic('materialization_failed', 'collection')
            state['store'] = None

    def legacy_review_required(conn, run_id):
        return conn.execute("SELECT 1 FROM tasks WHERE run_id=? AND state='incomplete' AND reason IN ('nonmonotonic_declared_time','nonmonotonic_declared_time_across_pages') LIMIT 1", (run_id,)).fetchone() is not None

    def resume_status(conn, snapshot, access):
        if not snapshot or snapshot['state'] != 'finished_with_unresolved_windows':
            return
        circuit = snapshot['circuit_resume']
        circuit['global_access_paused'] = bool(access.get('reason'))
        circuit['legacy_review_required'] = legacy_review_required(conn, snapshot['run_id'])
        circuit['can_continue'] = circuit['eligible'] and not circuit['global_access_paused'] and not circuit['legacy_review_required']

    @app.post('/api/projects/<identity>/start')
    def start(identity):
        from .storage import Store
        from .scheduler import initialize_run
        from .worker import normalize_run_policy
        with lock:
            idle()
            item, data = metadata(identity), payload()
            if item['archived']:
                abort(409, '归档项目请先取消归档')
            config = normalize_config(item['config'])
            prefs = preferences(identity)
            if prefs['merge_mode'] == 'deferred' and config['max_unique_posts'] is not None:
                abort(409, '独立有效数量预算启用时请使用实时归并')
            confirmation = hashlib.sha256(json.dumps(config, sort_keys=True).encode()).hexdigest()
            if data.get('authorization') is not True or data.get('confirmation') != confirmation:
                abort(400, '请先预览当前保存配置，并明确同意本轮真实请求')
            run_id = data.get('run_id')
            confirmed_continue = run_id is not None
            path = directory(identity) / 'research.sqlite3'
            with Store(path) as store:
                if run_id is None:
                    run_id = initialize_run(store, config)
                else:
                    row = store.conn.execute('SELECT r.state,r.reason,c.config_json FROM runs r JOIN run_control c USING(run_id) WHERE r.run_id=?', (run_id,)).fetchone()
                    same_run_recovery = row is not None and row['state']=='failed' and row['reason'] in ('malformed_or_unknown_response','local_lock','recovery_approval_required')
                    same_run_unresolved = row is not None and row['state']=='finished_with_unresolved_windows'
                    if row is None or (row['state'] not in ('pending', 'paused_manual', 'paused_budget', 'running', 'stopped', 'paused_access') and not (row['state'] == 'failed' and row['reason'] == 'authentication_401') and not same_run_recovery and not same_run_unresolved):
                        abort(409, '本运行不可自动继续，请复核错误或覆盖状态')
                    if legacy_review_required(store.conn, run_id):
                        abort(409, '请先完成旧声明时间误停窗口的本地人工复核，再另行授权继续')
                    saved = normalize_config(json.loads(row['config_json']))
                    budget_keys = ('max_search_requests', 'max_runtime_minutes', 'max_unique_posts')
                    if {k:v for k,v in saved.items() if k not in budget_keys} != {k:v for k,v in config.items() if k not in budget_keys}:
                        abort(409, '研究配置已修改；请恢复原配置后继续，或创建新运行')
                    changes = {k:config[k] for k in budget_keys if config[k] != saved[k]}
                    if same_run_unresolved:
                        from .api import NetworkGate
                        from .recovery import _run_frozen_plan_blockers
                        from .scheduler import CIRCUIT_BREAKER_REASONS, circuit_resume_eligibility
                        eligibility = circuit_resume_eligibility(store.conn, run_id)
                        if not eligibility.get('eligible'):
                            blockers = ','.join(eligibility.get('blockers') or [])
                            abort(409, '熔断续采没有可继续的原运行工作：' + (blockers or 'no_resumable_work'))
                        plan_blockers = _run_frozen_plan_blockers(store.conn, run_id)
                        if plan_blockers:
                            abort(409, '原运行冻结研究计划校验失败：' + ','.join(plan_blockers))
                        if NetworkGate(private/'access.local.json').status().get('reason'):
                            abort(409, '全局访问暂停仍有效；请先复核访问条件并显式解除，再预览并授权继续原运行')
                    if changes:
                        from .scheduler import extend_budget
                        extend_budget(store, run_id, **changes)
                    if same_run_unresolved:
                        details = {'previous_state': row['state'], 'previous_reason': row['reason'],
                                   'authorization': 'explicit'}
                        event_kind = 'circuit_breaker_resumed' if row['reason'] in CIRCUIT_BREAKER_REASONS else 'unresolved_windows_resumed'
                        stamp = datetime.now(timezone.utc).isoformat()
                        with store.conn:
                            store.conn.execute('INSERT INTO run_events(run_id,kind,created_at,details_json) VALUES(?,?,?,?)',
                                (run_id, event_kind, stamp, json.dumps(details, sort_keys=True)))
                    if same_run_recovery:
                        from .api import NetworkGate
                        from .recovery import prepare_run_recovery
                        from .storage import merge_status
                        if merge_status(store.conn)['project_pending_pages']:
                            abort(409, '请先完成待归并页，再执行完整恢复预检')
                        access_status=NetworkGate(private/'access.local.json').status()
                        access_status['session_lock_available']=session_lock_available()
                        try:
                            prepare_run_recovery(store,run_id,confirmed=True,
                                access_status=access_status)
                        except ValueError as exc:
                            abort(409,'本地原运行恢复预检未通过：'+str(exc))
                policy_row=store.conn.execute('SELECT policy_json FROM run_control WHERE run_id=?',(run_id,)).fetchone()
                policy=normalize_run_policy(policy_row[0] if policy_row else None)
                policy['automatic_temporary_wait_recovery']=data.get('automatic_temporary_wait_recovery') is True
                with store.conn:
                    store.conn.execute('UPDATE run_control SET policy_json=? WHERE run_id=?',
                                       (json.dumps(policy,sort_keys=True),run_id))
            (directory(identity) / ('run-%s.diagnostic.json' % run_id)).unlink(missing_ok=True)
            stop.clear()
            state.update(project=identity, run_id=run_id, error=None, action=None,
                         materialization_error=None, last_commit_seconds=None)
            thread = threading.Thread(target=background, args=(identity, run_id, config, item['network'],prefs,confirmed_continue), daemon=True)
            state['thread'] = thread
            thread.start()
            return jsonify(run_id=run_id)

    @app.get('/api/projects/<identity>/runs/<int:run_id>/recovery-preflight')
    def run_recovery_preflight(identity, run_id):
        from .api import NetworkGate
        from .recovery import _run_frozen_plan_blockers, inspect_run_recovery
        conn=connect(identity)
        if conn is None:
            abort(404,'项目数据库不存在')
        try:
            from .storage import merge_status
            if merge_status(conn, run_id)['project_pending_pages']:
                abort(409, '请先完成待归并页，再执行完整恢复预检')
            run=conn.execute('SELECT 1 FROM runs WHERE run_id=?',(run_id,)).fetchone()
            if not run:
                abort(404,'未知运行ID')
            access=NetworkGate(private/'access.local.json')
            access_status=access.status()
            access_status['session_lock_available']=session_lock_available()
            result=inspect_run_recovery(conn,run_id,access_status=access_status)
            plan_blockers=_run_frozen_plan_blockers(conn,run_id)
            counts={row['state']:row['n'] for row in conn.execute(
                "SELECT state,COUNT(*) n FROM tasks WHERE run_id=? GROUP BY state",(run_id,))}
            cutoff=(datetime.now(timezone.utc)-timedelta(hours=1)).isoformat()
            target=result.get('target') or {}
            from .scheduler import _leaves
            leaves=_leaves(conn,run_id)
            skipped_ids={task['task_id'] for task in leaves if task['execution_state']=='cursor_exhausted'}
            review_windows=sum(task['state'] in ('incomplete','exhausted_unverified','failed','window_deferred') for task in leaves)
            interrupted_ids={task['task_id'] for task in leaves if task['execution_state'] in ('interrupted','recovery_pending') or
                             task['state'] in ('partial','paused_access') or
                             (task['state']=='failed' and task['reason'] in ('malformed_or_unknown_response','local_lock','recovery_approval_required'))}
            parents={row[0] for row in conn.execute('''SELECT parent.task_id FROM tasks parent
                WHERE parent.run_id=? AND EXISTS(SELECT 1 FROM task_plans child WHERE child.parent_task_id=parent.task_id)''',(run_id,))}
            skipped_ids.update(parents)
            if target.get('task_id') in skipped_ids:
                skipped_ids.remove(target['task_id'])
            result.update(
                pending_windows=sum(counts.get(s,0) for s in ('pending','running','paused_manual','paused_budget')),
                interrupted_windows=len(interrupted_ids),
                review_windows=review_windows,
                skipped_windows=len(skipped_ids),
                config_match=not plan_blockers,
                database_integrity_ok='sqlite_integrity_failure' not in result['blockers'],
                foreign_keys_clear='sqlite_foreign_key_failure' not in result['blockers'],
                backup_status='not_required_read_only_preflight',
            )
            result['wait_counters']={
                'recent_global_wait_count':access._recent_global_wait_count(),
                'global_hourly_wait_limit':5,
                'recent_run_wait_count':conn.execute('''SELECT COUNT(*) FROM access_waits
                    WHERE run_id=? AND reason IN ('rate_limited_429','server_retry_wait','temporary_server')
                    AND started_at>=?''',(run_id,cutoff)).fetchone()[0],
            }
            return jsonify(result)
        finally:
            conn.close()

    @app.post('/api/projects/<identity>/tasks/<int:task_id>/review')
    def review_legacy_task(identity, task_id):
        from .storage import Store
        from .auth import FileLock
        from .api import NetworkGate
        from .recovery import review_task
        with lock:
            idle()
            data = payload()
            if data.get('confirmed') is not True:
                abort(400, '本地复核需要明确确认；此操作不会启动API请求')
            with Store(directory(identity) / 'research.sqlite3') as store:
                from .storage import merge_status
                if merge_status(store.conn)['project_pending_pages']:
                    abort(409, '请先归并待处理页，再执行恢复复核')
                task = store.task(task_id)
                if task['run_id'] != data.get('run_id'):
                    abort(409, '复核窗口与当前选择运行不匹配')
                with FileLock(private / 'session.lock'):
                    result = review_task(store, task_id, confirmed=True,
                        access_status=NetworkGate(private / 'access.local.json').status())
            return jsonify(result)

    @app.post('/api/control')
    def control():
        with lock:
            data = payload()
            if data.get('action') not in ('pause', 'stop'):
                abort(400)
            if not active() or data.get('project_id') != state['project'] or data.get('run_id') != state['run_id']:
                abort(409, '控制请求与活动项目或运行不匹配')
            state['action'] = data['action']
            stop.set()
            return jsonify(stopping=active())

    @app.get('/api/projects/<identity>/status')
    def status(identity):
        item = metadata(identity)
        conn = connect(identity)
        result = {'project': item, 'database': str(directory(identity) / 'research.sqlite3'),
                  'active': active() and state['project'] == identity, 'error': None}
        if request.args.get('light') == '1':
            try:
                from .monitor import light_snapshot
                from .storage import merge_status
                from .api import NetworkGate
                result['runs'] = []
                if conn:
                    result['runs'] = [dict(r) for r in conn.execute('SELECT * FROM runs ORDER BY run_id DESC')]
                    run_id = request.args.get('run_id', type=int)
                    if run_id is None and result['runs']:
                        run_id = result['runs'][0]['run_id']
                    if run_id is not None:
                        try:
                            result['snapshot'] = light_snapshot(conn, run_id)
                        except ValueError as exc:
                            abort(404, str(exc))
                        result['merge'] = merge_status(conn, run_id, lightweight=True)
                        result['active'] = active() and state['project'] == identity and state['run_id'] == run_id
                        if state['project'] == identity and state['run_id'] == run_id:
                            result['error'] = state['error']
                        result['error'] = result['error'] or result['snapshot'].get('diagnostic')
                        diagnostic_file = directory(identity) / ('run-%s.diagnostic.json' % run_id)
                        if not result['active'] and diagnostic_file.exists() and result['snapshot']['state'] in ('failed','paused_access'):
                            result['error'] = json.loads(diagnostic_file.read_text(encoding='utf-8'))
                gate = NetworkGate(private / 'access.local.json')
                result['access'] = gate.status()
                result['access'].update(recent_global_wait_count=gate._recent_global_wait_count(), global_hourly_wait_limit=5)
                resume_status(conn, result.get('snapshot'), result['access'])
                if conn and result.get('snapshot'):
                    cutoff = (datetime.now(timezone.utc)-timedelta(hours=1)).isoformat()
                    count = conn.execute("""SELECT COUNT(*) FROM access_waits WHERE run_id=?
                        AND reason IN ('rate_limited_429','server_retry_wait','temporary_server') AND started_at>=?""",
                        (result['snapshot']['run_id'], cutoff)).fetchone()[0]
                    result['wait_counters'] = {'recent_run_wait_count': count,
                        'recent_global_wait_count': result['access']['recent_global_wait_count'],
                        'global_hourly_wait_limit': 5}
                store = state.get('store') if result['active'] else None
                result['current_merge_mode'] = getattr(store, 'merge_mode', None)
                result['preferences'] = preferences(identity)
                result['materialization_error'] = (getattr(store, 'last_materialization_error', None) if store else
                    state.get('materialization_error') if state['project'] == identity else None)
                if result['materialization_error'] and not result['error']:
                    from .diagnostics import safe_diagnostic
                    result['error'] = safe_diagnostic('materialization_failed', 'collection')
                return jsonify(result)
            finally:
                if conn:
                    conn.close()
        if conn:
            try:
                from .scheduler import snapshot
                run_id = request.args.get('run_id', type=int)
                if run_id is None:
                    row = conn.execute('SELECT MAX(run_id) FROM runs').fetchone()
                    run_id = row[0]
                result['runs'] = [dict(row) for row in conn.execute('SELECT * FROM runs ORDER BY run_id DESC')]
                if run_id:
                    result['snapshot'] = snapshot(conn, run_id)
                    result['active'] = active() and state['project'] == identity and state['run_id'] == run_id
                    if state['project'] == identity and state['run_id'] == run_id:
                        result['error'] = state['error']
                    if result['snapshot'].get('diagnostic'):
                        result['error'] = result['snapshot']['diagnostic']
                    if result['snapshot'].get('current_task'):
                        result['snapshot']['current_task'].pop('cursor', None)
                    from .monitor import window_diagnostics, quality_summary, recovery_candidates
                    from .api import NetworkGate
                    gate=NetworkGate(private/'access.local.json')
                    result['windows'] = window_diagnostics(conn, run_id)
                    result['quality'] = quality_summary(conn, run_id)
                    access = gate.status()
                    result['recovery_tasks'] = recovery_candidates(conn, run_id, access)
                    resume_status(conn, result['snapshot'], access)
                    cutoff=(datetime.now(timezone.utc)-timedelta(hours=1)).isoformat()
                    result['wait_counters']={
                        'recent_global_wait_count':gate._recent_global_wait_count(),
                        'global_hourly_wait_limit':result['snapshot']['run_policy']['global_hourly_wait_limit'],
                        'recent_run_wait_count':conn.execute('''SELECT COUNT(*) FROM access_waits
                            WHERE run_id=? AND reason IN ('rate_limited_429','server_retry_wait','temporary_server')
                            AND started_at>=?''',(run_id,cutoff)).fetchone()[0],
                    }
                    diagnostic_file = directory(identity) / ('run-%s.diagnostic.json' % run_id)
                    if not result['active'] and diagnostic_file.exists() and result['snapshot']['state'] in ('failed','paused_access'):
                        result['error'] = json.loads(diagnostic_file.read_text(encoding='utf-8'))
            finally:
                conn.close()
        return jsonify(result)

    @app.post('/api/projects/<identity>/runs/<int:run_id>/statistics')
    def statistics(identity, run_id):
        """One in-flight read snapshot per project/run, with bounded shared cache."""
        data = payload()
        prefs = preferences(identity)
        manual = data.get('manual') is True
        if not manual and prefs['stats_interval'] is None:
            abort(409, '自动统计已关闭，请手动刷新')
        exact = manual or prefs['exact_policy'] == 'auto'
        key = (identity, run_id)
        while True:
            with cache_lock:
                cached = snapshots.get(key)
                if (not manual and cached and cached['exact'] == exact and
                    time.monotonic() - cached['monotonic'] < prefs['stats_interval']):
                    snapshots.move_to_end(key)
                    return jsonify(dict(cached['value'], cached=True))
                flight = flights.get(key)
                if flight is None:
                    if len(flights) >= 4:
                        abort(503, '统计任务较多，请稍后重试')
                    flight = {'event': threading.Event(), 'exact': exact}
                    flights[key] = flight
                    break
            if not flight['event'].wait(120):
                abort(503, '统计仍在计算，请稍后重试')
            if 'value' not in flight:
                abort(503, '统计查询失败，保留上次结果')
            if not exact or flight['exact']:
                return jsonify(dict(flight['value'], cached=True))
        started = time.monotonic()
        conn = None
        try:
            from .scheduler import snapshot
            from .monitor import quality_summary
            from .storage import merge_status
            conn = connect(identity)
            if not conn:
                abort(404, '项目数据库不存在')
            watermark = conn.execute('SELECT MAX(page_id) FROM page_audit WHERE run_id=?', (run_id,)).fetchone()[0]
            value = snapshot(conn, run_id, exact=exact)
            value.pop('daily_coverage', None)
            if value.get('current_task'):
                value['current_task'].pop('cursor', None)
            result = {'snapshot': value, 'quality': quality_summary(conn, run_id),
                      'merge': merge_status(conn, run_id), 'page_watermark': watermark,
                      'updated_at': datetime.now(timezone.utc).isoformat(),
                      'duration_seconds': time.monotonic() - started, 'cached': False}
            with cache_lock:
                previous = snapshots.get(key)
                if exact:
                    exact_counts = dict(value['counts'])
                    exact_at = result['updated_at']
                    exact_watermark = watermark
                else:
                    exact_counts = previous.get('exact_counts') if previous else None
                    exact_at = previous.get('exact_at') if previous else None
                    exact_watermark = previous.get('exact_watermark') if previous else None
                    if exact_counts:
                        for name, count in exact_counts.items():
                            if name != 'returned':
                                value['counts'][name] = count
                result['exact_updated_at'] = exact_at
                result['exact_page_watermark'] = exact_watermark
                snapshots[key] = {'value': result, 'monotonic': time.monotonic(), 'exact': exact,
                                  'exact_counts': exact_counts, 'exact_at': exact_at,
                                  'exact_watermark': exact_watermark}
                snapshots.move_to_end(key)
                while len(snapshots) > 8:
                    snapshots.popitem(last=False)
                flight['value'] = result
            return jsonify(result)
        finally:
            if conn:
                conn.close()
            with cache_lock:
                flights.pop(key, None)
                flight['event'].set()

    @app.get('/api/projects/<identity>/runs/<int:run_id>/details/<kind>')
    def details(identity, run_id, kind):
        conn = connect(identity)
        if not conn:
            abort(404, '项目数据库不存在')
        try:
            if not conn.execute('SELECT 1 FROM runs WHERE run_id=?', (run_id,)).fetchone():
                abort(404, '未知运行ID')
            page = max(1, request.args.get('page', 1, type=int))
            size = 50
            offset = (page-1)*size
            if kind == 'windows':
                from .monitor import window_diagnostics
                from .storage import merge_status
                rows = window_diagnostics(conn, run_id, size+1, offset)
                if merge_status(conn, run_id)['pending_pages']:
                    for row in rows:
                        row.update(unique_uris=None, declared_time_anomalies=None,
                                   reported_minus_unique=None, current_reported_gap=None,
                                   report_comparison='待归并，独立URI与差额暂不可用')
            elif kind == 'daily':
                from .monitor import daily_coverage
                rows = daily_coverage(conn, run_id)[offset:offset+size+1]
            elif kind == 'recovery':
                from .monitor import recovery_candidates
                from .storage import merge_status
                from .api import NetworkGate
                if merge_status(conn)['project_pending_pages']:
                    abort(409, '请先完成待归并页，再检查历史复核证据')
                rows = recovery_candidates(conn, run_id, NetworkGate(private/'access.local.json').status(), size+1, offset)
            else:
                abort(404)
            return jsonify(rows=rows[:size], has_more=len(rows)>size, page=page)
        finally:
            conn.close()

    @app.get('/api/projects/<identity>/resources')
    def resources(identity):
        path = directory(identity) / 'research.sqlite3'
        def size(file):
            try:
                return file.stat().st_size
            except FileNotFoundError:
                return 0
        rss = None
        try:
            import os
            rss = int(subprocess.check_output(['ps', '-o', 'rss=', '-p', str(os.getpid())],
                                               timeout=2, text=True).strip()) * 1024
        except (OSError, ValueError, subprocess.SubprocessError):
            pass
        store = state.get('store') if state['project'] == identity else None
        return jsonify(database_bytes=size(path), wal_bytes=size(Path(str(path)+'-wal')),
                       disk_free_bytes=shutil.disk_usage(directory(identity)).free, rss_bytes=rss,
                       last_commit_seconds=(getattr(store, 'last_commit_seconds', None) if store else
                           state.get('last_commit_seconds') if state['project'] == identity else None))

    @app.post('/api/projects/<identity>/materialize')
    def materialize(identity):
        from .storage import Store, merge_status
        path = directory(identity) / 'research.sqlite3'
        if not path.exists():
            abort(404, '项目数据库不存在')
        with lock:
            idle()
            state['maintenance'] = True
        try:
            with Store(path) as store:
                processed = store.materialize_pending(max_pages=5)
                return jsonify(processed=processed, merge=merge_status(store.conn))
        finally:
            with lock:
                state['maintenance'] = False

    @app.get('/api/projects/<identity>/posts')
    def posts(identity):
        conn = connect(identity)
        if not conn:
            return jsonify(rows=[], total=0)
        try:
            page = max(1, request.args.get('page', 1, type=int))
            query = request.args.get('q', '').strip()
            clauses, args = [], []
            if query:
                clauses.append('data_json LIKE ?')
                args.append('%' + query + '%')
            where = ' WHERE ' + ' AND '.join(clauses) if clauses else ''
            if 'after' in request.args:
                after = request.args.get('after')
                if after:
                    clauses.append('post_uri > ?')
                    args.append(after)
                where = ' WHERE ' + ' AND '.join(clauses) if clauses else ''
                rows = list(conn.execute('SELECT post_uri,data_json FROM posts' + where + ' ORDER BY post_uri LIMIT 31', args))
                return jsonify(rows=[json.loads(row['data_json']) for row in rows[:30]],
                               next_cursor=rows[29]['post_uri'] if len(rows)>30 else None)
            rows = conn.execute('SELECT data_json FROM posts' + where + ' ORDER BY post_uri LIMIT 30 OFFSET ?', (*args, (page-1)*30))
            total = conn.execute('SELECT COUNT(*) FROM posts' + where, args).fetchone()[0]
            return jsonify(rows=[json.loads(row[0]) for row in rows], total=total)
        finally:
            conn.close()

    @app.get('/api/credentials')
    def credential_info():
        from .auth import credential_status
        return jsonify(credential_status(private))

    @app.post('/api/credentials')
    def credentials():
        from .auth import validate_and_save_credentials
        with lock:
            idle()
            data = payload()
            if data.get('authorization') is not True:
                abort(400, '验证凭据会向官方认证入口发出请求，请明确授权')
            try:
                result = validate_and_save_credentials(private, data.get('handle', ''), data.get('app_password', ''), network(data.get('network', {})))
                return jsonify(result)
            except Exception as exc:
                from .diagnostics import safe_diagnostic
                return jsonify(diagnostic=getattr(exc, 'diagnostic', safe_diagnostic('local_error', 'credentials'))), 400

    @app.get('/api/access')
    def access_status():
        from .api import NetworkGate
        gate=NetworkGate(private / 'access.local.json')
        result=gate.status()
        result.update(recent_global_wait_count=gate._recent_global_wait_count(),global_hourly_wait_limit=5)
        return jsonify(result)

    @app.post('/api/access/resume')
    def resume_access():
        from .api import NetworkGate
        from .auth import FileLock, read_private
        with lock:
            idle()
            if payload().get('reviewed') is not True:
                abort(400, '请先复核官方访问条件并明确确认恢复')
            with FileLock(private / 'session.lock'):
                gate = NetworkGate(private / 'access.local.json')
                previous = gate.status()
                if previous.get('reason'):
                    if previous.get('until') and gate.wall() < previous['until']:
                        from .api import AccessPaused
                        raise AccessPaused('server_wait_not_finished')
                    audit_path = private / 'access_recovery.local.json'
                    audit = read_private(audit_path) or []
                    audit.append({'event':'user_confirmed_resume','at_utc':datetime.now(timezone.utc).isoformat(),'prior_pause':gate.state})
                    atomic_json(audit_path, audit)
                    gate.resume_access(confirmed_after_restart=True)
            return jsonify(resumed=True)

    @app.post('/api/projects/<identity>/export')
    def export(identity):
        from .storage import merge_status
        data = payload()
        db = directory(identity) / 'research.sqlite3'
        if not db.exists():
            abort(404, '项目数据库不存在')
        formats = data.get('formats', ['csv'])
        if not isinstance(formats, list) or not formats or set(formats) - {'csv', 'xlsx'}:
            raise ValueError('格式仅支持csv/xlsx')
        with lock:
            idle()
            conn = connect(identity)
            try:
                if merge_status(conn)['project_pending_pages'] and data.get('materialize') is not True:
                    abort(409, '存在待归并页，请明确选择先完成归并再导出')
            finally:
                conn.close()
            job = {'id': uuid4().hex, 'project': identity, 'status': 'running', 'phase': '准备快照'}
            state['export'] = job
            export_cancel.clear()
            path = root / 'exports' / identity / (datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S') + '-' + uuid4().hex[:8])

            def execute():
                try:
                    from .export import export_project
                    from .storage import Store
                    if data.get('materialize') is True:
                        job['phase'] = '归并待处理页'
                        with Store(db) as store:
                            while not export_cancel.is_set() and store.materialize_pending(max_pages=5):
                                pass
                    if export_cancel.is_set():
                        raise ValueError('导出已取消')
                    job['phase'] = '生成一致性快照'
                    result = export_project(db, path, formats=tuple(formats),
                        run_id=data.get('run_id'), keywords=data.get('keywords') or None,
                        start=data.get('start') or None, end=data.get('end') or None,
                        valid_only=data.get('valid_only', True), text_only=data.get('text_only', False),
                        excel_safe=data.get('excel_safe', True), cancel=export_cancel.is_set)
                    job.update(status='completed', directory=str(path), manifest=result)
                except Exception as exc:
                    job.update(status='cancelled' if export_cancel.is_set() else 'failed',
                               error='导出已取消' if export_cancel.is_set() else '导出失败，请检查磁盘空间与本地数据')

            if data.get('async') is True:
                thread = threading.Thread(target=execute, daemon=True)
                state['export_thread'] = thread
                thread.start()
                return jsonify(job_id=job['id']), 202
            state['export_thread'] = threading.current_thread()
        execute()
        if job['status'] != 'completed':
            abort(409, job.get('error', '导出失败'))
        return jsonify(directory=job['directory'], manifest=job['manifest'])

    @app.route('/api/export/<job_id>', methods=['GET', 'POST'])
    def export_job(job_id):
        with lock:
            job = state['export']
            if not job or job['id'] != job_id:
                abort(404, '未知导出任务')
            if request.method == 'POST' and job['status'] == 'running':
                export_cancel.set()
            return jsonify(job)

    return app
