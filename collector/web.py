"""Loopback UI. Polling/export are local; only explicit start/configure may network."""
import hashlib
import json
from pathlib import Path
import re
import secrets
import sqlite3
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
    state = {'thread': None, 'project': None, 'run_id': None, 'error': None, 'action': None}
    lock, stop = threading.Lock(), threading.Event()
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
        if active():
            abort(409, '请先暂停当前采集或等待操作完成')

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

    def background(identity, run_id, config, net, confirmed_continue=False):
        from .api import BlueskyAPI, NetworkGate, CollectorError, AccessPaused
        from .storage import Store
        from .scheduler import run_collection
        from .diagnostics import safe_diagnostic
        api = None
        try:
            with Store(directory(identity) / 'research.sqlite3') as store:
                collecting = False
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
                    run_collection(store, api, run_id, should_stop=stop.is_set)
                    if state['action'] == 'stop':
                        with store.conn:
                            store.conn.execute("UPDATE runs SET state='stopped',reason='stopped_by_user' WHERE run_id=?", (run_id,))
                except Exception as exc:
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
                    same_run_recovery = row is not None and row['state']=='failed' and row['reason'] in ('malformed_or_unknown_response','local_lock')
                    if row is None or (row['state'] not in ('pending', 'paused_manual', 'paused_budget', 'running', 'stopped', 'paused_access') and not (row['state'] == 'failed' and row['reason'] == 'authentication_401') and not same_run_recovery):
                        abort(409, '本运行不可自动继续，请复核错误或覆盖状态')
                    legacy = store.conn.execute("SELECT COUNT(*) FROM tasks WHERE run_id=? AND state='incomplete' AND reason IN ('nonmonotonic_declared_time','nonmonotonic_declared_time_across_pages')", (run_id,)).fetchone()[0]
                    if legacy:
                        abort(409, '请先完成旧声明时间误停窗口的本地人工复核，再另行授权继续')
                    saved = normalize_config(json.loads(row['config_json']))
                    budget_keys = ('max_search_requests', 'max_runtime_minutes', 'max_unique_posts')
                    if {k:v for k,v in saved.items() if k not in budget_keys} != {k:v for k,v in config.items() if k not in budget_keys}:
                        abort(409, '研究配置已修改；请恢复原配置后继续，或创建新运行')
                    changes = {k:config[k] for k in budget_keys if config[k] != saved[k]}
                    if changes:
                        from .scheduler import extend_budget
                        extend_budget(store, run_id, **changes)
                    if same_run_recovery:
                        from .api import NetworkGate
                        from .recovery import prepare_run_recovery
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
            state.update(project=identity, run_id=run_id, error=None, action=None)
            thread = threading.Thread(target=background, args=(identity, run_id, config, item['network'],confirmed_continue), daemon=True)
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
                             (task['state']=='failed' and task['reason']=='malformed_or_unknown_response')}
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
                database_integrity_ok=conn.execute('PRAGMA integrity_check').fetchone()[0]=='ok',
                foreign_keys_clear=not bool(conn.execute('PRAGMA foreign_key_check').fetchone()),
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
                    if result['snapshot']['state'] in ('failed','paused_access') and result['snapshot'].get('diagnostic'):
                        result['error'] = result['snapshot']['diagnostic']
                    if result['snapshot'].get('current_task'):
                        result['snapshot']['current_task'].pop('cursor', None)
                    from .monitor import window_diagnostics, quality_summary, recovery_candidates
                    from .api import NetworkGate
                    gate=NetworkGate(private/'access.local.json')
                    result['windows'] = window_diagnostics(conn, run_id)
                    result['quality'] = quality_summary(conn, run_id)
                    result['recovery_tasks'] = recovery_candidates(conn, run_id, gate.status())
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

    @app.get('/api/projects/<identity>/posts')
    def posts(identity):
        conn = connect(identity)
        if not conn:
            return jsonify(rows=[], total=0)
        try:
            page = max(1, request.args.get('page', 1, type=int))
            query = request.args.get('q', '')
            rows = conn.execute('SELECT data_json FROM posts WHERE data_json LIKE ? ORDER BY post_uri LIMIT 30 OFFSET ?', ('%' + query + '%', (page-1)*30))
            return jsonify(rows=[json.loads(row[0]) for row in rows], total=conn.execute('SELECT COUNT(*) FROM posts WHERE data_json LIKE ?', ('%' + query + '%',)).fetchone()[0])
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
        from .export import export_project
        data = payload()
        directory(identity)
        formats = data.get('formats', ['csv'])
        if not isinstance(formats, list) or not formats or set(formats) - {'csv', 'xlsx'}:
            raise ValueError('格式仅支持csv/xlsx')
        path = root / 'exports' / identity / (datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S') + '-' + uuid4().hex[:8])
        result = export_project(directory(identity) / 'research.sqlite3', path, formats=tuple(formats),
                                run_id=data.get('run_id'), keywords=data.get('keywords') or None,
                                start=data.get('start') or None, end=data.get('end') or None,
                                valid_only=data.get('valid_only', True), text_only=data.get('text_only', False),
                                excel_safe=data.get('excel_safe', True))
        return jsonify(directory=str(path), manifest=result)

    return app
