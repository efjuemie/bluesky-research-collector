import json
import re
from types import SimpleNamespace

import pytest

from collector.api import CollectorError
from collector.auth import atomic_json
import collector.scheduler as scheduler
from collector.scheduler import initialize_run, run_collection
from collector.storage import Store
from collector.web import create_app


@pytest.fixture
def web(tmp_path):
    app = create_app(tmp_path)
    client = app.test_client()
    page = client.get('/', headers={'Host': '127.0.0.1'})
    token = re.search('name="csrf-token" content="([^"]+)"', page.text)[1]
    return app, client, {'Host': '127.0.0.1', 'X-CSRF-Token': token}, tmp_path


def _project(client, headers, keywords, name='circuit-fixture'):
    config = {'start_date': '2026-11-04', 'end_date': '2026-11-04',
              'keywords': keywords, 'max_search_requests': 100,
              'max_runtime_minutes': 30}
    project = client.post('/api/projects', json={
        'name': name, 'environment': 'production', 'config': config,
    }, headers=headers).json
    preview = client.post('/api/preview', json={'config': project['config']},
                          headers=headers).json
    return project, preview


def _mark_circuit(store, run_id, task_states, reason='consecutive_local_window_failures',
                  reviewed=()):
    tasks = {row['q']: row['task_id'] for row in store.conn.execute(
        'SELECT task_id,q FROM tasks WHERE run_id=?', (run_id,))}
    for query, state in task_states.items():
        if state == 'window_deferred':
            store.set_state(tasks[query], state, 'timeout')
            details = json.dumps({'task_id': tasks[query], 'reason': 'timeout', 'category': 'local'})
            store.conn.execute('''INSERT INTO run_events(run_id,kind,created_at,details_json)
                VALUES(?,?,?,?)''', (run_id, 'window_deferred', '2026-11-04T06:00:00Z', details))
            if query in reviewed:
                store.conn.execute('''INSERT INTO run_events(run_id,kind,created_at,details_json)
                    VALUES(?,?,?,?)''', (run_id, 'deferred_tail_review_started',
                                         '2026-11-04T06:01:00Z', details))
        elif state == 'incomplete':
            store.set_state(tasks[query], state, 'nonmonotonic_declared_time')
    with store.conn:
        store.conn.execute('UPDATE runs SET state=?,reason=? WHERE run_id=?',
                           ('finished_with_unresolved_windows', reason, run_id))
    return tasks


def _headers_with_token(client, headers):
    page = client.get('/', headers=headers)
    token = re.search('name="csrf-token" content="([^"]+)"', page.text)[1]
    return dict(headers, **{'X-CSRF-Token': token})


def _fast_retry_sleep(monkeypatch):
    collect = scheduler.collect_task

    def fast_collect(*args, **kwargs):
        kwargs.setdefault('sleep', lambda _: None)
        return collect(*args, **kwargs)

    monkeypatch.setattr(scheduler, 'collect_task', fast_collect)


def test_five_timeout_windows_expose_safe_diagnostic_and_pending_work(web, monkeypatch):
    _fast_retry_sleep(monkeypatch)
    _, client, headers, root = web
    keywords = ['timeout-%s' % index for index in range(6)]
    project, _ = _project(client, headers, keywords)
    database = root / 'projects' / 'web' / project['id'] / 'research.sqlite3'
    diagnostic = {'stage': 'search', 'safe_error_kind': 'timeout',
                  'request_category': 'search',
                  'request_path': '/xrpc/app.bsky.feed.searchPosts'}

    class API:
        def search(self, params):
            raise CollectorError('timeout', diagnostic)

    with Store(database) as store:
        run_id = initialize_run(store, project['config'])
        result = run_collection(store, API(), run_id, sleep=lambda _: None)
        assert result['state'] == 'finished_with_unresolved_windows'
        assert result['reason'] == 'consecutive_local_window_failures'
        assert store.conn.execute("SELECT COUNT(*) FROM tasks WHERE run_id=? AND state='window_deferred'",
                                  (run_id,)).fetchone()[0] == 5

    client = create_app(root).test_client()
    headers = _headers_with_token(client, headers)
    status = client.get('/api/projects/%s/status?light=1&run_id=%s' % (project['id'], run_id),
                        headers=headers).json
    snapshot = status['snapshot']
    assert snapshot['state'] == 'finished_with_unresolved_windows'
    assert snapshot['diagnostic']['safe_error_kind'] == 'timeout'
    assert snapshot['circuit_resume']['eligible'] is True
    assert snapshot['circuit_resume']['pending_windows'] == 1
    assert 'cursor' not in snapshot['current_task']
    full_status = client.get('/api/projects/%s/status?run_id=%s' % (project['id'], run_id),
                             headers=headers).json
    assert full_status['error']['safe_error_kind'] == 'timeout'
    assert full_status['snapshot']['diagnostic']['safe_error_kind'] == 'timeout'


def test_explicit_resume_retries_sixth_window_then_finishes_seventh_in_same_run(web, monkeypatch):
    _fast_retry_sleep(monkeypatch)
    app, client, headers, root = web
    keywords = ['timeout-%s' % index for index in range(7)]
    project, preview = _project(client, headers, keywords)
    database = root / 'projects' / 'web' / project['id'] / 'research.sqlite3'
    calls = {}
    call_order = []
    diagnostic = {'stage': 'search', 'safe_error_kind': 'timeout',
                  'request_category': 'search',
                  'request_path': '/xrpc/app.bsky.feed.searchPosts'}

    def search(params):
        query = params['q']
        calls[query] = calls.get(query, 0) + 1
        call_order.append((query, calls[query]))
        if query != 'timeout-6' and calls[query] <= 3:
            raise CollectorError('timeout', diagnostic)
        return {'posts': [], 'hitsTotal': 0}

    with Store(database) as store:
        run_id = initialize_run(store, project['config'])
        result = run_collection(store, SimpleNamespace(search=search), run_id)
        assert result['state'] == 'finished_with_unresolved_windows'
        assert result['reason'] == 'consecutive_local_window_failures'
        assert result['diagnostic']['safe_error_kind'] == 'timeout'
        assert calls == {'timeout-%s' % index: 3 for index in range(5)}

    class API:
        def __init__(self, private, network):
            self.guard = SimpleNamespace(state={}, counters={
                'http': 0, 'login': 0, 'refresh': 0, 'search': 0, 'other': 0, 'failed': 0,
                }, last_headers={})
            self.guard.status = lambda: {}

        def login(self):
            pass

        def search(self, params):
            return search(params)

        def close(self):
            pass

    app = create_app(root, api_factory=API)
    client = app.test_client()
    headers = _headers_with_token(client, headers)
    url = '/api/projects/%s/start' % project['id']
    no_preview = client.post(url, json={'run_id': run_id, 'authorization': True}, headers=headers)
    assert no_preview.status_code == 400
    unauthorized = client.post(url, json={'run_id': run_id,
        'authorization': False, 'confirmation': preview['confirmation']}, headers=headers)
    assert unauthorized.status_code == 400
    with Store(database) as store:
        assert store.conn.execute("SELECT COUNT(*) FROM run_events WHERE run_id=? AND kind='circuit_breaker_resumed'",
                                  (run_id,)).fetchone()[0] == 0
        run = store.conn.execute('SELECT state,reason FROM runs WHERE run_id=?', (run_id,)).fetchone()
        assert tuple(run) == ('finished_with_unresolved_windows', 'consecutive_local_window_failures')

    started = client.post(url, json={'run_id': run_id, 'authorization': True,
        'confirmation': preview['confirmation']}, headers=headers)
    assert started.status_code == 200, started.json
    thread = app.extensions['collector_state']['thread']
    thread.join(timeout=5)
    assert not thread.is_alive()
    with Store(database) as store:
        assert store.conn.execute('SELECT COUNT(*) FROM runs').fetchone()[0] == 1
        event = store.conn.execute("SELECT details_json FROM run_events WHERE run_id=? AND kind='circuit_breaker_resumed'",
                                   (run_id,)).fetchone()
        assert event is not None
        details = json.loads(event['details_json'])
        assert details['previous_state'] == 'finished_with_unresolved_windows'
        assert details['previous_reason'] == 'consecutive_local_window_failures'
        assert details['authorization'] == 'explicit'
        final_run = store.conn.execute('SELECT state,reason FROM runs WHERE run_id=?', (run_id,)).fetchone()
        assert final_run['state'] == 'completed_reported'
        states = {row['q']: row['state'] for row in store.conn.execute(
            'SELECT q,state FROM tasks WHERE run_id=?', (run_id,))}
        assert states == {'timeout-%s' % index: 'empty_reported' for index in range(7)}
    assert calls['timeout-5'] == 4
    assert calls['timeout-6'] == 1
    seventh_first = call_order.index(('timeout-6', 1))
    fourth_attempts = [index for index, (query, attempt) in enumerate(call_order)
                       if query in keywords[:6] and attempt == 4]
    assert fourth_attempts and seventh_first < min(fourth_attempts)


def test_circuit_resume_is_blocked_without_work_or_when_global_access_is_paused(web):
    _, client, headers, root = web
    project, preview = _project(client, headers, ['already-reviewed'])
    database = root / 'projects' / 'web' / project['id'] / 'research.sqlite3'
    with Store(database) as store:
        run_id = initialize_run(store, project['config'])
        _mark_circuit(store, run_id, {'already-reviewed': 'window_deferred'},
                      reviewed=('already-reviewed',))

    client = create_app(root).test_client()
    headers = _headers_with_token(client, headers)
    response = client.post('/api/projects/%s/start' % project['id'], json={
        'run_id': run_id, 'authorization': True, 'confirmation': preview['confirmation'],
    }, headers=headers)
    assert response.status_code == 409
    with Store(database) as store:
        assert store.conn.execute("SELECT COUNT(*) FROM run_events WHERE run_id=? AND kind='circuit_breaker_resumed'",
                                  (run_id,)).fetchone()[0] == 0

    # A separate circuit with pending work remains blocked by the shared pause.
    paused_project, paused_preview = _project(client, headers, ['pending'], name='paused-circuit')
    paused_db = root / 'projects' / 'web' / paused_project['id'] / 'research.sqlite3'
    with Store(paused_db) as store:
        paused_run = initialize_run(store, paused_project['config'])
        _mark_circuit(store, paused_run, {'pending': 'pending'})
    atomic_json(root / 'config' / 'access.local.json', {'reason': 'access_denied_403', 'until': None})
    blocked = client.post('/api/projects/%s/start' % paused_project['id'], json={
        'run_id': paused_run, 'authorization': True,
        'confirmation': paused_preview['confirmation'],
    }, headers=headers)
    assert blocked.status_code == 409
    with Store(paused_db) as store:
        assert store.conn.execute("SELECT COUNT(*) FROM run_events WHERE run_id=? AND kind='circuit_breaker_resumed'",
                                  (paused_run,)).fetchone()[0] == 0


def test_circuit_resume_keeps_legacy_manual_review_gate(web):
    _, client, headers, root = web
    project, preview = _project(client, headers, ['legacy', 'pending'])
    database = root / 'projects' / 'web' / project['id'] / 'research.sqlite3'
    with Store(database) as store:
        run_id = initialize_run(store, project['config'])
        _mark_circuit(store, run_id, {'legacy': 'incomplete', 'pending': 'pending'})
    for light in (0, 1):
        status = client.get('/api/projects/%s/status?light=%s' % (project['id'], light), headers=headers).json
        circuit = status['snapshot']['circuit_resume']
        assert circuit['legacy_review_required'] and not circuit['can_continue']
    response = client.post('/api/projects/%s/start' % project['id'], json={
        'run_id': run_id, 'authorization': True, 'confirmation': preview['confirmation'],
    }, headers=headers)
    assert response.status_code == 409
    assert '旧声明时间误停窗口' in response.json['error']
    with Store(database) as store:
        assert store.conn.execute("SELECT COUNT(*) FROM run_events WHERE run_id=? AND kind='circuit_breaker_resumed'",
                                  (run_id,)).fetchone()[0] == 0


def test_frozen_plan_blocker_prevents_circuit_resume(web):
    _, client, headers, root = web
    project, preview = _project(client, headers, ['fixture'])
    database = root / 'projects' / 'web' / project['id'] / 'research.sqlite3'
    with Store(database) as store:
        run_id = initialize_run(store, project['config'])
        tasks = _mark_circuit(store, run_id, {'fixture': 'pending'})
        with store.conn:
            store.conn.execute('UPDATE tasks SET q=? WHERE task_id=?', ('tampered query', tasks['fixture']))
    response = client.post('/api/projects/%s/start' % project['id'], json={
        'run_id': run_id, 'authorization': True, 'confirmation': preview['confirmation'],
    }, headers=headers)
    assert response.status_code == 409
    assert 'frozen_root_window_mismatch' in response.json['error']
    with Store(database) as store:
        assert store.conn.execute("SELECT COUNT(*) FROM run_events WHERE run_id=? AND kind IN ('circuit_breaker_resumed','unresolved_windows_resumed')",
                                  (run_id,)).fetchone()[0] == 0


def test_generic_unresolved_run_can_continue_pending_work_with_explicit_event(web):
    app, client, headers, root = web
    project, preview = _project(client, headers, ['pending'], name='unresolved-pending')
    database = root / 'projects' / 'web' / project['id'] / 'research.sqlite3'
    with Store(database) as store:
        run_id = initialize_run(store, project['config'])
        with store.conn:
            store.conn.execute("UPDATE runs SET state='finished_with_unresolved_windows',reason='其余计划已处理；未完成窗口保留待复核' WHERE run_id=?",
                               (run_id,))

    class API:
        def __init__(self, private, network):
            self.guard = SimpleNamespace(state={}, counters={
                'http': 0, 'login': 0, 'refresh': 0, 'search': 0, 'other': 0, 'failed': 0,
            }, last_headers={})
            self.guard.status = lambda: {}

        def login(self):
            pass

        def search(self, params):
            return {'posts': [], 'hitsTotal': 0}

        def close(self):
            pass

    app = create_app(root, api_factory=API)
    client = app.test_client()
    headers = _headers_with_token(client, headers)
    response = client.post('/api/projects/%s/start' % project['id'], json={
        'run_id': run_id, 'authorization': True, 'confirmation': preview['confirmation'],
    }, headers=headers)
    assert response.status_code == 200, response.json
    app.extensions['collector_state']['thread'].join(timeout=5)
    with Store(database) as store:
        assert store.conn.execute('SELECT COUNT(*) FROM runs').fetchone()[0] == 1
        assert store.conn.execute("SELECT COUNT(*) FROM run_events WHERE run_id=? AND kind='unresolved_windows_resumed'",
                                  (run_id,)).fetchone()[0] == 1
        assert store.conn.execute("SELECT COUNT(*) FROM run_events WHERE run_id=? AND kind='circuit_breaker_resumed'",
                                  (run_id,)).fetchone()[0] == 0
        assert store.conn.execute('SELECT state FROM runs WHERE run_id=?', (run_id,)).fetchone()[0] == 'completed_reported'


def test_failed_tail_does_not_count_the_same_window_twice(tmp_path, monkeypatch):
    _fast_retry_sleep(monkeypatch)
    with Store(tmp_path / 'repeated-tail.sqlite') as store:
        run_id = initialize_run(store, {'start_date': '2026-11-04', 'end_date': '2026-11-04',
                                        'keywords': ['a', 'b', 'c', 'd']})
        _mark_circuit(store, run_id, {})
        with store.conn:
            store.conn.execute('INSERT INTO run_events(run_id,kind,created_at,details_json) VALUES(?,?,?,?)',
                               (run_id, 'circuit_breaker_resumed', '2026-11-04T06:00:00Z',
                                json.dumps({'authorization': 'explicit', 'previous_state': 'finished_with_unresolved_windows',
                                            'previous_reason': 'consecutive_local_window_failures'})))

        def search(params):
            raise CollectorError('timeout')

        result = run_collection(store, SimpleNamespace(search=search), run_id)
        assert result['state'] == 'finished_with_unresolved_windows'
        assert result['reason'] != 'consecutive_local_window_failures'
        assert store.conn.execute("SELECT COUNT(*) FROM run_events WHERE kind='window_deferred'").fetchone()[0] == 8
        assert not result['circuit_resume']['eligible']
