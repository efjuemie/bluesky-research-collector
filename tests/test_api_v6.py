import base64
import json
import time
from email.utils import formatdate

import httpx
import pytest

from collector.api import AccessPaused, BlueskyAPI, CollectorError, NetworkGate, retry_deadline
from collector.auth import save_credentials
from collector.storage import Store


def _token():
    payload = base64.urlsafe_b64encode(json.dumps({'exp': int(time.time()) + 7200}).encode()).decode().rstrip('=')
    return 'e30.' + payload + '.AA'


def _api(monkeypatch, private, search_body):
    import atproto_client.request

    calls = []
    original = atproto_client.request.Request
    def handler(request):
        calls.append(request.url.path)
        if request.url.path.endswith('createSession'):
            return httpx.Response(200, json=dict(did='did:plc:fixture', handle='fixture.test',
                                                 accessJwt=_token(), refreshJwt=_token()))
        if request.url.path.endswith('searchPosts'):
            if isinstance(search_body, tuple):
                content, content_type = search_body
                return httpx.Response(200, content=content, headers={'content-type': content_type})
            return httpx.Response(200, json=search_body)
        raise AssertionError('unexpected API request')

    def factory(**kwargs):
        kwargs.pop('proxy', None)
        kwargs['trust_env'] = False
        kwargs['transport'] = httpx.MockTransport(handler)
        return original(**kwargs)

    monkeypatch.setattr(atproto_client.request, 'Request', factory)
    save_credentials(private, 'fixture.test', 'synthetic-password')
    api = BlueskyAPI(private, {'proxy_mode': 'direct', 'request_interval_seconds': 0.001})
    api.login()
    return api, calls


def test_retry_deadline_uses_server_date_and_later_trusted_reset():
    now = 1000
    headers = {
        'Date': formatdate(2000, usegmt=True),
        'Retry-After': formatdate(2010, usegmt=True),
        'RateLimit-Reset': '2025',
    }
    assert retry_deadline(headers, lambda: now) == 1026
    assert retry_deadline({'retry-after': '10', 'ratelimit-reset': '1060'}, lambda: now) == 1061
    assert retry_deadline({'retry-after': 'unknown', 'ratelimit-reset': 'bad'}, lambda: now) is None


def test_validation_error_falls_back_to_same_http200_response_without_replay(tmp_path, monkeypatch):
    body = {'posts': [{'uri': 'at://did:plc:fixture/app.bsky.feed.post/one'}],
            'cursor': 'synthetic-cursor-secret', 'hitsTotal': 1, 'futureField': {'kept': True}}
    api, calls = _api(monkeypatch, tmp_path / 'private', body)
    try:
        response = api.search({'q': 'fixture', 'limit': 100})
        assert response == body
        assert calls.count('/xrpc/app.bsky.feed.searchPosts') == 1
        assert api.guard.counters['search'] == api.guard.search_http_attempt_count == 1
        assert api.guard.search_response_body is None
        diagnostic = api.last_search_diagnostic
        assert diagnostic['safe_error_kind'] == 'sdk_validation_error'
        assert diagnostic['disposition'] == 'fallback_recovered'
        assert diagnostic['http_status'] == 200
        assert diagnostic['response_bytes'] > 0
        assert diagnostic['exception_class'] == 'ValidationError'
        assert diagnostic['phase'] == 'sdk_decode'
        assert diagnostic['search_http_attempt_count'] == 1
        assert diagnostic['refresh_http_attempt_count'] == 0
        assert 'synthetic-cursor-secret' not in json.dumps(diagnostic)
        assert 'synthetic-password' not in json.dumps(diagnostic)
    finally:
        api.close()


@pytest.mark.parametrize(('body', 'kind'), [
    ({'posts': None}, 'malformed_posts'),
    ({'posts': [{}], 'cursor': 123}, 'malformed_response'),
    ({'posts': [{}], 'hitsTotal': -1}, 'malformed_hits_total'),
])
def test_sdk_fallback_validates_envelope_before_return(tmp_path, monkeypatch, body, kind):
    api, calls = _api(monkeypatch, tmp_path / ('private-' + kind), body)
    try:
        with pytest.raises(CollectorError) as captured:
            api.search({'q': 'fixture', 'limit': 100})
        assert captured.value.kind == kind
        assert len([path for path in calls if path.endswith('searchPosts')]) == 1
        assert captured.value.diagnostic['field_path'] in ('posts', 'cursor', 'hitsTotal')
        assert captured.value.diagnostic['phase'] == 'envelope_validation'
        assert captured.value.diagnostic['search_http_attempt_count'] == 1
    finally:
        api.close()


def test_oversized_cache_is_not_used_for_fallback(tmp_path, monkeypatch):
    api, calls = _api(monkeypatch, tmp_path / 'private', {'posts': [{}], 'hitsTotal': 1})
    api.guard.SEARCH_RESPONSE_CACHE_LIMIT = 1
    try:
        with pytest.raises(CollectorError) as captured:
            api.search({'q': 'fixture', 'limit': 100})
        assert captured.value.kind == 'sdk_validation_error'
        assert captured.value.diagnostic['response_bytes'] > 1
        assert len([path for path in calls if path.endswith('searchPosts')]) == 1
    finally:
        api.close()


@pytest.mark.parametrize('content_type', ['application/json', 'text/html'])
def test_http200_invalid_json_is_safely_classified(tmp_path, monkeypatch, content_type):
    api, calls = _api(monkeypatch, tmp_path / ('private-' + content_type.split('/')[1]),
                      (b'<html>synthetic-secret</html>' if content_type == 'text/html' else b'{broken', content_type))
    try:
        with pytest.raises(CollectorError) as captured:
            api.search({'q': 'fixture', 'limit': 100})
        assert captured.value.kind == 'response_decode_error', captured.value.diagnostic
        assert captured.value.diagnostic['content_type_class'] == ('html' if content_type == 'text/html' else 'json')
        assert 'synthetic-secret' not in json.dumps(captured.value.diagnostic)
        assert len([path for path in calls if path.endswith('searchPosts')]) == 1
    finally:
        api.close()


def test_unknown_program_exception_does_not_trigger_response_fallback(tmp_path, monkeypatch):
    api, calls = _api(monkeypatch, tmp_path / 'private', {'posts': [], 'hitsTotal': 0})
    assert api.search({'q': 'fixture', 'limit': 100})['posts'] == []
    api.guard.last_headers = {'retry-after':'999'}
    api.guard.last_response_bytes = 123
    def fail(_params):
        raise KeyError('synthetic-secret-program-error')
    monkeypatch.setattr(api.client.app.bsky.feed, 'search_posts', fail)
    try:
        with pytest.raises(CollectorError) as captured:
            api.search({'q': 'fixture', 'limit': 100})
        assert captured.value.kind == 'malformed_or_unknown_response'
        assert captured.value.diagnostic['exception_class'] == 'KeyError'
        assert captured.value.diagnostic['phase'] == 'sdk_call'
        assert captured.value.diagnostic['http_status'] is None
        assert captured.value.diagnostic['search_http_attempt_count'] == 0
        assert captured.value.diagnostic['refresh_http_attempt_count'] == 0
        assert captured.value.diagnostic['request_category'] is None
        assert api.guard.last_headers == {}
        assert api.guard.last_response_bytes == 0
        assert api.guard.last_request is None
        assert 'synthetic-secret-program-error' not in json.dumps(captured.value.diagnostic)
        assert len([path for path in calls if path.endswith('searchPosts')]) == 1
        assert api.last_search_diagnostic is None
    finally:
        api.close()


def test_invalid_search_params_fail_at_params_prepare_without_http(tmp_path, monkeypatch):
    api, calls = _api(monkeypatch, tmp_path / 'private-params', {'posts': [], 'hitsTotal': 0})
    try:
        with pytest.raises(CollectorError) as captured:
            api.search(None)
        assert captured.value.diagnostic['phase'] == 'params_prepare'
        assert captured.value.diagnostic['search_http_attempt_count'] == 0
        assert captured.value.diagnostic['refresh_http_attempt_count'] == 0
        assert captured.value.diagnostic['request_category'] is None
        assert not [path for path in calls if path.endswith('searchPosts')]
    finally:
        api.close()


def test_observed_search_and_refresh_http_counts_are_separate(tmp_path, monkeypatch):
    api, _calls = _api(monkeypatch, tmp_path / 'private', {'posts': [], 'hitsTotal': 0})
    try:
        api.guard.start_search_attempt()
        refresh = httpx.Request('POST', 'https://bsky.social/xrpc/com.atproto.server.refreshSession', json={})
        api.guard.before(refresh)
        api.guard.after(httpx.Response(200, json={}, request=refresh))
        search = httpx.Request('POST', 'https://api.bsky.app/xrpc/app.bsky.feed.searchPosts', json={})
        api.guard.before(search)
        api.guard.after(httpx.Response(200, json={'posts': [], 'hitsTotal': 0}, request=search))
        diagnostic = api.safe_error(RuntimeError('synthetic'), 'search').diagnostic
        assert diagnostic['phase'] == 'http_response'
        assert diagnostic['search_http_attempt_count'] == 1
        assert diagnostic['refresh_http_attempt_count'] == 1
        assert diagnostic['login_http_attempt_count'] == 0
        assert diagnostic['http_attempt_count'] == 1
    finally:
        api.close()


def test_expired_temporary_wait_needs_persistent_authorization_and_limit(tmp_path):
    now = time.time()
    deadline = now + 30
    path = tmp_path / 'private' / 'access.local.json'
    gate = NetworkGate(path, wall=lambda: now + 31)
    gate.pause('server_retry_wait', deadline)
    with Store(tmp_path / 'wait.sqlite') as store:
        run = store.create_run({'mode': 'synthetic'})
        task = store.add_task(run, 'fixture', 'fixture', '2026-11-04T04:00:00Z', '2026-11-04T05:00:00Z')
        wait = store.begin_access_wait(run, 'server_retry_wait', deadline, True, task_id=task, attempt_number=1)
        assert gate.recover_temporary_wait(store, wait, authorized=False, user_paused=False) is False
        assert gate.status()['reason'] == 'server_retry_wait'
        assert gate.recover_temporary_wait(store, wait, authorized=True, user_paused=True) is False
        assert gate.status()['reason'] == 'server_retry_wait'
        assert store.conn.execute('SELECT status,outcome FROM access_waits WHERE wait_id=?', (wait,)).fetchone()[:] == ('cancelled', 'paused_manual')


def test_temporary_wait_recovery_clears_only_after_deadline_with_authorization(tmp_path):
    now = time.time()
    deadline = now + 30
    path = tmp_path / 'private' / 'access.local.json'
    gate = NetworkGate(path, wall=lambda: now + 31)
    gate.pause('server_retry_wait', deadline)
    with Store(tmp_path / 'wait.sqlite') as store:
        run = store.create_run({'mode': 'synthetic'})
        task = store.add_task(run, 'fixture', 'fixture', '2026-11-04T04:00:00Z', '2026-11-04T05:00:00Z')
        wait = store.begin_access_wait(run, 'server_retry_wait', deadline, True, task_id=task, attempt_number=1)
        assert gate.recover_temporary_wait(store, wait, authorized=True, user_paused=False)
        assert gate.status() == {'reason': None, 'until': None}
        assert store.conn.execute('SELECT status,outcome FROM access_waits WHERE wait_id=?', (wait,)).fetchone()[:] == ('finished', 'retry_pending')


def test_temporary_wait_recovery_respects_persisted_attempt_limit(tmp_path):
    now = time.time()
    deadline = now + 30
    path = tmp_path / 'private' / 'access.local.json'
    gate = NetworkGate(path, wall=lambda: now + 31)
    gate.pause('rate_limited_429', deadline)
    with Store(tmp_path / 'wait.sqlite') as store:
        run = store.create_run({'mode': 'synthetic'})
        task = store.add_task(run, 'fixture', 'fixture', '2026-11-04T04:00:00Z', '2026-11-04T05:00:00Z')
        wait = store.begin_access_wait(run, 'rate_limited_429', deadline, True,
                                       task_id=task, attempt_number=4)
        assert gate.recover_temporary_wait(store, wait, authorized=True, user_paused=False) is False
        assert store.conn.execute('SELECT status,outcome FROM access_waits WHERE wait_id=?', (wait,)).fetchone()[:] == ('manual_review', 'attempt_limit')
        assert gate.status()['reason'] == 'rate_limited_429'


def test_global_rolling_limit_is_counted_from_persisted_waits(tmp_path):
    now = time.time()
    wall = [now]
    monotonic = [1000.0]
    path = tmp_path / 'private' / 'access.local.json'
    gate = NetworkGate(path, clock=lambda: monotonic[0], wall=lambda: wall[0])
    for _ in range(6):
        gate.after(httpx.Response(429, headers={'Retry-After': '60'}))
        monotonic[0] += 1
    deadline = gate.status()['until']
    gate._monotonic_wait_deadline = monotonic[0] + (deadline - wall[0])

    with Store(tmp_path / 'run1.sqlite') as run1:
        run1_id = run1.create_run({'mode': 'synthetic'})
        run1_task = run1.add_task(run1_id, 'fixture', 'fixture', '2026-11-04T04:00:00Z', '2026-11-04T05:00:00Z')
        for _ in range(6):
            run1.begin_access_wait(run1_id, 'rate_limited_429', deadline, True,
                                   task_id=run1_task, attempt_number=1)
    with Store(tmp_path / 'run2.sqlite') as run2:
        run2_id = run2.create_run({'mode': 'synthetic'})
        run2_task = run2.add_task(run2_id, 'fixture', 'fixture', '2026-11-04T04:00:00Z', '2026-11-04T05:00:00Z')
        run2_wait = run2.begin_access_wait(run2_id, 'rate_limited_429', deadline, True,
                                           task_id=run2_task, attempt_number=1)
        wall[0] = deadline + 1
        monotonic[0] = gate._monotonic_wait_deadline + 1
        assert gate.recover_temporary_wait(run2, run2_wait, authorized=True, user_paused=False) is False
        assert run2.conn.execute('SELECT status,outcome FROM access_waits WHERE wait_id=?', (run2_wait,)).fetchone()[:] == ('manual_review', 'attempt_limit')


def test_wall_clock_jump_does_not_replace_monotonic_wait_deadline(tmp_path):
    wall, monotonic = [1000.0], [50.0]
    path = tmp_path / 'private' / 'access.local.json'
    gate = NetworkGate(path, clock=lambda: monotonic[0], wall=lambda: wall[0])
    gate.after(httpx.Response(429, headers={'Retry-After': '60'}))
    deadline = gate.status()['until']
    with Store(tmp_path / 'wait.sqlite') as store:
        run = store.create_run({'mode': 'synthetic'})
        task = store.add_task(run, 'fixture', 'fixture', '2026-11-04T04:00:00Z', '2026-11-04T05:00:00Z')
        wait = store.begin_access_wait(run, 'rate_limited_429', deadline, True, task_id=task)
        wall[0] = 2000.0
        assert gate.recover_temporary_wait(store, wait, authorized=True, user_paused=False) is False
        assert store.conn.execute('SELECT status FROM access_waits WHERE wait_id=?', (wait,)).fetchone()[0] == 'waiting'
        monotonic[0] = gate._monotonic_wait_deadline
        assert gate.recover_temporary_wait(store, wait, authorized=True, user_paused=False)


def test_same_process_manual_resume_cannot_skip_monotonic_wait(tmp_path):
    wall, monotonic = [1000.0], [50.0]
    path = tmp_path / 'private' / 'access.local.json'
    gate = NetworkGate(path, clock=lambda: monotonic[0], wall=lambda: wall[0])
    gate.after(httpx.Response(429, headers={'Retry-After': '60'}))
    deadline = gate.status()['until']
    restored = NetworkGate(path, clock=lambda: monotonic[0], wall=lambda: wall[0])
    wall[0] = deadline + 100
    with pytest.raises(CollectorError, match='server_wait_not_finished'):
        restored.resume_access(confirmed_after_restart=True)
    assert restored.status()['reason'] == 'rate_limited_429'
    monotonic[0] = restored._monotonic_wait_deadline
    restored.resume_access()
    assert restored.status() == {'reason': None, 'until': None}
    assert len(json.loads(path.read_text())['temporary_wait_history']) == 1


def test_restart_recovery_requires_confirmation_and_preserves_wait_history(tmp_path, monkeypatch):
    now = time.time()
    wall = [now]
    monotonic = [50.0]
    pid = [101]
    monkeypatch.setattr('collector.api.os.getpid', lambda: pid[0])
    path = tmp_path / 'private' / 'access.local.json'
    gate = NetworkGate(path, clock=lambda: monotonic[0], wall=lambda: wall[0])
    gate.after(httpx.Response(429, headers={'Retry-After': '10'}))
    deadline = gate.status()['until']
    with Store(tmp_path / 'wait.sqlite') as store:
        run = store.create_run({'mode': 'synthetic'})
        task = store.add_task(run, 'fixture', 'fixture', '2026-11-04T04:00:00Z', '2026-11-04T05:00:00Z')
        wait = store.begin_access_wait(run, 'rate_limited_429', deadline, True, task_id=task)
        pid[0] = 202
        restarted = NetworkGate(path, wall=lambda: deadline + 1)
        assert not restarted.recover_temporary_wait(store, wait, authorized=True, user_paused=False)
        assert restarted.recover_temporary_wait(store, wait, authorized=True, user_paused=False,
                                                confirmed_after_restart=True)
        persisted = json.loads(path.read_text())['temporary_wait_history']
        assert len(persisted) == 1


def test_expired_server_wait_does_not_auto_clear_in_request_hook(tmp_path):
    gate = NetworkGate(tmp_path / 'private' / 'access.local.json', wall=lambda: 2000)
    gate.pause('server_retry_wait', 1000)
    request = httpx.Request('GET', 'https://bsky.social/xrpc/app.bsky.feed.searchPosts')
    with pytest.raises(AccessPaused, match='server_retry_wait'):
        gate.before(request)
    assert gate.counters['http'] == 0
