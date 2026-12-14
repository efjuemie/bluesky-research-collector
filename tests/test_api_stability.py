import errno
import os
from types import SimpleNamespace

import httpx
import pytest

from collector.api import BlueskyAPI, CollectorError, NetworkGate, error_kind
from collector.auth import FileLock, FileLockBusyError
from collector.diagnostics import exception_details, safe_diagnostic
from collector.storage import Store


def test_before_wait_never_sleeps_with_negative_remaining_time(tmp_path):
    ticks = iter((0.0, 0.999999, 1.0, 1.0000009, 1.0000011, 1.0000012))
    slept = []
    gate = NetworkGate(tmp_path / 'access.local.json', interval=1,
                       clock=lambda: next(ticks), wall=lambda: 1000,
                       sleep=slept.append)
    gate.last = 0
    request = httpx.Request('POST', 'https://api.bsky.app/xrpc/app.bsky.feed.searchPosts', json={})

    gate.before(request)

    assert slept and min(slept) > 0
    assert gate.counters['search'] == 1
    assert gate.phase == 'http_before'


class _ReadTimeoutStream(httpx.SyncByteStream):
    def __init__(self, request):
        self.request = request
        self.iterations = 0

    def __iter__(self):
        self.iterations += 1
        if self.iterations == 1:
            raise httpx.ReadTimeout('synthetic read failure', request=self.request)
        raise httpx.StreamConsumed()

    def close(self):
        pass


def test_response_body_read_preserves_first_transport_error_and_same_request_diagnostic(tmp_path):
    api = BlueskyAPI(tmp_path / 'private', {'proxy_mode': 'direct', 'request_interval_seconds': 0.0001})
    request = httpx.Request('POST', 'https://api.bsky.app/xrpc/app.bsky.feed.searchPosts', json={})
    stream = _ReadTimeoutStream(request)
    response = httpx.Response(200, stream=stream, request=request,
                              headers={'content-type': 'application/json'})
    def search_posts(_params):
        api.guard.before(request)
        api.guard.after(response)
    api.client = SimpleNamespace(app=SimpleNamespace(
        bsky=SimpleNamespace(feed=SimpleNamespace(search_posts=search_posts))))

    with pytest.raises(CollectorError) as captured:
        api.search({'q': 'fixture', 'limit': 100})

    diagnostic = captured.value.diagnostic
    assert stream.iterations == 1
    assert captured.value.kind == diagnostic['safe_error_kind'] == 'timeout'
    assert diagnostic['exception_class'] == 'ReadTimeout'
    assert diagnostic['phase'] == 'http_response_body'
    assert diagnostic['request_category'] == 'search'
    assert diagnostic['http_status'] == 200
    assert diagnostic['http_attempt_count'] == 1
    assert diagnostic['search_http_attempt_count'] == 1
    assert diagnostic['response_bytes'] == 0
    response.close()
    api.close()


def test_rate_limit_pause_precedes_response_body_read_and_classification(tmp_path):
    api = BlueskyAPI(tmp_path / 'private', {'proxy_mode': 'direct', 'request_interval_seconds': 0.0001})
    request = httpx.Request('POST', 'https://api.bsky.app/xrpc/app.bsky.feed.searchPosts', json={})
    stream = _ReadTimeoutStream(request)
    response = httpx.Response(429, stream=stream, request=request,
                              headers={'content-type': 'application/json', 'retry-after': '60'})
    api.guard.start_search_attempt()
    api.guard.before(request)

    api.guard.after(response)
    diagnostic = api.safe_error(httpx.ReadTimeout('synthetic', request=request), 'search').diagnostic

    assert stream.iterations == 0
    assert api.guard.status()['reason'] == 'rate_limited_429'
    assert diagnostic['safe_error_kind'] == 'rate_limited_429'
    assert diagnostic['http_status'] == 429
    assert diagnostic['http_attempt_count'] == 1
    response.close()
    api.close()


def test_only_explicit_file_lock_contention_is_classified_as_local_lock(tmp_path):
    lock_path = tmp_path / 'session.lock'
    with FileLock(lock_path):
        assert FileLock.is_locked(lock_path)
        api = BlueskyAPI(tmp_path, {'proxy_mode': 'direct'})
        with pytest.raises(CollectorError) as captured:
            api.login()
        diagnostic = captured.value.diagnostic
        assert captured.value.kind == 'local_lock'
        assert diagnostic['stage'] == 'auth_session_lock'
        assert diagnostic['phase'] == 'session_lock'
        assert diagnostic['safe_error_kind'] == 'local_lock'
        assert diagnostic['exception_class'] == 'FileLockBusyError'
        assert diagnostic['request_category'] is None
        assert diagnostic['http_attempt_count'] == 0
        assert diagnostic['search_http_attempt_count'] == 0
        assert diagnostic['refresh_http_attempt_count'] == 0
        assert diagnostic['login_http_attempt_count'] == 0
        with Store(tmp_path / 'diagnostic.sqlite') as store:
            run_id = store.create_run({'mode': 'synthetic'})
            task_id = store.add_task(run_id, 'fixture', 'fixture',
                                     '2026-11-04T04:00:00Z', '2026-11-04T05:00:00Z')
            saved = store.record_error(run_id, task_id, captured.value.kind, diagnostic)
            assert saved['stage'] == 'auth_session_lock'
            assert saved['http_attempt_count'] == 0

    missing = tmp_path / 'missing' / 'session.lock'
    assert not FileLock.is_locked(missing)
    assert not missing.parent.exists()
    assert error_kind(RuntimeError('unrelated runtime error')) == 'malformed_or_unknown_response'
    assert error_kind(OSError(errno.EIO, 'synthetic disk error')) == 'local_error'


@pytest.mark.skipif(os.name == 'nt', reason='fcntl is unavailable on Windows')
def test_noncontention_lock_os_error_is_not_reported_as_lock_busy(tmp_path, monkeypatch):
    import fcntl

    def fail_with_io_error(*_args):
        raise OSError(errno.EIO, 'synthetic disk error')

    monkeypatch.setattr(fcntl, 'flock', fail_with_io_error)
    lock = FileLock(tmp_path / 'session.lock')
    with pytest.raises(OSError) as captured:
        lock.acquire()

    assert lock.stream is None
    assert not isinstance(captured.value, FileLockBusyError)
    assert error_kind(captured.value) == 'local_error'


def test_transport_errors_and_wrapped_collector_error_keep_their_categories():
    assert error_kind(httpx.ReadError('synthetic')) == 'network'
    assert error_kind(httpx.RemoteProtocolError('synthetic')) == 'network'

    try:
        try:
            raise CollectorError('timeout')
        except CollectorError as exc:
            raise RuntimeError('wrapped') from exc
    except RuntimeError as exc:
        assert error_kind(exc) == 'timeout'


def test_safe_error_does_not_override_structured_http_or_collector_categories(tmp_path):
    api = BlueskyAPI(tmp_path / 'private', {'proxy_mode': 'direct'})
    inner = ValueError('synthetic')
    inner.response = SimpleNamespace(status_code=400,
                                     content=SimpleNamespace(error='InvalidCursor'))
    try:
        raise inner
    except ValueError as cause:
        try:
            raise RuntimeError('wrapped') from cause
        except RuntimeError as exc:
            api.guard.phase = 'http_response'
            api.guard.last_status = 400
            assert api.safe_error(exc, 'search').kind == 'invalid_cursor'

    try:
        try:
            raise CollectorError('timeout')
        except CollectorError as cause:
            raise RuntimeError('wrapped') from cause
    except RuntimeError as exc:
        api.guard.last_status = 429
        assert api.safe_error(exc, 'search').kind == 'timeout'

    api.guard.counters['http'] = 99
    api.guard.operation_http_counts['refresh'] = 2
    api.guard.phase = 'unknown'
    api.guard.last_status = None
    api.guard.last_request = None
    assert api.safe_error(RuntimeError('refresh failure'), 'auth_refresh').diagnostic[
        'http_attempt_count'] == 2
    api.close()


def test_diagnostics_keep_deepest_frames_and_accept_new_phases():
    def bottom():
        raise ValueError('synthetic')

    def recurse(depth):
        if depth:
            recurse(depth - 1)
        else:
            bottom()

    try:
        recurse(12)
    except ValueError as exc:
        frames = exception_details(exc)['frames']

    assert len(frames) == 8
    assert frames[-1]['function'] == 'bottom'
    assert safe_diagnostic('timeout', phase='http_response_body')['phase'] == 'http_response_body'
    assert safe_diagnostic('local_lock', phase='session_lock')['phase'] == 'session_lock'
