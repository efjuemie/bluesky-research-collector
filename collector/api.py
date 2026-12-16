"""Official SDK adapter with an observed HTTP gate, persistent access pauses."""
import json
import math
import os
import sqlite3
import socket
import ssl
import time
import traceback
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from importlib.metadata import PackageNotFoundError, version
from pathlib import Path
from urllib.parse import urlsplit

from pydantic import ValidationError
from httpx import ReadError, RemoteProtocolError, ResponseNotRead

from .auth import FileLock, FileLockBusyError, atomic_json, read_private, normalize_handle
from .diagnostics import safe_diagnostic, exception_details, OFFICIAL_CODES


class CollectorError(Exception):
    """Safe messages only: never stringify SDK responses or request headers."""
    def __init__(self, kind, diagnostic=None):
        self.kind = kind
        self.diagnostic = diagnostic or safe_diagnostic(kind)
        super().__init__(kind)


class AccessPaused(CollectorError):
    pass


def _header(headers, name):
    return next((value for key, value in headers.items() if key.lower() == name), None)


def _http_timestamp(value):
    if not value:
        return None
    try:
        parsed = parsedate_to_datetime(value)
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        timestamp = parsed.timestamp()
        return timestamp if math.isfinite(timestamp) else None
    except (TypeError, ValueError, OverflowError):
        return None


def retry_deadline(headers, clock=time.time):
    """Return the latest credible Retry-After/reset deadline, with margin."""
    now = clock()
    safety_margin = 1.0
    server_date = _http_timestamp(_header(headers, 'date'))
    deadlines = []

    value = _header(headers, 'retry-after')
    if value:
        try:
            delay = float(value)
            if math.isfinite(delay) and delay >= 0:
                deadlines.append(now + delay + safety_margin)
        except (TypeError, ValueError, OverflowError):
            target = _http_timestamp(value)
            if target is not None:
                if server_date is not None:
                    deadline = now + max(0, target - server_date)
                else:
                    deadline = max(now, target)
                deadlines.append(deadline + safety_margin)

    value = _header(headers, 'ratelimit-reset')
    try:
        reset = float(value) if value else None
        if reset is not None and math.isfinite(reset) and 0 < reset < 100_000_000_000:
            deadline = now + max(0, reset - server_date) if server_date is not None else max(now, reset)
            deadlines.append(deadline + safety_margin)
    except (TypeError, ValueError, OverflowError):
        pass

    return max(deadlines) if deadlines else None


def _pydantic_json_decode_error(exc):
    if type(exc) is not ValueError:
        return False
    message = str(exc)
    sdk_decoder = any(frame.name == '_parse_response' and
                      frame.filename.replace('\\', '/').endswith('/atproto_client/request.py')
                      for frame in traceback.extract_tb(exc.__traceback__))
    return (sdk_decoder and ' at line ' in message and message.startswith((
        'expected ', 'EOF while parsing ', 'invalid unicode code point ', 'key must be a string ')))


def _pydantic_validation_error(exc):
    pending = [exc]
    seen = set()
    while pending:
        current = pending.pop(0)
        if id(current) in seen:
            continue
        seen.add(id(current))
        if isinstance(current, ValidationError):
            return current
        for name in ('__cause__', '__context__'):
            cause = getattr(current, name, None)
            if isinstance(cause, BaseException):
                pending.append(cause)
    return None


def _atproto_model_error(exc):
    return type(exc).__name__ == 'ModelError' and type(exc).__module__.startswith('atproto_client.')


class NetworkGate:
    SEARCH_RESPONSE_CACHE_LIMIT = 4 * 1024 * 1024
    GLOBAL_WAIT_HISTORY_KEY = 'temporary_wait_history'
    GLOBAL_WAIT_HISTORY_SECONDS = 3600
    GLOBAL_WAIT_HISTORY_LIMIT = 100

    def __init__(self, path, interval=2, clock=time.monotonic, wall=time.time, sleep=time.sleep, should_stop=None):
        if not math.isfinite(interval) or interval <= 0:
            raise ValueError('请求间隔必须大于0')
        self.path = Path(path)
        self.interval, self.clock, self.wall, self.sleep = interval, clock, wall, sleep
        self._wall_anchor, self._monotonic_anchor = self.wall(), self.clock()
        self.should_stop = should_stop or (lambda: False)
        self.last = None
        self.state = read_private(self.path) or {}
        stored_deadline = self.state.get('monotonic_deadline')
        self._monotonic_wait_deadline = (float(stored_deadline)
            if self.state.get('wait_process_id') == os.getpid() and
            isinstance(stored_deadline, (int, float)) and not isinstance(stored_deadline, bool) and
            math.isfinite(stored_deadline) else None)
        self.counters = dict(http=0,login=0,refresh=0,search=0,other=0,failed=0)
        self.operation_http_counts = dict(search=0,refresh=0,login=0,other=0)
        self.phase = 'unknown'
        self.last_status = None
        self.last_headers = {}
        self.last_request = None
        self.search_response_body = None
        self.search_http_attempt_count = 0
        self.last_response_bytes = 0
        self.last_content_type_class = 'missing'

    def clear_search_response(self):
        self.search_response_body = None

    def _effective_wall(self):
        expected = self._wall_anchor + max(0, self.clock() - self._monotonic_anchor)
        current = self.wall()
        return expected if abs(current - expected) > 5 else current

    def _wait_history(self, state=None):
        state = state if state is not None else (read_private(self.path) or {})
        history = state.get(self.GLOBAL_WAIT_HISTORY_KEY, [])
        if not isinstance(history, list):
            return None
        values = []
        for stamp in history:
            if isinstance(stamp, bool) or not isinstance(stamp, (int, float)) or not math.isfinite(stamp):
                return None
            values.append(float(stamp))
        return values

    def _recent_global_wait_count(self):
        history = self._wait_history()
        if history is None:
            return None
        cutoff = self._effective_wall() - self.GLOBAL_WAIT_HISTORY_SECONDS
        return sum(stamp >= cutoff for stamp in history)

    def _clear_pause_preserving_history(self):
        state = read_private(self.path) or {}
        self.state = {}
        if self.GLOBAL_WAIT_HISTORY_KEY in state:
            self.state[self.GLOBAL_WAIT_HISTORY_KEY] = state[self.GLOBAL_WAIT_HISTORY_KEY]
        atomic_json(self.path, self.state)
        self._monotonic_wait_deadline = None

    def start_search_attempt(self):
        self.clear_search_response()
        self.last_status = None
        self.last_headers = {}
        self.last_request = None
        self.search_http_attempt_count = 0
        self.operation_http_counts = dict(search=0,refresh=0,login=0,other=0)
        self.last_response_bytes = 0
        self.last_content_type_class = 'missing'
        self.phase = 'params_prepare'

    def start_login_attempt(self):
        self.last_status = None
        self.last_headers = {}
        self.last_request = None
        self.operation_http_counts = dict(search=0,refresh=0,login=0,other=0)
        self.last_response_bytes = 0
        self.last_content_type_class = 'missing'
        self.phase = 'session_lock'

    def take_search_response(self):
        body = self.search_response_body
        self.clear_search_response()
        return body

    def pause(self, reason, until=None, record_temporary_wait=False):
        previous = read_private(self.path) or {}
        history = self._wait_history(previous)
        if history is None:
            history = previous[self.GLOBAL_WAIT_HISTORY_KEY]
        elif record_temporary_wait:
            cutoff = self._effective_wall() - self.GLOBAL_WAIT_HISTORY_SECONDS
            history = [stamp for stamp in history if stamp >= cutoff]
            history.append(self._effective_wall())
            history = history[-self.GLOBAL_WAIT_HISTORY_LIMIT:]
        self.state = dict(reason=reason, until=until)
        if self.GLOBAL_WAIT_HISTORY_KEY in previous or record_temporary_wait:
            self.state[self.GLOBAL_WAIT_HISTORY_KEY] = history
        self._monotonic_wait_deadline = None
        if reason in ('rate_limited_429', 'server_retry_wait', 'temporary_server') and until is not None:
            self._monotonic_wait_deadline = self.clock() + max(0, until - self.wall())
            self.state['wait_process_id'] = os.getpid()
            self.state['monotonic_deadline'] = self._monotonic_wait_deadline
        atomic_json(self.path, self.state)

    def status(self):
        self.state = read_private(self.path) or {}
        return dict(reason=self.state.get('reason'),until=self.state.get('until'))

    def resume_access(self, *, confirmed_after_restart=False):
        self.state = read_private(self.path) or {}
        if self.state.get('until') and self.wall() < self.state['until']:
            raise AccessPaused('server_wait_not_finished')
        if self.state.get('reason') in ('rate_limited_429', 'server_retry_wait', 'temporary_server'):
            if self._monotonic_wait_deadline is None:
                if confirmed_after_restart is not True:
                    raise AccessPaused('server_wait_not_finished')
            elif self.clock() < self._monotonic_wait_deadline:
                raise AccessPaused('server_wait_not_finished')
        self._clear_pause_preserving_history()

    def recover_temporary_wait(self, store, wait_id, *, authorized, user_paused,
                               max_attempts=3, global_hourly_limit=5,
                               confirmed_after_restart=False):
        """Clear only an authorized, expired temporary wait within persisted limits."""
        if (isinstance(max_attempts, bool) or not isinstance(max_attempts, int) or max_attempts < 1 or
                isinstance(global_hourly_limit, bool) or not isinstance(global_hourly_limit, int) or global_hourly_limit < 1):
            raise ValueError('等待恢复上限无效')
        row = store.conn.execute('SELECT * FROM access_waits WHERE wait_id=?', (wait_id,)).fetchone()
        if not row or row['status'] != 'waiting':
            return False
        if authorized is not True or row['automatic_authorized'] != 1:
            return False
        if user_paused is True:
            store.finish_access_wait(wait_id, 'cancelled', 'paused_manual')
            return False
        if user_paused is not False:
            return False
        if row['reason'] not in ('rate_limited_429', 'server_retry_wait', 'temporary_server'):
            return False
        if row['deadline_utc'] is None:
            store.finish_access_wait(wait_id, 'manual_review', 'deadline_unknown')
            return False
        if self.wall() < row['deadline_utc']:
            return False
        if self._monotonic_wait_deadline is None:
            if confirmed_after_restart is not True:
                return False
        elif self.clock() < self._monotonic_wait_deadline:
            return False

        state = self.status()
        same_wait = (state.get('reason') == row['reason'] and state.get('until') == row['deadline_utc'])
        server_reasons = ('server_retry_wait', 'temporary_server')
        if row['reason'] in server_reasons and state.get('reason') in server_reasons:
            same_wait = state.get('until') == row['deadline_utc']
        if not same_wait:
            store.finish_access_wait(wait_id, 'manual_review', 'access_changed')
            return False

        if row['attempt_number'] > max_attempts or row['run_id'] is None:
            store.finish_access_wait(wait_id, 'manual_review', 'attempt_limit')
            return False
        recent = self._recent_global_wait_count()
        if recent is None or recent > global_hourly_limit:
            store.finish_access_wait(wait_id, 'manual_review', 'attempt_limit')
            return False

        store.finish_access_wait(wait_id, 'finished', 'retry_pending')
        self._clear_pause_preserving_history()
        return True

    def before(self, request):
        # httpx re-runs request hooks for redirects. Check the password-bearing
        # POST before counters or transport; 307/308 must not forward it elsewhere.
        self.clear_search_response()
        self.phase = 'http_before'
        self.last_status = None
        self.last_headers = {}
        self.last_request = None
        self.last_response_bytes = 0
        self.last_content_type_class = 'missing'
        payload = request.read()
        try:
            body = json.loads(payload) if payload else {}
        except (ValueError, UnicodeError):
            body = {}
        carries_password = isinstance(body, dict) and 'password' in body
        if carries_password or request.url.path.endswith('/com.atproto.server.createSession'):
            if request.method != 'POST' or str(request.url) != 'https://bsky.social/xrpc/com.atproto.server.createSession':
                raise CollectorError('unsafe_authentication_target')
        # Re-read global pause so a new project cannot bypass another project pause.
        self.state = read_private(self.path) or {}
        if self.state.get('reason'):
            raise AccessPaused(self.state['reason'])
        if self.should_stop():
            raise CollectorError('paused_by_user')
        delay = max(0, self.interval - (self.clock() - self.last)) if self.last is not None else 0
        end = self.clock() + delay
        while True:
            remaining = end - self.clock()
            if remaining <= 0:
                break
            if self.should_stop():
                raise CollectorError('paused_by_user')
            self.sleep(min(0.1, remaining))
        if self.should_stop():
            raise CollectorError('paused_by_user')
        current = read_private(self.path) or {}
        self.state = current
        if current.get('reason'):
            raise AccessPaused(current['reason'])
        self.last_status = None
        self.last_headers = {}
        self.last_response_bytes = 0
        self.last_content_type_class = 'missing'
        self.last = self.clock()
        self.counters['http'] += 1
        method = request.url.path.rsplit('/', 1)[-1]
        category = {'com.atproto.server.createSession':'login','com.atproto.server.refreshSession':'refresh','app.bsky.feed.searchPosts':'search'}.get(method,'other')
        if category == 'search':
            self.search_http_attempt_count += 1
        self.counters[category] += 1
        self.last_request = dict(request_category=category,request_host=request.url.host,request_path='/xrpc/'+method if category != 'other' else 'other')
        self.operation_http_counts[category] += 1
        self.phase = 'http_before'

    def after(self, response):
        self.phase = 'http_response'
        self.last_status = response.status_code
        self.last_headers = {key.lower(): value for key,value in response.headers.items()
                             if key.lower() in ('retry-after','ratelimit-reset','date')}
        content_type = response.headers.get('content-type')
        media_type = content_type.split(';', 1)[0].strip().lower() if content_type else ''
        if not content_type:
            self.last_content_type_class = 'missing'
        elif media_type == 'application/json' or media_type.endswith('+json'):
            self.last_content_type_class = 'json'
        elif media_type == 'text/html':
            self.last_content_type_class = 'html'
        elif media_type.startswith('text/'):
            self.last_content_type_class = 'text'
        else:
            self.last_content_type_class = 'other'
        if response.status_code >= 400:
            self.counters['failed'] += 1
        if response.headers.get('cf-mitigated', '').lower() == 'challenge':
            self.pause('access_challenge', retry_deadline(response.headers, self.wall))
            raise AccessPaused('access_challenge')
        if response.status_code == 403:
            self.pause('access_denied_403')
            return
        if response.status_code == 429:
            self.pause('rate_limited_429', retry_deadline(response.headers,self.wall), record_temporary_wait=True)
            return
        if response.status_code in (502,503,504):
            deadline=retry_deadline(response.headers,self.wall)
            if deadline is not None and deadline > self.wall():
                self.pause('server_retry_wait',deadline,record_temporary_wait=True)
                return
        self.phase = 'http_response_body'
        try:
            body = response.content
        except ResponseNotRead:
            # The response hook runs before SDK decoding. Read an unbuffered
            # response once, but preserve transport failures from that read.
            body = response.read()
        self.last_response_bytes = len(body) if body is not None else 0
        if (response.status_code == 200 and self.last_request and
                self.last_request.get('request_category') == 'search' and body is not None and
                len(body) <= self.SEARCH_RESPONSE_CACHE_LIMIT):
            self.search_response_body = body
        self.phase = 'http_response'


def _exception_chain(exc, limit=8):
    chain=[]
    seen=set()
    current=exc
    while isinstance(current,BaseException) and id(current) not in seen and len(chain)<limit:
        chain.append(current)
        seen.add(id(current))
        current=getattr(current,'__cause__',None) or getattr(current,'__context__',None)
    return chain


def _http_status_kind(status, response=None):
    if isinstance(status,bool) or not isinstance(status,int):
        return None
    if status==401:
        return 'authentication_401'
    if status==403:
        return 'access_denied_403'
    if status==429:
        return 'rate_limited_429'
    if status==400:
        try:
            content=getattr(response,'content',None)
        except Exception:
            content=None
        if getattr(content,'error',None) in ('InvalidCursor','ExpiredCursor'):
            return 'invalid_cursor'
        return 'invalid_parameters_400'
    if status in (502,503,504):
        return 'temporary_server'
    return None


def error_kind(exc):
    chain=_exception_chain(exc)
    for cause in chain:
        for response in (cause,getattr(cause,'response',None)):
            kind=_http_status_kind(getattr(response,'status_code',None),response)
            if kind:
                return kind
    for cause in chain:
        if isinstance(cause,CollectorError):
            return cause.kind
        if isinstance(cause,PermissionError):
            return 'private_permissions'
        if isinstance(cause,sqlite3.Error):
            return 'local_error'
        if isinstance(cause,FileLockBusyError):
            return 'local_lock'
        if isinstance(cause,socket.gaierror):
            return 'dns'
        if isinstance(cause,ssl.SSLError):
            return 'tls'
        if isinstance(cause,(ReadError,RemoteProtocolError)):
            return 'network'
        if cause and 'proxy' in type(cause).__name__.lower():
            return 'proxy'
        name=type(cause).__name__.lower()
        if 'timeout' in name:
            return 'timeout'
        if 'network' in name or 'connect' in name:
            return 'network'
        if isinstance(cause, OSError):
            return 'local_error'
    if _pydantic_validation_error(exc) or _atproto_model_error(exc):
        return 'sdk_validation_error'
    if isinstance(exc,(json.JSONDecodeError,UnicodeDecodeError)) or _pydantic_json_decode_error(exc):
        return 'response_decode_error'
    return 'malformed_or_unknown_response'


class BlueskyAPI:
    def __init__(self, private_dir, network=None):
        self.root = Path(private_dir)
        self.network = network or {}
        self.guard = NetworkGate(self.root/'access.local.json', self.network.get('request_interval_seconds',2))
        self.lock = None
        self.client = None
        self.request = None
        self.session_mode = None
        self.last_search_diagnostic = None

    def login(self, credentials=None, persist_session=True):
        if self.client is not None:
            return
        from atproto import Client
        from atproto_client.request import Request
        self.guard.start_login_attempt()
        try:
            self.lock = FileLock(self.root/'session.lock').acquire()
            self.guard.phase = 'unknown'
            candidate = credentials is not None
            credentials = credentials if candidate else read_private(self.root/'credentials.local.json')
            if not credentials or not credentials.get('app_password'):
                raise CollectorError('credentials_not_configured')
            try:
                credentials = dict(credentials, handle=normalize_handle(credentials.get('handle')))
                if not credentials['app_password'].strip():
                    raise ValueError('empty password')
            except (ValueError, AttributeError):
                raise CollectorError('invalid_credentials') from None
            if credentials.get('service_url', 'https://bsky.social') != 'https://bsky.social':
                raise CollectorError('unsafe_authentication_target')
            mode = self.network.get('proxy_mode','manual')
            if mode not in ('manual','direct','environment','system'):
                raise ValueError('未知代理模式')
            options = dict(timeout=30, event_hooks={'request':[self.guard.before],'response':[self.guard.after]}, trust_env=mode in ('environment','system'))
            if mode == 'manual':
                proxy = self.network.get('proxy_url','http://127.0.0.1:7890')
                parsed = urlsplit(proxy)
                if parsed.scheme not in ('http','https') or not parsed.hostname or parsed.username or parsed.password:
                    raise ValueError('代理必须为 HTTP/HTTPS URL')
                options['proxy'] = proxy
            self.request = Request(**options)
            self.client = Client(base_url=credentials.get('service_url','https://bsky.social'),request=self.request)
            def on_change(event, session):
                if persist_session and str(getattr(event,'value',event)).lower() in ('create','refresh'):
                    atomic_json(self.root/'session.local.json',dict(handle=credentials['handle'],session_string=session.encode()))
            self.client.on_session_change(on_change)
            session = None if candidate else read_private(self.root/'session.local.json')
            if session and session.get('handle') == credentials['handle']:
                self.session_mode = 'restored'
                # Authentication failures stop: no automatic createSession fallback.
                self.client.login(session_string=session['session_string'], fetch_bsky_profile=False)
            else:
                self.session_mode = 'created'
                self.client.login(credentials['handle'], credentials['app_password'], fetch_bsky_profile=False)
            if persist_session:
                atomic_json(self.root/'session.local.json',dict(handle=credentials['handle'],session_string=self.client.export_session_string()))
        except BaseException as exc:
            self.close()
            if isinstance(exc,(KeyboardInterrupt,SystemExit)):
                raise
            stage = ('auth_session_lock' if isinstance(exc, FileLockBusyError) else
                     'auth_'+('restore_session' if self.session_mode=='restored' else 'create_session'))
            raise self.safe_error(exc, stage) from None

    def search(self, params):
        if self.client is None:
            raise CollectorError('login_required')
        self.last_search_diagnostic = None
        self.guard.start_search_attempt()
        if not isinstance(params, dict):
            raise self.safe_error(TypeError(), 'search') from None
        try:
            self.guard.phase = 'sdk_call'
            result = self.client.app.bsky.feed.search_posts(params)
            self.guard.phase = 'sdk_decode'
            response = result.model_dump(by_alias=True)
        except (ValidationError, json.JSONDecodeError, UnicodeDecodeError) as exc:
            self.guard.phase = 'sdk_decode'
            return self._fallback_search_response(exc)
        except CollectorError as exc:
            if exc.kind == 'paused_by_user':
                raise CollectorError('paused_by_user', self._diagnostic('paused_by_user', exception=exc)) from None
            if exc.diagnostic.get('stage') == 'local':
                raise self.safe_error(exc, 'search') from None
            raise
        except Exception as exc:
            validation = _pydantic_validation_error(exc)
            if validation is not None:
                self.guard.phase = 'sdk_decode'
                return self._fallback_search_response(validation)
            if _pydantic_json_decode_error(exc) or _atproto_model_error(exc):
                self.guard.phase = 'sdk_decode'
                return self._fallback_search_response(exc)
            raise self.safe_error(exc, 'search') from None
        else:
            self.guard.phase = 'envelope_validation'
            return self._validate_search_envelope(response)
        finally:
            self.guard.clear_search_response()

    def _diagnostic(self, kind, stage='search', exception=None, field_path=None, error_type=None,
                    disposition=None, phase=None):
        details = exception_details(exception) if exception is not None else {}
        if field_path is not None:
            details['field_path'] = field_path
        if error_type is not None:
            details['error_type'] = error_type
        return safe_diagnostic(kind, stage, self.guard.last_status, None, self.guard.last_request,
                               self.guard.state.get('until'), content_type_class=self.guard.last_content_type_class,
                               response_bytes=self.guard.last_response_bytes,
                               http_attempt_count=(self.guard.search_http_attempt_count if stage == 'search' else
                                                   self.guard.operation_http_counts['refresh'] if stage == 'auth_refresh' else
                                                   sum(self.guard.operation_http_counts.values()) if stage.startswith('auth_') else
                                                   self.guard.counters['http']),
                               disposition=disposition,
                               phase=phase or self.guard.phase,
                               search_http_attempt_count=self.guard.operation_http_counts['search'],
                               refresh_http_attempt_count=self.guard.operation_http_counts['refresh'],
                               login_http_attempt_count=self.guard.operation_http_counts['login'],
                               **details)

    def _validate_search_envelope(self, response):
        if not isinstance(response, dict):
            raise CollectorError('malformed_response', self._diagnostic('malformed_response', error_type='object_type'))
        if not isinstance(response.get('posts'), list):
            raise CollectorError('malformed_posts', self._diagnostic('malformed_posts', field_path='posts', error_type='list_type'))
        if 'cursor' in response and response['cursor'] is not None and not isinstance(response['cursor'], str):
            raise CollectorError('malformed_response', self._diagnostic('malformed_response', field_path='cursor', error_type='string_type'))
        if 'hitsTotal' in response:
            hits = response['hitsTotal']
            if hits is not None and (not isinstance(hits, int) or isinstance(hits, bool) or hits < 0):
                raise CollectorError('malformed_hits_total', self._diagnostic('malformed_hits_total', field_path='hitsTotal', error_type='int_type'))
        return response

    def _fallback_search_response(self, exc):
        failure_phase = self.guard.phase
        raw = self.guard.take_search_response()
        if raw is None:
            kind = error_kind(exc)
            raise CollectorError(kind, self._diagnostic(kind, exception=exc,
                                error_type='json_decode' if kind == 'response_decode_error' else None)) from None
        try:
            response = json.loads(raw.decode('utf-8'))
        except (json.JSONDecodeError, UnicodeDecodeError) as decode_exc:
            kind = 'response_decode_error'
            raise CollectorError(kind, self._diagnostic(kind, exception=decode_exc,
                                error_type='json_decode')) from None
        self.guard.phase = 'envelope_validation'
        self._validate_search_envelope(response)
        kind = error_kind(exc)
        self.last_search_diagnostic = self._diagnostic(
            kind, exception=exc, error_type='json_decode' if kind == 'response_decode_error' else None,
            disposition='fallback_recovered',phase=failure_phase)
        return response

    def configure_credentials(self, handle, app_password):
        if self.client is not None:
            raise CollectorError('client_already_initialized')
        try:
            handle=normalize_handle(handle)
            if not isinstance(app_password,str) or not app_password.strip():
                raise ValueError('empty password')
        except ValueError:
            raise CollectorError('invalid_credentials') from None
        candidate=dict(handle=handle,app_password=app_password,service_url='https://bsky.social')
        self.login(credentials=candidate,persist_session=False)
        try:
            atomic_json(self.root/'credentials.local.json',candidate)
            atomic_json(self.root/'session.local.json',dict(handle=handle,session_string=self.client.export_session_string()))
        except Exception as exc:
            raise self.safe_error(exc,'local_credentials_save') from None
        # Subsequent token refreshes must again persist immediately.
        def on_change(event, session):
            if str(getattr(event,'value',event)).lower() in ('create','refresh'):
                atomic_json(self.root/'session.local.json',dict(handle=handle,session_string=session.encode()))
        self.client.on_session_change(on_change)

    def safe_error(self, exc, stage):
        kind=error_kind(exc)
        if self.guard.last_request and self.guard.last_request.get('request_category')=='refresh':
            stage='auth_refresh'
        response=getattr(exc,'response',None)
        try:
            content=getattr(response,'content',None)
        except Exception:
            content=None
        code=getattr(content,'error',None)
        status=getattr(response,'status_code',None)
        if status is None and self.guard.phase in ('http_response','http_response_body'):
            status=self.guard.last_status
        status_kind=_http_status_kind(status,response)
        chain=_exception_chain(exc)
        explicit_collector_error=any(isinstance(cause,CollectorError) for cause in chain)
        structured_http_error=any(
            _http_status_kind(getattr(candidate,'status_code',None),candidate) is not None
            for cause in chain
            for candidate in (cause,getattr(cause,'response',None)))
        if self.guard.state.get('reason')=='access_challenge' and not structured_http_error:
            kind='access_challenge'
        elif status_kind is not None and not explicit_collector_error and not structured_http_error:
            kind=status_kind
        details = exception_details(exc)
        return CollectorError(kind,safe_diagnostic(
            kind,stage,status,code,self.guard.last_request,self.guard.state.get('until'),**details,
            content_type_class=self.guard.last_content_type_class,
            response_bytes=self.guard.last_response_bytes,
            http_attempt_count=(self.guard.search_http_attempt_count if stage == 'search' else
                                self.guard.operation_http_counts['refresh'] if stage == 'auth_refresh' else
                                sum(self.guard.operation_http_counts.values()) if stage.startswith('auth_') else
                                self.guard.counters['http']),
            phase=self.guard.phase,
            search_http_attempt_count=self.guard.operation_http_counts['search'],
            refresh_http_attempt_count=self.guard.operation_http_counts['refresh'],
            login_http_attempt_count=self.guard.operation_http_counts['login']))

    def close(self):
        request, self.request = self.request, None
        try:
            if request:
                request.close()
        finally:
            self.client = None
            if self.lock:
                lock, self.lock = self.lock, None
                lock.release()
