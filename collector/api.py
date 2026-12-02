"""Official SDK adapter with an observed HTTP gate, persistent access pauses."""
import json
import math
import socket
import ssl
import time
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path
from urllib.parse import urlsplit

from .auth import FileLock, atomic_json, read_private, normalize_handle
from .diagnostics import safe_diagnostic, OFFICIAL_CODES


class CollectorError(Exception):
    """Safe messages only: never stringify SDK responses or request headers."""
    def __init__(self, kind, diagnostic=None):
        self.kind = kind
        self.diagnostic = diagnostic or safe_diagnostic(kind)
        super().__init__(kind)


class AccessPaused(CollectorError):
    pass


def retry_deadline(headers, clock=time.time):
    value = headers.get('retry-after')
    if value:
        try:
            number=float(value)
            deadline=clock()+max(0,number)
            return deadline if math.isfinite(number) and math.isfinite(deadline) else None
        except (ValueError, OverflowError):
            try:
                return parsedate_to_datetime(value).timestamp()
            except (TypeError, ValueError, OverflowError):
                return None
    value=headers.get('ratelimit-reset')
    try:
        number=float(value) if value else None
        return max(clock(),number) if number is not None and math.isfinite(number) else None
    except (ValueError, OverflowError):
        return None


class NetworkGate:
    def __init__(self, path, interval=2, clock=time.monotonic, wall=time.time, sleep=time.sleep, should_stop=None):
        if not math.isfinite(interval) or interval <= 0:
            raise ValueError('请求间隔必须大于0')
        self.path = Path(path)
        self.interval, self.clock, self.wall, self.sleep = interval, clock, wall, sleep
        self.should_stop = should_stop or (lambda: False)
        self.last = None
        self.state = read_private(self.path) or {}
        self.counters = dict(http=0,login=0,refresh=0,search=0,other=0,failed=0)
        self.last_status = None
        self.last_headers = {}
        self.last_request = None

    def pause(self, reason, until=None):
        self.state = dict(reason=reason, until=until)
        atomic_json(self.path, self.state)

    def status(self):
        self.state = read_private(self.path) or {}
        return dict(reason=self.state.get('reason'),until=self.state.get('until'))

    def resume_access(self):
        self.state = read_private(self.path) or {}
        if self.state.get('until') and self.wall() < self.state['until']:
            raise AccessPaused('server_wait_not_finished')
        self.state = {}
        atomic_json(self.path, self.state)

    def before(self, request):
        # httpx re-runs request hooks for redirects. Check the password-bearing
        # POST before counters or transport; 307/308 must not forward it elsewhere.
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
        if self.state.get('reason') == 'server_retry_wait' and self.state.get('until') is not None and self.wall() >= self.state['until']:
            self.state = {}
            atomic_json(self.path,self.state)
        if self.state.get('reason'):
            raise AccessPaused(self.state['reason'])
        if self.should_stop():
            raise CollectorError('paused_by_user')
        delay = max(0, self.interval - (self.clock() - self.last)) if self.last is not None else 0
        end = self.clock() + delay
        while self.clock() < end:
            if self.should_stop():
                raise CollectorError('paused_by_user')
            self.sleep(min(0.1, end-self.clock()))
        if self.should_stop():
            raise CollectorError('paused_by_user')
        current = read_private(self.path) or {}
        if current.get('reason'):
            raise AccessPaused(current['reason'])
        self.last_status = None
        self.last_headers = {}
        self.last = self.clock()
        self.counters['http'] += 1
        method = request.url.path.rsplit('/', 1)[-1]
        category = {'com.atproto.server.createSession':'login','com.atproto.server.refreshSession':'refresh','app.bsky.feed.searchPosts':'search'}.get(method,'other')
        self.counters[category] += 1
        self.last_request = dict(request_category=category,request_host=request.url.host,request_path='/xrpc/'+method if category != 'other' else 'other')

    def after(self, response):
        self.last_status = response.status_code
        self.last_headers = {key: value for key,value in response.headers.items() if key in ('retry-after','ratelimit-reset')}
        if response.status_code >= 400:
            self.counters['failed'] += 1
        if response.headers.get('cf-mitigated', '').lower() == 'challenge':
            self.pause('access_challenge', retry_deadline(response.headers, self.wall))
            raise AccessPaused('access_challenge')
        if response.status_code == 403:
            self.pause('access_denied_403')
        elif response.status_code == 429:
            self.pause('rate_limited_429', retry_deadline(response.headers,self.wall))
        elif response.status_code in (502,503,504):
            deadline=retry_deadline(response.headers,self.wall)
            if deadline is not None and deadline > self.wall():
                self.pause('server_retry_wait',deadline)


def error_kind(exc):
    if isinstance(exc, CollectorError):
        return exc.kind
    response = getattr(exc, 'response', None)
    status = getattr(response, 'status_code', None)
    if status == 401:
        return 'authentication_401'
    if status == 403:
        return 'access_denied_403'
    if status == 429:
        return 'rate_limited_429'
    if status == 400:
        content = getattr(response, 'content', None)
        if getattr(content,'error',None) in ('InvalidCursor','ExpiredCursor'):
            return 'invalid_cursor'
        return 'invalid_parameters_400'
    if status in (502,503,504):
        return 'temporary_server'
    if isinstance(exc, PermissionError):
        return 'private_permissions'
    if isinstance(exc, RuntimeError):
        return 'local_lock'
    chain=[exc, getattr(exc,'response',None)]
    for candidate in list(chain):
        for _ in range(4):
            candidate=getattr(candidate,'__cause__',None) or getattr(candidate,'__context__',None)
            if candidate is None or candidate in chain:
                break
            chain.append(candidate)
    for cause in chain:
        if isinstance(cause,socket.gaierror):
            return 'dns'
        if isinstance(cause,ssl.SSLError):
            return 'tls'
        if cause and 'proxy' in type(cause).__name__.lower():
            return 'proxy'
    name = type(exc).__name__.lower()
    if 'timeout' in name:
        return 'timeout'
    if 'network' in name or 'connect' in name:
        return 'network'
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

    def login(self, credentials=None, persist_session=True):
        if self.client is not None:
            return
        from atproto import Client
        from atproto_client.request import Request
        try:
            self.lock = FileLock(self.root/'session.lock').acquire()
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
            raise self.safe_error(exc, 'auth_'+('restore_session' if self.session_mode=='restored' else 'create_session')) from None

    def search(self, params):
        if self.client is None:
            raise CollectorError('login_required')
        try:
            result = self.client.app.bsky.feed.search_posts(params)
            return result.model_dump(by_alias=True)
        except Exception as exc:
            raise self.safe_error(exc, 'search') from None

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
        content=getattr(response,'content',None)
        code=getattr(content,'error',None)
        status=getattr(response,'status_code',None)
        if status is None and self.guard.last_status and kind not in ('private_permissions','invalid_credentials','credentials_not_configured','local_lock','unsafe_authentication_target'):
            status=self.guard.last_status
        return CollectorError(kind,safe_diagnostic(kind,stage,status,code,self.guard.last_request,self.guard.state.get('until')))

    def close(self):
        if self.request:
            self.request.close()
            self.request = None
        self.client = None
        if self.lock:
            self.lock.release()
            self.lock = None
