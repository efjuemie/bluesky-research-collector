"""Safe diagnostics contain categories, never exception text or server messages."""
import json
import re
from importlib.metadata import PackageNotFoundError, version
from pathlib import Path

ACTIONS = {
    'authentication_401': '检查本地 App Password、Handle 和官方账号认证状态；本次不自动重试',
    'access_denied_403': '已全局暂停；人工复核官方访问条件后显式恢复',
    'access_challenge': '已全局暂停；请在官方服务检查访问挑战',
    'rate_limited_429': '已全局暂停；等待服务器截止后仍需人工复核',
    'credentials_not_configured': '在本机设置 Handle 与 App Password',
    'invalid_credentials': 'Handle 或 App Password 为空或格式无效',
    'private_permissions': '私有目录权限应为0700、文件0600',
    'local_write_failed': '本地写入失败，请检查磁盘剩余空间、项目目录权限及数据库锁，核对最后提交页后继续原运行',
    'materialization_failed': '归并未完成，请检查可用磁盘及数据库锁，保留队列，暂停后重试归并',
    'local_lock': '关闭另一个正在使用相同会话的应用实例',
    'unsafe_authentication_target': '认证目标必须是项目允许的官方 HTTPS 地址',
    'invalid_cursor': '保留任务断点，复核该窗口；不要猜测游标',
    'invalid_parameters_400': '检查查询参数及时间范围',
    'tls': '检查系统证书及正常网络连接；保持TLS证书校验',
    'dns': '检查DNS与网络配置',
    'proxy': '检查本地代理服务与代理设置',
    'timeout': '网络超时；按有限重试及预算处理',
    'network': '检查正常网络连接',
    'server_retry_wait': '临时服务器等待尚未结束；保留进度，截止前不发送请求',
    'sdk_validation_error': 'SDK响应模型校验失败；仅检查脱敏字段路径并保留原分页断点',
    'response_decode_error': 'HTTP响应JSON无法解码；保留原分页断点并按有限策略复核',
    'malformed_response': '响应封套结构无效；不推进游标',
    'malformed_posts': '响应posts字段不是数组；不推进游标',
    'malformed_hits_total': '响应hitsTotal计数无效；不推进游标',
    'temporary_server': '临时服务器错误；只在受控等待及有限重试策略内恢复',
    'malformed_or_unknown_response': 'SDK或响应结构异常；保留断点并检查版本',
}
OFFICIAL_CODES = {'AuthenticationRequired','InvalidToken','ExpiredToken','InvalidPassword',
                  'InvalidIdentifier','InvalidHandle','AuthFactorTokenRequired','AccountTakedown',
                  'AccountDeactivated','InvalidRequest','InvalidCursor','ExpiredCursor','Forbidden',
                  'RateLimitExceeded','InvalidLogin'}


SAFE_FIELD_PATHS = {'posts','cursor','hitsTotal','uri','cid','record','author','createdAt',
                    'indexedAt','text','posts.uri','posts.record','posts.record.createdAt',
                    'posts.indexedAt','posts.author'}


def _package_version(name):
    try:
        return version(name)
    except PackageNotFoundError:
        return None


def _safe_field_path(location):
    if not isinstance(location, (list, tuple)):
        return None
    parts = []
    for item in location:
        if isinstance(item, int) and not isinstance(item, bool):
            continue
        if isinstance(item, str) and item.isidentifier():
            parts.append(item)
        else:
            return None
    while parts:
        candidate = '.'.join(parts)
        if candidate in SAFE_FIELD_PATHS:
            return candidate
        parts.pop()
    return None


def exception_details(exc):
    """Extract only stable metadata; never return exception text or input/ctx."""
    try:
        errors = exc.errors(include_input=False)
    except TypeError:
        try:
            errors = exc.errors()
        except Exception:
            errors = []
    except Exception:
        errors = []
    first = errors[0] if errors and isinstance(errors[0], dict) else {}
    error_type = first.get('type')
    if not isinstance(error_type, str) or not re.fullmatch(r'[A-Za-z0-9_]{1,80}', error_type):
        error_type = None
    class_name = type(exc).__name__
    if not re.fullmatch(r'[A-Za-z0-9_]{1,80}', class_name):
        class_name = 'Exception'
    chain=[]
    seen=set()
    current=exc
    while isinstance(current,BaseException) and id(current) not in seen and len(chain)<6:
        seen.add(id(current))
        name=type(current).__name__
        chain.append(name if re.fullmatch(r'[A-Za-z0-9_]{1,80}',name) else 'Exception')
        current=getattr(current,'__cause__',None) or getattr(current,'__context__',None)
    frames=[]
    tb=exc.__traceback__
    while tb is not None:
        frame=tb.tb_frame
        module=frame.f_globals.get('__name__','')
        function=frame.f_code.co_name
        if isinstance(module,str) and re.fullmatch(r'[A-Za-z0-9_.]{1,100}',module) and isinstance(function,str) and re.fullmatch(r'[A-Za-z0-9_]{1,80}',function):
            frames.append({'module':module,'function':function,'line':tb.tb_lineno})
            if len(frames)>8:
                frames.pop(0)
        tb=tb.tb_next
    return dict(exception_class=class_name, sdk_version=_package_version('atproto'),
                pydantic_version=_package_version('pydantic'),
                field_path=_safe_field_path(first.get('loc')),
                error_type=error_type,exception_chain=chain,frames=frames)


def safe_diagnostic(kind, stage='local', status=None, code=None, request=None, until=None,
                    exception_class=None, sdk_version=None, pydantic_version=None,
                    field_path=None, error_type=None, content_type_class=None,
                    response_bytes=None, http_attempt_count=None, disposition=None,
                    exception_chain=None, frames=None, phase=None,
                    search_http_attempt_count=None, refresh_http_attempt_count=None,
                    login_http_attempt_count=None):
    result = dict(stage=stage, safe_error_kind=kind, http_status=status,
                  official_error_code=code if isinstance(code, str) and code in OFFICIAL_CODES else None,
                  request_category=None, request_host=None, request_path=None,
                  retry_allowed=kind in ('network','dns','timeout','temporary_server'),
                  local_action=ACTIONS.get(kind,'保留现场，检查本地配置与脱敏报告'))
    if request:
        result.update(request)
    if until is not None:
        result['wait_until_epoch'] = until
    if isinstance(exception_class, str) and re.fullmatch(r'[A-Za-z0-9_]{1,80}', exception_class):
        result['exception_class'] = exception_class
    for key, value in (('sdk_version', sdk_version), ('pydantic_version', pydantic_version)):
        if isinstance(value, str) and re.fullmatch(r'[A-Za-z0-9.+_-]{1,40}', value):
            result[key] = value
    result['field_path'] = field_path if field_path in SAFE_FIELD_PATHS else None
    if isinstance(error_type, str) and re.fullmatch(r'[A-Za-z0-9_]{1,80}', error_type):
        result['error_type'] = error_type
    if isinstance(exception_chain,(list,tuple)):
        result['exception_chain']=[name for name in exception_chain[:6]
                                   if isinstance(name,str) and re.fullmatch(r'[A-Za-z0-9_]{1,80}',name)]
    if isinstance(frames,(list,tuple)):
        safe_frames=[]
        for frame in frames[:8]:
            if not isinstance(frame,dict):
                continue
            module,function,line=frame.get('module'),frame.get('function'),frame.get('line')
            if (isinstance(module,str) and re.fullmatch(r'[A-Za-z0-9_.]{1,100}',module) and
                    isinstance(function,str) and re.fullmatch(r'[A-Za-z0-9_]{1,80}',function) and
                    isinstance(line,int) and not isinstance(line,bool) and line>0):
                safe_frames.append({'module':module,'function':function,'line':line})
        result['frames']=safe_frames
    if content_type_class in ('json','text','html','other','missing','unknown'):
        result['content_type_class'] = content_type_class
    for key, value in (('response_bytes', response_bytes), ('http_attempt_count', http_attempt_count)):
        if isinstance(value, int) and not isinstance(value, bool) and value >= 0:
            result[key] = value
    if disposition in ('fallback_recovered', 'manual_review', 'recovery_pending'):
        result['disposition'] = disposition
    if phase in ('params_prepare','sdk_call','sdk_decode','envelope_validation',
                 'http_before','http_response','http_response_body','session_lock','unknown'):
        result['phase'] = phase
    for key, value in (('search_http_attempt_count',search_http_attempt_count),
                       ('refresh_http_attempt_count',refresh_http_attempt_count),
                       ('login_http_attempt_count',login_http_attempt_count)):
        if isinstance(value,int) and not isinstance(value,bool) and value >= 0:
            result[key] = value
    return result


def is_pause_before_http_diagnostic(diagnostic):
    """Recognize the exact gate stop that happens before any HTTP request."""
    if not isinstance(diagnostic, dict):
        return False
    if (diagnostic.get('exception_class') != 'CollectorError' or
            diagnostic.get('phase') != 'http_before' or
            diagnostic.get('http_status') is not None or
            type(diagnostic.get('http_attempt_count')) is not int or
            diagnostic.get('http_attempt_count') != 0 or
            type(diagnostic.get('search_http_attempt_count')) is not int or
            diagnostic.get('search_http_attempt_count') != 0):
        return False
    if 'response_bytes' in diagnostic and (
            type(diagnostic['response_bytes']) is not int or diagnostic['response_bytes'] != 0):
        return False
    frames = diagnostic.get('frames')
    if not isinstance(frames, list) or not frames:
        return False
    matched = False
    for frame in frames:
        if not isinstance(frame, dict):
            continue
        if frame.get('module') != 'collector.api' or frame.get('function') != 'before':
            continue
        if 'line' in frame and (type(frame['line']) is not int or frame['line'] <= 0):
            return False
        matched = True
    return matched


def offline_diagnose(root):
    """No secrets opened, no login, no lock mutation, no network."""
    from .auth import credential_status, read_private
    from importlib.metadata import version
    root = Path(root)
    histories = []
    for folder in ('20261202T080003842219Z','20261202T081350380311Z'):
        path=root/'projects'/'phase-a-test'/folder/'pilot_report.json'
        item={'report':str(path.relative_to(root)), 'exists':path.is_file()}
        if path.is_file():
            report=json.loads(path.read_text(encoding='utf-8'))
            # Fixed categories/counts only: no arbitrary original report values.
            item.update(safe_error_kind=report.get('safe_error_kind') if report.get('safe_error_kind') in ACTIONS else 'unknown',
                        login_requests=(report.get('observed_api_counters') or {}).get('login'),
                        search_requests=(report.get('observed_api_counters') or {}).get('search'),
                        exit_code=report.get('exit_code'))
        histories.append(item)
    access=read_private(root/'config'/'access.local.json') or {}
    pause={'reason':access.get('reason') if access.get('reason') in ACTIONS else None,
           'until':access.get('until') if isinstance(access.get('until'),(int,float)) else None}
    return dict(global_access_pause=pause,mode='offline_no_secret_read_no_network', credentials=credential_status(root/'config'),
                dependencies={name:version(name) for name in ('atproto','httpx')}, historical_reports=histories,
                authentication_restored=False, next_action='按计划明确授权后，在本机验证一次A1；401本身不足以确定密码失效或其他根因')
