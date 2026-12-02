"""Safe diagnostics contain categories, never exception text or server messages."""
import json
from pathlib import Path

ACTIONS = {
    'authentication_401': '检查本地 App Password、Handle 和官方账号认证状态；本次不自动重试',
    'access_denied_403': '已全局暂停；人工复核官方访问条件后显式恢复',
    'access_challenge': '已全局暂停；请在官方服务检查访问挑战',
    'rate_limited_429': '已全局暂停；等待服务器截止后仍需人工复核',
    'credentials_not_configured': '在本机设置 Handle 与 App Password',
    'invalid_credentials': 'Handle 或 App Password 为空或格式无效',
    'private_permissions': '私有目录权限应为0700、文件0600',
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
    'malformed_or_unknown_response': 'SDK或响应结构异常；保留断点并检查版本',
}
OFFICIAL_CODES = {'AuthenticationRequired','InvalidToken','ExpiredToken','InvalidPassword',
                  'InvalidIdentifier','InvalidHandle','AuthFactorTokenRequired','AccountTakedown',
                  'AccountDeactivated','InvalidRequest','InvalidCursor','ExpiredCursor','Forbidden',
                  'RateLimitExceeded','InvalidLogin'}


def safe_diagnostic(kind, stage='local', status=None, code=None, request=None, until=None):
    result = dict(stage=stage, safe_error_kind=kind, http_status=status,
                  official_error_code=code if code in OFFICIAL_CODES else None,
                  request_category=None, request_host=None, request_path=None,
                  retry_allowed=kind in ('network','dns','timeout','temporary_server'),
                  local_action=ACTIONS.get(kind,'保留现场，检查本地配置与脱敏报告'))
    if request:
        result.update(request)
    if until is not None:
        result['wait_until_epoch'] = until
    return result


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
