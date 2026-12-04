"""All credentials and transport responses in this file are synthetic."""
import base64
import json
import socket
import ssl
import time

import httpx
import pytest

from collector.api import BlueskyAPI, CollectorError, NetworkGate, error_kind, retry_deadline
from collector.auth import (FileLock, atomic_json, credential_status, normalize_handle,
                            read_private, save_credentials, validate_and_save_credentials)
from collector.diagnostics import exception_details


def token():
    payload=base64.urlsafe_b64encode(json.dumps({'exp':int(time.time())+86400}).encode()).decode().rstrip('=')
    return 'e30.'+payload+'.AA'


def transport(monkeypatch, handler):
    import atproto_client.request
    original=atproto_client.request.Request
    options=[]
    def factory(**kwargs):
        options.append(kwargs.copy())
        kwargs.pop('proxy',None)  # Proxy mounts would otherwise override MockTransport.
        kwargs['trust_env']=False
        kwargs['transport']=httpx.MockTransport(handler)
        return original(**kwargs)
    monkeypatch.setattr(atproto_client.request,'Request',factory)
    return options


def success(request):
    return httpx.Response(200,json=dict(did='did:plc:fixture',handle='fixture.test',accessJwt=token(),refreshJwt=token()))


@pytest.mark.parametrize('value',[' @fixture.test ','fixture.test'])
def test_handle_normalization(value):
    assert normalize_handle(value)=='fixture.test'


@pytest.mark.parametrize('value',['','@','http://example','bad handle'])
def test_invalid_handle(value):
    with pytest.raises(ValueError):
        normalize_handle(value)


@pytest.mark.parametrize('code',['AuthenticationRequired','InvalidPassword','AuthFactorTokenRequired','server-secret-token'])
def test_401_diagnostic_code_whitelist_and_no_search(tmp_path,monkeypatch,code):
    private=tmp_path/'private'
    save_credentials(private,'fixture.test','secret-synthetic-password')
    calls=[]
    def handler(request):
        calls.append(request.url.path)
        return httpx.Response(401,json={'error':code,'message':'secret-synthetic-password '+token()})
    transport(monkeypatch,handler)
    api=BlueskyAPI(private,{'proxy_mode':'direct'})
    with pytest.raises(CollectorError) as captured:
        api.login()
    value=captured.value
    assert value.kind=='authentication_401'
    assert value.diagnostic['stage']=='auth_create_session'
    assert value.diagnostic['http_status']==401
    assert value.diagnostic['official_error_code']==(None if code=='server-secret-token' else code)
    assert value.diagnostic['request_category']=='login'
    assert value.diagnostic['request_host']=='bsky.social'
    assert not value.diagnostic['retry_allowed']
    assert len(calls)==1 and api.guard.counters['search']==0
    assert 'secret-synthetic-password' not in json.dumps(value.diagnostic)
    assert 'server-secret-token' not in json.dumps(value.diagnostic)
    with FileLock(private/'session.lock'):
        pass


def test_failed_candidate_does_not_replace_saved_credentials_or_session(tmp_path,monkeypatch):
    root=tmp_path/'private'
    save_credentials(root,'old.test','old-synthetic-password')
    atomic_json(root/'session.local.json',{'handle':'old.test','session_string':'old-synthetic-session'})
    before=[(root/name).read_bytes() for name in ('credentials.local.json','session.local.json')]
    transport(monkeypatch,lambda request:httpx.Response(401,json={'error':'AuthenticationRequired'}))
    with pytest.raises(CollectorError):
        validate_and_save_credentials(root,' @new.test ','new-synthetic-password',{'proxy_mode':'direct'})
    assert before==[(root/name).read_bytes() for name in ('credentials.local.json','session.local.json')]


def test_successful_candidate_normalizes_and_replaces_old_session(tmp_path,monkeypatch):
    root=tmp_path/'private'
    save_credentials(root,'old.test','old-synthetic-password')
    atomic_json(root/'session.local.json',{'handle':'old.test','session_string':'old-synthetic-session'})
    calls=[]
    def handler(request):
        calls.append(json.loads(request.content))
        return success(request)
    transport(monkeypatch,handler)
    result=validate_and_save_credentials(root,' @fixture.test ','new-synthetic-password',{'proxy_mode':'direct'})
    assert result['authentication_verified']
    assert calls==[{'identifier':'fixture.test','password':'new-synthetic-password'}]
    assert read_private(root/'credentials.local.json')['handle']=='fixture.test'
    assert 'old-synthetic-session' not in read_private(root/'session.local.json')['session_string']
    assert read_private(root/'session.local.json')['handle']=='fixture.test'


@pytest.mark.parametrize('password',['','   '])
def test_empty_candidate_no_transport(tmp_path,monkeypatch,password):
    transport(monkeypatch,lambda request:pytest.fail('should not send'))
    with pytest.raises(CollectorError,match='invalid_credentials'):
        validate_and_save_credentials(tmp_path/'private','fixture.test',password,{'proxy_mode':'direct'})


@pytest.mark.parametrize('mode,expected',[('direct',False),('environment',True),('manual',False)])
def test_proxy_parameters_use_supported_transport(tmp_path,monkeypatch,mode,expected):
    save_credentials(tmp_path,'fixture.test','synthetic-password')
    options=transport(monkeypatch,success)
    api=BlueskyAPI(tmp_path,{'proxy_mode':mode,'proxy_url':'http://127.0.0.1:7890'})
    api.login();api.close()
    assert options[0]['trust_env'] is expected
    if mode=='manual':
        assert options[0]['proxy']=='http://127.0.0.1:7890'
    assert 'verify' not in options[0]


def test_stale_session_authentication_failure_never_creates_new_session(tmp_path,monkeypatch):
    save_credentials(tmp_path,'fixture.test','synthetic-password')
    from atproto_client import Session
    atomic_json(tmp_path/'session.local.json',dict(handle='fixture.test',session_string=Session('fixture.test','did:plc:fixture',token(),token()).encode()))
    calls=[]
    def handler(request):
        calls.append(request.url.path)
        return httpx.Response(401,json={'error':'InvalidToken'})
    transport(monkeypatch,handler)
    api=BlueskyAPI(tmp_path,{'proxy_mode':'direct'})
    api.login()
    with pytest.raises(CollectorError) as captured:
        api.search({'q':'fixture','limit':100})
    assert captured.value.diagnostic['stage']=='search'
    assert api.guard.counters['login']==0 and len(calls)==1
    api.close()


@pytest.mark.parametrize('value',['nan','inf','-inf','1e9999'])
def test_bad_wait_header_is_never_infinite(value):
    assert retry_deadline({'retry-after':value},lambda:1000) is None
    assert retry_deadline({'ratelimit-reset':value},lambda:1000) is None


def test_long_temporary_server_wait_survives_restart(tmp_path):
    clock=[1000]
    monotonic=[1000]
    path=tmp_path/'private'/'access.local.json'
    gate=NetworkGate(path,0.001,clock=lambda:monotonic[0],wall=lambda:clock[0])
    gate.after(httpx.Response(503,headers={'Retry-After':'86400'}))
    assert gate.status()=={'reason':'server_retry_wait','until':87401}
    restored=NetworkGate(path,0.001,clock=lambda:monotonic[0],wall=lambda:clock[0])
    request=httpx.Request('GET','https://bsky.social/xrpc/app.bsky.feed.searchPosts')
    with pytest.raises(CollectorError,match='server_retry_wait'):
        restored.before(request)
    assert restored.counters['http']==0
    clock[0]=87401
    with pytest.raises(CollectorError,match='server_retry_wait'):
        restored.before(request)
    with pytest.raises(CollectorError,match='server_wait_not_finished'):
        restored.resume_access()
    monotonic[0]=restored._monotonic_wait_deadline
    restored.resume_access()
    restored.before(request)
    assert restored.counters['http']==1


def test_lock_error_is_safe_and_does_not_release_other_lock(tmp_path):
    with FileLock(tmp_path/'session.lock'):
        api=BlueskyAPI(tmp_path,{'proxy_mode':'direct'})
        with pytest.raises(CollectorError) as captured:
            api.login()
        assert captured.value.kind=='local_lock'


def test_network_error_categories():
    assert error_kind(socket.gaierror())=='dns'
    assert error_kind(ssl.SSLError())=='tls'
    assert error_kind(httpx.ProxyError('synthetic'))=='proxy'


def test_wrapped_security_causes_keep_safe_category_and_diagnostics():
    request=httpx.Request('GET','https://example.invalid')
    response=httpx.Response(403,request=request)
    cause=httpx.HTTPStatusError('synthetic private detail',request=request,response=response)
    try:
        raise ValueError('synthetic secret detail') from cause
    except ValueError as exc:
        assert error_kind(exc)=='access_denied_403'
        details=exception_details(exc)
    encoded=json.dumps(details)
    assert details['exception_chain']==['ValueError','HTTPStatusError']
    assert len(details['frames'])<=8
    assert all(set(frame)=={'module','function','line'} for frame in details['frames'])
    assert 'synthetic private detail' not in encoded
    assert 'synthetic secret detail' not in encoded


def test_offline_diagnose_never_reads_secret_files(tmp_path,monkeypatch):
    import pilot
    monkeypatch.setattr(pilot,'ROOT',tmp_path)
    root=tmp_path/'config'; root.mkdir()
    (root/'credentials.local.json').write_text('synthetic-secret')
    (root/'session.local.json').write_text('synthetic-session')
    from pathlib import Path
    original=Path.open
    def guarded(path,*args,**kwargs):
        if path.name in ('credentials.local.json','session.local.json'):
            pytest.fail('offline diagnostic read secret')
        return original(path,*args,**kwargs)
    monkeypatch.setattr(Path,'open',guarded)
    assert pilot.main(['diagnose'],ask=lambda _:pytest.fail('asked input'))==0


def test_t3_plan_is_single_window_and_does_not_promote_threshold(tmp_path,monkeypatch):
    import pilot
    monkeypatch.setattr(pilot,'ROOT',tmp_path)
    assert pilot.main(['--stage','T3','--key-start','2026-11-04T04:00:00Z','--key-end','2026-11-04T05:00:00Z','--max-requests','150','--plan'],ask=lambda _:pytest.fail('asked'))==0
    assert list(tmp_path.iterdir())==[]
    assert pilot.main(['--stage','T3'],ask=lambda _:pytest.fail('unreviewed T3 asked authorization'))==1


def test_global_offline_guard_blocks_proxy_mount(monkeypatch,tmp_path):
    # Even a future test that forgets to remove proxy mounts cannot send a byte.
    with pytest.raises(AssertionError,match='offline test blocked'):
        with httpx.Client(proxy='http://127.0.0.1:7890',transport=httpx.MockTransport(success),trust_env=False) as client:
            client.post('https://bsky.social/xrpc/com.atproto.server.createSession',json={'identifier':'synthetic.test','password':'synthetic'})


def test_t3_controlled_cli_with_mock_pages_records_evidence(tmp_path,monkeypatch):
    import pilot
    monkeypatch.setattr(pilot,'ROOT',tmp_path)
    save_credentials(tmp_path/'config','fixture.test','synthetic-password')
    def handler(request):
        if request.url.path.endswith('createSession'):
            return success(request)
        page=1 if 'cursor' in request.url.params else 0
        post={'uri':'at://did:plc:fixture/app.bsky.feed.post/p'+str(page),'cid':'bafyreiaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa',
              'author':{'did':'did:plc:fixture','handle':'fixture.test'},
              'record':{'$type':'app.bsky.feed.post','text':'fixture','createdAt':'2026-11-04T04:59:00Z'},'indexedAt':'2026-11-04T04:59:00Z'}
        result={'posts':[post],'hitsTotal':2}
        if not page:
            result['cursor']='opaque-next'
        return httpx.Response(200,json=result)
    transport(monkeypatch,handler)
    assert pilot.main(['--stage','T3','--prior-stages-reviewed','--proxy-mode','direct','--interval','0.0001','--max-requests','3'],ask=lambda _: '同意真实请求')==0
    report=json.loads(next((tmp_path/'projects').glob('*/*/pilot_report.json')).read_text())
    assert report['validated_max_hits'] is None and report['candidate_max_hits']==9999
    assert len(report['page_observations']['test'])==2
    assert report['database_counts']['test']['returned']==2
    assert report['tasks'][0]['result']['cursor'] is None


def test_cli_401_prints_safe_stage_action_not_just_class(tmp_path,monkeypatch,capsys):
    import pilot
    monkeypatch.setattr(pilot,'ROOT',tmp_path)
    save_credentials(tmp_path/'config','fixture.test','synthetic-password')
    transport(monkeypatch,lambda request:httpx.Response(401,json={'error':'AuthenticationRequired','message':'secret-server-message'}))
    assert pilot.main(['--stage','A1','--proxy-mode','direct'],ask=lambda _: '同意真实请求')==1
    captured=capsys.readouterr().out
    assert 'auth_create_session' in captured and 'authentication_401' in captured
    assert 'secret-server-message' not in captured and 'synthetic-password' not in captured


def test_session_refresh_failure_reports_auth_refresh_stage(tmp_path,monkeypatch):
    from atproto_client import Session
    save_credentials(tmp_path,'fixture.test','synthetic-password')
    expired_payload=base64.urlsafe_b64encode(json.dumps({'exp':1}).encode()).decode().rstrip('=')
    atomic_json(tmp_path/'session.local.json',dict(handle='fixture.test',session_string=Session('fixture.test','did:plc:fixture','e30.'+expired_payload+'.AA',token()).encode()))
    transport(monkeypatch,lambda request:httpx.Response(401,json={'error':'ExpiredToken','message':'never log this'}))
    api=BlueskyAPI(tmp_path,{'proxy_mode':'direct'})
    api.login()
    with pytest.raises(CollectorError) as captured:
        api.search({'q':'fixture','limit':100})
    diagnostic=captured.value.diagnostic
    assert diagnostic['stage']=='auth_refresh'
    assert diagnostic['request_category']=='refresh'
    assert diagnostic['official_error_code']=='ExpiredToken'
    assert api.guard.counters['refresh']==1 and api.guard.counters['search']==0
    api.close()


def test_cli_restored_session_refresh_401_reports_persisted_diagnostic(tmp_path,monkeypatch,capsys):
    import pilot
    from atproto_client import Session
    monkeypatch.setattr(pilot,'ROOT',tmp_path)
    root=tmp_path/'config'
    save_credentials(root,'fixture.test','synthetic-password')
    expired_payload=base64.urlsafe_b64encode(json.dumps({'exp':1}).encode()).decode().rstrip('=')
    atomic_json(root/'session.local.json',dict(handle='fixture.test',session_string=Session('fixture.test','did:plc:fixture','e30.'+expired_payload+'.AA',token()).encode()))
    transport(monkeypatch,lambda request:httpx.Response(401,json={'error':'ExpiredToken','message':'do not echo'}))
    assert pilot.main(['--stage','A1','--proxy-mode','direct'],ask=lambda _: '同意真实请求')==1
    report=json.loads(next((tmp_path/'projects').glob('*/*/pilot_report.json')).read_text())
    assert report['diagnostic']['stage']=='auth_refresh'
    assert report['diagnostic']['official_error_code']=='ExpiredToken'
    assert report['observed_api_counters']['refresh']==1 and report['observed_api_counters']['search']==0
    assert 'auth_refresh' in capsys.readouterr().out
