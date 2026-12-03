import json
import os
import sqlite3
from pathlib import Path

import httpx
import pytest

from collector.api import AccessPaused, CollectorError, NetworkGate, retry_deadline
from collector.auth import FileLock, atomic_json, read_private, save_credentials
from collector.parser import normalize_post
from collector.storage import Store
from collector.worker import collect_task

START, END = '2026-11-04T04:00:00Z', '2026-11-04T05:00:00Z'


def post(i, created='2026-11-04T04:59:00.123Z', **extra):
    return dict(uri='at://did:plc:abc/app.bsky.feed.post/%s'%i, cid='cid', author={'did':'did:plc:abc','handle':'sample.test'}, record={'text':'正文\n🙂 #tags','createdAt':created}, **extra)


class MockAPI:
    def __init__(self, pages):
        self.pages = iter(pages)
        self.calls = []

    def search(self, params):
        self.calls.append(params.copy())
        result = next(self.pages)
        if isinstance(result,Exception):
            raise result
        return result


@pytest.fixture
def db(tmp_path):
    with Store(tmp_path/'test.sqlite3') as store:
        yield store


def setup_task(db, keyword='kw1', q='midterms', run=None):
    run = run or db.create_run({'study_start':START,'study_end':END})
    return db.add_task(run,keyword,q,START,END)


def run_task(db,api,task,**kwargs):
    return collect_task(db,api,task,START,END,sleep=lambda x:None,**kwargs)


def test_99_with_cursor_continues_and_cross_keyword_dedup(db):
    task = setup_task(db)
    api = MockAPI([{'posts':[post(i) for i in range(99)],'hitsTotal':100,'cursor':'opaque-A'}, {'posts':[post(99)],'hitsTotal':100}])
    assert run_task(db,api,task)['state']=='complete_reported'
    assert api.calls[1]['cursor']=='opaque-A'
    assert db.valid_count()==100
    task2=setup_task(db,'kw2','election')
    assert run_task(db,MockAPI([{'posts':[post(i) for i in range(100)],'hitsTotal':100}]),task2)['state']=='complete_reported'
    assert db.valid_count()==100
    assert db.conn.execute('SELECT count(*) FROM post_keyword').fetchone()[0]==200
    assert db.conn.execute('SELECT task_new,global_new FROM page_audit WHERE task_id=?',(task2,)).fetchone()[:]==(100,0)


@pytest.mark.parametrize('page,state,reason',[
    ({'posts':[],'hitsTotal':0},'empty_reported',None),
    ({'posts':[post(1)]},'exhausted_unverified','hits_total_missing'),
    ({'posts':[post(1)],'hitsTotal':10000},'incomplete','reported_count_discrepancy'),
    ({'posts':[],'cursor':'more'},'incomplete','empty_page_with_cursor'),
    ({'posts':'html'},'failed','malformed_response'),
    ({'posts':[post(1)],'hitsTotal':'1'},'failed','malformed_hits_total'),
])
def test_page_outcomes(db,page,state,reason):
    task=setup_task(db)
    responses=[page,page] if reason in ('malformed_response','malformed_hits_total') else [page]
    result=run_task(db,MockAPI(responses),task)
    assert (result['state'],result['reason'])==(state,reason)


def test_38_no_cursor_and_changing_hits(db):
    task=setup_task(db)
    assert run_task(db,MockAPI([{'posts':[post(i) for i in range(38)],'hitsTotal':38}]),task)['state']=='complete_reported'
    task2=setup_task(db,'kw2','two')
    result=run_task(db,MockAPI([{'posts':[post(1)],'hitsTotal':2,'cursor':'a'},{'posts':[post(2)],'hitsTotal':3}]),task2)
    assert result['state']=='exhausted_unverified'
    assert result['reason']=='hits_total_changed'


@pytest.mark.parametrize('second,reason',[
    ({'posts':[post(2)],'cursor':'a'},'repeated_cursor'),
    ({'posts':[post(1)],'cursor':'b'},'repeated_page'),
])
def test_loops_stop(db,second,reason):
    task=setup_task(db)
    api=MockAPI([{'posts':[post(1)],'cursor':'a'},second])
    assert run_task(db,api,task)['reason']==reason
    assert len(api.calls)==2


def test_nonmonotonic_times(db):
    task=setup_task(db)
    api=MockAPI([{'posts':[post(1,'2026-11-04T04:01:00Z'),post(2,'2026-11-04T04:02:00Z')],'cursor':'a','hitsTotal':3},{'posts':[post(3,'2026-11-04T04:00:00Z')],'hitsTotal':3}])
    assert run_task(db,api,task)['state']=='complete_reported'
    assert db.conn.execute("SELECT count FROM page_warnings WHERE kind='nonmonotonic_declared_time'").fetchone()[0]==1
    assert db.valid_count()==3


def test_budget_global_across_tasks_and_resume(db):
    task=setup_task(db)
    run=db.task(task)['run_id']
    api=MockAPI([{'posts':[post(1)],'cursor':'a'}])
    assert run_task(db,api,task,max_search_requests=1)['reason']=='budget_exhausted'
    other=setup_task(db,'kw2','two',run)
    assert run_task(db,api,other,max_search_requests=1)['reason']=='budget_exhausted'
    assert len(api.calls)==1
    second=MockAPI([{'posts':[post(2)],'hitsTotal':2}])
    assert run_task(db,second,task,max_search_requests=2)['state']=='exhausted_unverified'
    assert second.calls[0]['cursor']=='a'


def test_pause_before_any_request_and_retry_limit(db):
    task=setup_task(db)
    api=MockAPI([])
    assert run_task(db,api,task,should_stop=lambda:True)['reason']=='paused_by_user'
    assert api.calls==[]
    api=MockAPI([CollectorError('timeout')]*3)
    assert run_task(db,api,task)['state']=='failed'
    assert len(api.calls)==3


@pytest.mark.parametrize('kind',['access_denied_403','rate_limited_429','authentication_401'])
def test_access_errors_never_retry(db,kind):
    task=setup_task(db)
    api=MockAPI([CollectorError(kind)])
    assert run_task(db,api,task)['state']=='paused_access'
    assert len(api.calls)==1


def test_page_atomic_rollback_then_restart(tmp_path):
    path=tmp_path/'store.sqlite3'
    with Store(path) as db:
        task=setup_task(db)
        def fail():
            raise OSError('disk full')
        with pytest.raises(OSError):
            db.record_page(task,[normalize_post(post(1),START,END)],'cursor',1,'fp',fail_hook=fail)
        assert db.valid_count()==0
        assert db.task(task)['cursor'] is None
        assert db.conn.execute('SELECT count(*) FROM page_audit').fetchone()[0]==0
        db.record_page(task,[normalize_post(post(1),START,END)],'cursor',1,'fp')
    with Store(path) as db:
        assert db.task(task)['state']=='partial'
        assert db.task(task)['cursor']=='cursor'
        assert db.valid_count()==1
        assert db.conn.execute('PRAGMA integrity_check').fetchone()[0]=='ok'
        assert db.conn.execute('PRAGMA foreign_key_check').fetchall()==[]


def test_lock_rejects_other_writer(tmp_path):
    path=tmp_path/'db.sqlite3'
    with Store(path):
        with pytest.raises(RuntimeError):
            Store(path)


def test_time_validity_and_original_precision():
    value=normalize_post(post(1,'2026-11-04T04:59:00.123456Z'),START,END)
    assert value['valid']==1
    assert value['created_at_raw'].endswith('.123456Z')
    assert value['minute_bucket_utc']=='2026-11-04T04:59:00Z'
    assert normalize_post(post(1,END),START,END)['valid']==0
    assert normalize_post(post(1,'invalid'),START,END)['time_quality']=='invalid_time'
    assert normalize_post(post(1,'2026-11-04T04:00:00Z'),START,END)['valid']==1


def test_fields_counts_quote_and_links():
    value=post(1,likeCount=0,replyCount=None)
    value['record']['embed']={'$type':'app.bsky.embed.recordWithMedia','record':{'$type':'app.bsky.embed.record','record':{'uri':'at://did:plc:xyz/app.bsky.feed.post/id'}},'media':{'$type':'app.bsky.embed.external','external':{'uri':'https://example.org'}}}
    value['record']['reply']={'parent':{'uri':'at://did:plc:xyz/app.bsky.feed.post/id'}}
    result=normalize_post(value,START,END)
    assert result['like_count']==0 and result['reply_count'] is None
    assert result['quote_author_did']=='did:plc:xyz' and result['has_media']
    assert json.loads(result['urls_json'])==['https://example.org']
    value['record']['text']=''
    result=normalize_post(value,START,END)
    assert result['valid']==1 and result['text_valid']==0


def test_version_changes_and_missing_fields_preserved(db):
    task=setup_task(db)
    first=normalize_post(post(1,likeCount=4),START,END)
    db.record_page(task,[first],None,1,'one')
    second=first.copy(); second.update(post_cid='newcid',like_count=0,author_handle=None)
    db.record_page(task,[second],None,1,'two')
    row=json.loads(db.conn.execute('SELECT data_json FROM posts').fetchone()[0])
    assert row['author_handle']=='sample.test' and row['like_count']==0
    assert db.conn.execute('SELECT count(*) FROM post_observations').fetchone()[0]==1
    assert db.conn.execute('SELECT hit_count FROM post_keyword').fetchone()[0]==1


def test_credentials_atomic_permissions_and_account_change(tmp_path):
    root=tmp_path/'private'
    save_credentials(root,'sample.test','synthetic-app-password')
    atomic_json(root/'session.local.json',{'session_string':'synthetic-session'})
    save_credentials(root,'new.test','synthetic-app-password')
    assert not (root/'session.local.json').exists()
    assert read_private(root/'credentials.local.json')['handle']=='new.test'
    if os.name!='nt':
        assert (root/'credentials.local.json').stat().st_mode & 0o777 == 0o600
        os.chmod(root/'credentials.local.json',0o644)
        with pytest.raises(PermissionError):
            read_private(root/'credentials.local.json')


def test_network_gate_spacing_stop_and_global_pause(tmp_path):
    ticks=[0.0]
    def sleep(n):
        ticks[0]+=n
    gate=NetworkGate(tmp_path/'private'/'access.local.json',2,clock=lambda:ticks[0],wall=lambda:1000,sleep=sleep)
    request=httpx.Request('GET','https://bsky.social/xrpc/app.bsky.feed.searchPosts')
    gate.before(request); gate.before(request)
    assert ticks[0]>=2 and gate.counters['search']==2
    gate.after(httpx.Response(429,headers={'Retry-After':'60'},request=request))
    new=NetworkGate(gate.path,2)
    assert new.state['until']==1061
    with pytest.raises(AccessPaused):
        new.before(request)
    gate.wall=lambda:1050
    with pytest.raises(AccessPaused):
        gate.resume_access()
    gate.wall=lambda:1061
    ticks[0]=gate._monotonic_wait_deadline
    gate.resume_access()
    gate.should_stop=lambda:True
    with pytest.raises(CollectorError):
        gate.before(request)
    assert gate.counters['search']==2


def test_retry_headers():
    assert retry_deadline({'retry-after':'20'},lambda:100)==121
    assert retry_deadline({'ratelimit-reset':'200'},lambda:100)==201
    assert retry_deadline({'retry-after':'Wed, 02 Dec 2026 12:00:00 GMT'},lambda:0)>0
    assert retry_deadline({'retry-after':'unknown'},lambda:0) is None


def test_final_page_commit_crash_never_refetches(tmp_path):
    path=tmp_path/'resume.sqlite3'
    with Store(path) as db:
        task=setup_task(db)
        # Simulate death immediately after durable page, before worker summary.
        db.record_page(task,[normalize_post(post(1),START,END)],None,1,'final')
    with Store(path) as db:
        api=MockAPI([])
        assert run_task(db,api,task)['state']=='complete_reported'
        assert api.calls==[]


def test_submicrosecond_precision_preserved():
    value=normalize_post(post(1,'2026-11-04T04:59:00.123456789Z'),START,END)
    assert value['created_at_utc']=='2026-11-04T04:59:00.123456789Z'
    assert value['created_at_local'].endswith('00.123456789-05:00')


def test_real_sdk_http_mock_session_create_refresh_restore(tmp_path,monkeypatch):
    import base64
    import time
    import atproto_client.request
    from collector.api import BlueskyAPI
    def jwt(exp):
        def encode(v):
            return base64.urlsafe_b64encode(json.dumps(v).encode()).decode().rstrip('=')
        return encode({'alg':'HS256'})+'.'+encode({'exp':exp,'sub':'did:plc:abc'})+'.AA'
    old=jwt(int(time.time())+60)
    fresh=jwt(int(time.time())+7200)
    calls=[]
    root=tmp_path/'private'
    save_credentials(root,'sample.test','synthetic-only-app-password')
    original=atproto_client.request.Request
    def handler(request):
        calls.append(request.url.path)
        if request.url.path.endswith('createSession'):
            return httpx.Response(200,json={'did':'did:plc:abc','handle':'sample.test','accessJwt':old,'refreshJwt':fresh})
        if request.url.path.endswith('refreshSession'):
            return httpx.Response(200,json={'did':'did:plc:abc','handle':'sample.test','accessJwt':fresh,'refreshJwt':fresh})
        if request.url.path.endswith('searchPosts'):
            assert fresh in request.headers['authorization']
            return httpx.Response(200,json={'posts':[],'hitsTotal':0})
        raise AssertionError('unexpected endpoint')
    def factory(**kwargs):
        kwargs['transport']=httpx.MockTransport(handler)
        return original(**kwargs)
    monkeypatch.setattr(atproto_client.request,'Request',factory)
    api=BlueskyAPI(root,{'proxy_mode':'direct','request_interval_seconds':0.001})
    api.login()
    assert api.session_mode=='created'
    assert api.guard.counters['login']==1
    assert old in read_private(root/'session.local.json')['session_string']
    assert api.search({'q':'midterms','since':START,'until':END,'sort':'latest','limit':100})['hitsTotal']==0
    assert api.guard.counters['refresh']==1
    assert api.guard.counters['http']==3
    assert old not in read_private(root/'session.local.json')['session_string']
    api.close()
    api=BlueskyAPI(root,{'proxy_mode':'direct','request_interval_seconds':0.001})
    api.login()
    assert api.session_mode=='restored' and api.guard.counters['http']==0
    api.search({'q':'midterms','since':START,'until':END,'sort':'latest','limit':100})
    assert api.guard.counters['search']==1 and api.guard.counters['login']==0
    api.close()
    assert len(calls)==4


@pytest.mark.parametrize('status,reason',[(403,'access_denied_403'),(429,'rate_limited_429')])
def test_sdk_access_restriction_blocks_new_project_and_restart(tmp_path,monkeypatch,status,reason):
    import base64
    import time
    import atproto_client.request
    from collector.api import BlueskyAPI
    token='e30.'+base64.urlsafe_b64encode(json.dumps({'exp':int(time.time())+7200}).encode()).decode().rstrip('=')+'.AA'
    root=tmp_path/'private'
    save_credentials(root,'sample.test','synthetic-app-password')
    original=atproto_client.request.Request
    calls=[]
    def handler(request):
        calls.append(request.url.path)
        if request.url.path.endswith('createSession'):
            return httpx.Response(200,json={'did':'did:plc:abc','handle':'sample.test','accessJwt':token,'refreshJwt':token})
        return httpx.Response(status,headers={'Retry-After':'60'},json={'error':'Restricted','message':'synthetic error'})
    def factory(**kwargs):
        kwargs['transport']=httpx.MockTransport(handler)
        return original(**kwargs)
    monkeypatch.setattr(atproto_client.request,'Request',factory)
    api=BlueskyAPI(root,{'proxy_mode':'direct','request_interval_seconds':0.001})
    api.login()
    params=dict(q='test',since=START,until=END,sort='latest',limit=100)
    with pytest.raises(CollectorError,match=reason):
        api.search(params)
    assert len(calls)==2
    api.close()
    second=BlueskyAPI(root,{'proxy_mode':'direct','request_interval_seconds':0.001})
    second.login()
    with pytest.raises(CollectorError,match=reason):
        second.search(params)
    assert len(calls)==2
    second.close()


@pytest.mark.parametrize('fraction',['1','12','123','1234','12345','123456','123456789'])
def test_python39_arbitrary_fractional_digits(fraction):
    from collector.parser import parse_time
    raw='2026-11-04T04:59:00.'+fraction+'Z'
    value=normalize_post(post(1,raw),START,END)
    assert value['valid']==1
    assert value['created_at_raw']==raw
    assert value['created_at_utc']==raw
    assert value['created_at_local'].endswith('.'+fraction+'-05:00')
    assert parse_time(raw).microsecond==int(fraction[:6].ljust(6,'0'))


def test_cross_page_time_reversal_is_audited(db):
    task=setup_task(db)
    api=MockAPI([{'posts':[post(1,'2026-11-04T04:10:00Z')],'cursor':'a','hitsTotal':2},
                 {'posts':[post(2,'2026-11-04T04:20:00Z')],'hitsTotal':2}])
    result=run_task(db,api,task)
    assert result['state']=='complete_reported'
    assert result['reason'] is None
    assert db.conn.execute('SELECT anomaly FROM page_audit ORDER BY page_id DESC LIMIT 1').fetchone()[0] is None
    assert db.conn.execute("SELECT count FROM page_warnings WHERE kind='nonmonotonic_declared_time_across_pages'").fetchone()[0]==1
    assert db.valid_count()==2


def test_cross_page_reversal_after_restart_uses_immutable_page_boundary(tmp_path):
    path=tmp_path/'boundary.sqlite'
    with Store(path) as db:
        task=setup_task(db)
        api=MockAPI([{'posts':[post(1,'2026-11-04T04:10:00Z')],'cursor':'a','hitsTotal':2}])
        run_task(db,api,task,max_search_requests=1)
        # Another task observes a changed createdAt; the first page boundary must
        # still be the value that was returned by its original search response.
        other=setup_task(db,'other','other')
        db.record_page(other,[normalize_post(post(1,'2026-11-04T04:50:00Z'),START,END)],None,1,'other')
    with Store(path) as db:
        result=run_task(db,MockAPI([{'posts':[post(2,'2026-11-04T04:20:00Z')],'hitsTotal':2}]),task)
        assert result['reason'] is None
        assert result['state']=='complete_reported'
        assert db.conn.execute("SELECT count FROM page_warnings WHERE kind='nonmonotonic_declared_time_across_pages'").fetchone()[0]==1
        assert db.conn.execute('SELECT first_created_at,last_created_at FROM page_time_bounds ORDER BY page_id LIMIT 1').fetchone()[:]==('2026-11-04T04:10:00Z','2026-11-04T04:10:00Z')


def test_v1_to_v2_schema_migration(tmp_path):
    path=tmp_path/'legacy.sqlite'
    with Store(path) as db:
        task=setup_task(db)
        db.record_page(task,[normalize_post(post(1),START,END)],'a',2,'first')
        db.conn.execute('DROP TABLE page_time_bounds')
        db.conn.execute('PRAGMA user_version=1')
        db.conn.commit()
    with Store(path) as db:
        assert db.conn.execute('PRAGMA user_version').fetchone()[0]==6
        assert db.conn.execute('SELECT count(*) FROM page_time_bounds').fetchone()[0]==0
        assert db.valid_count()==1
        assert db.task(task)['cursor']=='a'
        assert db.conn.execute('PRAGMA foreign_key_check').fetchall()==[]


@pytest.mark.parametrize('target',['http://bsky.social','https://untrusted.invalid','https://bsky.social/other','https://bsky.social?redirect=1'])
def test_private_credentials_authentication_service_is_revalidated(tmp_path,monkeypatch,target):
    import atproto_client.request
    from collector.api import BlueskyAPI
    root=tmp_path/'private'
    atomic_json(root/'credentials.local.json',{'handle':'sample.test','app_password':'synthetic-password','service_url':target})
    def forbidden(**kwargs):
        raise AssertionError('unsafe credentials must be rejected before transport construction')
    monkeypatch.setattr(atproto_client.request,'Request',forbidden)
    api=BlueskyAPI(root,{'proxy_mode':'direct'})
    with pytest.raises(CollectorError,match='unsafe_authentication_target'):
        api.login()
    assert api.guard.counters['http']==0


@pytest.mark.parametrize('status',[307,308])
@pytest.mark.parametrize('target',['https://untrusted.invalid/xrpc/com.atproto.server.createSession','http://bsky.social/xrpc/com.atproto.server.createSession','https://bsky.social/other-path','https://bsky.social/xrpc/com.atproto.server.createSession?next=1'])
def test_sdk_password_redirect_blocked_before_transport(tmp_path,monkeypatch,status,target):
    import atproto_client.request
    from collector.api import BlueskyAPI
    root=tmp_path/'private'
    save_credentials(root,'sample.test','synthetic-password')
    original=atproto_client.request.Request
    calls=[]
    def handler(request):
        calls.append(str(request.url))
        if len(calls)>1:
            pytest.fail('password redirected to transport')
        assert json.loads(request.content)['password']=='synthetic-password'
        return httpx.Response(status,headers={'Location':target})
    def factory(**kwargs):
        kwargs['transport']=httpx.MockTransport(handler)
        return original(**kwargs)
    monkeypatch.setattr(atproto_client.request,'Request',factory)
    api=BlueskyAPI(root,{'proxy_mode':'direct','request_interval_seconds':0.001})
    with pytest.raises(CollectorError,match='unsafe_authentication_target'):
        api.login()
    assert calls==['https://bsky.social/xrpc/com.atproto.server.createSession']
    assert api.guard.counters['http']==1
    assert api.guard.counters['login']==1


def test_refresh_and_search_may_use_sdk_selected_https_pds(tmp_path):
    gate=NetworkGate(tmp_path/'private'/'access.local.json',0.001)
    gate.before(httpx.Request('POST','https://legitimate-pds.example/xrpc/com.atproto.server.refreshSession'))
    gate.before(httpx.Request('GET','https://legitimate-pds.example/xrpc/app.bsky.feed.searchPosts'))
    assert gate.counters['http']==2


def test_explicit_challenge_persists_pause_and_blocks_restart(tmp_path):
    gate=NetworkGate(tmp_path/'private'/'access.local.json',0.001)
    request=httpx.Request('GET','https://bsky.social/xrpc/app.bsky.feed.searchPosts')
    gate.before(request)
    with pytest.raises(AccessPaused,match='access_challenge'):
        gate.after(httpx.Response(503,headers={'cf-mitigated':'challenge'},request=request))
    restored=NetworkGate(gate.path,0.001)
    with pytest.raises(AccessPaused,match='access_challenge'):
        restored.before(request)
    assert restored.counters['http']==0


def test_challenge_worker_stops_without_retry(db):
    task=setup_task(db)
    api=MockAPI([AccessPaused('access_challenge')])
    result=run_task(db,api,task)
    assert (result['state'],result['reason'])==('paused_access','access_challenge')
    assert len(api.calls)==1


def test_503_without_explicit_challenge_remains_transient(tmp_path):
    gate=NetworkGate(tmp_path/'private'/'access.local.json',0.001)
    request=httpx.Request('GET','https://bsky.social/xrpc/app.bsky.feed.searchPosts')
    gate.after(httpx.Response(503,request=request))
    assert gate.state=={}


def test_challenge_preserves_explicit_server_wait(tmp_path):
    ticks=[1000]
    gate=NetworkGate(tmp_path/'private'/'access.local.json',0.001,wall=lambda:ticks[0])
    with pytest.raises(AccessPaused,match='access_challenge'):
        gate.after(httpx.Response(429,headers={'cf-mitigated':'challenge','Retry-After':'60'}))
    assert read_private(gate.path)['until']==1061
    ticks[0]=1059
    with pytest.raises(AccessPaused,match='server_wait_not_finished'):
        gate.resume_access()
    assert read_private(gate.path)['reason']=='access_challenge'
