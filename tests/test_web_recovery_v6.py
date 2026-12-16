import hashlib
import re
from types import SimpleNamespace

import pytest

from collector.parser import normalize_post
from collector.scheduler import initialize_run
from collector.storage import Store
from collector.web import create_app


START='2026-11-04T04:00:00Z'
END='2026-11-04T05:00:00Z'


def _post(index):
    return {'uri':'at://did:plc:fixture/app.bsky.feed.post/p%s'%index,'cid':'cid%s'%index,
            'author':{'did':'did:plc:fixture'},
            'record':{'text':'synthetic fixture','createdAt':'2026-11-04T04:30:00Z'},
            'indexedAt':'2026-11-04T04:31:00Z'}


@pytest.fixture
def web(tmp_path):
    app=create_app(tmp_path)
    client=app.test_client()
    response=client.get('/',headers={'Host':'127.0.0.1'})
    token=re.search('name="csrf-token" content="([^"]+)"',response.text)[1]
    return app,client,{'Host':'127.0.0.1','X-CSRF-Token':token},tmp_path


def test_start_explicitly_preflights_then_resumes_page_21_offline(web):
    _,client,headers,root=web
    config={'start_date':'2026-11-04','end_date':'2026-11-04','keywords':['fixture'],
            'max_search_requests':100,'max_runtime_minutes':30}
    project=client.post('/api/projects',json={'name':'recovery-fixture','config':config},headers=headers).json
    preview=client.post('/api/preview',json={'config':project['config']},headers=headers).json
    database=root/'projects'/'web'/project['id']/'research.sqlite3'
    cursor='opaque-synthetic-page-20'
    with Store(database) as store:
        run=initialize_run(store,project['config'])
        task=store.conn.execute('SELECT task_id FROM tasks WHERE run_id=?',(run,)).fetchone()[0]
        for index in range(1,21):
            raw=[_post(index)]
            record=normalize_post(raw[0],START,END)
            output='opaque-synthetic-page-%s'%index
            store.record_page(task,[record],output,21,hashlib.sha256(raw[0]['uri'].encode()).hexdigest(),raw_posts=raw)
        store.set_state(task,'failed','malformed_or_unknown_response')
        with store.conn:
            store.conn.execute("UPDATE runs SET state='failed',reason='malformed_or_unknown_response',search_requests=21 WHERE run_id=?",(run,))
            store.conn.execute('UPDATE request_metrics SET logical_search_calls=21,probe_search_calls=1,pagination_search_calls=20 WHERE run_id=?',(run,))
        store.record_error(run,task,'malformed_or_unknown_response',{
            'stage':'search','http_status':200,'request_category':'search','request_host':'api.bsky.app',
            'request_path':'/xrpc/app.bsky.feed.searchPosts'})

    calls=[]
    class API:
        def __init__(self,private,network):
            self.guard=SimpleNamespace(state={},last_headers={},counters={'http':0,'login':0,'refresh':0,'search':0,'other':0,'failed':0})
        def login(self):
            self.guard.counters['login']+=1
        def search(self,params):
            calls.append(dict(params))
            self.guard.counters['http']+=1
            self.guard.counters['search']+=1
            return {'posts':[_post(21)],'hitsTotal':21}
        def close(self):
            pass
    app=create_app(root,api_factory=API)
    client=app.test_client()
    token=re.search('name="csrf-token" content="([^"]+)"',client.get('/',headers=headers).text)[1]
    headers=dict(headers,**{'X-CSRF-Token':token})
    response=client.post('/api/projects/'+project['id']+'/start',
                         json={'authorization':True,'confirmation':preview['confirmation'],'run_id':run},headers=headers)
    assert response.status_code==200,response.json
    thread=app.extensions['collector_state']['thread']
    thread.join(timeout=5)
    assert not thread.is_alive()
    status=client.get('/api/projects/'+project['id']+'/status?run_id=%s'%run,headers=headers).json
    # The synthetic fixture timestamps 04:30Z, one half hour before this
    # window's 05:00Z lower bound, so execution completes with a quality warning.
    assert status['snapshot']['state']=='completed_with_quality_warnings'
    assert status['snapshot']['execution_fraction']==1
    assert status['snapshot']['strict_verified_fraction']==1
    assert len(calls)==1
    assert calls[0]['cursor']==cursor
    with Store(database) as store:
        assert store.task(task)['page_count']==21
        assert store.conn.execute('SELECT COUNT(*) FROM request_attempts WHERE task_id=? AND page_number=21',(task,)).fetchone()[0]==1


def test_failed_unknown_run_is_not_started_when_local_preflight_fails(web):
    _,client,headers,root=web
    config={'start_date':'2026-11-04','end_date':'2026-11-04','keywords':['fixture']}
    project=client.post('/api/projects',json={'name':'blocked-recovery','config':config},headers=headers).json
    preview=client.post('/api/preview',json={'config':project['config']},headers=headers).json
    database=root/'projects'/'web'/project['id']/'research.sqlite3'
    with Store(database) as store:
        run=initialize_run(store,project['config'])
        task=store.conn.execute('SELECT task_id FROM tasks WHERE run_id=?',(run,)).fetchone()[0]
        store.set_state(task,'failed','malformed_or_unknown_response')
        with store.conn:
            store.conn.execute("UPDATE runs SET state='failed',reason='malformed_or_unknown_response' WHERE run_id=?",(run,))
        store.record_error(run,task,'malformed_or_unknown_response',{'stage':'collection'})
    response=client.post('/api/projects/'+project['id']+'/start',
                         json={'authorization':True,'confirmation':preview['confirmation'],'run_id':run},headers=headers)
    assert response.status_code==409
    assert 'failed_unknown_task_attempt_not_verified' in response.text


def test_historical_pause_preflight_and_resume_seventh_page(web):
    _,client,headers,root=web
    config={'start_date':'2026-11-04','end_date':'2026-11-04','keywords':['fixture']}
    project=client.post('/api/projects',json={'name':'pause-recovery','config':config},headers=headers).json
    base='/api/projects/'+project['id']
    database=root/'projects'/'web'/project['id']/'research.sqlite3'
    with Store(database) as store:
        run=initialize_run(store,project['config'])
        task=store.conn.execute('SELECT task_id FROM tasks WHERE run_id=?',(run,)).fetchone()[0]
        for index in range(1,7):
            post=_post(index)
            cursor='saved-page-%s'%index
            store.record_page(task,[normalize_post(post,START,END)],cursor,7,
                              hashlib.sha256(post['uri'].encode()).hexdigest(),raw_posts=[post])
        attempt='fixture-pause'
        store.begin_attempt(task,attempt)
        store.update_attempt(attempt,'failed',error_kind='paused_by_user',exception_class='CollectorError',
                             http_attempt_count=0,response_bytes=0,disposition='window_deferred')
        store.record_error(run,task,'malformed_or_unknown_response',{
            'stage':'search','safe_error_kind':'malformed_or_unknown_response','phase':'http_before',
            'exception_class':'CollectorError','http_status':None,'http_attempt_count':0,
            'search_http_attempt_count':0,'response_bytes':0,'exception_chain':['CollectorError'],
            'frames':[{'module':'collector.api','function':'before','line':328}]},attempt_id=attempt)
        store.set_state(task,'failed','recovery_approval_required')
        with store.conn:
            store.conn.execute("UPDATE runs SET state='failed',reason='recovery_approval_required',search_requests=7 WHERE run_id=?",(run,))
            store.conn.execute('UPDATE request_metrics SET logical_search_calls=7,probe_search_calls=1,pagination_search_calls=6 WHERE run_id=?',(run,))
        original=tuple(store.conn.execute('SELECT * FROM errors').fetchone())

    calls=[]
    class API:
        def __init__(self,private,network):
            self.guard=SimpleNamespace(state={},last_headers={},counters=dict.fromkeys(
                ['http','login','refresh','search','other','failed'],0))
        def login(self):
            calls.append('login')
        def search(self,params):
            calls.append(params.get('cursor'))
            return {'posts':[_post(7)],'hitsTotal':7}
        def close(self):
            pass

    app=create_app(root,api_factory=API)
    client=app.test_client()
    token=re.search('name="csrf-token" content="([^"]+)"',client.get('/',headers=headers).text)[1]
    headers=dict(headers,**{'X-CSRF-Token':token})
    url=base+'/runs/%s/recovery-preflight'%run
    with Store(database) as store:
        store.update_attempt(attempt,http_attempt_count=1)
    assert not client.get(url,headers=headers).json['eligible']
    with Store(database) as store:
        store.update_attempt(attempt,http_attempt_count=0,error_kind='timeout')
    assert not client.get(url,headers=headers).json['eligible']
    with Store(database) as store:
        store.update_attempt(attempt,error_kind='paused_by_user')
    report=client.get(url,headers=headers).json
    assert report['eligible'],report['blockers']
    assert report['target']['source_type']=='historical_pause_before_http'
    assert report['target']['next_page_number']==7
    preview=client.post('/api/preview',json={'config':project['config']},headers=headers).json
    data={'confirmation':preview['confirmation'],'run_id':run}
    assert client.post(base+'/start',json=data,headers=headers).status_code==400
    assert not calls
    response=client.post(base+'/start',json=dict(data,authorization=True),headers=headers)
    assert response.status_code==200,response.json
    thread=app.extensions['collector_state']['thread']
    thread.join(timeout=5)
    assert not thread.is_alive()
    assert calls==['login',cursor]
    with Store(database) as store:
        assert store.task(task)['page_count']==7
        assert [tuple(row) for row in store.conn.execute('SELECT * FROM errors')]==[original]
        assert store.conn.execute("SELECT COUNT(*) FROM run_events WHERE run_id=? AND kind='same_run_recovery_error_resolved' AND json_extract(details_json,'$.error_id')=?",(run,original[0])).fetchone()[0]==1
