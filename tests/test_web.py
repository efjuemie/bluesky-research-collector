"""Offline Flask integration: no real credentials, no platform requests."""
import json
import re
import time
from types import SimpleNamespace

import pytest

from collector.web import create_app


@pytest.fixture
def web(tmp_path):
    app = create_app(tmp_path)
    client = app.test_client()
    response = client.get('/', headers={'Host': '127.0.0.1'})
    token = re.search('name="csrf-token" content="([^"]+)"', response.text)[1]
    return app, client, {'Host': '127.0.0.1', 'X-CSRF-Token': token}, tmp_path


def test_security_and_offline_preview(web):
    app, client, headers, root = web
    assert client.get('/', headers={'Host': 'attacker.example'}).status_code == 403
    assert client.post('/api/preview', json={}).status_code == 403
    assert client.post('/api/preview', json={}, headers=dict(headers, Origin='https://attacker.example')).status_code == 403
    result = client.post('/api/preview', json={'config': {}}, headers=headers).json
    assert result['days'] == 46 and result['total_seconds'] == 1105 * 3600
    assert not (root / 'config').exists()
    assert client.get('/api/credentials', headers=headers).json['credentials_exists'] is False


def test_project_isolation_and_path_validation(web):
    app, client, headers, root = web
    def new(name):
        r = client.post('/api/projects', json={'name': name}, headers=headers)
        assert r.status_code == 201
        return r.json
    first, second = new('<script>alert(1)</script>'), new('正式')
    assert first['id'] != second['id']
    assert client.get('/api/projects/invalid/status', headers=headers).status_code == 404
    status = client.get('/api/projects/'+first['id']+'/status', headers=headers).json
    assert first['id'] in status['database'] and second['id'] not in status['database']
    assert 'snapshot' not in status
    assert client.post('/api/projects/'+first['id']+'/start', json={'authorization': True}, headers=headers).status_code == 400
    assert not list((root/'projects').rglob('*.sqlite3'))
    bad = client.post('/api/projects/'+first['id']+'/save', json={'config': {'keywords':['same','same']}}, headers=headers)
    assert bad.status_code == 400
    assert client.get('/api/projects', headers=headers).json[0]['name']


def test_mock_collection_poll_and_export(web, monkeypatch):
    app, client, headers, root = web
    class API:
        def __init__(self, private, network):
            self.guard=SimpleNamespace(state={},last_headers={},counters={'http':0,'login':0,'refresh':0,'search':0,'other':0,'failed':0})
        def login(self):
            self.guard.counters['login']+=1
        def search(self, params):
            self.guard.counters['http']+=1
            self.guard.counters['search']+=1
            return {'posts':[], 'hitsTotal':0}
        def close(self):
            pass
    app2=create_app(root,api_factory=API)
    client=app2.test_client()
    token=re.search('name="csrf-token" content="([^"]+)"',client.get('/',headers=headers).text)[1]
    headers=dict(headers, **{'X-CSRF-Token': token})
    config={'start_date':'2026-11-03','end_date':'2026-11-03'}
    p=client.post('/api/projects',json={'name':'合成空结果测试','config':config},headers=headers).json
    preview=client.post('/api/preview',json={'config':p['config']},headers=headers).json
    r=client.post('/api/projects/'+p['id']+'/start',json={'authorization':True,'confirmation':preview['confirmation']},headers=headers)
    assert r.status_code == 200
    thread=app2.extensions['collector_state']['thread']
    thread.join(timeout=5)
    assert not thread.is_alive()
    status=client.get('/api/projects/'+p['id']+'/status',headers=headers).json
    assert status['snapshot']['state']=='completed_reported', status
    assert status['snapshot']['counts']['unique_posts']==0
    assert status['snapshot']['verified_fraction']==1
    assert not (root/'config'/'credentials.local.json').exists()


def test_secret_is_not_returned_and_proxy_credentials_rejected(web):
    app,client,headers,root=web
    private=root/'config';private.mkdir(mode=0o700)
    path=private/'credentials.local.json';path.write_text('{"app_password":"SECRET_SENTINEL"}');path.chmod(0o600)
    response=client.get('/api/credentials',headers=headers)
    assert 'SECRET_SENTINEL' not in response.text
    response=client.post('/api/projects',json={'name':'bad','network':{'proxy_mode':'manual','proxy_url':'http://user:SECRET_SENTINEL@localhost:1'}},headers=headers)
    assert response.status_code==400 and 'SECRET_SENTINEL' not in response.text


def test_failed_login_persists_safe_diagnostic_and_counts(web):
    from collector.api import CollectorError
    app,client,headers,root=web
    class FailedAPI:
        corrected=False
        def __init__(self,*args):
            self.guard=SimpleNamespace(state={},last_headers={},counters={'http':1,'login':1,'refresh':0,'failed':1})
        def login(self):
            if not self.corrected:
                raise CollectorError('authentication_401')
        def search(self, params):
            return {'posts':[], 'hitsTotal':0}
        def close(self):
            pass
    app=create_app(root,api_factory=FailedAPI);client=app.test_client()
    headers=dict(headers,**{'X-CSRF-Token':re.search('name="csrf-token" content="([^"]+)"',client.get('/',headers=headers).text)[1]})
    config={'start_date':'2026-11-03','end_date':'2026-11-03'}
    p=client.post('/api/projects',json={'name':'认证失败合成','config':config},headers=headers).json
    preview=client.post('/api/preview',json={'config':p['config']},headers=headers).json
    r=client.post('/api/projects/'+p['id']+'/start',json={'authorization':True,'confirmation':preview['confirmation']},headers=headers)
    assert r.status_code==200
    app.extensions['collector_state']['thread'].join(3)
    fresh=create_app(root).test_client()
    result=fresh.get('/api/projects/'+p['id']+'/status',headers={'Host':'127.0.0.1'}).json
    assert result['snapshot']['state']=='failed'
    assert result['snapshot']['metrics']['http_calls']==1
    assert result['snapshot']['metrics']['login_calls']==1
    assert result['snapshot']['metrics']['failed_calls']==1
    assert result['snapshot']['metrics']['logical_search_calls']==0
    assert result['error']['safe_error_kind']=='authentication_401'
    FailedAPI.corrected=True
    recovery=create_app(root,api_factory=FailedAPI);client=recovery.test_client()
    headers=dict(headers,**{'X-CSRF-Token':re.search('name="csrf-token" content="([^"]+)"',client.get('/',headers=headers).text)[1]})
    response=client.post('/api/projects/'+p['id']+'/start',json={'run_id':result['snapshot']['run_id'],'authorization':True,'confirmation':preview['confirmation']},headers=headers)
    assert response.status_code==200
    recovery.extensions['collector_state']['thread'].join(3)
    resumed=client.get('/api/projects/'+p['id']+'/status',headers=headers).json
    assert resumed['snapshot']['state']=='completed_reported'
    assert resumed['error'] is None
    assert not list((root/'projects'/'web'/p['id']).glob('*.diagnostic.json'))


def test_access_resume_preserves_server_wait_and_cli_audit(web):
    from collector.auth import atomic_json
    app,client,headers,root=web
    atomic_json(root/'config'/'access.local.json',{'reason':'rate_limited_429','until':time.time()+100})
    denied=client.post('/api/access/resume',json={'reviewed':True},headers=headers)
    assert denied.status_code==409
    assert json.loads((root/'config'/'access.local.json').read_text())['reason']=='rate_limited_429'
    atomic_json(root/'config'/'access_recovery.local.json',[{'event':'previous_cli_event'}])
    atomic_json(root/'config'/'access.local.json',{'reason':'access_denied_403','until':None})
    assert client.post('/api/access/resume',json={'reviewed':False},headers=headers).status_code==400
    allowed=client.post('/api/access/resume',json={'reviewed':True},headers=headers)
    assert allowed.status_code==200
    audit=json.loads((root/'config'/'access_recovery.local.json').read_text())
    assert len(audit)==2 and audit[-1]['event']=='user_confirmed_resume'
    assert audit[-1]['prior_pause']['reason']=='access_denied_403'


def test_preflight_exhausted_budget_never_creates_api(web):
    from collector.storage import Store
    from collector.scheduler import initialize_run
    app,client,headers,root=web
    calls=[]
    def forbidden(*args):
        calls.append(True)
        raise AssertionError('authentication forbidden before budget extension')
    app=create_app(root,api_factory=forbidden);client=app.test_client()
    headers=dict(headers,**{'X-CSRF-Token':re.search('name="csrf-token" content="([^"]+)"',client.get('/',headers=headers).text)[1]})
    p=client.post('/api/projects',json={'name':'预算已耗尽','config':{'max_search_requests':1}},headers=headers).json
    with Store(root/'projects'/'web'/p['id']/'research.sqlite3') as store:
        run=initialize_run(store,p['config'])
        with store.conn:
            store.conn.execute("UPDATE runs SET state='paused_budget',search_requests=1 WHERE run_id=?",(run,))
    preview=client.post('/api/preview',json={'config':p['config']},headers=headers).json
    assert client.post('/api/projects/'+p['id']+'/start',json={'run_id':run,'authorization':True,'confirmation':preview['confirmation']},headers=headers).status_code==200
    app.extensions['collector_state']['thread'].join(3)
    assert calls==[]
    result=client.get('/api/projects/'+p['id']+'/status',headers=headers).json
    assert result['snapshot']['state']=='paused_budget'
    assert result['snapshot']['metrics']['login_calls']==0


def test_controls_must_match_active_project_and_run(web):
    from collector.api import CollectorError
    app,client,headers,root=web
    class WaitingAPI:
        def __init__(self,*args):
            self.guard=SimpleNamespace(counters={})
        def login(self):
            while not self.guard.should_stop():
                time.sleep(.005)
            raise CollectorError('paused_by_user')
        def close(self): pass
    app=create_app(root,api_factory=WaitingAPI);client=app.test_client()
    headers=dict(headers,**{'X-CSRF-Token':re.search('name="csrf-token" content="([^"]+)"',client.get('/',headers=headers).text)[1]})
    p=client.post('/api/projects',json={'name':'等待暂停'},headers=headers).json
    preview=client.post('/api/preview',json={'config':p['config']},headers=headers).json
    run=client.post('/api/projects/'+p['id']+'/start',json={'authorization':True,'confirmation':preview['confirmation']},headers=headers).json['run_id']
    assert client.post('/api/control',json={'action':'pause','project_id':'other','run_id':run},headers=headers).status_code==409
    assert client.post('/api/control',json={'action':'pause','project_id':p['id'],'run_id':run+1},headers=headers).status_code==409
    assert client.post('/api/control',json={'action':'pause','project_id':p['id'],'run_id':run},headers=headers).status_code==200
    app.extensions['collector_state']['thread'].join(3)
    assert client.get('/api/projects/'+p['id']+'/status',headers=headers).json['snapshot']['state']=='paused_manual'
    from collector.storage import Store
    with Store(root/'projects'/'web'/p['id']/'research.sqlite3') as store:
        assert store.conn.execute('SELECT COUNT(*) FROM errors WHERE run_id=?',(run,)).fetchone()[0]==0
        assert store.conn.execute("SELECT 1 FROM run_events WHERE run_id=? AND kind='paused_by_user'",(run,)).fetchone()


def test_window_quality_uses_flags_not_body_and_hides_cursor(tmp_path):
    from collector.storage import Store
    from collector.parser import normalize_post
    from collector.monitor import window_diagnostics
    start,end='2026-11-03T00:00:00Z','2026-11-04T00:00:00Z'
    with Store(tmp_path/'monitor.sqlite3') as store:
        run=store.create_run({'study_start':start,'study_end':end})
        task=store.add_task(run,'kw','synthetic',start,end)
        record=normalize_post({'uri':'at://did:plc:synthetic/app.bsky.feed.post/monitor','author':{'did':'did:plc:synthetic'},'record':{'text':'invalid_time outside_study are literal text','createdAt':'2026-11-03T12:00:00Z'}},start,end)
        store.record_page(task,[record],'opaque-secret-cursor',1,'page1')
        row=window_diagnostics(store.conn,run)[0]
        assert 'cursor' not in row and not row['cursor_exhausted']
        assert row['reported_minus_unique'] is None and row['current_reported_gap']==0 and row['declared_time_anomalies']==0
        assert '尚在分页' in row['report_comparison']
        store.record_page(task,[record],None,2,'page2')
        row=window_diagnostics(store.conn,run)[0]
        assert row['cursor_exhausted'] and row['reported_minus_unique'] is None
        assert '不可比' in row['report_comparison']
        saturated=store.add_task(run,'kw2','saturated',start,end)
        store.record_page(saturated,[record],None,10000,'saturated')
        store.set_state(saturated,'complete_reported')
        row=window_diagnostics(store.conn,run)[0]
        assert row['reported_minus_unique'] is None and '疑似饱和' in row['report_comparison']
        normal=store.add_task(run,'kw3','normal',start,end)
        store.record_page(normal,[record],None,1,'normal')
        store.set_state(normal,'complete_reported')
        row=window_diagnostics(store.conn,run)[0]
        assert row['reported_minus_unique']==0 and '终态稳定' in row['report_comparison']


def test_exhausted_stable_report_discrepancy_shows_exact_gap(tmp_path):
    from collector.storage import Store
    from collector.parser import normalize_post
    from collector.monitor import window_diagnostics
    from collector.worker import finish_task
    start,end='2026-11-03T00:00:00Z','2026-11-04T00:00:00Z'
    with Store(tmp_path/'discrepancy.sqlite3') as store:
        run=store.create_run({'study_start':start,'study_end':end})
        task=store.add_task(run,'kw','synthetic',start,end)
        records=[normalize_post({'uri':'at://did:plc:synthetic/app.bsky.feed.post/p%d'%index,
            'author':{'did':'did:plc:synthetic'},
            'record':{'text':'fixture','createdAt':'2026-11-03T12:00:00Z'}},start,end) for index in range(90)]
        store.record_page(task,records[:45],'opaque-next',100,'page1')
        store.record_page(task,records[45:],None,100,'page2')
        finish_task(store,task)
        before=store.task(task)
        assert before['state']=='incomplete' and before['reason']=='reported_count_discrepancy'
        row=window_diagnostics(store.conn,run)[0]
        assert row['unique_uris']==90 and row['hits_last']==100
        assert row['reported_minus_unique']==10 and row['cursor_exhausted']
        assert '覆盖不足' in row['report_comparison'] and '尚在分页' not in row['report_comparison']
        assert store.task(task)==before
        store.set_state(task,'partitioned','replaced_by_children')
        replaced=window_diagnostics(store.conn,run)[0]
        assert replaced['reported_minus_unique'] is None
        assert '父窗已替换' in replaced['report_comparison']


def legacy_web_project(web, extra_tasks=0):
    import hashlib
    from collector.storage import Store
    from collector.scheduler import initialize_run
    from collector.parser import normalize_post
    app,client,headers,root=web
    project=client.post('/api/projects',json={'name':'合成历史复核','config':{'start_date':'2026-11-03','end_date':'2026-11-03'}},headers=headers).json
    db=root/'projects'/'web'/project['id']/'research.sqlite3'
    with Store(db) as store:
        run=initialize_run(store,project['config'])
        task=store.conn.execute('SELECT MIN(task_id) FROM tasks').fetchone()[0]
        post=normalize_post({'uri':'at://did:plc:fixture/app.bsky.feed.post/review','author':{'did':'did:plc:fixture'},'record':{'text':'合成旧记录','createdAt':'2026-11-03T12:00:00Z'}},'2026-11-03T05:00:00Z','2026-11-04T05:00:00Z')
        store.record_page(task,[post],'saved-sensitive-cursor',4318,hashlib.sha256(post['post_uri'].encode()).hexdigest(),anomaly='nonmonotonic_declared_time')
        store.set_state(task,'incomplete','nonmonotonic_declared_time')
        with store.conn:
            store.conn.execute("UPDATE runs SET state='coverage_requires_review',search_requests=1 WHERE run_id=?",(run,))
            store.conn.execute('UPDATE request_metrics SET logical_search_calls=1,probe_search_calls=1 WHERE run_id=?',(run,))
        for index in range(extra_tasks):
            store.add_task(run,'extra%d'%index,'extra%d'%index,'2026-11-03T05:00:00Z','2026-11-04T05:00:00Z')
        # Recreate the pre-upgrade schema4 shape. GET must not migrate it.
        with store.conn:
            for table in ('page_records','page_captures','page_warnings'):
                store.conn.execute('DROP TABLE '+table)
            store.conn.execute('PRAGMA user_version=4')
    return project,run,task,db


def test_legacy_schema4_status_and_review_are_separate_local_actions(web):
    import sqlite3
    app,client,headers,root=web
    project,run,task,db=legacy_web_project(web,extra_tasks=101)
    url='/api/projects/'+project['id']
    response=client.get(url+'/status',headers=headers)
    assert response.status_code==200, response.json
    data=response.json
    assert len(data['windows'])==100 and all(x['task_id']!=task for x in data['windows'])
    assert any(x['task_id']==task and x['run_id']==run and x['review']['eligible'] for x in data['recovery_tasks'])
    assert data['quality']['pages_warning_unknown']==1
    assert 'saved-sensitive-cursor' not in response.text
    review_url=url+'/tasks/%s/review'%task
    assert client.post(review_url,json={'run_id':run,'confirmed':False},headers=headers).status_code==400
    with sqlite3.connect(db) as conn:
        assert conn.execute('PRAGMA user_version').fetchone()[0]==4
        assert not conn.execute("SELECT name FROM sqlite_master WHERE name='page_records'").fetchone()
    result=client.post(review_url,json={'run_id':run,'confirmed':True},headers=headers)
    assert result.status_code==200 and result.json['approved']
    assert app.extensions['collector_state']['thread'] is None
    with sqlite3.connect(db) as conn:
        assert conn.execute("SELECT state FROM runs WHERE run_id=?",(run,)).fetchone()[0]=='paused_manual'
        assert conn.execute('SELECT anomaly FROM page_audit').fetchone()[0]=='nonmonotonic_declared_time'
        assert conn.execute('SELECT COUNT(*) FROM run_events').fetchone()[0]==1
    assert client.post(url+'/start',json={'run_id':run},headers=headers).status_code==400


def test_legacy_review_reports_tampered_cursor_blocker(web):
    import sqlite3
    app,client,headers,root=web
    project,run,task,db=legacy_web_project(web)
    with sqlite3.connect(db) as conn:
        conn.execute("UPDATE tasks SET cursor='tampered' WHERE task_id=?",(task,))
    response=client.get('/api/projects/'+project['id']+'/status',headers=headers)
    review=response.json['recovery_tasks'][0]['review']
    assert not review['eligible'] and 'saved_cursor_hash_mismatch' in review['blockers']
    assert client.post('/api/projects/'+project['id']+'/tasks/%s/review'%task,json={'run_id':run,'confirmed':True},headers=headers).status_code==400
    assert app.extensions['collector_state']['thread'] is None


def test_warning_scan_zero_version_is_unknown_and_new_warning_visible(tmp_path):
    from collector.storage import Store
    from collector.monitor import quality_summary
    with Store(tmp_path/'warnings.sqlite3') as store:
        run=store.create_run({})
        task=store.add_task(run,'warning','fixture','2026-11-03T00:00:00Z','2026-11-04T00:00:00Z')
        store.record_page(task,[],None,0,'fixture',raw_posts=[])
        result=quality_summary(store.conn,run)
        assert result['pages_warning_unknown']==1 and result['pages_warning_scanned']==0
        with store.conn:
            store.conn.execute('UPDATE page_captures SET warning_scan_version=1')
            store.conn.execute("INSERT INTO page_warnings(page_id,kind,count,created_at,details_json) VALUES(1,'nonmonotonic_declared_time',1,'2026-12-02','{}')")
        result=quality_summary(store.conn,run)
        assert result['pages_warning_unknown']==0
        assert result['warnings'][0]['count']==1 and '非致命' in result['warnings'][0]['explanation']


def test_non_legacy_exception_monitor_does_not_rescan_fingerprints(tmp_path, monkeypatch):
    from collector.storage import Store
    from collector.monitor import recovery_candidates
    import collector.recovery
    def forbidden(*args,**kwargs):
        raise AssertionError('non-legacy windows must not recompute full-page evidence on polling')
    monkeypatch.setattr(collector.recovery,'inspect_task',forbidden)
    with Store(tmp_path/'nonlegacy.sqlite3') as store:
        run=store.create_run({})
        task=store.add_task(run,'bad','fixture','2026-11-03T00:00:00Z','2026-11-04T00:00:00Z')
        store.set_state(task,'incomplete','repeated_cursor')
        item=recovery_candidates(store.conn,run,{})[0]
        assert not item['review']['eligible'] and '重复游标' in item['explanation']
