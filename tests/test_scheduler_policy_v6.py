import hashlib
import json

from collector.api import CollectorError, NetworkGate
from collector.parser import normalize_post
from collector.recovery import prepare_run_recovery
from collector.scheduler import initialize_run, run_collection, snapshot
from collector.storage import Store, cursor_hash
from collector.worker import DEFAULT_RUN_POLICY


START = '2026-11-04T05:00:00Z'
END = '2026-11-05T05:00:00Z'


def response(params):
    return {'posts': [], 'hitsTotal': 0}


def set_auto_wait(store, run_id, enabled=True):
    policy = dict(DEFAULT_RUN_POLICY, automatic_temporary_wait_recovery=enabled)
    with store.conn:
        store.conn.execute('UPDATE run_control SET policy_json=? WHERE run_id=?',
                           (json.dumps(policy, sort_keys=True), run_id))


def test_policy_is_versioned_and_auto_wait_defaults_off(tmp_path):
    with Store(tmp_path/'policy.sqlite') as store:
        run = initialize_run(store, {'start_date':'2026-11-04','end_date':'2026-11-04','keywords':['fixture']})
        saved = json.loads(store.conn.execute('SELECT policy_json FROM run_control WHERE run_id=?',(run,)).fetchone()[0])
        assert saved == DEFAULT_RUN_POLICY
        assert saved['schema']==2 and saved['automatic_temporary_wait_recovery'] is False
        snapshot_value=snapshot(store,run)
        assert snapshot_value['run_policy']==DEFAULT_RUN_POLICY
        assert 'cursor' not in snapshot_value['current_task'] if snapshot_value['current_task'] else True


def test_three_consecutive_structural_windows_trip_circuit(tmp_path):
    keywords=['bad-%d'%i for i in range(4)]
    with Store(tmp_path/'structure.sqlite') as store:
        run=initialize_run(store,{'start_date':'2026-11-04','end_date':'2026-11-04','keywords':keywords})
        calls=[]
        diagnostic={'stage':'search','safe_error_kind':'malformed_response','http_status':200,
                    'request_category':'search','request_path':'/xrpc/app.bsky.feed.searchPosts'}
        class API:
            def search(self,params):
                calls.append(params['q'])
                raise CollectorError('malformed_response',diagnostic)
        result=run_collection(store,API(),run)
        states={row['q']:row['state'] for row in store.conn.execute('SELECT q,state FROM tasks WHERE run_id=?',(run,))}
        assert result['state']=='finished_with_unresolved_windows'
        assert result['reason']=='consecutive_structure_failures'
        assert calls==['bad-0','bad-0','bad-1','bad-1','bad-2','bad-2']
        assert [states[q] for q in keywords]==['window_deferred']*3+['pending']


def test_five_local_failed_windows_trip_circuit(tmp_path):
    keywords=['bad-%d'%i for i in range(6)]
    with Store(tmp_path/'local.sqlite') as store:
        run=initialize_run(store,{'start_date':'2026-11-04','end_date':'2026-11-04','keywords':keywords})
        calls=[]
        class API:
            def search(self,params):
                calls.append(params['q'])
                raise CollectorError('invalid_cursor')
        result=run_collection(store,API(),run)
        states={row['q']:row['state'] for row in store.conn.execute('SELECT q,state FROM tasks WHERE run_id=?',(run,))}
        assert result['state']=='finished_with_unresolved_windows'
        assert result['reason']=='consecutive_local_window_failures'
        assert calls==keywords[:5]
        assert [states[q] for q in keywords]==['window_deferred']*5+['pending']


def test_successful_probe_windows_reset_streak_before_tail_review(tmp_path):
    keywords=['bad-1','good-1','bad-2','good-2','bad-3','good-3']
    diagnostic={'stage':'search','safe_error_kind':'malformed_response','http_status':200,
                'request_category':'search','request_path':'/xrpc/app.bsky.feed.searchPosts'}
    with Store(tmp_path/'reset.sqlite') as store:
        run=initialize_run(store,{'start_date':'2026-11-04','end_date':'2026-11-04','keywords':keywords})
        calls=[]
        class API:
            def search(self,params):
                q=params['q'];calls.append(q)
                if q.startswith('bad-'):
                    raise CollectorError('malformed_response',diagnostic)
                return response(params)
        result=run_collection(store,API(),run)
        states={row['q']:row['state'] for row in store.conn.execute('SELECT q,state FROM tasks WHERE run_id=?',(run,))}
        assert result['state']=='finished_with_unresolved_windows'
        assert result['reason']=='consecutive_structure_failures'
        assert calls[:9]==['bad-1','bad-1','good-1','bad-2','bad-2','good-2','bad-3','bad-3','good-3']
        assert calls[9:]==['bad-1','bad-2','bad-3']
        assert [states[q] for q in keywords]==['window_deferred','empty_reported']*3
        assert store.conn.execute("SELECT COUNT(*) FROM run_events WHERE run_id=? AND kind='deferred_tail_review_started'",(run,)).fetchone()[0]==3
        assert [row[0] for row in store.conn.execute("SELECT MAX(attempt_number) FROM request_attempts WHERE task_id IN (SELECT task_id FROM tasks WHERE run_id=? AND q LIKE 'bad-%') GROUP BY task_id ORDER BY task_id",(run,))]==[3,3,3]


def test_single_structure_window_gets_one_bounded_tail_retry_then_stays_deferred(tmp_path):
    with Store(tmp_path/'tail.sqlite') as store:
        run=initialize_run(store,{'start_date':'2026-11-04','end_date':'2026-11-04','keywords':['local-bad']})
        calls=[]
        diagnostic={'stage':'search','safe_error_kind':'malformed_response','http_status':200,
                    'request_category':'search','request_path':'/xrpc/app.bsky.feed.searchPosts'}
        class API:
            def search(self,params):
                calls.append(params['q'])
                raise CollectorError('malformed_response',diagnostic)
        result=run_collection(store,API(),run)
        task=store.conn.execute('SELECT task_id,state FROM tasks WHERE run_id=?',(run,)).fetchone()
        attempts=store.conn.execute('SELECT attempt_number,error_kind FROM request_attempts WHERE task_id=? ORDER BY attempt_number',(task['task_id'],)).fetchall()
        assert result['state']=='finished_with_unresolved_windows'
        assert task['state']=='window_deferred'
        assert calls==['local-bad','local-bad','local-bad']
        assert [(row['attempt_number'],row['error_kind']) for row in attempts]==[(1,'malformed_response'),(2,'malformed_response'),(3,'malformed_response')]
        assert store.conn.execute("SELECT COUNT(*) FROM run_events WHERE run_id=? AND kind='deferred_tail_review_started'",(run,)).fetchone()[0]==1


def test_exhausted_tail_review_does_not_count_old_failure_again(tmp_path):
    with Store(tmp_path/'tail-budget.sqlite') as store:
        run=initialize_run(store,{'start_date':'2026-11-04','end_date':'2026-11-04',
                                  'keywords':['bad-a','bad-b','exhausted']})
        tasks={row['q']:row['task_id'] for row in store.conn.execute('SELECT q,task_id FROM tasks WHERE run_id=?',(run,))}
        for query in ('bad-a','bad-b','exhausted'):
            store.set_state(tasks[query],'window_deferred','malformed_response')
        with store.conn:
            for query in ('bad-a','bad-b'):
                store.conn.execute("INSERT INTO run_events(run_id,kind,created_at,details_json) VALUES(?,?,?,?)",
                    (run,'window_deferred','2026-11-04T06:00:00Z',json.dumps({'task_id':tasks[query],'reason':'malformed_response','category':'structure'})))
                store.conn.execute("INSERT INTO run_events(run_id,kind,created_at,details_json) VALUES(?,?,?,?)",
                    (run,'deferred_tail_review_started','2026-11-04T06:01:00Z',json.dumps({'task_id':tasks[query]})))
            for number in range(1,4):
                attempt_id='old-attempt-%d'%number
                store.begin_attempt(tasks['exhausted'],attempt_id)
                store.update_attempt(attempt_id,'failed',error_kind='malformed_response',
                    disposition='window_deferred',http_status=200,response_bytes=32,
                    http_attempt_count=1,exception_class='ValidationError',content_type_class='json')
        class API:
            calls=0
            def search(self,params):
                self.calls+=1
                raise AssertionError('exhausted tail must not issue a new request')
        api=API()
        result=run_collection(store,api,run)
        assert result['state']=='finished_with_unresolved_windows'
        assert result['reason']=='其余计划已处理；未完成窗口保留待复核'
        assert api.calls==0
        assert store.conn.execute("SELECT COUNT(*) FROM request_attempts WHERE task_id=?",(tasks['exhausted'],)).fetchone()[0]==3
        assert store.conn.execute("SELECT COUNT(*) FROM run_events WHERE run_id=? AND kind='window_deferred'",(run,)).fetchone()[0]==2
        skipped=store.conn.execute("SELECT COUNT(*) FROM run_events WHERE run_id=? AND kind='deferred_tail_review_skipped_budget'",(run,)).fetchone()[0]
        assert skipped==1


class FakeClock:
    def __init__(self, stop_on_sleep=False):
        self.monotonic=0.0
        self.wall=1000.0
        self.stop_on_sleep=stop_on_sleep
        self.paused=False
    def clock(self):
        return self.monotonic
    def wall_time(self):
        return self.wall
    def sleep(self, seconds):
        self.monotonic+=seconds
        self.wall+=seconds
        if self.stop_on_sleep:
            self.paused=True


def run_rate_limited(tmp_path, paused=False):
    fake=FakeClock(stop_on_sleep=paused)
    with Store(tmp_path/'rate.sqlite') as store:
        run=initialize_run(store,{'start_date':'2026-11-04','end_date':'2026-11-04','keywords':['fixture']})
        set_auto_wait(store,run)
        gate=NetworkGate(tmp_path/'access.local.json',interval=0.001,clock=fake.clock,
                         wall=fake.wall_time,sleep=fake.sleep)
        deadline=fake.wall+1
        diagnostic={'stage':'search','safe_error_kind':'rate_limited_429','http_status':429,
                    'request_category':'search','request_path':'/xrpc/app.bsky.feed.searchPosts',
                    'wait_until_epoch':deadline,'retry_allowed':False}
        class API:
            guard=gate
            def __init__(self):self.calls=0
            def search(self,params):
                self.calls+=1
                if self.calls==1:
                    gate.last_status=429
                    gate.pause('rate_limited_429',until=deadline,record_temporary_wait=True)
                    raise CollectorError('rate_limited_429',diagnostic)
                gate.last_status=200
                return response(params)
        api=API()
        result=run_collection(store,api,run,should_stop=lambda:fake.paused,
                              clock=fake.clock,sleep=fake.sleep,wall=fake.wall_time)
        wait=store.conn.execute('SELECT status,outcome FROM access_waits WHERE run_id=?',(run,)).fetchone()
        return result,api.calls,tuple(wait),fake


def test_opted_in_429_wait_retries_same_run_after_wall_and_monotonic_deadlines(tmp_path):
    result,calls,wait,fake=run_rate_limited(tmp_path)
    assert result['state']=='completed_reported'
    assert calls==2
    assert wait==('finished','retry_pending')
    assert fake.monotonic>=1 and fake.wall>=1001
    assert result['metrics']['waiting_seconds']>=1


def test_pause_during_opted_in_429_wait_cancels_before_next_request(tmp_path):
    result,calls,wait,_=run_rate_limited(tmp_path,paused=True)
    assert result['state']=='paused_manual'
    assert calls==1
    assert wait==('cancelled','paused_manual')


def run_server_retry_wait(tmp_path, paused=False):
    fake=FakeClock(stop_on_sleep=paused)
    with Store(tmp_path/'server.sqlite') as store:
        run=initialize_run(store,{'start_date':'2026-11-04','end_date':'2026-11-04','keywords':['fixture']})
        set_auto_wait(store,run)
        gate=NetworkGate(tmp_path/'access.local.json',interval=0.001,clock=fake.clock,
                         wall=fake.wall_time,sleep=fake.sleep)
        deadline=fake.wall+1
        diagnostic={'stage':'search','safe_error_kind':'temporary_server','http_status':503,
                    'request_category':'search','request_path':'/xrpc/app.bsky.feed.searchPosts',
                    'wait_until_epoch':deadline,'retry_allowed':False}
        class API:
            guard=gate
            def __init__(self):self.calls=0
            def search(self,params):
                self.calls+=1
                if self.calls==1:
                    gate.last_status=503
                    gate.pause('server_retry_wait',until=deadline,record_temporary_wait=True)
                    raise CollectorError('temporary_server',diagnostic)
                gate.last_status=200
                return response(params)
        api=API()
        result=run_collection(store,api,run,should_stop=lambda:fake.paused,
                              clock=fake.clock,sleep=fake.sleep,wall=fake.wall_time)
        wait=store.conn.execute('SELECT status,outcome FROM access_waits WHERE run_id=?',(run,)).fetchone()
        return result,api.calls,tuple(wait),fake


def test_opted_in_503_wait_retries_same_run_after_deadline(tmp_path):
    result,calls,wait,fake=run_server_retry_wait(tmp_path)
    assert result['state']=='completed_reported'
    assert calls==2
    assert wait==('finished','retry_pending')
    assert fake.monotonic>=1 and fake.wall>=1001
    assert result['metrics']['waiting_seconds']>=1


def test_pause_during_opted_in_503_wait_cancels_before_next_request(tmp_path):
    result,calls,wait,_=run_server_retry_wait(tmp_path,paused=True)
    assert result['state']=='paused_manual'
    assert calls==1
    assert wait==('cancelled','paused_manual')


def test_recovery_permit_continues_after_same_page_429_wait_in_process(tmp_path):
    fake=FakeClock()
    with Store(tmp_path/'recovery-wait.sqlite') as store:
        run=initialize_run(store,{'start_date':'2026-11-04','end_date':'2026-11-04','keywords':['fixture'],
                                  'max_search_requests':50,'max_runtime_minutes':30})
        task=store.conn.execute('SELECT task_id FROM tasks WHERE run_id=?',(run,)).fetchone()[0]
        first={'uri':'at://did:plc:fixture/app.bsky.feed.post/p1','cid':'cid1',
               'author':{'did':'did:plc:fixture'},
               'record':{'text':'saved page','createdAt':'2026-11-04T07:00:00Z'},
               'indexedAt':'2026-11-04T07:01:00Z'}
        record=normalize_post(first,'2026-11-04T05:00:00Z','2026-11-05T05:00:00Z')
        saved_cursor='opaque-saved-cursor'
        fingerprint=hashlib.sha256(first['uri'].encode()).hexdigest()
        store.record_page(task,[record],saved_cursor,2,fingerprint,raw_posts=[first])
        failed_attempt=store.begin_attempt(task,'historical-unobserved-attempt')
        store.update_attempt(failed_attempt['attempt_id'],'failed',error_kind='malformed_or_unknown_response',
                             exception_class='ValueError',http_attempt_count=0,response_bytes=0)
        store.set_state(task,'failed','malformed_or_unknown_response')
        with store.conn:
            store.conn.execute("UPDATE runs SET state='failed',reason='malformed_or_unknown_response',search_requests=2 WHERE run_id=?",(run,))
            store.conn.execute('UPDATE request_metrics SET logical_search_calls=2,probe_search_calls=1,pagination_search_calls=1 WHERE run_id=?',(run,))
        store.record_error(run,task,'malformed_or_unknown_response',{
            'stage':'search','safe_error_kind':'malformed_or_unknown_response','http_status':None,
            'request_category':'search','request_host':'api.bsky.app',
            'request_path':'/xrpc/app.bsky.feed.searchPosts','exception_class':'ValueError',
            'response_bytes':0,'http_attempt_count':0},attempt_id=failed_attempt['attempt_id'])
        set_auto_wait(store,run)
        prepare_run_recovery(store,run,confirmed=True,access_status={})

        deadline=fake.wall+0.2
        diagnostic={'stage':'search','safe_error_kind':'rate_limited_429','http_status':429,
                    'request_category':'search','request_path':'/xrpc/app.bsky.feed.searchPosts',
                    'wait_until_epoch':deadline,'retry_allowed':False}
        class Gate:
            def __init__(self):
                self.state={}
                self.counters={'http':0,'login':0,'refresh':0,'search':0,'other':0,'failed':0}
            def status(self): return dict(self.state)
            def recover_temporary_wait(self,store,wait_id,authorized,**kwargs):
                wait=store.conn.execute('SELECT deadline_utc,status FROM access_waits WHERE wait_id=?',(wait_id,)).fetchone()
                if not authorized or wait['status']!='waiting' or fake.wall<wait['deadline_utc']:
                    return False
                store.finish_access_wait(wait_id,'finished','retry_pending')
                self.state={}
                return True
        class API:
            def __init__(self): self.guard=Gate(); self.calls=[]
            def search(self,params):
                self.calls.append(dict(params))
                if len(self.calls)==1:
                    self.guard.state={'reason':'rate_limited_429','until':deadline}
                    raise CollectorError('rate_limited_429',diagnostic)
                self.guard.state={}
                second={'uri':'at://did:plc:fixture/app.bsky.feed.post/p2','cid':'cid2',
                        'author':{'did':'did:plc:fixture'},
                        'record':{'text':'retried page','createdAt':'2026-11-04T06:00:00Z'},
                        'indexedAt':'2026-11-04T06:01:00Z'}
                return {'posts':[second],'hitsTotal':2}
        api=API()
        result=run_collection(store,api,run,clock=fake.clock,sleep=fake.sleep,wall=fake.wall_time)
        attempts=store.conn.execute('SELECT page_number,attempt_number,cursor_hash FROM request_attempts WHERE task_id=? AND page_number=2 ORDER BY attempt_number',(task,)).fetchall()
        wait=store.conn.execute('SELECT status,outcome,attempt_id FROM access_waits WHERE run_id=?',(run,)).fetchone()
        assert result['state']=='completed_reported'
        assert len(api.calls)==2 and all(call['cursor']==saved_cursor for call in api.calls)
        assert [tuple(row) for row in attempts]==[(2,1,cursor_hash(saved_cursor)),(2,2,cursor_hash(saved_cursor)),(2,3,cursor_hash(saved_cursor))]
        assert (wait['status'],wait['outcome'])==('finished','retry_pending')
        consumed=json.loads(store.conn.execute("SELECT details_json FROM run_events WHERE run_id=? AND kind='same_run_recovery_attempt_started'",(run,)).fetchone()[0])
        assert consumed['attempt_id']==wait['attempt_id']
