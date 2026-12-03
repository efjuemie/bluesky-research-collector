import json

from collector.api import CollectorError, NetworkGate
from collector.scheduler import initialize_run, run_collection, snapshot
from collector.storage import Store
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


def test_successful_probe_windows_reset_consecutive_failure_streak(tmp_path):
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
        assert result['reason']=='其余计划已处理；未完成窗口保留待复核'
        assert calls==['bad-1','bad-1','good-1','bad-2','bad-2','good-2','bad-3','bad-3','good-3']
        assert [states[q] for q in keywords]==['window_deferred','empty_reported']*3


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
