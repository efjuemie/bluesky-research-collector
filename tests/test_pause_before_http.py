from types import SimpleNamespace
from threading import Event
import json

import httpx

from collector.api import BlueskyAPI, CollectorError, NetworkGate
from collector.scheduler import initialize_run, run_collection
from collector.storage import (Store, active_transient_tail_reviews,
                               transient_tail_review_was_released)
from collector.worker import TRANSIENT_TAIL_ATTEMPTS, transient_tail_page_eligible


SEARCH_URL='https://api.bsky.app/xrpc/app.bsky.feed.searchPosts'


def _post(index):
    return {'uri':'at://did:plc:fixture/app.bsky.feed.post/p%s'%index,'cid':'cid%s'%index,
            'author':{'did':'did:plc:fixture'},
            'record':{'text':'offline fixture','createdAt':'2026-11-04T12:00:00Z'},
            'indexedAt':'2026-11-04T12:01:00Z'}


def test_real_gate_interval_pause_can_repeat_without_consuming_http_slots(tmp_path):
    path=tmp_path/'config'/'access.local.json'
    monotonic=[0.0]
    stop=[False]
    pauses=[2]

    def sleep(seconds):
        monotonic[0]+=seconds
        if pauses[0]:
            pauses[0]-=1
            stop[0]=True

    gate=NetworkGate(path,interval=1,clock=lambda:monotonic[0],wall=lambda:1_800_000_000,
                     sleep=sleep,should_stop=lambda:stop[0])
    request=httpx.Request('GET',SEARCH_URL)
    gate.before(request)
    assert (gate.counters['http'],gate.search_http_attempt_count)==(1,1)

    for _ in range(2):
        stop[0]=False
        try:
            gate.before(request)
        except CollectorError as exc:
            assert exc.kind=='paused_by_user'
        else:
            raise AssertionError('the controlled interval pause should stop before HTTP')
        assert gate.last==0
        assert (gate.counters['http'],gate.search_http_attempt_count)==(1,1)

    stop[0]=False
    gate.before(request)
    assert gate.last==1
    assert (gate.counters['http'],gate.search_http_attempt_count)==(2,2)


def _offline_api(private, monotonic, stop, responses, pause_during_interval=False):
    api=BlueskyAPI(private,{'proxy_mode':'direct','request_interval_seconds':1})
    pause=[pause_during_interval]

    def sleep(seconds):
        monotonic[0]+=seconds
        if pause[0]:
            pause[0]=False
            stop.set()

    api.guard=NetworkGate(private/'access.local.json',interval=1,
                          clock=lambda:monotonic[0],wall=lambda:1_800_000_000,
                          sleep=sleep,should_stop=stop.is_set)
    calls=[]

    def search_posts(params):
        calls.append(dict(params))
        api.guard.before(httpx.Request('GET',SEARCH_URL))
        response=responses.pop(0)
        return SimpleNamespace(model_dump=lambda by_alias:response)

    api.client=SimpleNamespace(app=SimpleNamespace(bsky=SimpleNamespace(
        feed=SimpleNamespace(search_posts=search_posts))))
    return api,calls


def test_run_collection_resumes_same_page_after_gate_pause_and_releases_last_budget(tmp_path):
    private=tmp_path/'config'
    private.mkdir(mode=0o700)
    path=tmp_path/'project'/'research.sqlite3'
    stop=Event()
    monotonic=[0.0]
    with Store(path) as store:
        run=initialize_run(store,{'start_date':'2026-11-04','end_date':'2026-11-04',
                                  'keywords':['fixture'],'max_search_requests':2,
                                  'max_runtime_minutes':30})
        policy=json.loads(store.conn.execute('SELECT policy_json FROM run_control WHERE run_id=?',(run,)).fetchone()[0])
        policy['max_search_attempts']=1
        with store.conn:
            store.conn.execute('UPDATE run_control SET policy_json=? WHERE run_id=?',(json.dumps(policy),run))
        task=store.conn.execute('SELECT task_id FROM tasks WHERE run_id=?',(run,)).fetchone()[0]
        first,first_calls=_offline_api(private,monotonic,stop,
            [{'posts':[_post(1)],'cursor':'saved-page-1','hitsTotal':2},
             {'posts':[_post(2)],'hitsTotal':2}],pause_during_interval=True)

        paused=run_collection(store,first,run,should_stop=stop.is_set)
        assert paused['state']=='paused_manual'
        assert store.task(task)['state']=='partial'
        assert store.task(task)['reason']=='paused_by_user'
        assert first_calls and len(first_calls)==2
        assert first.guard.counters['http']==1
        assert store.conn.execute('SELECT COUNT(*) FROM errors WHERE run_id=?',(run,)).fetchone()[0]==0
        assert store.conn.execute('SELECT search_requests FROM runs WHERE run_id=?',(run,)).fetchone()[0]==1
        metrics=store.conn.execute('SELECT logical_search_calls,probe_search_calls,pagination_search_calls FROM request_metrics WHERE run_id=?',(run,)).fetchone()
        assert tuple(metrics)==(1,1,0)
        paused_attempt=store.conn.execute('''SELECT attempt_number,outcome,error_kind,disposition,
            http_attempt_count,response_bytes,retry_count FROM request_attempts
            WHERE task_id=? AND page_number=2''',(task,)).fetchone()
        assert tuple(paused_attempt)==(1,'paused','paused_by_user','paused_by_user',0,0,0)

        stop.clear()
        resumed_monotonic=[0.0]
        second,second_calls=_offline_api(private,resumed_monotonic,stop,
            [{'posts':[_post(2)],'hitsTotal':2}])
        result=run_collection(store,second,run,should_stop=stop.is_set)

        assert result['state']=='completed_reported'
        assert len(second_calls)==1 and second.guard.counters['http']==1
        assert second_calls[0]['cursor']=='saved-page-1'
        assert store.task(task)['page_count']==2
        page_attempts=store.conn.execute('''SELECT attempt_number,outcome,retry_count FROM request_attempts
            WHERE task_id=? AND page_number=2 ORDER BY attempt_number''',(task,)).fetchall()
        assert [tuple(row) for row in page_attempts]==[
            (1,'paused',0),(2,'committed',0)]
        assert store.conn.execute('SELECT search_requests FROM runs WHERE run_id=?',(run,)).fetchone()[0]==2
        metrics=store.conn.execute('SELECT logical_search_calls,probe_search_calls,pagination_search_calls FROM request_metrics WHERE run_id=?',(run,)).fetchone()
        assert tuple(metrics)==(2,1,1)


def test_unsent_transient_tail_reservation_stays_audited_but_does_not_spend_review(tmp_path):
    private=tmp_path/'config'
    private.mkdir(mode=0o700)
    stop=Event()
    monotonic=[0.0]
    with Store(tmp_path/'project'/'research.sqlite3') as store:
        run=initialize_run(store,{'start_date':'2026-11-04','end_date':'2026-11-04',
                                  'keywords':['fixture'],'max_search_requests':10,
                                  'max_runtime_minutes':30})
        task=store.conn.execute('SELECT task_id FROM tasks WHERE run_id=?',(run,)).fetchone()[0]
        for index in range(TRANSIENT_TAIL_ATTEMPTS):
            attempt='transient-%s'%index
            store.begin_attempt(task,attempt)
            store.update_attempt(attempt,'retry_wait' if index<2 else 'failed',
                error_kind='timeout',exception_class='TimeoutError',http_attempt_count=1,
                response_bytes=0,disposition='retry_scheduled' if index<2 else 'window_deferred')
        store.set_state(task,'window_deferred','timeout')
        with store.conn:
            store.conn.execute("UPDATE runs SET state='finished_with_unresolved_windows',reason='consecutive_local_window_failures' WHERE run_id=?",(run,))
            store.conn.execute('INSERT INTO run_events(run_id,kind,created_at,details_json) VALUES(?,?,?,?)',
                (run,'circuit_breaker_resumed','2026-11-04T06:00:00Z',json.dumps({
                    'authorization':'explicit','previous_state':'finished_with_unresolved_windows'})))
        fixture=store.task(task)
        assert transient_tail_page_eligible(store.conn,fixture)

        first,first_calls=_offline_api(private,monotonic,stop,[{'posts':[],'hitsTotal':0}],
                                       pause_during_interval=True)
        first.guard.last=0
        paused=run_collection(store,first,run,should_stop=stop.is_set)
        assert paused['state']=='paused_manual'
        assert store.task(task)['state']=='partial'
        assert store.task(task)['reason']=='paused_by_user'
        assert len(first_calls)==1 and first.guard.counters['http']==0
        assert store.conn.execute('SELECT search_requests FROM runs WHERE run_id=?',(run,)).fetchone()[0]==3
        assert store.conn.execute("SELECT COUNT(*) FROM run_events WHERE run_id=? AND kind='transient_tail_review_started'",(run,)).fetchone()[0]==1
        assert store.conn.execute("SELECT COUNT(*) FROM run_events WHERE run_id=? AND kind='transient_tail_review_released'",(run,)).fetchone()[0]==1
        assert active_transient_tail_reviews(store.conn,run)==[]
        assert transient_tail_review_was_released(store.conn,run,task,0,1,None)
        assert transient_tail_page_eligible(store.conn,store.task(task))

        stop.clear()
        second,second_calls=_offline_api(private,[0.0],stop,[{'posts':[],'hitsTotal':0}])
        resumed=run_collection(store,second,run,should_stop=stop.is_set)
        assert resumed['state']=='completed_reported'
        assert len(second_calls)==1 and second.guard.counters['http']==1
        assert store.task(task)['page_count']==1
        assert len(active_transient_tail_reviews(store.conn,run))==1
        starts=store.conn.execute("SELECT COUNT(*) FROM run_events WHERE run_id=? AND kind='transient_tail_review_started'",(run,)).fetchone()[0]
        assert starts==2
        assert store.conn.execute("SELECT COUNT(*) FROM run_events WHERE run_id=? AND kind='window_deferred'",(run,)).fetchone()[0]==0
