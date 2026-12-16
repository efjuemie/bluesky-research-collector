import hashlib
import json
from collections import Counter
from datetime import datetime
from uuid import uuid4

import pytest

from collector.parser import normalize_post
from collector.recovery import (_run_recovery_evidence_digest,approved_run_recovery,inspect_run_recovery,
                                prepare_run_recovery,release_recovery_attempt)
from collector.scheduler import initialize_run,run_collection
from collector.storage import Store,cursor_hash
from collector.worker import collect_task


START='2026-11-04T04:00:00Z'
END='2026-11-04T05:00:00Z'
ERROR_DIAGNOSTIC={'stage':'search','safe_error_kind':'malformed_or_unknown_response','http_status':None,
                  'request_category':'search','request_host':'api.bsky.app',
                  'request_path':'/xrpc/app.bsky.feed.searchPosts','exception_class':'ValueError',
                  'response_bytes':0,'http_attempt_count':0}


def _post(index):
    return {'uri':'at://did:plc:fixture/app.bsky.feed.post/p%s'%index,'cid':'cid%s'%index,
            'author':{'did':'did:plc:fixture'},
            'record':{'text':'synthetic fixture','createdAt':'2026-11-04T04:30:00Z'},
            'indexedAt':'2026-11-04T04:31:00Z'}


def _record_unobserved_value_error(store,task):
    attempt_id=uuid4().hex
    store.begin_attempt(task,attempt_id)
    store.update_attempt(attempt_id,'failed',error_kind='malformed_or_unknown_response',
                         disposition='global_pause',exception_class='ValueError',
                         response_bytes=0,http_attempt_count=0)
    return attempt_id


def make_recoverable_run(store,pages=20,cursor=True,hits_total=21,extra_keywords=(),source='unknown_zero'):
    run=initialize_run(store,{'start_date':'2026-11-04','end_date':'2026-11-04','keywords':['fixture',*extra_keywords],
                              'max_search_requests':100,'max_runtime_minutes':30})
    task=store.conn.execute("SELECT task_id FROM tasks WHERE run_id=? AND q='fixture'",(run,)).fetchone()[0]
    saved_cursor=None
    for page_number in range(1,pages+1):
        raw=[_post(page_number)]
        record=normalize_post(raw[0],START,END)
        next_cursor='opaque-cursor-%s'%page_number if cursor or page_number<pages else None
        fingerprint=hashlib.sha256(raw[0]['uri'].encode()).hexdigest()
        store.record_page(task,[record],next_cursor,hits_total,fingerprint,raw_posts=raw)
        saved_cursor=next_cursor
    if cursor and saved_cursor is None:
        raise AssertionError('test fixture must have a saved cursor')
    if source=='unknown_zero':
        attempt_id=_record_unobserved_value_error(store,task)
        error_kind='malformed_or_unknown_response'
        diagnostic=ERROR_DIAGNOSTIC
    elif source=='legacy_http200':
        attempt_id=None
        error_kind='malformed_or_unknown_response'
        diagnostic={'stage':'search','safe_error_kind':'malformed_or_unknown_response','http_status':200,
                    'request_category':'search','request_host':'api.bsky.app',
                    'request_path':'/xrpc/app.bsky.feed.searchPosts'}
    else:
        raise ValueError('unknown recovery source fixture')
    store.set_state(task,'failed','malformed_or_unknown_response')
    with store.conn:
        store.conn.execute("UPDATE runs SET state='failed',reason='malformed_or_unknown_response',search_requests=? WHERE run_id=?",(pages+1,run))
        store.conn.execute('UPDATE request_metrics SET logical_search_calls=?,probe_search_calls=1,pagination_search_calls=? WHERE run_id=?',
                           (pages+1,pages,run))
    store.record_error(run,task,error_kind,diagnostic,attempt_id=attempt_id)
    return run,task,saved_cursor


def make_stream_consumed_run(store,pages=11):
    run=initialize_run(store,{'start_date':'2026-11-04','end_date':'2026-11-04','keywords':['fixture'],
                              'max_search_requests':100,'max_runtime_minutes':30})
    task=store.conn.execute("SELECT task_id FROM tasks WHERE run_id=? AND q='fixture'",(run,)).fetchone()[0]
    saved_cursor=None
    for page_number in range(1,pages+1):
        raw=[_post(page_number)]
        record=normalize_post(raw[0],START,END)
        saved_cursor='opaque-cursor-%s'%page_number
        store.record_page(task,[record],saved_cursor,21,hashlib.sha256(raw[0]['uri'].encode()).hexdigest(),raw_posts=raw)
    attempt_id=uuid4().hex
    store.begin_attempt(task,attempt_id)
    store.update_attempt(attempt_id,'failed',error_kind='local_lock',exception_class='StreamConsumed',
                         http_status=200,http_attempt_count=1,response_bytes=0,disposition='window_deferred')
    store.set_state(task,'failed','local_lock')
    with store.conn:
        store.conn.execute("UPDATE runs SET state='failed',reason='local_lock',search_requests=? WHERE run_id=?",(pages+1,run))
        store.conn.execute('UPDATE request_metrics SET logical_search_calls=?,probe_search_calls=1,pagination_search_calls=?,http_calls=1 WHERE run_id=?',
                           (pages+1,pages,run))
    diagnostic={'stage':'search','safe_error_kind':'local_lock','http_status':200,
                'request_category':'search','request_host':'api.bsky.app',
                'request_path':'/xrpc/app.bsky.feed.searchPosts','exception_class':'StreamConsumed',
                'phase':'http_response','response_bytes':0,'http_attempt_count':1,
                'search_http_attempt_count':1,'refresh_http_attempt_count':0,'login_http_attempt_count':0}
    store.record_error(run,task,'local_lock',diagnostic,attempt_id=attempt_id)
    return run,task,saved_cursor


def make_historical_pause_run(store,pages=6,extra_keywords=()):
    run=initialize_run(store,{'start_date':'2026-11-04','end_date':'2026-11-04','keywords':['fixture',*extra_keywords],
                              'max_search_requests':100,'max_runtime_minutes':30})
    task=store.conn.execute("SELECT task_id FROM tasks WHERE run_id=? AND q='fixture'",(run,)).fetchone()[0]
    saved_cursor=None
    for page_number in range(1,pages+1):
        raw=[_post(page_number)]
        record=normalize_post(raw[0],START,END)
        saved_cursor='opaque-cursor-%s'%page_number
        store.record_page(task,[record],saved_cursor,21,
                          hashlib.sha256(raw[0]['uri'].encode()).hexdigest(),raw_posts=raw)
    attempt_id=uuid4().hex
    store.begin_attempt(task,attempt_id)
    store.update_attempt(attempt_id,'failed',error_kind='paused_by_user',
                         exception_class='CollectorError',http_attempt_count=0,
                         response_bytes=0,disposition='window_deferred')
    diagnostic={'stage':'search','safe_error_kind':'malformed_or_unknown_response','http_status':None,
                'request_category':None,'request_host':None,'request_path':None,
                'exception_class':'CollectorError','exception_chain':['CollectorError'],
                'phase':'http_before','response_bytes':0,'http_attempt_count':0,
                'search_http_attempt_count':0,
                'frames':[{'module':'collector.api','function':'before','line':328}]}
    store.set_state(task,'failed','recovery_approval_required')
    with store.conn:
        store.conn.execute("UPDATE runs SET state='failed',reason='recovery_approval_required',search_requests=? WHERE run_id=?",
                           (pages+1,run))
        store.conn.execute('UPDATE request_metrics SET logical_search_calls=?,probe_search_calls=1,pagination_search_calls=? WHERE run_id=?',
                           (pages+1,pages,run))
    store.record_error(run,task,'malformed_or_unknown_response',diagnostic,attempt_id=attempt_id)
    return run,task,saved_cursor,attempt_id


class ResumeAPI:
    def __init__(self,response):
        self.response=response
        self.calls=[]

    def search(self,params):
        self.calls.append(dict(params))
        return self.response


@pytest.fixture
def store(tmp_path):
    with Store(tmp_path/'resume.sqlite') as value:
        yield value


@pytest.mark.parametrize('saved_pages',[14,20])
@pytest.mark.parametrize('source',['unknown_zero','legacy_http200'])
def test_local_preflight_authorizes_the_next_page_and_reuses_saved_cursor(store,saved_pages,source):
    run,task,saved_cursor=make_recoverable_run(store,pages=saved_pages,source=source)
    report=inspect_run_recovery(store,run,access_status={})
    assert report['eligible']
    assert report['target']['task_id']==task
    assert (report['target']['page_count'],report['target']['next_page_number'])==(saved_pages,saved_pages+1)
    assert report['target']['expected_action']=='continue_saved_cursor'
    latest=store.conn.execute('SELECT attempt_id FROM errors WHERE run_id=? AND task_id=? ORDER BY error_id DESC LIMIT 1',(run,task)).fetchone()[0]
    assert report['target']['source_attempt_id']==latest
    assert report['target']['source_type']==('unknown_zero_value_error' if source=='unknown_zero' else 'legacy_http200')
    assert report['target']['source_error_id']==store.conn.execute('SELECT MAX(error_id) FROM errors WHERE run_id=? AND task_id=?',(run,task)).fetchone()[0]
    assert report['target']['chain_generation']==0
    assert saved_cursor not in json.dumps(report)
    assert approved_run_recovery(store,run) is None

    approved=prepare_run_recovery(store,run,confirmed=True,access_status={})
    assert approved['approved']
    assert store.task(task)['reason']=='resumed_after_recovery_preflight'
    assert approved_run_recovery(store,run)==task

    api=ResumeAPI({'posts':[_post(saved_pages+1)],'hitsTotal':21})
    result=run_collection(store,api,run)
    assert result['state']=='completed_with_quality_warnings'
    assert len(api.calls)==1
    planned_task=store.task(task)
    assert (api.calls[0]['q'],api.calls[0]['since'],api.calls[0]['until'])==(planned_task['q'],planned_task['since'],planned_task['until'])
    assert api.calls[0]['cursor']==saved_cursor
    page=store.conn.execute('SELECT page_number,attempt_id,input_cursor_hash,chain_generation FROM page_audit WHERE task_id=? ORDER BY page_number DESC LIMIT 1',(task,)).fetchone()
    assert page['page_number']==saved_pages+1 and page['attempt_id']
    assert page['input_cursor_hash']==cursor_hash(saved_cursor) and page['chain_generation']==0
    retry=store.conn.execute('SELECT page_number,chain_generation,cursor_hash FROM request_attempts WHERE attempt_id=?',(page['attempt_id'],)).fetchone()
    assert tuple(retry)==(saved_pages+1,0,cursor_hash(saved_cursor))
    assert store.conn.execute('SELECT committed_page_id FROM request_attempts WHERE attempt_id=?',(page['attempt_id'],)).fetchone()[0] is not None
    consumed=store.conn.execute("SELECT details_json FROM run_events WHERE run_id=? AND kind='same_run_recovery_attempt_started'",(run,)).fetchone()
    assert consumed and json.loads(consumed[0])['attempt_id']==page['attempt_id']
    resolved=store.conn.execute("SELECT details_json FROM run_events WHERE run_id=? AND kind='same_run_recovery_error_resolved'",(run,)).fetchone()
    assert resolved and json.loads(resolved[0])['error_id']==report['target']['source_error_id']
    assert approved_run_recovery(store,run) is None


def test_consumed_recovery_permit_blocks_scheduler_restart_before_http(store):
    run,task,_=make_recoverable_run(store,pages=4)
    prepare_run_recovery(store,run,confirmed=True,access_status={})
    store.begin_attempt(task,uuid4().hex)
    calls=[]
    class API:
        def search(self,params):
            calls.append(dict(params))
            return {'posts':[],'hitsTotal':0}
    result=run_collection(store,API(),run)
    assert calls==[]
    assert result['state']=='failed'
    assert result['reason']=='recovery_attempt_already_consumed'
    assert store.conn.execute("SELECT COUNT(*) FROM run_events WHERE run_id=? AND kind='same_run_recovery_attempt_started'",(run,)).fetchone()[0]==1


def test_historical_stream_consumed_local_lock_recovers_only_exact_saved_page(store):
    run,task,saved_cursor=make_stream_consumed_run(store)
    report=inspect_run_recovery(store,run,access_status={'session_lock_available':True})
    assert report['eligible'],report['blockers']
    assert report['target']['source_type']=='historical_stream_consumed'
    assert report['target']['task_id']==task
    assert (report['target']['page_count'],report['target']['page_number'])==(11,12)
    assert report['target']['cursor_hash']==cursor_hash(saved_cursor)

    prepare_run_recovery(store,run,confirmed=True,access_status={'session_lock_available':True})
    api=ResumeAPI({'posts':[_post(12)],'hitsTotal':21})
    result=run_collection(store,api,run)
    assert result['state']=='completed_with_quality_warnings'
    assert len(api.calls)==1 and api.calls[0]['cursor']==saved_cursor
    attempt=store.conn.execute('SELECT page_number,cursor_hash,committed_page_id FROM request_attempts WHERE task_id=? ORDER BY attempt_number DESC LIMIT 1',(task,)).fetchone()
    assert (attempt['page_number'],attempt['cursor_hash'])==(12,cursor_hash(saved_cursor))
    assert attempt['committed_page_id'] is not None


def test_historical_stream_consumed_recovery_rejects_incomplete_evidence(store):
    run,_,_=make_stream_consumed_run(store)
    with store.conn:
        store.conn.execute("UPDATE error_details SET diagnostic_json=json_set(diagnostic_json,'$.phase','sdk_decode')")
    report=inspect_run_recovery(store,run,access_status={'session_lock_available':True})
    assert not report['eligible']
    assert 'unresolved_error_requires_review' in report['blockers']


def test_historical_pause_before_http_recovers_only_current_saved_page(store):
    run,task,saved_cursor,source_attempt=make_historical_pause_run(store)
    access_status={'session_lock_available':True}
    report=inspect_run_recovery(store,run,access_status=access_status)
    assert report['eligible'],report['blockers']
    assert report['target']['source_type']=='historical_pause_before_http'
    assert report['target']['source_attempt_id']==source_attempt
    assert report['target']['page_number']==7
    source_error=report['target']['source_error_id']
    original=tuple(store.conn.execute('SELECT * FROM errors WHERE error_id=?',(source_error,)).fetchone())

    prepare_run_recovery(store,run,confirmed=True,access_status=access_status)
    assert approved_run_recovery(store,run)==task
    api=ResumeAPI({'posts':[_post(7)],'hitsTotal':21})
    result=run_collection(store,api,run)
    assert result['state']=='completed_with_quality_warnings'
    assert len(api.calls)==1 and api.calls[0]['cursor']==saved_cursor
    assert tuple(store.conn.execute('SELECT * FROM errors WHERE error_id=?',(source_error,)).fetchone())==original
    resolved=store.conn.execute("SELECT details_json FROM run_events WHERE run_id=? AND kind='same_run_recovery_error_resolved'",(run,)).fetchone()
    assert resolved and json.loads(resolved[0])['error_id']==source_error


@pytest.mark.parametrize('mutation',[
    "UPDATE request_attempts SET error_kind='malformed_or_unknown_response' WHERE error_kind='paused_by_user'",
    "UPDATE request_attempts SET exception_class='ValueError' WHERE error_kind='paused_by_user'",
    "UPDATE request_attempts SET http_status=200 WHERE error_kind='paused_by_user'",
    "UPDATE request_attempts SET http_attempt_count=1 WHERE error_kind='paused_by_user'",
    "UPDATE request_attempts SET http_attempt_count=NULL WHERE error_kind='paused_by_user'",
    "UPDATE request_attempts SET response_bytes=1 WHERE error_kind='paused_by_user'",
    "UPDATE request_attempts SET committed_page_id=(SELECT MIN(page_id) FROM page_audit) WHERE error_kind='paused_by_user'",
    "UPDATE request_attempts SET cursor_hash='tampered' WHERE error_kind='paused_by_user'",
    "UPDATE page_audit SET page_number=7 WHERE page_id=(SELECT MAX(page_id) FROM page_audit)",
    "UPDATE errors SET attempt_id=NULL WHERE kind='malformed_or_unknown_response'",
    "UPDATE error_details SET diagnostic_json=json_set(diagnostic_json,'$.phase','http_response')",
    "UPDATE error_details SET diagnostic_json=json_set(diagnostic_json,'$.safe_error_kind','timeout')",
    "UPDATE error_details SET diagnostic_json=json_set(diagnostic_json,'$.exception_class','ValueError')",
    "UPDATE error_details SET diagnostic_json=json_set(diagnostic_json,'$.http_status',200)",
    "UPDATE error_details SET diagnostic_json=json_set(diagnostic_json,'$.http_attempt_count',1)",
    "UPDATE error_details SET diagnostic_json=json_set(diagnostic_json,'$.http_attempt_count',true)",
    "UPDATE error_details SET diagnostic_json=json_set(diagnostic_json,'$.search_http_attempt_count',true)",
    "UPDATE error_details SET diagnostic_json=json_set(diagnostic_json,'$.search_http_attempt_count',1)",
    "UPDATE error_details SET diagnostic_json=json_remove(diagnostic_json,'$.http_attempt_count')",
    "UPDATE error_details SET diagnostic_json=json_set(diagnostic_json,'$.refresh_http_attempt_count',1)",
    "UPDATE error_details SET diagnostic_json=json_set(diagnostic_json,'$.login_http_attempt_count',true)",
    "UPDATE error_details SET diagnostic_json=json_set(diagnostic_json,'$.frames[0].function','search')",
    "UPDATE error_details SET diagnostic_json=json_insert(diagnostic_json,'$.frames[#]',json('{\"module\":\"collector.worker\",\"function\":\"collect_task\",\"line\":999}'))",
    "UPDATE error_details SET diagnostic_json=json_set(diagnostic_json,'$.request_category','search')",
    "UPDATE error_details SET diagnostic_json=json_set(diagnostic_json,'$.request_host','api.bsky.app')",
    "UPDATE error_details SET diagnostic_json=json_set(diagnostic_json,'$.exception_chain',json('[]'))",
])
def test_historical_pause_preflight_rejects_tampered_attempt_or_diagnostic(store,mutation):
    run,_,_,_=make_historical_pause_run(store)
    with store.conn:
        store.conn.execute(mutation)
    report=inspect_run_recovery(store,run,access_status={'session_lock_available':True})
    assert not report['eligible']
    assert 'unresolved_error_requires_review' in report['blockers']


@pytest.mark.parametrize('mutation',[
    "UPDATE tasks SET reason='malformed_or_unknown_response' WHERE q='fixture'",
    "UPDATE runs SET reason='malformed_or_unknown_response'",
])
def test_historical_pause_requires_recovery_approval_required_states(store,mutation):
    run,_,_,_=make_historical_pause_run(store)
    with store.conn:
        store.conn.execute(mutation)
    report=inspect_run_recovery(store,run,access_status={'session_lock_available':True})
    assert not report['eligible']
    assert 'unresolved_error_requires_review' in report['blockers'] or 'run_failure_not_local_search_response' in report['blockers']


@pytest.mark.parametrize('access_status',[{}, {'session_lock_available':False}])
def test_historical_pause_requires_confirmed_session_lock_availability(store,access_status):
    run,_,_,_=make_historical_pause_run(store)
    report=inspect_run_recovery(store,run,access_status=access_status)
    assert not report['eligible']
    assert 'session_lock_status_not_confirmed' in report['blockers']


def test_historical_pause_accepts_missing_optional_exception_chain(store):
    run,_,_,_=make_historical_pause_run(store)
    with store.conn:
        store.conn.execute("UPDATE error_details SET diagnostic_json=json_remove(diagnostic_json,'$.exception_chain')")
    report=inspect_run_recovery(store,run,access_status={'session_lock_available':True})
    assert report['eligible'],report['blockers']


def test_historical_pause_accepts_omitted_optional_response_bytes(store):
    run,_,_,_=make_historical_pause_run(store)
    with store.conn:
        store.conn.execute("UPDATE request_attempts SET response_bytes=NULL WHERE error_kind='paused_by_user'")
        store.conn.execute("UPDATE error_details SET diagnostic_json=json_remove(diagnostic_json,'$.response_bytes')")
    report=inspect_run_recovery(store,run,access_status={'session_lock_available':True})
    assert report['eligible'],report['blockers']


def test_historical_pause_preflight_checks_other_recovery_approval_required_tasks(store):
    run,_,_,_=make_historical_pause_run(store,extra_keywords=['other'])
    other=store.conn.execute("SELECT task_id FROM tasks WHERE run_id=? AND q='other'",(run,)).fetchone()[0]
    store.set_state(other,'failed','recovery_approval_required')
    report=inspect_run_recovery(store,run,access_status={'session_lock_available':True})
    assert not report['eligible']
    assert 'failed_unknown_task_attempt_not_verified' in report['blockers']


def test_recovery_preflight_allows_only_separately_deferred_verified_timeout_tail(store):
    run,_,_,_=make_historical_pause_run(store,extra_keywords=['deferred'])
    task=store.conn.execute("SELECT task_id FROM tasks WHERE run_id=? AND q='deferred'",(run,)).fetchone()[0]
    diagnostic={'stage':'search','safe_error_kind':'timeout','http_status':None,
                'exception_class':'TimeoutException','http_attempt_count':1,
                'response_bytes':0,'request_category':'search',
                'request_path':'/xrpc/app.bsky.feed.searchPosts'}
    attempts=[]
    for index,kind in enumerate(('timeout','network','timeout')):
        attempt_id=uuid4().hex
        store.begin_attempt(task,attempt_id)
        store.update_attempt(attempt_id,'failed' if index==2 else 'retry_wait',
                             error_kind=kind,exception_class='TimeoutException',
                             http_attempt_count=1,response_bytes=0)
        store.record_error(run,task,kind,dict(diagnostic,safe_error_kind=kind),attempt_id=attempt_id)
        attempts.append(attempt_id)
    store.set_state(task,'window_deferred','timeout')
    report=inspect_run_recovery(store,run,access_status={'session_lock_available':True})
    assert report['eligible'],report['blockers']

    with store.conn:
        store.conn.execute('UPDATE request_attempts SET cursor_hash=? WHERE attempt_id=?',('tampered',attempts[-1]))
    report=inspect_run_recovery(store,run,access_status={'session_lock_available':True})
    assert not report['eligible']
    assert 'unresolved_error_requires_review' in report['blockers']

    with store.conn:
        store.conn.execute('UPDATE request_attempts SET cursor_hash=NULL WHERE attempt_id=?',(attempts[-1],))
    prepare_run_recovery(store,run,confirmed=True,access_status={'session_lock_available':True})
    assert approved_run_recovery(store,run) is not None
    with store.conn:
        store.conn.execute('UPDATE errors SET attempt_id=NULL WHERE attempt_id=?',(attempts[1],))
    assert approved_run_recovery(store,run) is None


def test_login_session_lock_error_does_not_invalidate_consumed_recovery_permit(store):
    run,task,_=make_recoverable_run(store,pages=4)
    prepare_run_recovery(store,run,confirmed=True,access_status={'session_lock_available':True})
    diagnostic={'stage':'auth_session_lock','safe_error_kind':'local_lock','http_status':None,
                'exception_class':'FileLockBusyError','phase':'session_lock','http_attempt_count':0,
                'search_http_attempt_count':0,'refresh_http_attempt_count':0,'login_http_attempt_count':0}
    store.record_error(run,None,'local_lock',diagnostic)
    assert approved_run_recovery(store,run)==task


def test_unconsumed_permit_survives_pre_request_pause_and_scheduler_resume(store):
    run,task,_=make_recoverable_run(store,pages=4)
    prepare_run_recovery(store,run,confirmed=True,access_status={})
    api=ResumeAPI({'posts':[_post(5)],'hitsTotal':21})
    paused=collect_task(store,api,task,START,END,should_stop=lambda:True)
    assert paused['state']=='partial' and paused['reason']=='paused_by_user'
    assert api.calls==[]
    assert approved_run_recovery(store,run)==task

    result=run_collection(store,api,run)
    assert len(api.calls)==1 and api.calls[0]['cursor']=='opaque-cursor-4'
    assert result['state'] in ('completed_with_quality_warnings','finished_with_unresolved_windows')
    attempt=store.conn.execute("SELECT attempt_id FROM request_attempts WHERE task_id=? AND page_number=5 ORDER BY attempt_number DESC LIMIT 1",(task,)).fetchone()
    consumed=store.conn.execute("SELECT details_json FROM run_events WHERE run_id=? AND kind='same_run_recovery_attempt_started'",(run,)).fetchone()
    assert attempt and consumed and json.loads(consumed[0])['attempt_id']==attempt['attempt_id']


def test_recovery_permit_survives_verified_zero_http_pause_after_attempt_start(store):
    run,task,saved_cursor=make_recoverable_run(store,pages=4)
    prepare_run_recovery(store,run,confirmed=True,access_status={})
    attempt_id=uuid4().hex
    store.begin_attempt(task,attempt_id)
    store.update_attempt(attempt_id,'paused',error_kind='paused_by_user',exception_class='CollectorError',
                         http_attempt_count=0,response_bytes=0,disposition='paused_by_user')
    diagnostic={'stage':'search','safe_error_kind':'paused_by_user','http_status':None,
                'request_category':None,'request_host':None,'request_path':None,
                'exception_class':'CollectorError','phase':'http_before',
                'http_attempt_count':0,'search_http_attempt_count':0,'response_bytes':0,
                'frames':[{'module':'collector.api','function':'before','line':328}]}
    with store.transaction():
        assert release_recovery_attempt(store.conn,attempt_id,diagnostic)
    store.set_state(task,'partial','paused_by_user')
    requests=store.conn.execute('SELECT search_requests FROM runs WHERE run_id=?',(run,)).fetchone()[0]
    assert approved_run_recovery(store,run)==task

    api=ResumeAPI({'posts':[_post(5)],'hitsTotal':21})
    result=run_collection(store,api,run)
    assert result['state']=='completed_with_quality_warnings'
    assert len(api.calls)==1 and api.calls[0]['cursor']==saved_cursor
    assert store.conn.execute('SELECT search_requests FROM runs WHERE run_id=?',(run,)).fetchone()[0]==requests+1
    assert approved_run_recovery(store,run) is None


def test_tampered_recovery_pause_release_does_not_reopen_permit(store):
    run,task,_=make_recoverable_run(store,pages=4)
    prepare_run_recovery(store,run,confirmed=True,access_status={})
    attempt_id=uuid4().hex
    store.begin_attempt(task,attempt_id)
    store.update_attempt(attempt_id,'paused',error_kind='paused_by_user',exception_class='CollectorError',
                         http_attempt_count=0,response_bytes=0,disposition='paused_by_user')
    diagnostic={'stage':'search','safe_error_kind':'paused_by_user','http_status':None,
                'request_category':None,'request_host':None,'request_path':None,
                'exception_class':'CollectorError','phase':'http_before',
                'http_attempt_count':0,'search_http_attempt_count':0,'response_bytes':0,
                'frames':[{'module':'collector.api','function':'before','line':328}]}
    with store.transaction():
        assert release_recovery_attempt(store.conn,attempt_id,diagnostic)
    store.set_state(task,'partial','paused_by_user')
    with store.conn:
        store.conn.execute("UPDATE request_attempts SET http_attempt_count=1 WHERE attempt_id=?",(attempt_id,))
    assert approved_run_recovery(store,run) is None


def test_pre_request_pause_then_changed_source_attempt_blocks_scheduler_resume(store):
    run,task,_=make_recoverable_run(store,pages=4)
    prepare_run_recovery(store,run,confirmed=True,access_status={})
    api=ResumeAPI({'posts':[_post(5)],'hitsTotal':21})
    paused=collect_task(store,api,task,START,END,should_stop=lambda:True)
    assert paused['state']=='partial' and paused['reason']=='paused_by_user'
    source=store.conn.execute('SELECT attempt_id FROM errors WHERE run_id=? AND task_id=? ORDER BY error_id DESC LIMIT 1',(run,task)).fetchone()[0]
    store.update_attempt(source,disposition='window_deferred')
    result=run_collection(store,api,run)
    assert api.calls==[]
    assert result['state']=='failed'
    assert result['reason']=='recovery_evidence_changed'
    assert store.conn.execute("SELECT COUNT(*) FROM run_events WHERE run_id=? AND kind='same_run_recovery_attempt_started'",(run,)).fetchone()[0]==0


def test_second_unknown_valueerror_cannot_create_another_permit(store):
    run,task,_=make_recoverable_run(store,pages=4)
    prepare_run_recovery(store,run,confirmed=True,access_status={})
    calls=[]
    class API:
        def search(self,params):
            calls.append(dict(params))
            raise ValueError('sensitive error text must not persist')
    result=run_collection(store,API(),run)
    assert len(calls)==1
    assert result['state']=='failed'
    report=inspect_run_recovery(store,run,access_status={})
    assert not report['eligible']
    assert 'unresolved_error_requires_review' in report['blockers']
    with pytest.raises(ValueError):
        prepare_run_recovery(store,run,confirmed=True,access_status={})
    diagnostics=[json.loads(row[0]) for row in store.conn.execute('SELECT diagnostic_json FROM error_details')]
    assert all('sensitive error text' not in json.dumps(item) for item in diagnostics)


def test_committed_terminal_page_is_finished_locally_without_duplicate_request(store):
    run,task,_=make_recoverable_run(store,pages=2,cursor=False,hits_total=2)
    report=inspect_run_recovery(store,run,access_status={})
    assert report['eligible']
    assert report['target']['expected_action']=='finish_from_committed_pages_locally'
    prepare_run_recovery(store,run,confirmed=True,access_status={})
    api=ResumeAPI({'posts':[],'hitsTotal':0})
    result=run_collection(store,api,run)
    assert api.calls==[]
    assert result['state']=='completed_reported'


@pytest.mark.parametrize('mutation,blocker',[
    ("UPDATE tasks SET cursor='tampered-cursor'",'task_cursor_does_not_match_page_chain'),
    ("UPDATE page_records SET record_json='{}' WHERE page_id=(SELECT MIN(page_id) FROM page_audit)",'page_fingerprint_does_not_match_source'),
    ("UPDATE page_audit SET input_cursor_hash='bad' WHERE page_number=4",'page_cursor_chain_mismatch'),
    ("UPDATE errors SET task_id=NULL",'run_level_error_present'),
])
def test_preflight_rejects_mismatched_source_or_global_failure(store,mutation,blocker):
    run,task,_=make_recoverable_run(store,pages=4)
    with store.conn:
        store.conn.execute(mutation)
    result=inspect_run_recovery(store,run,access_status={})
    assert not result['eligible']
    assert blocker in result['blockers']
    with pytest.raises(ValueError):
        prepare_run_recovery(store,run,confirmed=True,access_status={})


def test_unknown_program_failure_and_access_pause_are_not_authorized(store):
    run,task,_=make_recoverable_run(store,pages=3)
    with store.conn:
        store.conn.execute('UPDATE error_details SET diagnostic_json=?',
                           (json.dumps({'stage':'collection','safe_error_kind':'malformed_or_unknown_response'}),))
    report=inspect_run_recovery(store,run,access_status={})
    assert not report['eligible']
    assert 'unresolved_error_requires_review' in report['blockers']
    report=inspect_run_recovery(store,run,access_status={'reason':'rate_limited_429'})
    assert 'global_access_pause_active' in report['blockers']


@pytest.mark.parametrize('mutation',[
    "UPDATE request_attempts SET http_attempt_count=1 WHERE outcome='failed'",
    "UPDATE request_attempts SET response_bytes=1 WHERE outcome='failed'",
    "UPDATE request_attempts SET page_number=14 WHERE outcome='failed'",
    "UPDATE request_attempts SET cursor_hash='tampered' WHERE outcome='failed'",
])
def test_preflight_rejects_valueerror_without_matching_current_attempt(store,mutation):
    run,task,_=make_recoverable_run(store,pages=4)
    with store.conn:
        store.conn.execute(mutation)
    report=inspect_run_recovery(store,run,access_status={})
    assert not report['eligible']
    assert 'unresolved_error_requires_review' in report['blockers']


def test_recovery_evidence_digest_includes_request_dispositions_and_events(store):
    run,task,_=make_recoverable_run(store,pages=4)
    before=_run_recovery_evidence_digest(store.conn,run)
    with store.conn:
        store.conn.execute("UPDATE request_attempts SET disposition='window_deferred' WHERE outcome='failed'")
    after_attempt=_run_recovery_evidence_digest(store.conn,run)
    assert after_attempt!=before
    with store.conn:
        store.conn.execute('INSERT INTO run_events(run_id,kind,created_at,details_json) VALUES(?,?,?,?)',
                           (run,'same_run_recovery_error_disposition','2026-11-04T06:00:00Z',
                            json.dumps({'error_id':1,'disposition':'resolved_by_later_page_commit'})))
    after_event=_run_recovery_evidence_digest(store.conn,run)
    assert after_event!=after_attempt


@pytest.mark.parametrize('mutation,blocker',[
    ("UPDATE tasks SET since='2027-01-01T00:00:00Z' WHERE q='other'",'frozen_root_window_mismatch'),
    ("UPDATE tasks SET lang='fr' WHERE q='other'",'frozen_root_window_mismatch'),
    ("DELETE FROM daily_plans WHERE keyword_id=(SELECT keyword_id FROM tasks WHERE q='other')",'frozen_daily_plan_set_mismatch'),
])
def test_preflight_checks_every_root_not_only_failed_target(store,mutation,blocker):
    run,task,_=make_recoverable_run(store,pages=3,extra_keywords=['other'])
    with store.conn:
        store.conn.execute(mutation)
    result=inspect_run_recovery(store,run,access_status={})
    assert not result['eligible']
    assert blocker in result['blockers']


def test_preflight_rejects_changed_partition_siblings(store):
    run,task,_=make_recoverable_run(store,pages=3,extra_keywords=['partitioned'])
    parent=store.conn.execute("SELECT task_id,since,until FROM tasks WHERE run_id=? AND q='partitioned'",(run,)).fetchone()
    from collector.planner import split_window
    store.partition_task(parent['task_id'],split_window(parent['since'],parent['until'],720))
    child=store.conn.execute('SELECT task_id FROM tasks WHERE run_id=? AND q=? ORDER BY since LIMIT 1',(run,'partitioned')).fetchone()
    with store.conn:
        store.conn.execute("UPDATE tasks SET until='2030-01-01T00:00:00Z' WHERE task_id=?",(child['task_id'],))
    result=inspect_run_recovery(store,run,access_status={})
    assert not result['eligible']
    assert 'frozen_child_partition_mismatch' in result['blockers']


def test_preflight_rejects_repeated_cursor_and_mismatched_post_hit_run(store):
    run,task,_=make_recoverable_run(store,pages=3)
    pages=store.conn.execute('SELECT page_id,output_cursor_hash FROM page_audit WHERE task_id=? ORDER BY page_number',(task,)).fetchall()
    with store.conn:
        store.conn.execute('UPDATE page_audit SET output_cursor_hash=? WHERE page_id=?',(pages[0]['output_cursor_hash'],pages[1]['page_id']))
        store.conn.execute('UPDATE page_audit SET input_cursor_hash=? WHERE page_id=?',(pages[0]['output_cursor_hash'],pages[2]['page_id']))
    result=inspect_run_recovery(store,run,access_status={})
    assert not result['eligible']
    assert 'repeated_page_cursor' in result['blockers']

    run,task,_=make_recoverable_run(store,pages=1)
    other_run=store.create_run({'study_start':START,'study_end':END})
    page_id=store.conn.execute('SELECT page_id FROM page_audit WHERE task_id=?',(task,)).fetchone()[0]
    with store.conn:
        store.conn.execute('UPDATE post_hits SET run_id=? WHERE page_id=?',(other_run,page_id))
    result=inspect_run_recovery(store,run,access_status={})
    assert not result['eligible']
    assert 'post_hit_run_task_page_identity_mismatch' in result['blockers']


def test_valid_probed_parent_tree_is_accepted(store):
    run,task,_=make_recoverable_run(store,pages=3,extra_keywords=['probed'])
    parent=store.conn.execute("SELECT * FROM tasks WHERE run_id=? AND q='probed'",(run,)).fetchone()
    raw=[_post(999)]
    store.record_page(parent['task_id'],[normalize_post(raw[0],START,END)],'probe-cursor',2,
                      hashlib.sha256(raw[0]['uri'].encode()).hexdigest(),raw_posts=raw)
    config=json.loads(store.conn.execute('SELECT config_json FROM run_control WHERE run_id=?',(run,)).fetchone()[0])
    from collector.planner import normalize_config,split_window
    normalized=normalize_config(config)
    duration=(datetime.fromisoformat(parent['until'].replace('Z','+00:00'))-
              datetime.fromisoformat(parent['since'].replace('Z','+00:00'))).total_seconds()/60
    grain=next(minutes for minutes in normalized['slice_hierarchy_minutes'] if minutes<duration)
    store.partition_task(parent['task_id'],split_window(parent['since'],parent['until'],grain))
    with store.conn:
        store.conn.execute('UPDATE runs SET search_requests=5 WHERE run_id=?',(run,))
        store.conn.execute('UPDATE request_metrics SET logical_search_calls=5 WHERE run_id=?',(run,))
    report=inspect_run_recovery(store,run,access_status={})
    assert report['eligible'],report['blockers']


def test_old_run_remains_recoverable_after_later_run_updates_keyword_aggregate(store):
    run,task,_=make_recoverable_run(store,pages=3)
    current=store.conn.execute("SELECT config_json FROM run_control WHERE run_id=?",(run,)).fetchone()[0]
    config=json.loads(current)
    later=initialize_run(store,config)
    later_task=store.conn.execute("SELECT task_id FROM tasks WHERE run_id=? AND q='fixture'",(later,)).fetchone()[0]
    raw=[_post(1)]
    store.record_page(later_task,[normalize_post(raw[0],START,END)],None,1,
                      hashlib.sha256(raw[0]['uri'].encode()).hexdigest(),raw_posts=raw)
    assert store.conn.execute('SELECT last_run FROM post_keyword WHERE post_uri=?',
                              (raw[0]['uri'],)).fetchone()[0]==later
    report=inspect_run_recovery(store,run,access_status={})
    assert report['eligible'],report['blockers']


def test_scheduler_does_not_requery_cursor_exhausted_count_gap(store):
    run=initialize_run(store,{'start_date':'2026-11-04','end_date':'2026-11-04','keywords':['gap','pending']})
    gap_task=store.conn.execute("SELECT task_id FROM tasks WHERE run_id=? AND q='gap'",(run,)).fetchone()
    gap_task=gap_task[0]
    raw=[_post(100)]
    record=normalize_post(raw[0],START,END)
    store.record_page(gap_task,[record],None,50000,hashlib.sha256(raw[0]['uri'].encode()).hexdigest(),raw_posts=raw)
    store.set_state(gap_task,'incomplete','reported_count_discrepancy')
    calls=[]
    class API:
        def search(self,params):
            calls.append(params['q'])
            return {'posts':[],'hitsTotal':0}
    result=run_collection(store,API(),run)
    assert calls==['pending']
    assert result['state']=='completed_with_quality_warnings'
    assert store.task(gap_task)['reason']=='reported_count_discrepancy'


def test_resumed_run_skips_exhausted_gap_and_continues_pending_windows(store):
    gaps=['gap-%02d'%index for index in range(90)]
    completed=['complete-%02d'%index for index in range(36)]
    parents=['partition-%02d'%index for index in range(5)]
    pending=['pending-%03d'%index for index in range(420)]
    run=initialize_run(store,{'start_date':'2026-11-04','end_date':'2026-11-04',
                              'keywords':['legacy']+gaps+completed+parents+pending,
                              'max_search_requests':1000,'max_runtime_minutes':60})
    ids={row['q']:row['task_id'] for row in store.conn.execute('SELECT q,task_id FROM tasks WHERE run_id=?',(run,))}
    cursor=None
    for index in range(1,21):
        raw=[_post(index)]
        record=normalize_post(raw[0],START,END)
        cursor='opaque-legacy-%s'%index
        store.record_page(ids['legacy'],[record],cursor,21,hashlib.sha256(raw[0]['uri'].encode()).hexdigest(),raw_posts=raw)
    legacy_attempt=_record_unobserved_value_error(store,ids['legacy'])
    store.set_state(ids['legacy'],'failed','malformed_or_unknown_response')
    for index,q in enumerate(gaps):
        raw=[_post(100+index)]
        store.record_page(ids[q],[normalize_post(raw[0],START,END)],None,50000,
                          hashlib.sha256(raw[0]['uri'].encode()).hexdigest(),raw_posts=raw)
        store.set_state(ids[q],'incomplete','reported_count_discrepancy')
    for index,q in enumerate(completed):
        if index<18:
            fingerprint=hashlib.sha256(b'').hexdigest()
            store.record_page(ids[q],[],None,0,fingerprint,raw_posts=[])
            store.set_state(ids[q],'empty_reported')
        else:
            raw=[_post(1000+index)]
            store.record_page(ids[q],[normalize_post(raw[0],START,END)],None,1,
                              hashlib.sha256(raw[0]['uri'].encode()).hexdigest(),raw_posts=raw)
            store.set_state(ids[q],'complete_reported')
    for q in parents:
        parent=store.task(ids[q])
        from collector.planner import split_window
        store.partition_task(ids[q],split_window(parent['since'],parent['until'],720))
    with store.conn:
        store.conn.execute("UPDATE runs SET state='failed',reason='malformed_or_unknown_response',search_requests=147 WHERE run_id=?",(run,))
        store.conn.execute('UPDATE request_metrics SET logical_search_calls=147,probe_search_calls=127,pagination_search_calls=20 WHERE run_id=?',(run,))
    store.record_error(run,ids['legacy'],'malformed_or_unknown_response',ERROR_DIAGNOSTIC,attempt_id=legacy_attempt)
    prepare_run_recovery(store,run,confirmed=True,access_status={})
    calls=[]
    class API:
        def search(self,params):
            calls.append(dict(params))
            return {'posts':[],'hitsTotal':21 if params['q']=='legacy' else 0}
    result=run_collection(store,API(),run)
    assert len(calls)==431
    assert calls[0]['q']=='legacy'
    assert calls[0]['cursor']==cursor
    expected=Counter(pending+[q for q in parents for _ in range(2)])
    assert Counter(call['q'] for call in calls[1:])==expected
    assert all(store.task(ids[q])['reason']=='reported_count_discrepancy' for q in gaps)
    assert sum(store.task(ids[q])['state']=='complete_reported' for q in completed)==18
    assert sum(store.task(ids[q])['state']=='empty_reported' for q in completed)==18
    assert all(store.task(ids[q])['state']=='partitioned' for q in parents)
    assert all(store.task(ids[q])['state']=='empty_reported' for q in pending)
    assert result['state']=='completed_with_quality_warnings'


def test_consumed_permit_rejects_without_rescanning_raw_pages(store,monkeypatch):
    run,task,_=make_recoverable_run(store,pages=4)
    prepare_run_recovery(store,run,confirmed=True,access_status={})
    store.begin_attempt(task,uuid4().hex)
    def unexpected_digest(*args):
        pytest.fail('已消费的许可无需重新读取原始页')
    monkeypatch.setattr('collector.recovery._run_recovery_evidence_digest',unexpected_digest)
    assert approved_run_recovery(store,run) is None
