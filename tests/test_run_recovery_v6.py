import hashlib
import json
from collections import Counter
from datetime import datetime

import pytest

from collector.parser import normalize_post
from collector.recovery import approved_run_recovery,inspect_run_recovery,prepare_run_recovery
from collector.scheduler import initialize_run,run_collection
from collector.storage import Store,cursor_hash


START='2026-11-04T04:00:00Z'
END='2026-11-04T05:00:00Z'
ERROR_DIAGNOSTIC={'stage':'search','safe_error_kind':'malformed_or_unknown_response','http_status':200,
                  'request_category':'search','request_host':'api.bsky.app',
                  'request_path':'/xrpc/app.bsky.feed.searchPosts'}


def _post(index):
    return {'uri':'at://did:plc:fixture/app.bsky.feed.post/p%s'%index,'cid':'cid%s'%index,
            'author':{'did':'did:plc:fixture'},
            'record':{'text':'synthetic fixture','createdAt':'2026-11-04T04:30:00Z'},
            'indexedAt':'2026-11-04T04:31:00Z'}


def make_recoverable_run(store,pages=20,cursor=True,hits_total=21,extra_keywords=()):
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
    store.set_state(task,'failed','malformed_or_unknown_response')
    with store.conn:
        store.conn.execute("UPDATE runs SET state='failed',reason='malformed_or_unknown_response',search_requests=? WHERE run_id=?",(pages+1,run))
        store.conn.execute('UPDATE request_metrics SET logical_search_calls=?,probe_search_calls=1,pagination_search_calls=? WHERE run_id=?',
                           (pages+1,pages,run))
    store.record_error(run,task,'malformed_or_unknown_response',ERROR_DIAGNOSTIC)
    return run,task,saved_cursor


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


def test_local_preflight_authorizes_same_run_page_21_and_reuses_saved_cursor(store):
    run,task,saved_cursor=make_recoverable_run(store)
    report=inspect_run_recovery(store,run,access_status={})
    assert report['eligible']
    assert report['target']['task_id']==task
    assert (report['target']['page_count'],report['target']['next_page_number'])==(20,21)
    assert report['target']['expected_action']=='continue_saved_cursor'
    assert saved_cursor not in json.dumps(report)
    assert approved_run_recovery(store,run) is None

    approved=prepare_run_recovery(store,run,confirmed=True,access_status={})
    assert approved['approved']
    assert store.task(task)['reason']=='resumed_after_recovery_preflight'
    assert approved_run_recovery(store,run)==task

    api=ResumeAPI({'posts':[_post(21)],'hitsTotal':21})
    result=run_collection(store,api,run)
    assert result['state']=='completed_with_quality_warnings'
    assert len(api.calls)==1
    assert api.calls[0]['cursor']==saved_cursor
    page=store.conn.execute('SELECT page_number,attempt_id FROM page_audit WHERE task_id=? ORDER BY page_number DESC LIMIT 1',(task,)).fetchone()
    assert page['page_number']==21 and page['attempt_id']
    assert store.conn.execute('SELECT committed_page_id FROM request_attempts WHERE attempt_id=?',(page['attempt_id'],)).fetchone()[0] is not None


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
    ("UPDATE tasks SET cursor='tampered-cursor'",'task_saved_cursor_mismatch'),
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
    assert 'search_http_200_error_not_verified' in report['blockers']
    report=inspect_run_recovery(store,run,access_status={'reason':'rate_limited_429'})
    assert 'global_access_pause_active' in report['blockers']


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
    store.record_error(run,ids['legacy'],'malformed_or_unknown_response',ERROR_DIAGNOSTIC)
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
