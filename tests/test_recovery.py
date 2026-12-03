import hashlib
import json

import pytest

from collector.api import CollectorError
from collector.parser import normalize_post
from collector.recovery import inspect_task,review_task,declared_time_review_approved
from collector.scheduler import initialize_run,run_collection,extend_budget
from collector.storage import Store


def setup_legacy(store,cursor='opaque-original',hits=4318,count=95,keywords=None):
    run=initialize_run(store,{'start_date':'2026-11-03','end_date':'2026-11-03','keywords':keywords or ['midterms'],
                              'max_search_requests':20,'max_runtime_minutes':10})
    task=store.conn.execute('SELECT root_task_id FROM daily_plans').fetchone()[0]
    records=[]
    for i in range(count):
        view={'uri':'at://did:plc:fixture/app.bsky.feed.post/p%s'%i,'author':{'did':'did:plc:fixture'},
              'record':{'text':'synthetic','createdAt':'2026-11-03T06:00:00.123456789Z'}}
        records.append(normalize_post(view,'2026-11-03T05:00:00Z','2026-11-04T05:00:00Z'))
    fingerprint=hashlib.sha256('\n'.join(p['post_uri'] for p in records).encode()).hexdigest()
    store.record_page(task,records,cursor,hits,fingerprint,anomaly='nonmonotonic_declared_time')
    store.set_state(task,'incomplete','nonmonotonic_declared_time')
    with store.conn:
        store.conn.execute("UPDATE runs SET state='coverage_requires_review',search_requests=1 WHERE run_id=?",(run,))
        store.conn.execute('UPDATE request_metrics SET logical_search_calls=1,probe_search_calls=1 WHERE run_id=?',(run,))
    return run,task


@pytest.fixture
def store(tmp_path):
    with Store(tmp_path/'synthetic.sqlite') as store:
        yield store


def test_95_first_page_requires_explicit_review_preserves_audit(store):
    run,task=setup_legacy(store)
    before=store.conn.execute('SELECT anomaly,fingerprint FROM page_audit').fetchone()
    inspection=inspect_task(store,task,access_status={})
    assert inspection['eligible']
    assert inspection['unique_uris']==95
    assert inspection['expected_action']=='continue_saved_cursor'
    assert 'opaque-original' not in json.dumps(inspection)
    with pytest.raises(ValueError):review_task(store,task,access_status={})
    assert store.task(task)['state']=='incomplete'
    review_task(store,task,confirmed=True,access_status={})
    assert store.task(task)['state']=='partial'
    assert store.conn.execute('SELECT state FROM runs').fetchone()[0]=='paused_manual'
    assert declared_time_review_approved(store,task,1)
    assert tuple(store.conn.execute('SELECT anomaly,fingerprint FROM page_audit').fetchone())==tuple(before)
    assert store.conn.execute('SELECT COUNT(*) FROM run_events').fetchone()[0]==1
    extend_budget(store,run,max_search_requests=100,max_runtime_minutes=20)
    assert declared_time_review_approved(store,task,1)


@pytest.mark.parametrize('mutation,blocker',[
    ("UPDATE tasks SET cursor='tampered'",'saved_cursor_hash_mismatch'),
    ("UPDATE tasks SET page_count=2",'page_count_or_sequence_mismatch'),
    ("UPDATE tasks SET hits_first=99",'stored_reported_count_mismatch'),
    ("UPDATE page_audit SET fingerprint='aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa'",'page_fingerprint_does_not_match_saved_records'),
    ("UPDATE page_audit SET anomaly='repeated_cursor'",'other_pagination_anomaly'),
    ("UPDATE page_audit SET task_new=94",'page_sequence_evidence_unavailable'),
    ("UPDATE request_metrics SET logical_search_calls=2",'run_search_count_mismatch'),
    ("UPDATE runs SET state='paused_access'",'run_access_pause_requires_separate_review'),
])
def test_recovery_rejects_inconsistent_evidence(store,mutation,blocker):
    run,task=setup_legacy(store)
    with store.conn:store.conn.execute(mutation)
    result=inspect_task(store,task,access_status={})
    assert not result['eligible'] and blocker in result['blockers']
    with pytest.raises(ValueError):review_task(store,task,confirmed=True,access_status={})
    assert store.task(task)['state']=='incomplete'


@pytest.mark.parametrize('kind',['authentication_401','access_denied_403','rate_limited_429','access_challenge','invalid_cursor'])
def test_other_errors_cannot_be_overridden_by_time_review(store,kind):
    run,task=setup_legacy(store)
    store.record_error(run,task,kind)
    assert 'other_access_or_parameter_error' in inspect_task(store,task,{})['blockers']
    assert not inspect_task(store,task,{'reason':'rate_limited_429'})['eligible']


def test_missing_access_check_or_changed_query_is_not_approved(store):
    run,task=setup_legacy(store)
    assert not inspect_task(store,task)['eligible']
    review_task(store,task,confirmed=True,access_status={})
    with store.conn:store.conn.execute("UPDATE tasks SET q='changed' WHERE task_id=?",(task,))
    assert not declared_time_review_approved(store,task,1)


@pytest.mark.parametrize('reason',['repeated_cursor','repeated_page','empty_page_with_cursor','reported_count_discrepancy'])
def test_scheduler_finishes_other_keywords_after_local_incomplete(store,reason):
    run=initialize_run(store,{'start_date':'2026-11-03','end_date':'2026-11-03','keywords':['bad','good']})
    first=store.conn.execute('SELECT MIN(task_id) FROM tasks').fetchone()[0]
    store.set_state(first,'incomplete',reason)
    calls=[]
    class API:
        def search(self,params):
            calls.append(params['q'])
            return {'posts':[],'hitsTotal':0}
    result=run_collection(store,API(),run)
    assert calls==['good']
    assert result['state']=='finished_with_unresolved_windows'
    assert result['verified_fraction']==0.5
    assert store.task(first)['reason']==reason


def test_invalid_cursor_only_stops_its_window_but_auth_stops_all(store):
    run=initialize_run(store,{'start_date':'2026-11-03','end_date':'2026-11-04','keywords':['bad','good']})
    calls=[]
    class API:
        def search(self,p):
            calls.append(p['q'])
            if p['q']=='bad':raise CollectorError('invalid_cursor')
            return {'posts':[],'hitsTotal':0}
    result=run_collection(store,API(),run)
    assert calls==['bad','good','bad','good']
    assert result['state']=='finished_with_unresolved_windows'
    run2=initialize_run(store,{'start_date':'2026-11-03','end_date':'2026-11-04','keywords':['auth','never']})
    calls.clear()
    class AuthAPI:
        def search(self,p):
            calls.append(p['q']);raise CollectorError('authentication_401')
    assert run_collection(store,AuthAPI(),run2)['state']=='paused_access'
    assert calls==['auth']


def test_approved_95_page_continues_original_cursor_without_replaying(store):
    run,task=setup_legacy(store)
    review_task(store,task,confirmed=True,access_status={})
    calls=[]
    class API:
        def search(self,p):
            calls.append(dict(p))
            return {'posts':[{'uri':'at://did:plc:fixture/app.bsky.feed.post/new',
                              'author':{'did':'did:plc:fixture'},
                              'record':{'text':'new synthetic','createdAt':'2026-11-03T05:50:00Z'}}],
                    'hitsTotal':4318}
    result=run_collection(store,API(),run)
    assert len(calls)==1 and calls[0]['cursor']=='opaque-original'
    assert store.conn.execute('SELECT COUNT(*) FROM posts').fetchone()[0]==96
    assert store.conn.execute('SELECT COUNT(*) FROM page_audit').fetchone()[0]==2
    assert store.conn.execute('SELECT anomaly FROM page_audit ORDER BY page_id LIMIT 1').fetchone()[0]=='nonmonotonic_declared_time'
    assert result['state']=='completed_with_quality_warnings'
    assert store.task(task)['execution_state']=='cursor_exhausted'


def test_approved_no_cursor_finishes_locally(store):
    run,task=setup_legacy(store,cursor=None,hits=95)
    review_task(store,task,confirmed=True,access_status={})
    class NoAPI:
        def search(self,p):pytest.fail('committed final page must not be requested again')
    assert run_collection(store,NoAPI(),run)['state']=='completed_reported'
    assert store.task(task)['page_count']==1


def test_saturated_reviewed_probe_partitions_before_new_queries(store):
    run,task=setup_legacy(store,hits=10000)
    review_task(store,task,confirmed=True,access_status={})
    calls=[]
    class API:
        def search(self,p):
            calls.append(dict(p))
            assert p['since']!='2026-11-03T05:00:00Z' or p['until']!='2026-11-04T05:00:00Z'
            assert 'cursor' not in p
            return {'posts':[],'hitsTotal':0}
    result=run_collection(store,API(),run)
    assert len(calls)==2
    assert store.task(task)['state']=='partitioned'
    assert result['state']=='completed_reported'
    assert store.conn.execute('SELECT COUNT(*) FROM posts').fetchone()[0]==95


def test_review_approval_cannot_hide_new_other_anomaly(store):
    run,task=setup_legacy(store)
    review_task(store,task,confirmed=True,access_status={})
    with store.conn:store.conn.execute("UPDATE page_audit SET anomaly='repeated_cursor'")
    assert not declared_time_review_approved(store,task,1)
    class NoAPI:
        def search(self,p):pytest.fail('altered anomaly cannot be overridden')
    assert run_collection(store,NoAPI(),run)['state']=='finished_with_unresolved_windows'


def test_recovered_order_warning_multiple_keywords_csv_xlsx_roundtrip(store,tmp_path):
    import csv
    from openpyxl import load_workbook
    from collector.export import export_project
    run,task=setup_legacy(store,hits=96,keywords=['midterms','second query'])
    review_task(store,task,confirmed=True,access_status={})
    def raw(uri,stamp):
        return {'uri':uri,'author':{'did':'did:plc:fixture'},'indexedAt':'2026-11-03T07:00:00Z',
                'record':{'text':'合成\n😀','createdAt':stamp}}
    fresh=raw('at://did:plc:fixture/app.bsky.feed.post/final','2026-11-03T05:50:00.987654321Z')
    originals=[raw('at://did:plc:fixture/app.bsky.feed.post/p%s'%i,'2026-11-03T06:00:00.123456789Z') for i in range(95)]
    calls=[]
    class API:
        def search(self,p):
            calls.append(dict(p))
            if p['q']=='midterms':
                assert p['cursor']=='opaque-original'
                return {'posts':[fresh],'hitsTotal':96}
            return {'posts':[fresh]+originals,'hitsTotal':96}
    result=run_collection(store,API(),run)
    assert result['state']=='completed_with_quality_warnings'
    assert len(calls)==2
    assert result['counts']['unique_posts']==96 and result['counts']['associations']==192
    assert result['time_warnings']['known_event_counts']['nonmonotonic_declared_time']==1
    assert result['time_warnings']['unknown_pages']==1
    output=tmp_path/'roundtrip'
    export_project(store.path,output,formats=('csv','xlsx'),run_id=run)
    def csv_rows(path):
        with path.open(encoding='utf-8-sig',newline='') as stream:return list(csv.DictReader(stream))
    def xlsx_rows(path):
        book=load_workbook(path,read_only=True,data_only=False)
        try:
            rows=book.worksheets[0].iter_rows(values_only=True)
            fields=next(rows)
            return [dict(zip(fields,row)) for row in rows]
        finally:book.close()
    csv_posts=csv_rows(output/'posts.csv')
    xlsx_posts=xlsx_rows(output/'posts.xlsx')
    assert len(csv_posts)==len(xlsx_posts)==96
    assert {p['post_uri'] for p in csv_posts}=={p['post_uri'] for p in xlsx_posts}
    assert len({p['post_uri'] for p in csv_posts})==96
    for csv_post,xlsx_post in zip(csv_posts,xlsx_posts):
        assert csv_post['post_uri']==xlsx_post['post_uri']
        assert csv_post['created_at_raw']==xlsx_post['created_at_raw']
        assert csv_post['created_at_raw'].endswith(('123456789Z','987654321Z'))
        assert len(json.loads(csv_post['matched_keywords_json']))==2
        assert json.loads(csv_post['matched_keywords_json'])==json.loads(xlsx_post['matched_keywords_json'])
    csv_links=csv_rows(output/'post_keywords.csv')
    xlsx_links=xlsx_rows(output/'post_keywords.xlsx')
    assert len(csv_links)==len(xlsx_links)==192
    assert {(r['post_uri'],r['keyword_id']) for r in csv_links}=={(r['post_uri'],r['keyword_id']) for r in xlsx_links}
    for path in (output/'by_keyword').glob('*.csv'):
        assert len(csv_rows(path))==96
    for path in (output/'by_keyword').glob('*.xlsx'):
        assert len(xlsx_rows(path))==96


def test_snapshot_schema4_warning_evidence_is_unknown_not_zero(store):
    from collector.scheduler import snapshot
    run,task=setup_legacy(store)
    with store.conn:
        store.conn.execute('DROP TABLE page_warnings')
        store.conn.execute('DROP TABLE page_records')
        store.conn.execute('DROP TABLE page_captures')
        store.conn.execute('PRAGMA user_version=4')
    result=snapshot(store,run)
    assert result['time_warnings']['evidence']=='legacy_unknown'
    assert result['time_warnings']['known_event_counts'] is None
    assert result['time_warnings']['unknown_pages']==1


def test_unknown_failure_is_global_and_does_not_fan_out(store):
    run=initialize_run(store,{'start_date':'2026-11-03','end_date':'2026-11-04','keywords':['first','never']})
    calls=[]
    class API:
        def search(self,p):
            calls.append(p['q']);raise CollectorError('malformed_or_unknown_response')
    assert run_collection(store,API(),run)['state']=='failed'
    assert calls==['first']


@pytest.mark.parametrize('sql,blocker',[
    ("UPDATE tasks SET q='tampered query'",'frozen_keyword_identity_mismatch'),
    ("UPDATE keywords SET q='tampered query'",'frozen_keyword_identity_mismatch'),
    ("UPDATE tasks SET since='2026-11-03T06:00:00Z'",'frozen_root_window_mismatch'),
    ("UPDATE tasks SET until='2026-11-04T04:00:00Z'",'frozen_root_window_mismatch'),
    ("UPDATE daily_plans SET since='2026-11-03T06:00:00Z'",'frozen_natural_day_mismatch'),
    ("UPDATE task_plans SET local_date='2026-11-04'",'frozen_natural_day_mismatch'),
    ("UPDATE tasks SET lang='en'",'frozen_keyword_identity_mismatch'),
])
def test_first_review_rejects_window_not_matching_frozen_plan(store,sql,blocker):
    run,task=setup_legacy(store)
    with store.conn:store.conn.execute(sql)
    review=inspect_task(store,task,{})
    assert not review['eligible'] and blocker in review['blockers']
    with pytest.raises(ValueError):review_task(store,task,confirmed=True,access_status={})
    assert store.task(task)['state']=='incomplete'
    assert store.conn.execute('SELECT COUNT(*) FROM run_events').fetchone()[0]==0


@pytest.mark.parametrize('state,reason',[('failed','timeout'),('failed','local_exception_requires_review'),
                                        ('running',None),('paused_budget','max_search_requests'),
                                        ('coverage_requires_review','local_exception_requires_review')])
def test_review_does_not_overwrite_independent_run_blocker(store,state,reason):
    run,task=setup_legacy(store)
    with store.conn:store.conn.execute('UPDATE runs SET state=?,reason=? WHERE run_id=?',(state,reason,run))
    before=tuple(store.conn.execute('SELECT state,reason FROM runs').fetchone())
    assert not inspect_task(store,task,{})['eligible']
    with pytest.raises(ValueError):review_task(store,task,confirmed=True,access_status={})
    assert tuple(store.conn.execute('SELECT state,reason FROM runs').fetchone())==before
    assert store.task(task)['state']=='incomplete'


def test_review_validates_entire_child_partition_and_parent_identity(store):
    from collector.planner import split_window
    run,root=setup_legacy(store)
    parent=store.task(root)
    children=store.partition_task(root,split_window(parent['since'],parent['until'],720))
    child=children[0]
    record=normalize_post({'uri':'at://did:plc:fixture/app.bsky.feed.post/child','author':{'did':'did:plc:fixture'},
                           'record':{'text':'synthetic child','createdAt':'2026-11-03T06:00:00Z'}},parent['since'],parent['until'])
    fingerprint=hashlib.sha256(record['post_uri'].encode()).hexdigest()
    store.record_page(child,[record],'child-opaque',95,fingerprint,anomaly='nonmonotonic_declared_time')
    store.set_state(child,'incomplete','nonmonotonic_declared_time')
    with store.conn:
        store.conn.execute('UPDATE runs SET search_requests=2')
        store.conn.execute('UPDATE request_metrics SET logical_search_calls=2')
    assert inspect_task(store,child,{})['eligible']
    with store.conn:store.conn.execute("UPDATE tasks SET since='2026-11-03T18:00:00Z' WHERE task_id=?",(children[1],))
    assert 'frozen_child_partition_mismatch' in inspect_task(store,child,{})['blockers']
    with pytest.raises(ValueError):review_task(store,child,confirmed=True,access_status={})
