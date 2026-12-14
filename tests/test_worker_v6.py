import time
import json

from collector.api import CollectorError
from collector.diagnostics import safe_diagnostic
from collector.scheduler import initialize_run
from collector.storage import Store
from collector.worker import collect_task


START='2026-11-04T04:00:00Z'
END='2026-11-04T05:00:00Z'


def post(uri='at://did:plc:fixture/app.bsky.feed.post/one', **record_fields):
    record={'text':'offline fixture','createdAt':'2026-11-04T04:30:00Z'}
    record.update(record_fields)
    return {'uri':uri,'cid':'fixture-cid','author':{'did':'did:plc:fixture'},'record':record,'indexedAt':'2026-11-04T04:31:00Z'}


class Guard:
    counters={'http':0,'login':0,'refresh':0,'failed':0}
    last_status=200
    last_headers={}
    last_request={'request_category':'search','request_host':'api.bsky.app','request_path':'/xrpc/app.bsky.feed.searchPosts'}
    last_response_bytes=256
    last_content_type_class='json'
    search_http_attempt_count=1
    state={}


class API:
    def __init__(self, response, observed=None, diagnostic=None):
        self.response=response
        self.observed=observed
        self.guard=Guard()
        self.last_search_diagnostic=diagnostic
        self.calls=[]

    def search(self, params):
        self.calls.append(dict(params))
        if self.observed:
            self.observed()
        if isinstance(self.response,Exception):
            raise self.response
        return self.response


def make_task(store):
    run=initialize_run(store,{'start_date':'2026-11-04','end_date':'2026-11-04','keywords':['fixture']})
    task=store.conn.execute('SELECT task_id FROM tasks WHERE run_id=?',(run,)).fetchone()[0]
    return run,task


def test_attempt_exists_before_request_and_commits_with_quarantine(tmp_path):
    with Store(tmp_path/'worker.sqlite') as store:
        run,task=make_task(store)
        def observed():
            assert store.conn.execute('SELECT COUNT(*) FROM request_attempts WHERE task_id=?',(task,)).fetchone()[0]==1
            assert store.conn.execute('SELECT search_requests FROM runs WHERE run_id=?',(run,)).fetchone()[0]==1
        api=API({'posts':[post(),post('not-an-at-uri')],'hitsTotal':1},observed)
        result=collect_task(store,api,task,START,END,sleep=lambda _:None)
        page=store.conn.execute('SELECT * FROM page_audit WHERE task_id=?',(task,)).fetchone()
        attempt=store.conn.execute('SELECT * FROM request_attempts WHERE task_id=?',(task,)).fetchone()
        assert result['state']=='complete_reported'
        assert (page['raw_count'],page['parsed_count'],page['quarantined_count'])==(2,1,1)
        assert page['attempt_id']==attempt['attempt_id']
        assert (attempt['outcome'],attempt['committed_page_id'],attempt['http_status'],attempt['http_attempt_count'])==('committed',page['page_id'],200,1)
        assert store.conn.execute('SELECT COUNT(*) FROM post_hits WHERE task_id=?',(task,)).fetchone()[0]==1
        assert store.conn.execute('SELECT COUNT(*) FROM quarantine_records WHERE page_id=?',(page['page_id'],)).fetchone()[0]==1


def test_api_exception_diagnostic_survives_worker_wrapper_and_storage(tmp_path):
    diagnostic=safe_diagnostic('malformed_or_unknown_response','search',request={
        'request_category':'search','request_host':'api.bsky.app',
        'request_path':'/xrpc/app.bsky.feed.searchPosts'},response_bytes=0,
        http_attempt_count=0,phase='sdk_call',search_http_attempt_count=0,
        refresh_http_attempt_count=0,exception_class='ValueError',
        exception_chain=['ValueError'],frames=[{'module':'atproto_client.request',
        'function':'_parse_response','line':17}])
    with Store(tmp_path/'diagnostic.sqlite') as store:
        run,task=make_task(store)
        api=API(CollectorError('malformed_or_unknown_response',diagnostic))
        result=collect_task(store,api,task,START,END,sleep=lambda _:None)
        assert result['state']=='failed'
        error=store.conn.execute('''SELECT d.diagnostic_json FROM error_details d
            JOIN errors e USING(error_id) WHERE e.run_id=? ORDER BY e.error_id DESC LIMIT 1''',(run,)).fetchone()
        saved=json.loads(error[0])
        attempt=store.conn.execute('SELECT exception_class,http_attempt_count FROM request_attempts WHERE task_id=? ORDER BY started_at DESC LIMIT 1',(task,)).fetchone()
        assert saved['exception_class']=='ValueError'
        assert saved['exception_chain']==['ValueError']
        assert saved['phase']=='sdk_call'
        assert saved['search_http_attempt_count']==0
        assert tuple(attempt)==('ValueError',0)
        assert store.conn.execute('SELECT COUNT(*) FROM request_metrics WHERE run_id=?',(run,)).fetchone()[0]==1


def test_bad_optional_fields_do_not_discard_neighbor_or_advance_wrong_count(tmp_path):
    with Store(tmp_path/'optional.sqlite') as store:
        _,task=make_task(store)
        first=post(text='kept',createdAt='2026-11-04T04:20:00Z',facets='bad-shape',
                   embed='bad-shape',reply=17,langs='bad-shape')
        second=post('at://did:plc:fixture/app.bsky.feed.post/two')
        result=collect_task(store,API({'posts':[first,second],'hitsTotal':2}),task,START,END,sleep=lambda _:None)
        page=store.conn.execute('SELECT raw_count,parsed_count,quarantined_count FROM page_audit WHERE task_id=?',(task,)).fetchone()
        assert result['state']=='complete_reported'
        assert tuple(page)==(2,2,0)
        assert store.conn.execute('SELECT COUNT(*) FROM post_hits WHERE task_id=?',(task,)).fetchone()[0]==2


def test_bad_optional_counts_become_null_and_keep_quality_warnings(tmp_path):
    raw=post()
    raw.update(likeCount={'unexpected':'object'},replyCount=True,repostCount=-4,quoteCount='unknown')
    with Store(tmp_path/'counts.sqlite') as store:
        _,task=make_task(store)
        result=collect_task(store,API({'posts':[raw],'hitsTotal':1}),task,START,END,sleep=lambda _:None)
        row=store.conn.execute('SELECT data_json FROM posts WHERE post_uri=?',(raw['uri'],)).fetchone()
        parsed=json.loads(row['data_json'])
        warnings={item['kind'] for item in store.conn.execute('SELECT kind FROM page_warnings')}
        capture=json.loads(store.conn.execute('SELECT record_json FROM page_records').fetchone()[0])
        page=store.conn.execute('SELECT raw_count,parsed_count,quarantined_count FROM page_audit WHERE task_id=?',(task,)).fetchone()
        assert result['state']=='complete_reported'
        assert [parsed[key] for key in ('like_count','reply_count','repost_count','quote_count')]==[None,None,None,None]
        assert parsed['valid']==1 and parsed['time_quality']=='ok'
        assert {'invalid_like_count','invalid_reply_count','invalid_repost_count','invalid_quote_count'}<=warnings
        assert [capture[key] for key in ('likeCount','replyCount','repostCount','quoteCount')]==[raw['likeCount'],True,-4,'unknown']
        assert tuple(page)==(1,1,0)


def test_successful_sdk_fallback_is_audited_without_error_row(tmp_path):
    diagnostic={'safe_error_kind':'sdk_validation_error','field_path':'posts.record.createdAt',
                'error_type':'string_type','disposition':'fallback_recovered'}
    with Store(tmp_path/'fallback.sqlite') as store:
        run,task=make_task(store)
        result=collect_task(store,API({'posts':[post()],'hitsTotal':1},diagnostic=diagnostic),task,START,END,sleep=lambda _:None)
        attempt=store.conn.execute('SELECT error_kind,disposition,outcome FROM request_attempts WHERE task_id=?',(task,)).fetchone()
        assert result['state']=='complete_reported'
        assert tuple(attempt)==('sdk_validation_error','fallback_recovered','committed')
        assert store.conn.execute("SELECT COUNT(*) FROM page_warnings WHERE kind='sdk_fallback_recovered'").fetchone()[0]==1
        assert store.conn.execute('SELECT sdk_validation_failures FROM request_metrics WHERE run_id=?',(run,)).fetchone()[0]==1
        assert store.conn.execute('SELECT COUNT(*) FROM errors WHERE task_id=?',(task,)).fetchone()[0]==0


def test_unknown_http_200_failure_keeps_task_link_and_does_not_auto_defer(tmp_path):
    diagnostic={'stage':'search','safe_error_kind':'malformed_or_unknown_response','http_status':200,
                'request_category':'search','request_path':'/xrpc/app.bsky.feed.searchPosts'}
    with Store(tmp_path/'unknown.sqlite') as store:
        _,task=make_task(store)
        result=collect_task(store,API(CollectorError('malformed_or_unknown_response',diagnostic)),task,START,END,sleep=lambda _:None)
        attempt=store.conn.execute('SELECT outcome,error_kind,disposition FROM request_attempts WHERE task_id=?',(task,)).fetchone()
        error=store.conn.execute('SELECT attempt_id FROM errors WHERE task_id=?',(task,)).fetchone()
        assert (result['state'],result['reason'])==('failed','malformed_or_unknown_response')
        assert tuple(attempt)==('failed','malformed_or_unknown_response','global_pause')
        assert error[0]==store.conn.execute('SELECT attempt_id FROM request_attempts WHERE task_id=?',(task,)).fetchone()[0]


def test_429_persists_deadline_attempt_and_wait_without_retry(tmp_path):
    deadline=time.time()+120
    diagnostic={'stage':'search','safe_error_kind':'rate_limited_429','http_status':429,
                'request_category':'search','request_path':'/xrpc/app.bsky.feed.searchPosts',
                'wait_until_epoch':deadline,'retry_allowed':False}
    with Store(tmp_path/'wait.sqlite') as store:
        run,task=make_task(store)
        api=API(CollectorError('rate_limited_429',diagnostic))
        api.guard.last_status=429
        api.guard.state={'reason':'rate_limited_429','until':deadline}
        result=collect_task(store,api,task,START,END,sleep=lambda _:None)
        wait=store.conn.execute('SELECT * FROM access_waits WHERE run_id=?',(run,)).fetchone()
        attempt=store.conn.execute('SELECT * FROM request_attempts WHERE task_id=?',(task,)).fetchone()
        assert (result['state'],result['reason'])==('paused_access','rate_limited_429')
        assert len(api.calls)==1
        assert wait['automatic_authorized']==0
        assert wait['deadline_utc']==deadline and wait['attempt_id']==attempt['attempt_id']
        assert (attempt['outcome'],attempt['retry_allowed'])==('paused',0)
        assert attempt['next_retry_at'] is not None


def test_429_auto_wait_requires_explicit_versioned_policy_opt_in(tmp_path):
    from collector.worker import DEFAULT_RUN_POLICY
    deadline=time.time()+120
    diagnostic={'stage':'search','safe_error_kind':'rate_limited_429','http_status':429,
                'request_category':'search','request_path':'/xrpc/app.bsky.feed.searchPosts',
                'wait_until_epoch':deadline,'retry_allowed':False}
    with Store(tmp_path/'wait-opt-in.sqlite') as store:
        run,task=make_task(store)
        policy=dict(DEFAULT_RUN_POLICY,automatic_temporary_wait_recovery=True)
        with store.conn:
            store.conn.execute('UPDATE run_control SET policy_json=? WHERE run_id=?',(json.dumps(policy),run))
        api=API(CollectorError('rate_limited_429',diagnostic))
        api.guard.last_status=429
        api.guard.state={'reason':'rate_limited_429','until':deadline}
        collect_task(store,api,task,START,END,sleep=lambda _:None)
        wait=store.conn.execute('SELECT automatic_authorized FROM access_waits WHERE run_id=?',(run,)).fetchone()
        assert wait[0]==1


def test_parse_retry_handles_real_api_collector_error_once(tmp_path):
    diagnostic={'stage':'search','safe_error_kind':'response_decode_error','http_status':200,
                'request_category':'search','request_path':'/xrpc/app.bsky.feed.searchPosts',
                'exception_class':'JSONDecodeError','error_type':'json_decode'}
    class SequenceAPI:
        def __init__(self):
            self.guard=Guard()
            self.calls=0
        def search(self,params):
            self.calls+=1
            if self.calls==1:
                raise CollectorError('response_decode_error',diagnostic)
            return {'posts':[post()],'hitsTotal':1}
    with Store(tmp_path/'parse-retry.sqlite') as store:
        run,task=make_task(store)
        api=SequenceAPI()
        result=collect_task(store,api,task,START,END,sleep=lambda _:None)
        attempts=store.conn.execute('SELECT outcome,disposition,error_kind FROM request_attempts WHERE task_id=? ORDER BY attempt_number',(task,)).fetchall()
        assert result['state']=='complete_reported'
        assert api.calls==2
        assert [tuple(row) for row in attempts]==[
            ('failed','parse_retry_scheduled','response_decode_error'),
            ('committed','page_committed',None),
        ]
        assert store.conn.execute('SELECT application_parse_failures FROM request_metrics WHERE run_id=?',(run,)).fetchone()[0]==1


def test_timeout_retry_is_bounded_to_the_same_uncommitted_page(tmp_path):
    diagnostic={'stage':'search','safe_error_kind':'timeout','http_status':None,
                'request_category':'search','request_path':'/xrpc/app.bsky.feed.searchPosts',
                'exception_class':'ReadTimeout','phase':'http_response','retry_allowed':True,
                'http_attempt_count':1,'search_http_attempt_count':1,
                'refresh_http_attempt_count':0,'login_http_attempt_count':0}
    class SequenceAPI:
        def __init__(self): self.guard=Guard(); self.calls=[]
        def search(self,params):
            self.calls.append(dict(params))
            if len(self.calls)==1:
                raise CollectorError('timeout',diagnostic)
            return {'posts':[post()],'hitsTotal':1}
    with Store(tmp_path/'timeout-retry.sqlite') as store:
        run,task=make_task(store)
        api=SequenceAPI()
        result=collect_task(store,api,task,START,END,sleep=lambda _:None)
        attempts=store.conn.execute('SELECT page_number,cursor_hash,outcome,error_kind,retry_allowed FROM request_attempts WHERE task_id=? ORDER BY attempt_number',(task,)).fetchall()
        assert result['state']=='complete_reported'
        assert len(api.calls)==2 and api.calls[0]==api.calls[1]
        assert [(row['page_number'],row['cursor_hash'],row['outcome'],row['error_kind'],row['retry_allowed']) for row in attempts]==[
            (1,None,'retry_wait','timeout',1),(1,None,'committed',None,0)]


def test_temporary_server_without_retry_after_uses_finite_network_retry(tmp_path):
    class SequenceAPI:
        def __init__(self):
            self.guard=Guard()
            self.calls=0
        def search(self,params):
            self.calls+=1
            if self.calls<3:
                raise CollectorError('temporary_server',{'safe_error_kind':'temporary_server','stage':'search','http_status':503})
            return {'posts':[],'hitsTotal':0}
    with Store(tmp_path/'server-retry.sqlite') as store:
        _,task=make_task(store)
        api=SequenceAPI()
        result=collect_task(store,api,task,START,END,sleep=lambda _:None)
        attempts=store.conn.execute('SELECT outcome FROM request_attempts WHERE task_id=? ORDER BY attempt_number',(task,)).fetchall()
        assert result['state']=='empty_reported'
        assert api.calls==3
        assert [row[0] for row in attempts]==['retry_wait','retry_wait','committed']
        assert store.conn.execute('SELECT COUNT(*) FROM access_waits').fetchone()[0]==0


def test_parse_retry_budget_survives_pause_and_store_reopen(tmp_path):
    path=tmp_path/'parse-budget.sqlite'
    diagnostic={'stage':'search','safe_error_kind':'response_decode_error','http_status':200,
                'request_category':'search','request_path':'/xrpc/app.bsky.feed.searchPosts',
                'exception_class':'JSONDecodeError','error_type':'json_decode'}
    class API:
        def __init__(self):
            self.guard=Guard()
            self.calls=0
        def search(self,params):
            self.calls+=1
            raise CollectorError('response_decode_error',diagnostic)
    with Store(path) as store:
        run,task=make_task(store)
        first=API()
        result=collect_task(store,first,task,START,END,sleep=lambda _:None,
                            should_stop=lambda:first.calls>=1)
        assert (result['state'],result['reason'])==('partial','paused_by_user')
        scheduled=store.conn.execute("SELECT COUNT(*) FROM request_attempts WHERE disposition='parse_retry_scheduled'").fetchone()[0]
        assert scheduled==1
    with Store(path) as store:
        second=API()
        result=collect_task(store,second,task,START,END,sleep=lambda _:None)
        attempts=store.conn.execute('SELECT outcome,retry_allowed,disposition FROM request_attempts WHERE task_id=? ORDER BY attempt_number',(task,)).fetchall()
        assert (result['state'],result['reason'])==('failed','response_decode_error')
        assert second.calls==1
        assert [tuple(row) for row in attempts]==[
            ('failed',1,'parse_retry_scheduled'),
            ('failed',0,'window_deferred'),
        ]
        assert store.conn.execute('SELECT application_parse_failures FROM request_metrics WHERE run_id=?',(run,)).fetchone()[0]==1
