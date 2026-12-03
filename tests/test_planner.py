import json
import sqlite3

import pytest

from collector.api import CollectorError
from collector.parser import normalize_post, parse_time
from collector.planner import normalize_config, preview_plan, split_window
from collector.scheduler import initialize_run, run_collection, snapshot
from collector.storage import Store


def config(**values):
    result = dict(start_date='2026-11-03', end_date='2026-11-03', keywords=['midterms'])
    result.update(values)
    return result


def page(params, hits=1, cursor=None, identifier=None):
    result = {'posts': [{'uri': 'at://did:plc:abc/app.bsky.feed.post/' + (identifier or params['since'].replace(':','').replace('-','')),
                          'cid': 'fixture', 'author': {'did': 'did:plc:abc'},
                          'record': {'text': 'fixture', 'createdAt': params['since']},
                          'indexedAt': params['since']}], 'hitsTotal': hits}
    if cursor:
        result['cursor'] = cursor
    return result


class API:
    def __init__(self, handler):
        self.handler = handler
        self.calls = []

    def search(self, params):
        self.calls.append(dict(params))
        return self.handler(params)


@pytest.fixture
def store(tmp_path):
    with Store(tmp_path / 'test.sqlite') as db:
        yield db


def test_natural_day_dst_and_total():
    plan = preview_plan({})
    assert plan['days'] == 46
    assert plan['total_seconds'] == 1105*3600
    assert plan['study_start'] == '2026-10-01T04:00:00Z'
    assert plan['study_end'] == '2026-11-16T05:00:00Z'
    day = next(x for x in plan['roots'] if x['local_date'] == '2026-11-01')
    assert day['seconds'] == 25*3600
    assert preview_plan({'start_date':'2026-03-08','end_date':'2026-03-08'})['total_seconds'] == 23*3600
    assert all(a['until'] == b['since'] for a,b in zip(plan['roots'],plan['roots'][1:]))


def test_nondivisible_slices_and_rule_priority():
    parts = split_window('2026-11-03T05:00:00Z','2026-11-03T05:25:00Z',10)
    assert len(parts) == 3 and parts[-1][1] == '2026-11-03T05:25:00Z'
    c = normalize_config(config())
    keyword = c['keywords'][0]['id']
    c['rules'] = [{'start_date':'2026-11-03','end_date':'2026-11-03','minutes':720},
                  {'start_date':'2026-11-03','end_date':'2026-11-03','keyword_id':keyword,'minutes':360}]
    assert preview_plan(c)['roots'][0]['initial_minutes'] == 360
    c['rules'].append(dict(c['rules'][0]))
    with pytest.raises(ValueError):
        normalize_config(c)


@pytest.mark.parametrize('change', [dict(keywords=[]), dict(keywords=['x',' x ']), dict(slice_hierarchy_minutes=[10,15]),
                                   dict(min_slice_minutes=0), dict(page_size=101), dict(max_runtime_minutes=float('nan')),
                                   dict(candidate_max_hits=10000), dict(max_unique_posts=0)])
def test_invalid_config_rejected(change):
    c = config()
    c.update(change)
    with pytest.raises(ValueError):
        normalize_config(c)


def test_low_day_reuses_probe_no_duplicate_request(store):
    run = initialize_run(store,config())
    api = API(lambda p: page(p))
    result = run_collection(store,api,run)
    assert result['state'] == 'completed_reported'
    assert len(api.calls) == 1
    assert result['verified_fraction'] == 1
    assert result['metrics']['probe_search_calls'] == 1
    assert result['metrics']['pagination_search_calls'] == 0
    run_collection(store,api,run)
    assert len(api.calls) == 1


def test_probe_cursor_resumes_without_probe_replay(store):
    run = initialize_run(store,config())
    def handler(p):
        return page(p,2,None if p.get('cursor') else 'opaque',identifier='two' if p.get('cursor') else 'one')
    api = API(handler)
    result = run_collection(store,api,run)
    assert result['state'] == 'completed_reported'
    assert [p.get('cursor') for p in api.calls] == [None,'opaque']
    assert result['metrics']['probe_search_calls'] == result['metrics']['pagination_search_calls'] == 1


def test_saturation_partitions_transactionally_parent_probe_retained(store):
    run = initialize_run(store,config())
    root = store.conn.execute('SELECT root_task_id FROM daily_plans').fetchone()[0]
    def handler(p):
        hours = (parse_time(p['until'])-parse_time(p['since'])).total_seconds()/3600
        return page(p,10000,'opaque') if hours>12 else page(p)
    api = API(handler)
    result = run_collection(store,api,run)
    assert result['state'] == 'completed_reported'
    assert len(api.calls) == 3
    assert store.task(root)['state'] == 'partitioned'
    assert store.conn.execute('SELECT probe_source FROM task_plans WHERE task_id=?',(root,)).fetchone()[0] == 1
    assert result['counts']['returned'] == 3
    assert result['counts']['unique_posts'] == 2
    assert result['verified_seconds'] == 86400
    assert result['daily_coverage'][0]['plan_contiguous']


def test_partition_rollback_and_idempotence(store):
    run = initialize_run(store,config())
    root = store.conn.execute('SELECT root_task_id FROM daily_plans').fetchone()[0]
    task = store.task(root)
    parts = split_window(task['since'],task['until'],720)
    def fail():
        raise OSError('fixture transaction fail')
    with pytest.raises(OSError):
        store.partition_task(root,parts,fail_hook=fail)
    assert store.task(root)['state'] == 'pending'
    assert store.conn.execute('SELECT COUNT(*) FROM tasks').fetchone()[0] == 1
    assert store.partition_task(root,parts) == store.partition_task(root,parts)


@pytest.mark.parametrize('kind',['access_denied_403','rate_limited_429','access_challenge','invalid_cursor'])
def test_access_or_invalid_cursor_never_partitions(store,kind):
    run = initialize_run(store,config())
    def handler(p):
        raise CollectorError(kind)
    api = API(handler)
    result = run_collection(store,api,run)
    assert result['state'] == ('finished_with_unresolved_windows' if kind == 'invalid_cursor' else 'paused_access')
    assert len(api.calls) == 1
    assert store.conn.execute('SELECT COUNT(*) FROM tasks').fetchone()[0] == 1


@pytest.mark.parametrize('mode',['adaptive','daily_uniform','fixed'])
def test_minimum_or_uniform_dense_window_is_not_verified(store,mode):
    c = config(mode=mode, slice_hierarchy_minutes=[720], min_slice_minutes=720, fixed_minutes=720)
    run = initialize_run(store,c)
    api = API(lambda p: page(p,10000,'opaque'))
    result = run_collection(store,api,run)
    assert result['state'] == 'finished_with_unresolved_windows'
    assert result['verified_seconds'] == 0
    assert len(api.calls) == (2 if mode == 'fixed' else 3)


@pytest.mark.parametrize('hits,expected',[(None,'completed_with_quality_warnings'),(9999,'completed_with_quality_warnings'),(0,'completed_reported')])
def test_count_unknown_mismatch_or_reported_empty(store,hits,expected):
    run = initialize_run(store,config())
    api = API(lambda p: {'posts':[],'hitsTotal':hits})
    result = run_collection(store,api,run)
    assert result['state'] == expected
    assert len(api.calls) == 1
    if hits == 9999:
        assert store.conn.execute('SELECT COUNT(*) FROM tasks').fetchone()[0] == 1


def test_manual_pause_and_restart_existing_cursor(tmp_path):
    path = tmp_path/'resume.sqlite'
    with Store(path) as store:
        run = initialize_run(store,config())
        api = API(lambda p: page(p,2,'opaque',identifier='one'))
        result = run_collection(store,api,run,should_stop=lambda:len(api.calls)>=1)
        assert result['state'] == 'paused_manual'
    with Store(path) as store:
        api = API(lambda p: page(p,2,identifier='two'))
        result = run_collection(store,api,run)
        assert result['state'] == 'completed_reported'
        assert api.calls[0]['cursor'] == 'opaque'
        assert len(api.calls) == 1


def test_migration_is_atomic_and_backup_keeps_old_rows(tmp_path):
    path = tmp_path/'old.sqlite'
    with Store(path) as store:
        run=store.create_run({})
        store.add_task(run,'kw','test','2026-11-03T05:00:00Z','2026-11-04T05:00:00Z')
        store.conn.execute('DROP TABLE post_run_quality')
        store.conn.execute('PRAGMA user_version=2')
        store.conn.commit()
    def fail(conn):
        raise OSError('migration fixture')
    with pytest.raises(OSError):
        Store(path,migration_hook=fail)
    with sqlite3.connect(path) as conn:
        assert conn.execute('PRAGMA user_version').fetchone()[0] == 2
        assert conn.execute("SELECT COUNT(*) FROM sqlite_master WHERE name='post_run_quality'").fetchone()[0] == 0
        assert conn.execute('SELECT COUNT(*) FROM tasks').fetchone()[0] == 1
    assert list(tmp_path.glob('old.sqlite.backup-v2-*'))
    with Store(path) as store:
        assert store.conn.execute('PRAGMA user_version').fetchone()[0] == 6
        assert store.conn.execute('PRAGMA integrity_check').fetchone()[0] == 'ok'
        assert store.conn.execute('PRAGMA foreign_key_check').fetchall() == []


def test_budget_exact_last_page_and_explicit_extension(store):
    from collector.scheduler import extend_budget
    run = initialize_run(store,config(max_search_requests=1))
    api = API(lambda p: page(p,2,'opaque',identifier='one'))
    result = run_collection(store,api,run)
    assert result['state'] == 'paused_budget'
    assert len(api.calls) == 1
    unchanged = run_collection(store,api,run)
    assert unchanged['state'] == 'paused_budget'
    assert len(api.calls) == 1
    extend_budget(store,run,max_search_requests=2)
    api = API(lambda p: page(p,2,identifier='two'))
    result = run_collection(store,api,run)
    assert result['state'] == 'completed_reported'
    assert api.calls[0]['cursor'] == 'opaque'
    assert len(api.calls) == 1
    assert store.conn.execute('SELECT COUNT(*) FROM run_events').fetchone()[0] == 2
    with pytest.raises(ValueError):
        extend_budget(store,run,keywords=['other'])


def test_budget_gate_allows_final_authorized_request(store):
    from collector.api import NetworkGate
    import httpx
    run = initialize_run(store,config(max_search_requests=1))
    api = API(lambda p: page(p))
    api.guard = NetworkGate(store.path.parent/'access.local.json',interval=0.0001)
    def handler(p):
        api.guard.before(httpx.Request('GET','https://bsky.social/xrpc/app.bsky.feed.searchPosts'))
        return page(p)
    api.handler = handler
    result = run_collection(store,api,run)
    assert result['state'] == 'completed_reported'
    assert len(api.calls) == 1
    assert result['metrics']['http_calls'] == 1


def test_stable_run_qualification_across_research_windows(store):
    from collector.worker import collect_task
    run1 = store.create_run({'study_start':'2026-11-03T05:00:00Z','study_end':'2026-11-04T05:00:00Z'})
    run2 = store.create_run({'study_start':'2026-11-04T05:00:00Z','study_end':'2026-11-05T05:00:00Z'})
    for run,start,end in [(run1,'2026-11-03T05:00:00Z','2026-11-04T05:00:00Z'),
                           (run2,'2026-11-04T05:00:00Z','2026-11-05T05:00:00Z')]:
        task = store.add_task(run,'kw','midterms',start,end)
        api = API(lambda p: page(dict(p,since='2026-11-03T06:00:00Z'),identifier='same'))
        collect_task(store,api,task,start,end)
    assert store.valid_count(run1) == 1
    assert store.valid_count(run2) == 0
    assert store.conn.execute('SELECT COUNT(*) FROM posts').fetchone()[0] == 1


def test_read_only_snapshot_does_not_take_writer_lock(store):
    run = initialize_run(store,config())
    with sqlite3.connect(store.path.as_uri()+'?mode=ro',uri=True) as read:
        read.row_factory=sqlite3.Row
        assert snapshot(read,run)['state'] == 'pending'


def test_access_pause_persisted_and_explicit_resume_keeps_cursor(store):
    from collector.api import NetworkGate
    run = initialize_run(store,config())
    gate = NetworkGate(store.path.parent/'access.local.json')
    api = API(lambda p: page(p,2,'opaque',identifier='one'))
    api.guard = gate
    result = run_collection(store,api,run,should_stop=lambda:len(api.calls)>0)
    assert result['state'] == 'paused_manual'
    gate.pause('access_denied_403')
    api2 = API(lambda p: page(p,2,identifier='two'))
    api2.guard = gate
    result = run_collection(store,api2,run)
    assert result['state'] == 'paused_access' and api2.calls == []
    gate.resume_access()
    result = run_collection(store,api2,run)
    assert result['state'] == 'completed_reported'
    assert api2.calls[0]['cursor'] == 'opaque'


def test_final_page_commit_crash_recovered_without_network(store):
    from collector.worker import collect_task
    run = initialize_run(store,config())
    task = store.conn.execute('SELECT root_task_id FROM daily_plans').fetchone()[0]
    p = {'since':'2026-11-03T05:00:00Z','until':'2026-11-04T05:00:00Z'}
    record = normalize_post(page(p)['posts'][0],p['since'],p['until'])
    store.record_page(task,[record],None,1,'fixture')
    api=API(lambda p: pytest.fail('no network after final commit'))
    assert run_collection(store,api,run)['state']=='completed_reported'
    assert api.calls == []


def test_keyword_density_is_independent(store):
    run=initialize_run(store,dict(config(),keywords=['dense','quiet']))
    def handler(p):
        hours=(parse_time(p['until'])-parse_time(p['since'])).total_seconds()/3600
        return page(p,10000,'opaque') if p['q']=='dense' and hours>12 else page(p)
    api=API(handler)
    assert run_collection(store,api,run)['state']=='completed_reported'
    assert len([p for p in api.calls if p['q']=='dense'])==3
    assert len([p for p in api.calls if p['q']=='quiet'])==1


def test_default_research_phase_labels_not_applied_to_generic_dates(store):
    from collections import Counter
    plan=preview_plan({})
    assert Counter(root['research_phase'] for root in plan['roots']) == {
        '选前常态期':24,'选前冲刺期':9,'选举核心期':3,'选后讨论期':10}
    assert preview_plan(config())['roots'][0]['research_phase'] is None
    run=initialize_run(store,{})
    assert snapshot(store,run)['daily_coverage'][0]['research_phase']=='选前常态期'


def test_initialize_plan_conflict_does_not_leave_partial_run(store):
    original=initialize_run(store,config(keywords=[{'id':'stable','q':'original'}]))
    expected={table:store.conn.execute('SELECT COUNT(*) FROM '+table).fetchone()[0]
              for table in ('runs','config_versions','keywords','tasks','daily_plans','run_control','request_metrics')}
    bad=config(keywords=[{'id':'new','q':'inserted before conflict'},{'id':'stable','q':'changed query'}])
    with pytest.raises(ValueError):
        initialize_run(store,bad)
    for table,count in expected.items():
        assert store.conn.execute('SELECT COUNT(*) FROM '+table).fetchone()[0] == count
    assert store.conn.execute("SELECT COUNT(*) FROM keywords WHERE keyword_id='new'").fetchone()[0] == 0
    assert snapshot(store,original)['state']=='pending'


def test_initialize_plan_injected_failure_rolls_back_whole_registration(store,monkeypatch):
    seed=store.seed_plan
    def fail_after_seed(*args):
        seed(*args)
        raise OSError('fixture after nested savepoint')
    monkeypatch.setattr(store,'seed_plan',fail_after_seed)
    with pytest.raises(OSError):
        initialize_run(store,config())
    for table in ('runs','config_versions','keywords','tasks','daily_plans','run_control','request_metrics'):
        assert store.conn.execute('SELECT COUNT(*) FROM '+table).fetchone()[0] == 0


@pytest.mark.parametrize('stage,category,path',[('search','search','/xrpc/app.bsky.feed.searchPosts'),
                                              ('auth_refresh','refresh','/xrpc/com.atproto.server.refreshSession')])
def test_persistent_search_and_refresh_401_diagnostic(tmp_path,stage,category,path):
    from collector.diagnostics import safe_diagnostic
    location=tmp_path/'diagnostic.sqlite'
    with Store(location) as store:
        run=initialize_run(store,config())
        diagnostic=safe_diagnostic('authentication_401',stage,401,'ExpiredToken',
                                   {'request_category':category,'request_host':'bsky.social','request_path':path})
        diagnostic.update(raw_message='fixture-secret-must-not-leak',password='fixture-secret-must-not-leak')
        def handler(params):
            raise CollectorError('authentication_401',diagnostic)
        api=API(handler)
        result=run_collection(store,api,run)
        assert result['state']=='paused_access'
        assert len(api.calls)==1
        assert result['diagnostic']['stage']==stage
        task=store.conn.execute('SELECT task_id FROM tasks').fetchone()[0]
        assert store.task(task)['diagnostic']['http_status']==401
        persisted=store.conn.execute('SELECT diagnostic_json FROM error_details').fetchone()[0]
        assert 'fixture-secret-must-not-leak' not in persisted
    with Store(location) as reopened:
        result=snapshot(reopened,run)
        assert result['diagnostic']['stage']==stage
        assert result['diagnostic']['official_error_code']=='ExpiredToken'
        assert result['diagnostic']['local_action']


def test_existing_schema3_errors_upgrade_with_unknown_historical_stage(tmp_path):
    path=tmp_path/'old3.sqlite'
    with Store(path) as store:
        run=store.create_run({})
        store.conn.execute("INSERT INTO errors(run_id,kind) VALUES(?,'authentication_401')",(run,))
        store.conn.execute('DROP TABLE error_details')
        store.conn.execute('PRAGMA user_version=3')
        store.conn.commit()
    with Store(path) as store:
        assert store.conn.execute('PRAGMA user_version').fetchone()[0]==6
        raw=store.conn.execute('SELECT diagnostic_json FROM error_details').fetchone()[0]
        detail=json.loads(raw)
        assert detail['stage']=='legacy_unknown'
        assert detail['http_status'] is None
        assert detail['official_error_code'] is None
        assert store.conn.execute('PRAGMA foreign_key_check').fetchall()==[]
    assert list(tmp_path.glob('old3.sqlite.backup-v3-*'))
