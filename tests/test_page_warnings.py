"""Offline declared-time diagnostics, immutable API order and durable page commits."""
import json
import pytest
from collector.storage import Store
from collector.worker import collect_task
from collector.parser import normalize_post

START='2026-11-04T04:00:00Z';END='2026-11-04T05:00:00Z'


def post(uri,stamp='2026-11-04T04:30:00.123Z'):
    return {'uri':'at://did:plc:fixture/app.bsky.feed.post/'+uri if uri else None,
            'cid':'cid','author':{'did':'did:plc:fixture','viewer':{'muted':True}},
            'record':{'text':'fixture','createdAt':stamp},'indexedAt':'2026-11-04T04:59:00.999Z',
            'viewer':{'like':'private-state'}}


class API:
    def __init__(self,pages):
        self.pages=iter(pages);self.calls=[]
    def search(self,params):
        self.calls.append(params)
        return next(self.pages)


def task(store):
    run=store.create_run({'study_start':START,'study_end':END})
    return store.add_task(run,'kw','query',START,END)


def test_raw_order_keeps_duplicates_missing_uri_raw_times_and_index(tmp_path):
    with Store(tmp_path/'db') as store:
        tid=task(store)
        first=[post('a','2026-11-04T04:20:00.1Z'),post('b','2026-11-04T04:30:00.12Z'),post('a','2026-11-04T04:20:00.1Z'),post(None,None)]
        api=API([{'posts':first,'cursor':'next','hitsTotal':3},{'posts':[post('c')],'hitsTotal':3}])
        result=collect_task(store,api,tid,START,END)
        assert result['state']=='complete_reported' and len(api.calls)==2
        rows=store.conn.execute('SELECT * FROM page_records ORDER BY page_id,record_index').fetchall()
        assert [row['record_index'] for row in rows]==[0,1,2,3,0]
        assert rows[0]['post_uri']==rows[2]['post_uri'] and rows[3]['post_uri'] is None
        assert rows[0]['created_at_raw']=='2026-11-04T04:20:00.1Z'
        assert rows[1]['created_at_raw']=='2026-11-04T04:30:00.12Z'
        assert rows[0]['indexed_at']=='2026-11-04T04:59:00.999Z'
        assert 'viewer' not in rows[0]['record_json']
        assert json.loads(rows[3]['record_json'])['record']['createdAt'] is None
        assert store.conn.execute('SELECT raw_count FROM page_captures ORDER BY page_id').fetchall()[0][0]==4
        assert store.conn.execute("SELECT count FROM page_warnings WHERE kind='nonmonotonic_declared_time'").fetchone()[0]==1


def test_missing_optional_and_outside_query_are_warnings_not_stop(tmp_path):
    with Store(tmp_path/'db') as store:
        tid=task(store)
        row=post('a','2026-11-04T03:59:00Z');row['author']=None;row['indexedAt']='invalid'
        api=API([{'posts':[row],'cursor':'next','hitsTotal':2},{'posts':[post('b')],'hitsTotal':2}])
        result=collect_task(store,api,tid,START,END)
        assert result['state']=='complete_reported' and len(api.calls)==2
        kinds={r[0] for r in store.conn.execute('SELECT kind FROM page_warnings')}
        assert {'invalid_author','outside_study','outside_query','invalid_indexed_at'}<=kinds
        assert all(r[0] is None for r in store.conn.execute('SELECT anomaly FROM page_audit'))


@pytest.mark.parametrize('fatal',['repeated_cursor','repeated_page','empty_page_with_cursor'])
def test_fatal_pagination_wins_over_warning(tmp_path,fatal):
    with Store(tmp_path/'db') as store:
        tid=task(store)
        first={'posts':[post('a','2026-11-04T04:10:00Z')],'cursor':'next','hitsTotal':5}
        if fatal=='repeated_cursor':
            second={'posts':[post('b','2026-11-04T04:20:00Z')],'cursor':'next','hitsTotal':5}
        elif fatal=='repeated_page':
            second={'posts':[post('a','2026-11-04T04:20:00Z')],'cursor':'other','hitsTotal':5}
        else:
            second={'posts':[],'cursor':'other','hitsTotal':5}
        api=API([first,second])
        result=collect_task(store,api,tid,START,END)
        assert result['state']=='incomplete' and result['reason']==fatal
        assert len(api.calls)==2
        assert store.conn.execute('SELECT COUNT(*) FROM page_captures').fetchone()[0]==2


def test_page_atomicity_covers_warnings_and_raw_sequence(tmp_path):
    with Store(tmp_path/'db') as store:
        tid=task(store)
        raw=[post('a')];records=[normalize_post(raw[0],START,END)]
        def fail():
            raise OSError('synthetic disk failure')
        with pytest.raises(OSError):
            store.record_page(tid,records,'next',1,'fingerprint',raw_posts=raw,warnings=[dict(kind='example',count=1)],fail_hook=fail)
        for table in ('posts','page_audit','page_captures','page_records','page_warnings'):
            assert store.conn.execute('SELECT COUNT(*) FROM '+table).fetchone()[0]==0
        assert store.task(tid)['cursor'] is None


def test_final_warning_page_commit_crash_finishes_offline(tmp_path):
    path=tmp_path/'db'
    with Store(path) as store:
        tid=task(store)
        api=API([{'posts':[post('a','2026-11-04T04:10:00Z'),post('b','2026-11-04T04:20:00Z')],'hitsTotal':2}])
        def crash():
            raise RuntimeError('synthetic after-commit crash')
        with pytest.raises(RuntimeError):
            collect_task(store,api,tid,START,END,on_page=crash)
    with Store(path) as store:
        api=API([])
        assert collect_task(store,api,tid,START,END)['state']=='complete_reported'
        assert api.calls==[]
        assert store.conn.execute('SELECT COUNT(*) FROM page_records').fetchone()[0]==2
        assert store.conn.execute("SELECT count FROM page_warnings WHERE kind='nonmonotonic_declared_time'").fetchone()[0]==1


def test_v4_migration_preserves_old_anomaly_without_fabricating_order(tmp_path):
    path=tmp_path/'db'
    with Store(path) as store:
        tid=task(store)
        store.record_page(tid,[normalize_post(post('a'),START,END)],'old',4,'old',anomaly='nonmonotonic_declared_time')
        for table in ('page_warnings','page_records','page_captures'):
            store.conn.execute('DROP TABLE '+table)
        store.conn.execute('PRAGMA user_version=4');store.conn.commit()
    with Store(path) as store:
        assert store.conn.execute('PRAGMA user_version').fetchone()[0]==6
        for table in ('page_warnings','page_records','page_captures'):
            assert store.conn.execute('SELECT COUNT(*) FROM '+table).fetchone()[0]==0
        assert store.conn.execute('SELECT anomaly FROM page_audit').fetchone()[0]=='nonmonotonic_declared_time'
        assert list(tmp_path.glob('db.backup-v4-*'))
        assert store.conn.execute('PRAGMA integrity_check').fetchone()[0]=='ok'
        assert store.conn.execute('PRAGMA foreign_key_check').fetchall()==[]


def test_missing_uri_distinct_pages_stop_after_two_without_task_new(tmp_path):
    with Store(tmp_path/'db') as store:
        tid=task(store)
        api=API([{'posts':[post(None,'2026-11-04T04:20:00Z')],'cursor':'one'},
                 {'posts':[post(None,'2026-11-04T04:10:00Z')],'cursor':'two'}])
        result=collect_task(store,api,tid,START,END)
        assert result['reason']=='no_task_new_uris' and len(api.calls)==2
        assert store.conn.execute('SELECT anomaly FROM page_audit ORDER BY page_id DESC LIMIT 1').fetchone()[0]=='no_task_new_uris'
        assert store.conn.execute('SELECT COUNT(*) FROM page_records').fetchone()[0]==2


def test_zero_task_new_streak_survives_probe_and_restart(tmp_path):
    path=tmp_path/'db'
    with Store(path) as store:
        tid=task(store)
        api=API([{'posts':[post(None,'2026-11-04T04:20:00Z')],'cursor':'one'}])
        result=collect_task(store,api,tid,START,END,max_pages=1)
        assert result['reason']=='probe_ready'
    with Store(path) as store:
        api=API([{'posts':[post(None,'2026-11-04T04:10:00Z')],'cursor':'two'}])
        result=collect_task(store,api,tid,START,END)
        assert result['reason']=='no_task_new_uris' and len(api.calls)==1
    with Store(path) as store:
        api=API([])
        assert collect_task(store,api,tid,START,END)['reason']=='no_task_new_uris'
        assert api.calls==[]


def test_submicrosecond_inversion_is_warned_without_stopping(tmp_path):
    with Store(tmp_path/'db') as store:
        tid=task(store)
        api=API([{'posts':[post('a','2026-11-04T04:30:00.123456001Z'),post('b','2026-11-04T04:30:00.123456002Z')],'hitsTotal':2}])
        result=collect_task(store,api,tid,START,END)
        assert result['state']=='complete_reported'
        warning=store.conn.execute("SELECT count,details_json FROM page_warnings WHERE kind='nonmonotonic_declared_time'").fetchone()
        assert warning is not None and warning[0]==1
        assert json.loads(warning[1])['pairs']==[[0,1]]
        assert [row[0] for row in store.conn.execute('SELECT created_at_raw FROM page_records ORDER BY record_index')]==['2026-11-04T04:30:00.123456001Z','2026-11-04T04:30:00.123456002Z']


@pytest.mark.parametrize('first,second,inverted',[
    ('2026-11-04T04:30:00.123456001Z','2026-11-04T04:30:00.123456002Z',True),
    ('2026-11-04T04:30:00.123456002Z','2026-11-04T04:30:00.123456001Z',False),
    ('2026-11-04T04:30:00.123456Z','2026-11-04T04:30:00.123456000Z',False),
    ('2026-11-04T04:30:00.1Z','2026-11-04T04:30:00.10Z',False),
    ('2026-11-04T04:30:00Z','2026-11-04T04:30:00.000Z',False),
    ('2026-11-04T04:30:00.000000009Z','2026-11-04T04:30:00.00000001Z',True),
    ('2026-11-03T23:30:00.123456001-05:00','2026-11-04T04:30:00.123456002Z',True),
    ('2026-11-03T23:30:00.123456-05:00','2026-11-04T05:30:00.123456000+01:00',False),
    ('2026-11-04T04:29:59.999999999Z','2026-11-04T04:30:00Z',True),
])
def test_precise_warning_keys_and_offset_equivalence(tmp_path,first,second,inverted):
    with Store(tmp_path/'db') as store:
        tid=task(store)
        api=API([{'posts':[post('a',first),post('b',second)],'hitsTotal':2}])
        assert collect_task(store,api,tid,START,END)['state']=='complete_reported'
        count=store.conn.execute("SELECT COALESCE(SUM(count),0) FROM page_warnings WHERE kind='nonmonotonic_declared_time'").fetchone()[0]
        assert count==int(inverted)


def test_submicrosecond_inter_page_warning_survives_restart(tmp_path):
    path=tmp_path/'db'
    with Store(path) as store:
        tid=task(store)
        api=API([{'posts':[post('a','2026-11-03T23:30:00.123456001-05:00')],'cursor':'opaque','hitsTotal':2}])
        collect_task(store,api,tid,START,END,max_pages=1)
    with Store(path) as store:
        api=API([{'posts':[post('b','2026-11-04T04:30:00.123456002Z')],'hitsTotal':2}])
        result=collect_task(store,api,tid,START,END)
        assert result['state']=='complete_reported' and len(api.calls)==1
        warning=store.conn.execute("SELECT count,details_json FROM page_warnings WHERE kind='nonmonotonic_declared_time_across_pages'").fetchone()
        assert warning[0]==1
        first_page=store.conn.execute('SELECT MIN(page_id) FROM page_audit').fetchone()[0]
        assert json.loads(warning[1])['previous_page_id']==first_page
        assert store.conn.execute('SELECT last_created_at FROM page_time_bounds ORDER BY page_id LIMIT 1').fetchone()[0]=='2026-11-04T04:30:00.123456001Z'
