import sqlite3

import pytest

from collector.scheduler import initialize_run, run_collection, snapshot
from collector.storage import Store, merge_status


def config(**kwargs):
    return dict(start_date='2026-11-03', end_date='2026-11-03', keywords=['one'], **kwargs)


def record(uri, count=1, author='did:plc:a', text='text'):
    return dict(post_uri=uri, author_did=author, created_at_utc='2026-11-03T06:00:00Z',
                text=text, valid=1, text_valid=1, like_count=count, post_cid='cid')


def populate(store):
    r1=initialize_run(store,config())
    r2=initialize_run(store,config())
    t1=store.conn.execute('SELECT task_id FROM tasks WHERE run_id=?',(r1,)).fetchone()[0]
    t2=store.conn.execute('SELECT task_id FROM tasks WHERE run_id=?',(r2,)).fetchone()[0]
    store.record_page(t1,[record('a'),record('a',4),record('b')],'next',3,'first')
    store.record_page(t1,[record('b',2),record('c')],None,3,'second')
    store.record_page(t2,[record('a',2,'did:plc:b',None)],None,1,'third')
    return r1,r2


def rows(store, table, columns):
    return [tuple(row) for row in store.conn.execute('SELECT '+columns+' FROM '+table+' ORDER BY rowid')]


def test_deferred_restart_and_equivalence(tmp_path, monkeypatch):
    monkeypatch.setattr('collector.storage.now',lambda:'2026-12-01T00:00:00+00:00')
    tables={'posts':'post_uri,author_did,created_at_utc,valid,text_valid,data_json,observed_at',
            'post_hits':'post_uri,task_id,run_id,page_id',
            'post_keyword':'post_uri,keyword_id,first_run,last_run,hit_count',
            'post_run_quality':'post_uri,run_id,valid,text_valid',
            'post_observations':'post_uri,post_cid,observed_at,data_json',
            'page_audit':'task_id,task_new,global_new'}
    with Store(tmp_path/'live.sqlite') as live:
        populate(live)
        expected={table:rows(live,table,cols) for table,cols in tables.items()}
    path=tmp_path/'deferred.sqlite'
    with Store(path) as deferred:
        deferred.merge_mode='deferred'
        r1,r2=populate(deferred)
        status=merge_status(deferred.conn,r1)
        assert status['pending_pages']==2 and status['pending_records']==5
        assert merge_status(deferred.conn,r2)['project_pending_pages']==3
        assert snapshot(deferred,r1)['counts']['unique_posts'] is None
        assert deferred.conn.execute('SELECT COUNT(*) FROM posts').fetchone()[0]==0
    with Store(path) as deferred:
        assert deferred.materialize_pending(1)==1
        assert merge_status(deferred.conn,r1)['pending_pages']==1
        deferred.drain_pending()
        assert deferred.materialize_pending()==0
        assert merge_status(deferred.conn,r2)['project_pending_pages']==0
        assert {table:rows(deferred,table,cols) for table,cols in tables.items()}==expected


def test_materialization_rollback_and_live_switch(tmp_path,monkeypatch):
    with Store(tmp_path/'rollback.sqlite') as store:
        run=initialize_run(store,config())
        task=store.conn.execute('SELECT task_id FROM tasks WHERE run_id=?',(run,)).fetchone()[0]
        store.merge_mode='deferred'
        store.record_page(task,[record('a')],'next',2,'one')
        original=store._merge_records
        def fail(*args):
            original(*args)
            raise sqlite3.OperationalError('disk full')
        monkeypatch.setattr(store,'_merge_records',fail)
        with pytest.raises(sqlite3.OperationalError):
            store.materialize_pending()
        assert merge_status(store.conn,run)['pending_pages']==1
        assert store.conn.execute('SELECT COUNT(*) FROM posts').fetchone()[0]==0
        monkeypatch.setattr(store,'_merge_records',original)
        store.merge_mode='realtime'
        assert store.record_page(task,[record('a',2),record('b')],None,2,'two')==(1,1)
        assert merge_status(store.conn,run)['pending_pages']==0


def test_no_snapshot_and_budget_guard(tmp_path,monkeypatch):
    class API:
        def search(self,params):
            return dict(posts=[],hitsTotal=0)
    with Store(tmp_path/'worker.sqlite') as store:
        run=initialize_run(store,config())
        monkeypatch.setattr('collector.scheduler.snapshot',lambda *args:pytest.fail('unexpected snapshot'))
        store.merge_mode='deferred'
        assert run_collection(store,API(),run,return_snapshot=False) is None
        assert merge_status(store.conn,run)['pending_pages']==1
        budget=initialize_run(store,config(max_unique_posts=10))
        with pytest.raises(ValueError,match='实时归并'):
            run_collection(store,API(),budget,return_snapshot=False)


def test_failed_paused_merge_preserves_run_and_queue(tmp_path,monkeypatch):
    class API:
        def search(self,params):
            return dict(posts=[],hitsTotal=0)
    with Store(tmp_path/'paused.sqlite') as store:
        run=initialize_run(store,config())
        store.merge_mode='deferred'
        store.merge_trigger='paused'
        def fail(*args):
            raise sqlite3.OperationalError('disk full')
        monkeypatch.setattr(store,'materialize_pending',fail)
        run_collection(store,API(),run,return_snapshot=False)
        assert store.last_materialization_error=='OperationalError'
        assert store.conn.execute('SELECT state FROM runs WHERE run_id=?',(run,)).fetchone()[0]=='completed_reported'
        assert merge_status(store.conn,run)['pending_pages']==1


def test_budget_cache_tracks_updates_and_rollbacks(tmp_path):
    with Store(tmp_path/'budget.sqlite') as store:
        run=initialize_run(store,config(max_unique_posts=10))
        task=store.conn.execute('SELECT task_id FROM tasks WHERE run_id=?',(run,)).fetchone()[0]
        store.enable_valid_count_cache(run)
        store.record_page(task,[record('a'),record('b')],'next',2,'one')
        assert store.valid_count(run)==2
        def fail():
            raise ValueError('rollback')
        with pytest.raises(ValueError):
            store.record_page(task,[dict(record('a'),valid=0),record('c')],None,3,'two',fail_hook=fail)
        assert store.valid_count(run)==2
        store.record_page(task,[dict(record('a'),valid=0),record('c')],None,3,'two')
        assert store.valid_count(run)==2
        assert store.conn.execute('SELECT COUNT(*) FROM post_run_quality WHERE run_id=? AND valid=1',(run,)).fetchone()[0]==2


def test_light_snapshot_and_legacy_watermark(tmp_path):
    with Store(tmp_path/'watermark.sqlite') as store:
        run=initialize_run(store,config())
        task=store.conn.execute('SELECT task_id FROM tasks WHERE run_id=?',(run,)).fetchone()[0]
        store.record_page(task,[record('a')],'next',2,'one')
        # An older executable may append a page after a source rollback.
        with store.conn:
            store.conn.execute('INSERT INTO page_audit(run_id,task_id,page_number,returned_count) VALUES(?,?,?,?)',
                               (run,task,2,7))
        assert merge_status(store.conn,run,lightweight=True)['returned'] is None
        assert merge_status(store.conn,run)['returned']==8
        queries=[]
        store.conn.set_trace_callback(queries.append)
        state=snapshot(store,run,exact=False)
        store.conn.set_trace_callback(None)
        assert state['counts']['unique_posts'] is None
        assert not any('post_run_quality' in q or 'post_hits' in q or 'FROM posts' in q for q in queries)


def test_terminal_and_critical_quality_matches_full_classification(tmp_path):
    with Store(tmp_path/'quality.sqlite') as store:
        run=initialize_run(store,config())
        task=store.conn.execute('SELECT task_id FROM tasks WHERE run_id=?',(run,)).fetchone()[0]
        store.set_state(task,'running')
        for cursor,uri in [('next','a'),(None,'b')]:
            store.record_page(task,[record(uri)],cursor,2,uri)
            before=store.task(task)
            with store.transaction():
                store._refresh_task_quality(task)
            after=store.task(task)
            assert (before['execution_state'],before['coverage_quality'],before['review_priority']) == (
                after['execution_state'],after['coverage_quality'],after['review_priority'])
