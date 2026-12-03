import hashlib
import sqlite3
import time
from uuid import uuid4

import pytest

from collector.storage import Store, cursor_hash


def make_v5_database(path, duplicate_page=False):
    con=sqlite3.connect(path)
    statements=[
        'CREATE TABLE config_versions(config_id INTEGER PRIMARY KEY,snapshot_json TEXT NOT NULL,hash TEXT UNIQUE NOT NULL)',
        'CREATE TABLE runs(run_id INTEGER PRIMARY KEY,config_id INTEGER,started_at TEXT,state TEXT,search_requests INTEGER,reason TEXT)',
        'CREATE TABLE keywords(keyword_id TEXT PRIMARY KEY,q TEXT NOT NULL)',
        'CREATE TABLE tasks(task_id INTEGER PRIMARY KEY,run_id INTEGER,keyword_id TEXT,q TEXT,since TEXT,until TEXT,lang TEXT,state TEXT,cursor TEXT,page_count INTEGER,hits_first INTEGER,hits_last INTEGER,reason TEXT,UNIQUE(run_id,keyword_id,since,until,lang))',
        'CREATE TABLE posts(post_uri TEXT PRIMARY KEY,author_did TEXT,created_at_utc TEXT,valid INTEGER,text_valid INTEGER,data_json TEXT NOT NULL,observed_at TEXT)',
        'CREATE TABLE page_audit(page_id INTEGER PRIMARY KEY,run_id INTEGER,task_id INTEGER,page_number INTEGER,input_cursor_hash TEXT,output_cursor_hash TEXT,fingerprint TEXT,returned_count INTEGER,task_new INTEGER,global_new INTEGER,hits_total INTEGER,http_status INTEGER,elapsed_seconds REAL,observed_at TEXT,anomaly TEXT)',
        'CREATE TABLE post_hits(post_uri TEXT,task_id INTEGER,run_id INTEGER,page_id INTEGER,PRIMARY KEY(post_uri,task_id))',
        'CREATE TABLE run_control(run_id INTEGER PRIMARY KEY,config_json TEXT NOT NULL,active_seconds REAL DEFAULT 0,last_active_at TEXT)',
        'CREATE TABLE request_metrics(run_id INTEGER PRIMARY KEY,probe_search_calls INTEGER DEFAULT 0,pagination_search_calls INTEGER DEFAULT 0,logical_search_calls INTEGER DEFAULT 0,http_calls INTEGER DEFAULT 0,login_calls INTEGER DEFAULT 0,refresh_calls INTEGER DEFAULT 0,failed_calls INTEGER DEFAULT 0)',
        'CREATE TABLE errors(error_id INTEGER PRIMARY KEY,run_id INTEGER,task_id INTEGER,kind TEXT,created_at TEXT)',
        'CREATE TABLE task_plans(task_id INTEGER PRIMARY KEY,parent_task_id INTEGER,local_date TEXT,depth INTEGER,probe_source INTEGER DEFAULT 0,rule_version INTEGER DEFAULT 1,initial_minutes INTEGER)',
        'CREATE TABLE daily_plans(run_id INTEGER,keyword_id TEXT,local_date TEXT,since TEXT,until TEXT,root_task_id INTEGER,PRIMARY KEY(run_id,keyword_id,local_date))',
        'CREATE TABLE post_run_quality(post_uri TEXT,run_id INTEGER,valid INTEGER,text_valid INTEGER,PRIMARY KEY(post_uri,run_id))',
    ]
    for statement in statements: con.execute(statement)
    con.execute('INSERT INTO config_versions VALUES(1,"{}","legacy-hash")')
    con.execute("INSERT INTO runs VALUES(1,1,'2026-12-02T00:00:00Z','failed',22,'malformed_or_unknown_response')")
    con.execute("INSERT INTO keywords VALUES('kw','midterm')")
    con.execute("INSERT INTO tasks VALUES(122,1,'kw','midterm','2026-10-10T04:00:00Z','2026-10-11T04:00:00Z',NULL,'failed','private-cursor-sentinel',2,2,2,'malformed_or_unknown_response')")
    con.execute("INSERT INTO tasks VALUES(123,1,'kw','midterms','2026-10-11T04:00:00Z','2026-10-12T04:00:00Z',NULL,'incomplete',NULL,1,20,20,'reported_count_discrepancy')")
    con.execute("INSERT INTO run_control(run_id,config_json) VALUES(1,'{}')")
    con.execute('INSERT INTO request_metrics(run_id,logical_search_calls,http_calls) VALUES(1,22,22)')
    first=cursor_hash('synthetic-page-cursor-1')
    second=cursor_hash('private-cursor-sentinel')
    pages=[
        (1,122,1,None,first,'fp-1',1,1,1,2,200,0.1,'2026-12-02T00:00:00Z',None),
        (1,122,2,first,second,'fp-2',1,1,1,2,200,0.1,'2026-12-02T00:00:01Z',None),
        (1,123,1,None,None,'fp-3',20,10,10,20,200,0.1,'2026-12-02T00:00:02Z',None),
    ]
    if duplicate_page:
        pages.append((1,123,1,None,None,'fp-duplicate',10,10,0,10,200,0.1,'2026-12-02T00:00:03Z',None))
    con.executemany('INSERT INTO page_audit(run_id,task_id,page_number,input_cursor_hash,output_cursor_hash,fingerprint,returned_count,task_new,global_new,hits_total,http_status,elapsed_seconds,observed_at,anomaly) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)',pages)
    page_id=con.execute('SELECT page_id FROM page_audit WHERE task_id=123').fetchone()[0]
    for index in range(10):
        uri='at://did:plc:synthetic/app.bsky.feed.post/%s'%index
        con.execute('INSERT INTO posts VALUES(?,NULL,NULL,0,0,?,?)',(uri,'{}','2026-12-02T00:00:02Z'))
        con.execute('INSERT INTO post_hits VALUES(?,?,?,?)',(uri,123,1,page_id))
    con.execute("INSERT INTO errors VALUES(1,1,122,'malformed_or_unknown_response','2026-12-02T00:01:00Z')")
    con.execute('PRAGMA user_version=5')
    con.commit(); con.close()


def test_v5_migration_preserves_rows_and_derives_exhausted_without_rewriting_state(tmp_path):
    path=tmp_path/'legacy.sqlite3'
    make_v5_database(path)
    with Store(path) as store:
        assert store.conn.execute('PRAGMA user_version').fetchone()[0]==6
        assert store.conn.execute('SELECT COUNT(*) FROM tasks').fetchone()[0]==2
        assert store.conn.execute('SELECT COUNT(*) FROM page_audit').fetchone()[0]==3
        failed=store.task(122)
        assert (failed['state'],failed['reason'],failed['page_count'])==('failed','malformed_or_unknown_response',2)
        assert failed['execution_state']=='interrupted'
        assert store.conn.execute('SELECT cursor IS NOT NULL FROM tasks WHERE task_id=122').fetchone()[0]
        discrepancy=store.task(123)
        assert (discrepancy['state'],discrepancy['reason'])==('incomplete','reported_count_discrepancy')
        assert discrepancy['execution_state']=='cursor_exhausted'
        assert discrepancy['coverage_quality']=='exhausted_large_gap'
        assert discrepancy['chain_generation']==0
        page=store.conn.execute('SELECT raw_count,parsed_count,quarantined_count FROM page_audit WHERE task_id=123').fetchone()
        assert tuple(page)==(None,None,None)
        assert store.conn.execute('SELECT policy_json FROM run_control WHERE run_id=1').fetchone()[0]=='{}'
        assert store.conn.execute('SELECT COUNT(*) FROM request_attempts').fetchone()[0]==0
        assert store.conn.execute('PRAGMA foreign_key_check').fetchall()==[]
        with pytest.raises(sqlite3.IntegrityError):
            store.conn.execute("INSERT INTO page_audit(run_id,task_id,page_number) VALUES(1,123,1)")
    backups=[path for path in tmp_path.glob('legacy.sqlite3.backup-v5-*')
             if not path.name.endswith(('-wal','-shm','-journal'))]
    assert len(backups)==1
    with Store(path) as reopened:
        assert reopened.conn.execute('PRAGMA user_version').fetchone()[0]==6
        assert reopened.conn.execute('SELECT COUNT(*) FROM page_audit').fetchone()[0]==3


def test_duplicate_legacy_page_identity_rolls_back_v6_ddl_and_keeps_v5(tmp_path):
    path=tmp_path/'duplicate.sqlite3'
    make_v5_database(path,duplicate_page=True)
    with pytest.raises(ValueError,match='重复分页审计身份'):
        Store(path)
    con=sqlite3.connect(path)
    try:
        assert con.execute('PRAGMA user_version').fetchone()[0]==5
        assert 'execution_state' not in {r[1] for r in con.execute('PRAGMA table_info(tasks)')}
        assert con.execute("SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='request_attempts'").fetchone()[0]==0
        assert con.execute('SELECT COUNT(*) FROM page_audit').fetchone()[0]==4
    finally:
        con.close()


def test_attempt_page_quarantine_and_wait_records_are_atomic_and_redacted(tmp_path):
    path=tmp_path/'new.sqlite3'
    with Store(path) as store:
        run=store.create_run({'study_start':'2026-11-04T04:00:00Z','study_end':'2026-11-04T05:00:00Z'})
        task=store.add_task(run,'kw','midterm','2026-11-04T04:00:00Z','2026-11-04T05:00:00Z')
        store.conn.execute('INSERT INTO request_metrics(run_id) VALUES(?)',(run,))
        aid=uuid4().hex
        attempt=store.begin_attempt(task,aid)
        assert (attempt['page_number'],attempt['attempt_number'],attempt['chain_generation'])==(1,1,0)
        store.update_attempt(aid,outcome='response_received',http_status=200,http_attempt_count=1,content_type_class='json')
        valid={'post_uri':'at://did:plc:test/app.bsky.feed.post/1','author_did':'did:plc:test',
               'created_at_utc':None,'valid':0,'text_valid':0,'text':None}
        invalid={'post_uri':None,'author_did':None,'created_at_utc':None,'valid':0,'text_valid':0,'text':None}
        store.record_page(task,[valid,invalid],'next-page',10,'page-fingerprint',raw_posts=[{'uri':valid['post_uri']},{'record':{'text':'synthetic'}}],attempt_id=aid)
        page=store.conn.execute('SELECT page_id,attempt_id,raw_count,parsed_count,quarantined_count FROM page_audit WHERE task_id=?',(task,)).fetchone()
        assert tuple(page[1:])==(aid,2,1,1)
        attempt_row=store.conn.execute('SELECT outcome,committed_page_id,cursor_hash FROM request_attempts WHERE attempt_id=?',(aid,)).fetchone()
        assert attempt_row['outcome']=='committed' and attempt_row['committed_page_id']==page['page_id']
        assert attempt_row['cursor_hash'] is None
        quarantine=store.conn.execute('SELECT reason_kind,field_path,length(record_sha256) FROM quarantine_records WHERE page_id=?',(page['page_id'],)).fetchone()
        assert tuple(quarantine)==('missing_post_uri','post.uri',64)
        assert store.conn.execute('SELECT committed_pages,quarantined_records FROM request_metrics WHERE run_id=?',(run,)).fetchone()[:]==(1,1)
        wait=store.begin_access_wait(run,'rate_limited_429',deadline_utc=time.time()+60,automatic_authorized=True,
                                     task_id=task,attempt_id=aid,attempt_number=1)
        store.finish_access_wait(wait,'cancelled','paused_manual')
        assert store.conn.execute('SELECT status,outcome,automatic_authorized FROM access_waits WHERE wait_id=?',(wait,)).fetchone()[:]==('cancelled','paused_manual',1)

        task2=store.add_task(run,'kw2','midterms','2026-11-04T04:00:00Z','2026-11-04T05:00:00Z')
        aid2=uuid4().hex
        store.begin_attempt(task2,aid2)
        bad_uri={'post_uri':'not-a-valid-at-uri','author_did':None,'created_at_utc':None,
                 'valid':0,'text_valid':0,'text':None}
        digest=hashlib.sha256(b'synthetic-invalid-uri').hexdigest()
        store.record_page(task2,[bad_uri],None,1,'quarantine-page',attempt_id=aid2,
                          raw_posts=[{'uri':'not-a-valid-at-uri'}],
                          quarantine=[dict(record_index=0,reason_kind='invalid_post_uri',field_path='post.uri',record_sha256=digest)])
        assert store.conn.execute('SELECT COUNT(*) FROM posts WHERE post_uri=?',(bad_uri['post_uri'],)).fetchone()[0]==0
        assert store.conn.execute('SELECT COUNT(*) FROM post_hits WHERE task_id=?',(task2,)).fetchone()[0]==0
        page2=store.conn.execute('SELECT raw_count,parsed_count,quarantined_count FROM page_audit WHERE task_id=?',(task2,)).fetchone()
        assert tuple(page2)==(1,0,1)


def test_uncommitted_page_failure_keeps_attempt_but_rolls_back_page_side_effects(tmp_path):
    path=tmp_path/'rollback.sqlite3'
    with Store(path) as store:
        run=store.create_run({'study_start':'2026-11-04T04:00:00Z','study_end':'2026-11-04T05:00:00Z'})
        task=store.add_task(run,'kw','midterm','2026-11-04T04:00:00Z','2026-11-04T05:00:00Z')
        aid=uuid4().hex
        store.begin_attempt(task,aid)
        record={'post_uri':'at://did:plc:test/app.bsky.feed.post/2','author_did':'did:plc:test',
                'created_at_utc':None,'valid':0,'text_valid':0,'text':None}
        with pytest.raises(RuntimeError):
            store.record_page(task,[record],'next',1,'rollback-fingerprint',attempt_id=aid,
                              fail_hook=lambda:(_ for _ in ()).throw(RuntimeError('synthetic failure')))
        assert store.conn.execute('SELECT COUNT(*) FROM page_audit').fetchone()[0]==0
        assert store.conn.execute('SELECT COUNT(*) FROM posts').fetchone()[0]==0
        assert store.conn.execute('SELECT COUNT(*) FROM post_hits').fetchone()[0]==0
        assert store.conn.execute('SELECT outcome,committed_page_id FROM request_attempts WHERE attempt_id=?',(aid,)).fetchone()[:]==('started',None)
        assert store.task(task)['page_count']==0
