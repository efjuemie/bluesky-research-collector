"""SQLite page-level commits. Each Store belongs to exactly one thread."""
import hashlib
import json
import os
import sqlite3
import time
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path

from .auth import FileLock
from .parser import json_value


def now():
    return datetime.now(timezone.utc).isoformat()


SCHEMA = '''
CREATE TABLE IF NOT EXISTS project_meta(key TEXT PRIMARY KEY,value TEXT);
CREATE TABLE IF NOT EXISTS config_versions(config_id INTEGER PRIMARY KEY, snapshot_json TEXT NOT NULL,hash TEXT UNIQUE NOT NULL);
CREATE TABLE IF NOT EXISTS runs(run_id INTEGER PRIMARY KEY,config_id INTEGER REFERENCES config_versions,started_at TEXT,state TEXT DEFAULT 'running',search_requests INTEGER DEFAULT 0,reason TEXT);
CREATE TABLE IF NOT EXISTS keywords(keyword_id TEXT PRIMARY KEY,q TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS tasks(task_id INTEGER PRIMARY KEY,run_id INTEGER REFERENCES runs,keyword_id TEXT REFERENCES keywords,q TEXT,since TEXT,until TEXT,lang TEXT,state TEXT DEFAULT 'pending',cursor TEXT,page_count INTEGER DEFAULT 0,hits_first INTEGER,hits_last INTEGER,reason TEXT,execution_state TEXT NOT NULL DEFAULT 'pending',coverage_quality TEXT NOT NULL DEFAULT 'pending',review_priority INTEGER NOT NULL DEFAULT 0,chain_generation INTEGER NOT NULL DEFAULT 0,UNIQUE(run_id,keyword_id,since,until,lang));
CREATE TABLE IF NOT EXISTS posts(post_uri TEXT PRIMARY KEY,author_did TEXT,created_at_utc TEXT,valid INTEGER,text_valid INTEGER,data_json TEXT NOT NULL,observed_at TEXT);
CREATE TABLE IF NOT EXISTS post_keyword(post_uri TEXT REFERENCES posts,keyword_id TEXT REFERENCES keywords,first_run INTEGER REFERENCES runs,last_run INTEGER REFERENCES runs,hit_count INTEGER DEFAULT 1,PRIMARY KEY(post_uri,keyword_id));
CREATE TABLE IF NOT EXISTS page_audit(page_id INTEGER PRIMARY KEY,run_id INTEGER REFERENCES runs,task_id INTEGER REFERENCES tasks,page_number INTEGER,input_cursor_hash TEXT,output_cursor_hash TEXT,fingerprint TEXT,returned_count INTEGER,task_new INTEGER,global_new INTEGER,hits_total INTEGER,http_status INTEGER,elapsed_seconds REAL,observed_at TEXT,anomaly TEXT,attempt_id TEXT,chain_generation INTEGER NOT NULL DEFAULT 0,raw_count INTEGER,parsed_count INTEGER,quarantined_count INTEGER);
CREATE TABLE IF NOT EXISTS page_captures(page_id INTEGER PRIMARY KEY REFERENCES page_audit,raw_count INTEGER NOT NULL,captured_at TEXT NOT NULL,warning_scan_version INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS page_records(page_id INTEGER REFERENCES page_audit,record_index INTEGER,post_uri TEXT,created_at_raw TEXT,indexed_at TEXT,record_json TEXT NOT NULL,PRIMARY KEY(page_id,record_index));
CREATE TABLE IF NOT EXISTS page_warnings(warning_id INTEGER PRIMARY KEY,page_id INTEGER REFERENCES page_audit,kind TEXT NOT NULL,count INTEGER NOT NULL,created_at TEXT NOT NULL,details_json TEXT NOT NULL,UNIQUE(page_id,kind));
CREATE INDEX IF NOT EXISTS warnings_page ON page_warnings(page_id,kind);
CREATE TABLE IF NOT EXISTS page_time_bounds(page_id INTEGER PRIMARY KEY REFERENCES page_audit,first_created_at TEXT,last_created_at TEXT);
CREATE TABLE IF NOT EXISTS post_hits(post_uri TEXT REFERENCES posts,task_id INTEGER REFERENCES tasks,run_id INTEGER REFERENCES runs,page_id INTEGER REFERENCES page_audit,PRIMARY KEY(post_uri,task_id));
CREATE TABLE IF NOT EXISTS post_observations(observation_id INTEGER PRIMARY KEY,post_uri TEXT REFERENCES posts,post_cid TEXT,observed_at TEXT,data_json TEXT);
CREATE TABLE IF NOT EXISTS errors(error_id INTEGER PRIMARY KEY,run_id INTEGER,task_id INTEGER,kind TEXT,created_at TEXT,attempt_id TEXT);
CREATE INDEX IF NOT EXISTS errors_run_task ON errors(run_id,task_id);
CREATE TABLE IF NOT EXISTS error_details(error_id INTEGER PRIMARY KEY REFERENCES errors,diagnostic_json TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS invalid_records(record_id INTEGER PRIMARY KEY,page_id INTEGER REFERENCES page_audit,data_json TEXT);
CREATE TABLE IF NOT EXISTS request_attempts(attempt_id TEXT PRIMARY KEY,run_id INTEGER NOT NULL REFERENCES runs,task_id INTEGER NOT NULL REFERENCES tasks,page_number INTEGER NOT NULL,chain_generation INTEGER NOT NULL DEFAULT 0,attempt_number INTEGER NOT NULL,cursor_hash TEXT,request_category TEXT NOT NULL DEFAULT 'search',started_at TEXT NOT NULL,completed_at TEXT,outcome TEXT NOT NULL DEFAULT 'started',http_status INTEGER,exception_class TEXT,error_kind TEXT,sdk_version TEXT,pydantic_version TEXT,field_path TEXT,error_type TEXT,content_type_class TEXT,response_bytes INTEGER,http_attempt_count INTEGER,retry_allowed INTEGER NOT NULL DEFAULT 0,retry_count INTEGER NOT NULL DEFAULT 0,next_retry_at TEXT,disposition TEXT,committed_page_id INTEGER REFERENCES page_audit,UNIQUE(run_id,task_id,chain_generation,page_number,attempt_number));
CREATE INDEX IF NOT EXISTS request_attempts_run ON request_attempts(run_id,started_at);
CREATE TABLE IF NOT EXISTS access_waits(wait_id INTEGER PRIMARY KEY,run_id INTEGER REFERENCES runs,task_id INTEGER REFERENCES tasks,attempt_id TEXT REFERENCES request_attempts,reason TEXT NOT NULL,started_at TEXT NOT NULL,deadline_utc REAL,automatic_authorized INTEGER NOT NULL DEFAULT 0,attempt_number INTEGER NOT NULL DEFAULT 1,status TEXT NOT NULL DEFAULT 'waiting',ended_at TEXT,outcome TEXT);
CREATE INDEX IF NOT EXISTS access_waits_run ON access_waits(run_id,started_at);
CREATE TABLE IF NOT EXISTS quarantine_records(quarantine_id INTEGER PRIMARY KEY,page_id INTEGER NOT NULL REFERENCES page_audit,record_index INTEGER NOT NULL,reason_kind TEXT NOT NULL,field_path TEXT,record_sha256 TEXT NOT NULL,created_at TEXT NOT NULL,UNIQUE(page_id,record_index));
CREATE INDEX IF NOT EXISTS posts_author_time ON posts(author_did,created_at_utc);
CREATE INDEX IF NOT EXISTS posts_time ON posts(created_at_utc);
CREATE INDEX IF NOT EXISTS hits_task ON post_hits(task_id,post_uri);
CREATE INDEX IF NOT EXISTS tasks_state ON tasks(state,keyword_id);
CREATE INDEX IF NOT EXISTS audit_run_task ON page_audit(run_id,task_id);
CREATE TABLE IF NOT EXISTS daily_plans(run_id INTEGER REFERENCES runs,keyword_id TEXT REFERENCES keywords,local_date TEXT,since TEXT,until TEXT,root_task_id INTEGER REFERENCES tasks,PRIMARY KEY(run_id,keyword_id,local_date));
CREATE TABLE IF NOT EXISTS task_plans(task_id INTEGER PRIMARY KEY REFERENCES tasks,parent_task_id INTEGER REFERENCES tasks,local_date TEXT,depth INTEGER,probe_source INTEGER DEFAULT 0,rule_version INTEGER DEFAULT 1,initial_minutes INTEGER);
CREATE INDEX IF NOT EXISTS task_plan_parent ON task_plans(parent_task_id);
CREATE TABLE IF NOT EXISTS run_control(run_id INTEGER PRIMARY KEY REFERENCES runs,config_json TEXT NOT NULL,active_seconds REAL DEFAULT 0,last_active_at TEXT,policy_json TEXT NOT NULL DEFAULT '{}');
CREATE TABLE IF NOT EXISTS request_metrics(run_id INTEGER PRIMARY KEY REFERENCES runs,probe_search_calls INTEGER DEFAULT 0,pagination_search_calls INTEGER DEFAULT 0,logical_search_calls INTEGER DEFAULT 0,http_calls INTEGER DEFAULT 0,login_calls INTEGER DEFAULT 0,refresh_calls INTEGER DEFAULT 0,failed_calls INTEGER DEFAULT 0,response_decode_failures INTEGER,sdk_validation_failures INTEGER,application_parse_failures INTEGER,quarantined_records INTEGER,committed_pages INTEGER,replayed_requests INTEGER,rate_limit_events INTEGER,retry_attempts INTEGER,waiting_seconds INTEGER);
CREATE TABLE IF NOT EXISTS post_run_quality(post_uri TEXT REFERENCES posts,run_id INTEGER REFERENCES runs,valid INTEGER,text_valid INTEGER,PRIMARY KEY(post_uri,run_id));
CREATE TABLE IF NOT EXISTS run_events(event_id INTEGER PRIMARY KEY,run_id INTEGER REFERENCES runs,kind TEXT,created_at TEXT,details_json TEXT);
CREATE TABLE IF NOT EXISTS pending_pages(page_id INTEGER PRIMARY KEY REFERENCES page_audit,records_json TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS pending_task_hits(task_id INTEGER NOT NULL REFERENCES tasks,post_uri TEXT NOT NULL,page_id INTEGER NOT NULL REFERENCES pending_pages,PRIMARY KEY(task_id,post_uri));
CREATE INDEX IF NOT EXISTS pending_hits_page ON pending_task_hits(page_id);
CREATE TABLE IF NOT EXISTS materialization_control(id INTEGER PRIMARY KEY CHECK(id=1),last_materialized_at TEXT,total_pages INTEGER,returned INTEGER,last_page_id INTEGER,pending_pages INTEGER NOT NULL DEFAULT 0,pending_records INTEGER NOT NULL DEFAULT 0);
CREATE TABLE IF NOT EXISTS merge_run_status(run_id INTEGER PRIMARY KEY REFERENCES runs,total_pages INTEGER NOT NULL,returned INTEGER NOT NULL,pending_pages INTEGER NOT NULL DEFAULT 0,pending_records INTEGER NOT NULL DEFAULT 0);
INSERT OR IGNORE INTO materialization_control(id) VALUES(1);
'''


def merge_status(conn, run_id=None, lightweight=False):
    """Pending pages contain normalized evidence in original commit order."""
    has_control=conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='materialization_control'").fetchone()
    control=conn.execute('SELECT * FROM materialization_control WHERE id=1').fetchone() if has_control else None
    row=conn.execute('SELECT * FROM merge_run_status WHERE run_id=?',(run_id,)).fetchone() if control and run_id is not None else control
    if row is None or row['total_pages'] is None:
        if lightweight:
            total=returned=None
        else:
            where=' WHERE run_id=?' if run_id is not None else ''
            args=(run_id,) if run_id is not None else ()
            total,returned=conn.execute('SELECT COUNT(*),COALESCE(SUM(returned_count),0) FROM page_audit'+where,args).fetchone()
        pending=records=0
    else:
        total,returned,pending,records=(row[k] for k in ('total_pages','returned','pending_pages','pending_records'))
        latest=conn.execute('SELECT COALESCE(MAX(page_id),0) FROM page_audit').fetchone()[0]
        if control and control['last_page_id'] is not None and latest>control['last_page_id']:
            if lightweight:
                total=returned=None
            else:
                extra_where=' AND run_id=?' if run_id is not None else ''
                extra_args=(control['last_page_id'],run_id) if run_id is not None else (control['last_page_id'],)
                extra=conn.execute('SELECT COUNT(*),COALESCE(SUM(returned_count),0) FROM page_audit WHERE page_id>?'+extra_where,extra_args).fetchone()
                total+=extra[0]
                returned+=extra[1]
    return dict(pending_pages=pending,pending_records=records,materialized_pages=total-pending if total is not None else None,
                last_materialized_at=control['last_materialized_at'] if control else None,
                returned=returned,project_pending_pages=control['pending_pages'] if control else 0)


def public_post(value):
    """Keep public PostView data only; viewer is account-specific state."""
    if isinstance(value,list):
        return [public_post(item) for item in value]
    if not isinstance(value,dict):
        return value
    public_keys={'uri','cid','record','author','indexedAt','likeCount','replyCount','repostCount','quoteCount','embed','labels','threadgate'}
    def strip_viewer(item):
        if isinstance(item,dict):
            return {key:strip_viewer(part) for key,part in item.items() if key != 'viewer'}
        if isinstance(item,list):
            return [strip_viewer(part) for part in item]
        return item
    return strip_viewer({key:part for key,part in value.items() if key in public_keys})


def cursor_hash(value):
    return hashlib.sha256(value.encode()).hexdigest() if value else None


def is_zero_http_user_pause(conn, attempt):
    """Identify a current pause marker or a fully evidenced historical pause."""
    from .diagnostics import is_pause_before_http_diagnostic
    zero_http_pause=(attempt['request_category']=='search' and attempt['error_kind']=='paused_by_user' and
                     attempt['http_status'] is None and type(attempt['http_attempt_count']) is int and
                     attempt['http_attempt_count']==0 and attempt['exception_class']=='CollectorError')
    if not zero_http_pause:
        return False
    if (zero_http_pause and attempt['outcome']=='paused' and attempt['disposition']=='paused_by_user'):
        return type(attempt['response_bytes']) is int and attempt['response_bytes']==0
    if (attempt['outcome']!='failed' or attempt['response_bytes'] is not None and
            (type(attempt['response_bytes']) is not int or attempt['response_bytes']!=0)):
        return False
    error=conn.execute('''SELECT e.kind,d.diagnostic_json FROM errors e JOIN error_details d USING(error_id)
        WHERE e.attempt_id=? ORDER BY e.error_id DESC LIMIT 1''',(attempt['attempt_id'],)).fetchone()
    if not error or error['kind']!='malformed_or_unknown_response':
        return False
    try:
        diagnostic=json.loads(error['diagnostic_json'])
    except (TypeError,ValueError):
        return False
    return is_pause_before_http_diagnostic(diagnostic)


def real_search_attempt_count(conn, run_id, task_id, chain_generation, page_number):
    """Count real search attempts, omitting proven zero-HTTP user pauses."""
    rows=conn.execute('''SELECT a.*
        FROM request_attempts a WHERE a.run_id=? AND a.task_id=? AND a.chain_generation=? AND a.page_number=?
        ORDER BY a.attempt_number''',(run_id,task_id,chain_generation,page_number)).fetchall()
    return sum(not is_zero_http_user_pause(conn,row) for row in rows)


def transient_tail_attempt_released(conn, run_id, attempt_id):
    """Verify that one controlled-tail reservation ended before any HTTP send."""
    from .diagnostics import is_pause_before_http_diagnostic
    starts=conn.execute('''SELECT event_id,details_json FROM run_events WHERE run_id=?
        AND kind='transient_tail_review_started' AND json_valid(details_json)
        AND json_extract(details_json,'$.attempt_id')=?''',(run_id,attempt_id)).fetchall()
    releases=conn.execute('''SELECT event_id,details_json FROM run_events WHERE run_id=?
        AND kind='transient_tail_review_released' AND json_valid(details_json)
        AND json_extract(details_json,'$.attempt_id')=?''',(run_id,attempt_id)).fetchall()
    if len(starts)!=1 or len(releases)!=1 or releases[0]['event_id']<=starts[0]['event_id']:
        return False
    try:
        start=json.loads(starts[0]['details_json'])
        release=json.loads(releases[0]['details_json'])
    except (TypeError,ValueError):
        return False
    attempt=conn.execute('SELECT * FROM request_attempts WHERE attempt_id=?',(attempt_id,)).fetchone()
    return bool(attempt and is_zero_http_user_pause(conn,attempt) and
        (attempt['run_id'],attempt['task_id'],attempt['chain_generation'],attempt['page_number'],attempt['cursor_hash']) ==
        (run_id,start.get('task_id'),start.get('chain_generation'),start.get('page_number'),start.get('cursor_hash')) and
        is_pause_before_http_diagnostic(release.get('diagnostic')))


def active_transient_tail_reviews(conn, run_id, task_id=None):
    """Return started tail reviews whose one network attempt was not released."""
    sql='''SELECT details_json FROM run_events WHERE run_id=? AND kind='transient_tail_review_started'
        ORDER BY event_id'''
    rows=conn.execute(sql,(run_id,)).fetchall()
    active=[]
    for row in rows:
        try:
            details=json.loads(row['details_json'] or '{}')
        except (TypeError,ValueError):
            details={}
        if task_id is not None and details.get('task_id')!=task_id:
            continue
        attempt_id=details.get('attempt_id')
        if not isinstance(attempt_id,str) or not transient_tail_attempt_released(conn,run_id,attempt_id):
            active.append(details)
    return active


def transient_tail_review_was_released(conn, run_id, task_id, chain_generation, page_number, cursor_digest):
    rows=conn.execute('''SELECT details_json FROM run_events WHERE run_id=?
        AND kind='transient_tail_review_started' AND json_valid(details_json)
        AND json_extract(details_json,'$.task_id')=?
        AND json_extract(details_json,'$.chain_generation')=?
        AND json_extract(details_json,'$.page_number')=?
        AND json_type(details_json,'$.cursor_hash') IS NOT NULL
        AND json_extract(details_json,'$.cursor_hash') IS ?''',
        (run_id,task_id,chain_generation,page_number,cursor_digest)).fetchall()
    for row in rows:
        try:
            attempt_id=json.loads(row['details_json']).get('attempt_id')
        except (TypeError,ValueError):
            attempt_id=None
        if isinstance(attempt_id,str) and transient_tail_attempt_released(conn,run_id,attempt_id):
            return True
    return False


class Store:
    def __init__(self, db_path, migration_hook=None):
        self.merge_mode = 'realtime'
        self.merge_trigger = 'manual'
        self.last_commit_seconds = None
        self.last_materialization_error = None
        self._resolved_error_tasks=set()
        self.path = Path(db_path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.lock = FileLock(str(self.path) + '.lock').acquire()
        try:
            # Keep the page-commit statements in SQLite's prepared statement cache.
            self.conn = sqlite3.connect(str(self.path), timeout=5, cached_statements=256)
            self.conn.row_factory = sqlite3.Row
            self.conn.create_function('cursor_sha256',1,cursor_hash,deterministic=True)
            self.conn.execute('PRAGMA foreign_keys=ON')
            self.conn.execute('PRAGMA journal_mode=WAL')
            self.conn.execute('PRAGMA busy_timeout=5000')
            version = self.conn.execute('PRAGMA user_version').fetchone()[0]
            if version not in (0, 1, 2, 3, 4, 5, 6):
                raise ValueError('未知数据库 schema 版本')
            if version in (1, 2, 3, 4, 5):
                backup_path = Path(str(self.path) + '.backup-v%s-%s' % (version, datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%f')))
                backup=sqlite3.connect(str(backup_path))
                try:
                    self.conn.backup(backup)
                finally:
                    backup.close()
                os.chmod(backup_path,0o600)
                with sqlite3.connect(str(backup_path)) as verify:
                    if verify.execute('PRAGMA integrity_check').fetchone()[0]!='ok':
                        raise ValueError('迁移前一致性备份完整性检查失败')
                    if verify.execute('PRAGMA foreign_key_check').fetchone():
                        raise ValueError('迁移前一致性备份外键检查失败')
            with self.conn:
                self.conn.execute('BEGIN')
                if version < 6 or not self.conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='pending_pages'").fetchone():
                    for statement in SCHEMA.split(';'):
                        if statement.strip():
                            self.conn.execute(statement)
                if version < 6:
                    self._migrate_v6(version)
                    self.conn.execute('INSERT OR IGNORE INTO post_run_quality SELECT DISTINCT p.post_uri,h.run_id,p.valid,p.text_valid FROM posts p JOIN post_hits h USING(post_uri)')
                from .diagnostics import safe_diagnostic, ACTIONS
                for error in self.conn.execute('SELECT error_id,kind FROM errors WHERE error_id NOT IN (SELECT error_id FROM error_details)').fetchall() if version < 6 else ():
                    kind = error['kind'] if error['kind'] in ACTIONS else 'malformed_or_unknown_response'
                    self.conn.execute('INSERT INTO error_details VALUES(?,?)',(error['error_id'],json_value(safe_diagnostic(kind,'legacy_unknown'))))
                if version in (1, 2):
                    from .parser import parse_time
                    rows = self.conn.execute('SELECT q.post_uri,q.run_id,p.data_json,c.snapshot_json FROM post_run_quality q JOIN posts p USING(post_uri) JOIN runs r USING(run_id) JOIN config_versions c USING(config_id)').fetchall()
                    for row in rows:
                        data, config = json.loads(row['data_json']), json.loads(row['snapshot_json'])
                        if not config.get('study_start') or not config.get('study_end'):
                            continue
                        try:
                            stamp = parse_time(data.get('created_at_utc'))
                            structural = [flag for flag in data.get('time_quality','ok').split(',') if flag not in ('ok','outside_study')]
                            valid = int(not structural and parse_time(config['study_start']) <= stamp < parse_time(config['study_end']))
                        except (TypeError, ValueError):
                            valid = 0
                        self.conn.execute('UPDATE post_run_quality SET valid=?,text_valid=? WHERE post_uri=? AND run_id=?',(valid,int(valid and bool((data.get('text') or '').strip())),row['post_uri'],row['run_id']))
                if migration_hook:
                    migration_hook(self.conn)
                if version < 6 and self.conn.execute('PRAGMA foreign_key_check').fetchone():
                    raise ValueError('迁移外键检查失败')
                if version in (1, 2, 3, 4) and self.conn.execute('PRAGMA integrity_check').fetchone()[0] != 'ok':
                    raise ValueError('迁移完整性检查失败')
                self.conn.execute('PRAGMA user_version=6')
                self.conn.execute("UPDATE tasks SET state='partial',reason='interrupted',execution_state='interrupted' WHERE state='running'")
        except BaseException:
            if hasattr(self, 'conn'):
                self.conn.close()
            self.lock.release()
            raise

    def _ensure_column(self, table, name, declaration):
        columns = {row[1] for row in self.conn.execute('PRAGMA table_info("%s")' % table)}
        if name not in columns:
            self.conn.execute('ALTER TABLE "%s" ADD COLUMN "%s" %s' % (table, name, declaration))

    def _migrate_v6(self, old_version):
        """Additive v6 migration; preserve legacy task and audit fields verbatim."""
        for table, name, declaration in (
            ('tasks','execution_state',"TEXT NOT NULL DEFAULT 'pending'"),
            ('tasks','coverage_quality',"TEXT NOT NULL DEFAULT 'pending'"),
            ('tasks','review_priority','INTEGER NOT NULL DEFAULT 0'),
            ('tasks','chain_generation','INTEGER NOT NULL DEFAULT 0'),
            ('page_audit','attempt_id','TEXT'),
            ('page_audit','chain_generation','INTEGER NOT NULL DEFAULT 0'),
            ('page_audit','raw_count','INTEGER'),
            ('page_audit','parsed_count','INTEGER'),
            ('page_audit','quarantined_count','INTEGER'),
            ('run_control','policy_json',"TEXT NOT NULL DEFAULT '{}'"),
            ('errors','attempt_id','TEXT'),
            ('request_metrics','response_decode_failures','INTEGER'),
            ('request_metrics','sdk_validation_failures','INTEGER'),
            ('request_metrics','application_parse_failures','INTEGER'),
            ('request_metrics','quarantined_records','INTEGER'),
            ('request_metrics','committed_pages','INTEGER'),
            ('request_metrics','replayed_requests','INTEGER'),
            ('request_metrics','rate_limit_events','INTEGER'),
            ('request_metrics','retry_attempts','INTEGER'),
            ('request_metrics','waiting_seconds','INTEGER'),
        ):
            self._ensure_column(table,name,declaration)

        duplicate = self.conn.execute('''SELECT 1 FROM page_audit
            GROUP BY task_id,chain_generation,page_number HAVING COUNT(*)>1 LIMIT 1''').fetchone()
        if duplicate:
            raise ValueError('v6迁移前发现重复分页审计身份；保留原库并先行复核')
        self.conn.execute('CREATE UNIQUE INDEX IF NOT EXISTS page_audit_chain_unique ON page_audit(task_id,chain_generation,page_number)')
        self.conn.execute('CREATE UNIQUE INDEX IF NOT EXISTS page_audit_attempt_unique ON page_audit(attempt_id) WHERE attempt_id IS NOT NULL')

        if old_version >= 6:
            return
        for row in self.conn.execute('SELECT task_id FROM tasks').fetchall():
            self._refresh_task_quality(row['task_id'])

    def _refresh_task_quality(self, task_id):
        from .quality import classify_window
        row=self.conn.execute('''SELECT t.task_id,t.state,t.reason,t.page_count,t.chain_generation,t.since,t.until,
            (t.cursor IS NOT NULL) AS cursor_present,cursor_sha256(t.cursor) AS cursor_hash,p.local_date
            FROM tasks t LEFT JOIN task_plans p USING(task_id) WHERE t.task_id=?''',(task_id,)).fetchone()
        if row is None:
            raise ValueError('未知task')
        task=dict(row)
        pages=[dict(page) for page in self.conn.execute('''SELECT page_number,input_cursor_hash,output_cursor_hash,
            hits_total,http_status,anomaly,returned_count,task_new,chain_generation,quarantined_count,page_id
            FROM page_audit WHERE task_id=? ORDER BY chain_generation,page_number''',(task_id,))]
        if any(page.get('anomaly') in ('nonmonotonic_declared_time','nonmonotonic_declared_time_across_pages') for page in pages):
            from .recovery import declared_time_review_approved
            for page in pages:
                if page.get('anomaly') in ('nonmonotonic_declared_time','nonmonotonic_declared_time_across_pages') and declared_time_review_approved(self,task_id,page['page_id']):
                    page['anomaly']=None
        actual=self.task_hit_count(task_id)
        quarantined=self.conn.execute('SELECT COUNT(*) FROM quarantine_records q JOIN page_audit a USING(page_id) WHERE a.task_id=?',(task_id,)).fetchone()[0]
        result=classify_window(task,actual,pages,quarantined)
        self.conn.execute('UPDATE tasks SET execution_state=?,coverage_quality=?,review_priority=? WHERE task_id=?',
                          (result['execution_state'],result['coverage_quality'],result['review_priority'],task_id))
        return result

    def close(self):
        self.conn.close()
        self.lock.release()

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.close()

    @contextmanager
    def transaction(self):
        """Composable savepoint: an inner helper never commits an outer operation."""
        self._savepoint = getattr(self, '_savepoint', 0) + 1
        name = 'store_transaction_%s' % self._savepoint
        self.conn.execute('SAVEPOINT ' + name)
        try:
            yield
        except BaseException:
            self.conn.execute('ROLLBACK TO ' + name)
            self.conn.execute('RELEASE ' + name)
            raise
        else:
            self.conn.execute('RELEASE ' + name)

    def create_run(self, config):
        # Whitelist snapshots to prevent accidentally storing login material.
        allowed = {'timezone','study_start','study_end','start_local','end_local_exclusive','keywords','page_size','request_interval_seconds','max_search_requests','max_unique_posts','max_runtime_minutes','default_slice_minutes','global_overrides','min_slice_minutes','coverage_warning_hits','mode','start_date','end_date','fixed_minutes','rules','slice_hierarchy_minutes','candidate_max_hits','reported_saturation_threshold','validated_max_hits','key_date','order'}
        snapshot = json_value({k: v for k,v in config.items() if k in allowed})
        if any(word in snapshot.lower() for word in ('app_password', 'accessjwt', 'refreshjwt', 'session_string')):
            raise ValueError('配置快照不能包含凭据')
        digest = hashlib.sha256(snapshot.encode()).hexdigest()
        with self.transaction():
            self.conn.execute('INSERT OR IGNORE INTO config_versions(snapshot_json,hash) VALUES(?,?)', (snapshot,digest))
            config_id = self.conn.execute('SELECT config_id FROM config_versions WHERE hash=?',(digest,)).fetchone()[0]
            return self.conn.execute('INSERT INTO runs(config_id,started_at) VALUES(?,?)',(config_id,now())).lastrowid

    def add_task(self, run_id, keyword_id, q, since, until, lang=None):
        from .parser import parse_time
        if not q.strip() or parse_time(since) >= parse_time(until):
            raise ValueError('查询不能为空且必须 start < end')
        existing = self.conn.execute('SELECT q FROM keywords WHERE keyword_id=?',(keyword_id,)).fetchone()
        if existing and existing['q'] != q:
            raise ValueError('修改关键词须使用新的 keyword_id')
        with self.conn:
            self.conn.execute('INSERT OR IGNORE INTO keywords VALUES(?,?)',(keyword_id,q))
            old = self.conn.execute('SELECT task_id FROM tasks WHERE run_id=? AND keyword_id=? AND since=? AND until=? AND lang IS ?',(run_id,keyword_id,since,until,lang)).fetchone()
            if old:
                return old[0]
            return self.conn.execute('INSERT INTO tasks(run_id,keyword_id,q,since,until,lang) VALUES(?,?,?,?,?,?)',(run_id,keyword_id,q,since,until,lang)).lastrowid

    def task(self, task_id):
        row = self.conn.execute('SELECT * FROM tasks WHERE task_id=?',(task_id,)).fetchone()
        if not row:
            raise ValueError('未知 task')
        result = dict(row)
        if result['state'] in ('failed', 'paused_access'):
            diagnostic = self.conn.execute('SELECT d.diagnostic_json FROM error_details d JOIN errors e USING(error_id) WHERE e.task_id=? ORDER BY e.error_id DESC LIMIT 1',(task_id,)).fetchone()
            if diagnostic:
                result['diagnostic'] = json.loads(diagnostic[0])
        return result

    def begin_attempt(self, task_id, attempt_id, request_category='search', recovery_continuation=False,
                      real_prior_attempts=None):
        """Persist a logical request before it can reach the network."""
        if not isinstance(attempt_id,str) or not attempt_id or len(attempt_id)>80:
            raise ValueError('attempt_id无效')
        if request_category not in ('search','login','refresh','other'):
            raise ValueError('request_category无效')
        if (real_prior_attempts is not None and
                (type(real_prior_attempts) is not int or real_prior_attempts < 0)):
            raise ValueError('real_prior_attempts无效')
        with self.transaction():
            task=self.task(task_id)
            page_number=task['page_count']+1
            cursor_digest=cursor_hash(task['cursor'])
            from .recovery import RECOVERY_ATTEMPT_EVENT, RecoveryPermitError, _recovery_page_was_consumed, recovery_ticket_for_attempt
            consumed=_recovery_page_was_consumed(self.conn,task['run_id'],task_id,task['chain_generation'],page_number,cursor_digest)
            ticket=None
            if request_category=='search':
                ticket=recovery_ticket_for_attempt(self.conn,task,recovery_continuation is True)
            elif task.get('reason')=='resumed_after_recovery_preflight' or consumed or recovery_continuation:
                raise RecoveryPermitError('recovery_attempt_not_search')
            attempt_number=self.conn.execute('''SELECT COALESCE(MAX(attempt_number),0)+1 FROM request_attempts
                WHERE run_id=? AND task_id=? AND chain_generation=? AND page_number=?''',
                (task['run_id'],task_id,task['chain_generation'],page_number)).fetchone()[0]
            retry_reservation=(attempt_number>1 if real_prior_attempts is None else real_prior_attempts>0)
            self.conn.execute('''INSERT INTO request_attempts(attempt_id,run_id,task_id,page_number,chain_generation,
                attempt_number,cursor_hash,request_category,started_at) VALUES(?,?,?,?,?,?,?,?,?)''',
                (attempt_id,task['run_id'],task_id,page_number,task['chain_generation'],attempt_number,
                 cursor_digest,request_category,now()))
            if ticket and not ticket['continuation']:
                details=json_value({'approval_event_id':ticket['approval_event_id'],'attempt_id':attempt_id,'target':ticket['target']})
                self.conn.execute('INSERT INTO run_events(run_id,kind,created_at,details_json) VALUES(?,?,?,?)',
                    (task['run_id'],RECOVERY_ATTEMPT_EVENT,now(),details))
            self.conn.execute('UPDATE runs SET search_requests=search_requests+1 WHERE run_id=?',(task['run_id'],))
            metrics=self.conn.execute('SELECT 1 FROM request_metrics WHERE run_id=?',(task['run_id'],)).fetchone()
            if metrics:
                category='probe_search_calls' if task['page_count']==0 else 'pagination_search_calls'
                self.conn.execute('UPDATE request_metrics SET logical_search_calls=logical_search_calls+1,'+category+'='+category+'+1 WHERE run_id=?',(task['run_id'],))
                if retry_reservation:
                    self.conn.execute('UPDATE request_metrics SET retry_attempts=COALESCE(retry_attempts,0)+1 WHERE run_id=?',(task['run_id'],))
        return dict(attempt_id=attempt_id,run_id=task['run_id'],task_id=task_id,page_number=page_number,
                    chain_generation=task['chain_generation'],attempt_number=attempt_number,
                    cursor_hash=cursor_digest)

    def update_attempt(self, attempt_id, outcome=None, **fields):
        allowed={
            'http_status','exception_class','error_kind','sdk_version','pydantic_version','field_path','error_type',
            'content_type_class','response_bytes','http_attempt_count','retry_allowed','retry_count','next_retry_at','disposition',
        }
        if set(fields)-allowed:
            raise ValueError('attempt字段不允许')
        if outcome is not None and outcome not in ('started','response_received','committed','failed','retry_wait','paused','not_sent','fallback_recovered'):
            raise ValueError('attempt outcome无效')
        for name in ('exception_class','error_type'):
            value=fields.get(name)
            if value is not None and (not isinstance(value,str) or len(value)>80 or not value.replace('_','').isalnum()):
                raise ValueError(name+'无效')
        if fields.get('field_path') is not None:
            allowed_paths={'posts','cursor','hitsTotal','uri','cid','record','author','createdAt','indexedAt','text',
                           'posts.uri','posts.record','posts.record.createdAt','posts.indexedAt','posts.author'}
            if fields['field_path'] not in allowed_paths:
                fields['field_path']='other'
        if fields.get('content_type_class') not in (None,'json','text','html','other','missing','unknown'):
            fields['content_type_class']='other'
        if 'retry_allowed' in fields:
            fields['retry_allowed']=int(fields['retry_allowed'] is True)
        for name in ('response_bytes','http_attempt_count','retry_count','http_status'):
            if name in fields and (isinstance(fields[name],bool) or not isinstance(fields[name],int) or fields[name]<0):
                raise ValueError(name+'无效')
        if 'http_status' in fields and fields['http_status'] and fields['http_status']>599:
            raise ValueError('http_status无效')
        assignments=[]
        values=[]
        for name,value in fields.items():
            assignments.append(name+'=?')
            values.append(value)
        if outcome is not None:
            assignments.append('outcome=?'); values.append(outcome)
            if outcome not in ('started','response_received'):
                assignments.append('completed_at=?'); values.append(now())
        if not assignments:
            return
        values.append(attempt_id)
        with self.transaction():
            changed=self.conn.execute('UPDATE request_attempts SET '+','.join(assignments)+' WHERE attempt_id=?',values).rowcount
            if not changed:
                raise ValueError('未知attempt_id')

    def pause_attempt_before_http(self, attempt_id, **fields):
        """Atomically finish a proven unsent search and return its request budget."""
        required=('error_kind','exception_class','http_attempt_count','response_bytes','retry_count','disposition')
        if any(name not in fields for name in required):
            raise ValueError('请求前暂停字段缺失')
        if (fields['error_kind']!='paused_by_user' or fields['exception_class']!='CollectorError' or
                fields['http_attempt_count']!=0 or type(fields['http_attempt_count']) is not int or
                fields['response_bytes']!=0 or type(fields['response_bytes']) is not int or
                fields['disposition']!='paused_by_user' or
                type(fields['retry_count']) is not int or fields['retry_count']<0):
            raise ValueError('请求前暂停字段无效')
        with self.transaction():
            attempt=self.conn.execute('''SELECT run_id,task_id,page_number,request_category,outcome
                FROM request_attempts WHERE attempt_id=?''',(attempt_id,)).fetchone()
            if not attempt or attempt['request_category']!='search' or attempt['outcome']!='started':
                raise ValueError('请求前暂停尝试身份无效')
            self.update_attempt(attempt_id,'paused',**fields)
            returned=self.conn.execute('''UPDATE runs SET search_requests=search_requests-1
                WHERE run_id=? AND search_requests>0''',(attempt['run_id'],)).rowcount
            if returned!=1:
                raise ValueError('搜索请求预算预占不存在')
            metrics=self.conn.execute('SELECT 1 FROM request_metrics WHERE run_id=?',(attempt['run_id'],)).fetchone()
            if metrics:
                category='probe_search_calls' if attempt['page_number']==1 else 'pagination_search_calls'
                retry_delta=1 if fields['retry_count']>0 else 0
                self.conn.execute('''UPDATE request_metrics SET
                    logical_search_calls=MAX(0,COALESCE(logical_search_calls,0)-1),
                    '''+category+'''=MAX(0,COALESCE('''+category+''',0)-1),
                    retry_attempts=MAX(0,COALESCE(retry_attempts,0)-?) WHERE run_id=?''',
                    (retry_delta,attempt['run_id']))

    def begin_access_wait(self, run_id, reason, deadline_utc=None, automatic_authorized=False,
                          task_id=None, attempt_id=None, attempt_number=1):
        if reason not in ('rate_limited_429','server_retry_wait','temporary_server'):
            raise ValueError('等待原因无效')
        if deadline_utc is not None and (isinstance(deadline_utc,bool) or not isinstance(deadline_utc,(int,float))):
            raise ValueError('等待截止时间无效')
        if isinstance(attempt_number,bool) or not isinstance(attempt_number,int) or attempt_number<1:
            raise ValueError('等待次数无效')
        with self.transaction():
            cursor=self.conn.execute('''INSERT INTO access_waits(run_id,task_id,attempt_id,reason,started_at,deadline_utc,
                automatic_authorized,attempt_number) VALUES(?,?,?,?,?,?,?,?)''',
                (run_id,task_id,attempt_id,reason,now(),deadline_utc,int(automatic_authorized is True),attempt_number))
            return cursor.lastrowid

    def finish_access_wait(self, wait_id, status, outcome):
        if status not in ('waiting','finished','cancelled','manual_review'):
            raise ValueError('等待状态无效')
        if outcome not in ('retry_succeeded','retry_pending','paused_manual','attempt_limit','deadline_unknown','access_changed'):
            raise ValueError('等待结果无效')
        with self.transaction():
            changed=self.conn.execute('UPDATE access_waits SET status=?,ended_at=?,outcome=? WHERE wait_id=? AND status=?',
                (status,now(),outcome,wait_id,'waiting')).rowcount
            if not changed:
                raise ValueError('等待记录不存在或已结束')

    def record_error(self, run_id, task_id, kind, diagnostic=None, attempt_id=None):
        from .diagnostics import safe_diagnostic, ACTIONS
        diagnostic = diagnostic if isinstance(diagnostic, dict) else {}
        allowed_kinds = set(ACTIONS) | {'temporary_server','local_error','malformed_response','malformed_posts','malformed_hits_total','malformed_post'}
        kind = kind if kind in allowed_kinds else 'malformed_or_unknown_response'
        stage = diagnostic.get('stage')
        if stage not in ('search','auth_refresh','auth_restore_session','auth_create_session',
                         'auth_session_lock','local','collection'):
            stage = 'search'
        status = diagnostic.get('http_status')
        if isinstance(status, bool) or not isinstance(status, int) or not 100 <= status <= 599:
            status = None
        request = {}
        category = diagnostic.get('request_category')
        if category in ('login','refresh','search','other'):
            request['request_category'] = category
        host = diagnostic.get('request_host')
        if isinstance(host, str) and (host in ('bsky.social','api.bsky.app','public.api.bsky.app') or host.endswith('.bsky.network')):
            request['request_host'] = host
        path = diagnostic.get('request_path')
        if path in ('/xrpc/com.atproto.server.createSession','/xrpc/com.atproto.server.refreshSession','/xrpc/app.bsky.feed.searchPosts'):
            request['request_path'] = path
        safe = safe_diagnostic(kind, stage, status, diagnostic.get('official_error_code'), request,
            diagnostic.get('wait_until_epoch'),
            exception_class=diagnostic.get('exception_class'),
            sdk_version=diagnostic.get('sdk_version'), pydantic_version=diagnostic.get('pydantic_version'),
            field_path=diagnostic.get('field_path'), error_type=diagnostic.get('error_type'),
            content_type_class=diagnostic.get('content_type_class'), response_bytes=diagnostic.get('response_bytes'),
            http_attempt_count=diagnostic.get('http_attempt_count'), disposition=diagnostic.get('disposition'),
            exception_chain=diagnostic.get('exception_chain'),frames=diagnostic.get('frames'),
            phase=diagnostic.get('phase'),
            search_http_attempt_count=diagnostic.get('search_http_attempt_count'),
            refresh_http_attempt_count=diagnostic.get('refresh_http_attempt_count'),
            login_http_attempt_count=diagnostic.get('login_http_attempt_count'))
        with self.transaction():
            error_id = self.conn.execute('INSERT INTO errors(run_id,task_id,kind,created_at,attempt_id) VALUES(?,?,?,?,?)',(run_id,task_id,kind,now(),attempt_id)).lastrowid
            self.conn.execute('INSERT INTO error_details VALUES(?,?)',(error_id,json_value(safe)))
        self._resolved_error_tasks.discard((run_id,task_id))
        return safe

    def set_state(self, task_id, state, reason=None):
        with self.conn:
            previous=self.conn.execute('SELECT state FROM tasks WHERE task_id=?',(task_id,)).fetchone()
            self.conn.execute('UPDATE tasks SET state=?,reason=? WHERE task_id=?',(state,reason,task_id))
            if state != 'running' or not previous or previous[0] != 'running':
                self._refresh_task_quality(task_id)

    def task_hit_count(self, task_id):
        return self.conn.execute('''SELECT (SELECT COUNT(*) FROM post_hits WHERE task_id=?) +
            (SELECT COUNT(*) FROM pending_task_hits WHERE task_id=?)''',(task_id,task_id)).fetchone()[0]

    def _sync_merge_counters(self, run_id):
        """Reconcile pages appended by an older version after a source rollback."""
        control=self.conn.execute('SELECT * FROM materialization_control WHERE id=1').fetchone()
        if control['last_page_id'] is None:
            total,returned,latest=self.conn.execute('SELECT COUNT(*),COALESCE(SUM(returned_count),0),COALESCE(MAX(page_id),0) FROM page_audit').fetchone()
            self.conn.execute('UPDATE materialization_control SET total_pages=?,returned=?,last_page_id=? WHERE id=1',
                              (total,returned,latest))
        else:
            latest=self.conn.execute('SELECT COALESCE(MAX(page_id),0) FROM page_audit').fetchone()[0]
            if latest>control['last_page_id']:
                changes=self.conn.execute('''SELECT run_id,COUNT(*),COALESCE(SUM(returned_count),0)
                    FROM page_audit WHERE page_id>? GROUP BY run_id''',(control['last_page_id'],)).fetchall()
                for rid,count,returned in changes:
                    self.conn.execute('UPDATE merge_run_status SET total_pages=total_pages+?,returned=returned+? WHERE run_id=?',
                                      (count,returned,rid))
                self.conn.execute('UPDATE materialization_control SET total_pages=total_pages+?,returned=returned+?,last_page_id=? WHERE id=1',
                                  (sum(r[1] for r in changes),sum(r[2] for r in changes),latest))
        if not self.conn.execute('SELECT 1 FROM merge_run_status WHERE run_id=?',(run_id,)).fetchone():
            total,returned=self.conn.execute('SELECT COUNT(*),COALESCE(SUM(returned_count),0) FROM page_audit WHERE run_id=?',(run_id,)).fetchone()
            self.conn.execute('INSERT INTO merge_run_status(run_id,total_pages,returned) VALUES(?,?,?)',(run_id,total,returned))

    def known_task_uris(self, task_id, uris):
        """Include durable, unmaterialized task identities in pagination checks."""
        uris = list(set(uris))
        known = set()
        for start in range(0,len(uris),400):
            batch = uris[start:start+400]
            placeholders = ','.join('?' for _ in batch)
            for table in ('post_hits','pending_task_hits'):
                known.update(row[0] for row in self.conn.execute(
                    'SELECT post_uri FROM '+table+' WHERE task_id=? AND post_uri IN ('+placeholders+')',
                    [task_id]+batch))
        return known

    def _merge_records(self, task, page, records, stamp):
        """Apply the same ordered merge for live pages and queued pages."""
        global_new = task_new = 0
        uris = list(dict.fromkeys(record['post_uri'] for record in records))
        previous = {}
        for start in range(0,len(uris),400):
            batch=uris[start:start+400]
            sql='SELECT post_uri,data_json FROM posts WHERE post_uri IN ('+','.join('?' for _ in batch)+')'
            previous.update((row[0],row[1]) for row in self.conn.execute(sql,batch))
        for record in records:
            uri=record['post_uri']
            old=previous.get(uri)
            prior=json.loads(old) if old is not None else {}
            merged=dict(prior)
            merged.update({k:v for k,v in record.items() if v is not None})
            for key in ('like_count','reply_count','repost_count','quote_count'):
                if key in record and record[key] is None:
                    merged.setdefault(key,None)
            encoded=json_value(merged)
            global_new += int(old is None)
            if old is not None and old != encoded:
                self.conn.execute('INSERT INTO post_observations(post_uri,post_cid,observed_at,data_json) VALUES(?,?,?,?)',
                                  (uri,prior.get('post_cid'),stamp,old))
            if old != encoded:
                self.conn.execute('''INSERT INTO posts VALUES(?,?,?,?,?,?,?) ON CONFLICT(post_uri) DO UPDATE SET
                    author_did=excluded.author_did,created_at_utc=excluded.created_at_utc,valid=excluded.valid,
                    text_valid=excluded.text_valid,data_json=excluded.data_json,observed_at=excluded.observed_at''',
                    (uri,merged.get('author_did'),merged.get('created_at_utc'),record['valid'],record['text_valid'],encoded,stamp))
            else:
                self.conn.execute('UPDATE posts SET observed_at=? WHERE post_uri=?',(stamp,uri))
            previous[uri]=encoded
            fresh=self.conn.execute('INSERT OR IGNORE INTO post_hits VALUES(?,?,?,?)',
                                    (uri,task['task_id'],task['run_id'],page)).rowcount
            task_new+=fresh
            self.conn.execute('''INSERT INTO post_run_quality VALUES(?,?,?,?) ON CONFLICT(post_uri,run_id)
                DO UPDATE SET valid=excluded.valid,text_valid=excluded.text_valid''',
                (uri,task['run_id'],record['valid'],record['text_valid']))
            if fresh:
                self.conn.execute('''INSERT INTO post_keyword VALUES(?,?,?,?,1) ON CONFLICT(post_uri,keyword_id)
                    DO UPDATE SET last_run=excluded.last_run,hit_count=hit_count+1''',
                    (uri,task['keyword_id'],task['run_id'],task['run_id']))
        return task_new,global_new

    def materialize_pending(self, max_pages=5):
        """Commit each page atomically, in global collection order."""
        if isinstance(max_pages,bool) or not isinstance(max_pages,int) or max_pages<1:
            raise ValueError('归并页数必须为正整数')
        done=0
        started=time.monotonic()
        while done<max_pages and (done==0 or time.monotonic()-started<1):
            row=self.conn.execute('''SELECT p.page_id,p.records_json,a.task_id,a.observed_at FROM pending_pages p
                JOIN page_audit a USING(page_id) ORDER BY p.page_id LIMIT 1''').fetchone()
            if not row:
                break
            with self.transaction():
                task=self.task(row['task_id'])
                records=json.loads(row['records_json'])
                _,global_new=self._merge_records(task,row['page_id'],records,row['observed_at'])
                self.conn.execute('UPDATE page_audit SET global_new=? WHERE page_id=?',(global_new,row['page_id']))
                self.conn.execute('DELETE FROM pending_task_hits WHERE page_id=?',(row['page_id'],))
                self.conn.execute('DELETE FROM pending_pages WHERE page_id=?',(row['page_id'],))
                self.conn.execute('''UPDATE materialization_control SET last_materialized_at=?,
                    pending_pages=pending_pages-1,pending_records=pending_records-? WHERE id=1''',(now(),len(records)))
                self.conn.execute('''UPDATE merge_run_status SET pending_pages=pending_pages-1,
                    pending_records=pending_records-? WHERE run_id=?''',(len(records),task['run_id']))
            done+=1
        return done

    def drain_pending(self):
        while self.materialize_pending(100):
            pass

    def record_page(self, task_id, records, output_cursor, hits_total, fingerprint, elapsed=0, anomaly=None, fail_hook=None,
                    raw_posts=None, warnings=None, attempt_id=None, quarantine=None):
        started=time.monotonic()
        if self.merge_mode not in ('realtime','deferred'):
            raise ValueError('未知归并模式')
        if self.merge_mode == 'realtime':
            self.drain_pending()
        task = self.task(task_id)
        task_new = global_new = 0
        stamp = now()
        raw_count=len(raw_posts) if raw_posts is not None else len(records)
        quarantined=list(quarantine or [])
        for index,record in enumerate(records):
            if not record.get('post_uri') and not any(item.get('record_index')==index for item in quarantined):
                source=raw_posts[index] if raw_posts is not None else record
                payload=json_value(public_post(source))
                quarantined.append(dict(record_index=index,reason_kind='missing_post_uri',field_path='post.uri',
                                        record_sha256=hashlib.sha256(payload.encode()).hexdigest()))
        indexes=set()
        for item in quarantined:
            index=item.get('record_index')
            if isinstance(index,bool) or not isinstance(index,int) or not 0<=index<raw_count or index in indexes:
                raise ValueError('隔离记录页内序号无效')
            indexes.add(index)
            if item.get('reason_kind') not in ('missing_post_uri','invalid_post_uri','malformed_post','invalid_core_identifier'):
                raise ValueError('隔离记录原因无效')
            digest=item.get('record_sha256')
            if not isinstance(digest,str) or len(digest)!=64 or any(c not in '0123456789abcdef' for c in digest):
                raise ValueError('隔离记录摘要无效')
        parsed_count=raw_count-len(quarantined)
        with self.conn:
            self._sync_merge_counters(task['run_id'])
            page_number=task['page_count']+1
            generation=task.get('chain_generation',0)
            if attempt_id is not None:
                attempt=self.conn.execute('SELECT run_id,task_id,page_number,chain_generation,outcome FROM request_attempts WHERE attempt_id=?',(attempt_id,)).fetchone()
                if not attempt or (attempt['run_id'],attempt['task_id'],attempt['page_number'],attempt['chain_generation'])!=(task['run_id'],task_id,page_number,generation):
                    raise ValueError('页与请求尝试身份不匹配')
                if attempt['outcome'] not in ('started','response_received'):
                    raise ValueError('请求尝试已结束，不能提交页面')
            page = self.conn.execute('''INSERT INTO page_audit(run_id,task_id,page_number,input_cursor_hash,output_cursor_hash,
                fingerprint,returned_count,hits_total,http_status,elapsed_seconds,observed_at,anomaly,attempt_id,
                chain_generation,raw_count,parsed_count,quarantined_count) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)''',
                (task['run_id'],task_id,page_number,cursor_hash(task['cursor']),cursor_hash(output_cursor),fingerprint,
                 len(records),hits_total,200,elapsed,stamp,anomaly,attempt_id,generation,raw_count,parsed_count,len(quarantined))).lastrowid
            for item in quarantined:
                self.conn.execute('''INSERT INTO quarantine_records(page_id,record_index,reason_kind,field_path,record_sha256,created_at)
                    VALUES(?,?,?,?,?,?)''',(page,item['record_index'],item['reason_kind'],item.get('field_path'),item['record_sha256'],stamp))
            if raw_posts is not None:
                if len(raw_posts) != len(records):
                    raise ValueError('原始API页与规范化记录数量不一致')
                self.conn.execute('INSERT INTO page_captures VALUES(?,?,?,?)',(page,len(raw_posts),stamp,1 if warnings is not None else 0))
                for ordinal, raw in enumerate(raw_posts):
                    public = public_post(raw)
                    source = public if isinstance(public,dict) else {}
                    raw_record = source.get('record') if isinstance(source.get('record'),dict) else {}
                    scalar = lambda value: value if isinstance(value,str) else None
                    self.conn.execute('INSERT INTO page_records VALUES(?,?,?,?,?,?)',(page,ordinal,scalar(source.get('uri')),scalar(raw_record.get('createdAt')),scalar(source.get('indexedAt')),json_value(public)))
            for warning in warnings or []:
                self.conn.execute('INSERT INTO page_warnings(page_id,kind,count,created_at,details_json) VALUES(?,?,?,?,?)',(page,warning['kind'],warning['count'],stamp,json_value(warning.get('details',{}))))
            times = [record['created_at_utc'] for record in records if record.get('created_at_utc')]
            self.conn.execute('INSERT INTO page_time_bounds VALUES(?,?,?)',(page,times[0] if times else None,times[-1] if times else None))
            quarantine_by_index={item['record_index']:item for item in quarantined}
            accepted=[]
            for record_index,record in enumerate(records):
                if record_index in quarantine_by_index:
                    item=quarantine_by_index[record_index]
                    evidence=dict(record_index=record_index,reason_kind=item['reason_kind'],field_path=item.get('field_path'))
                    self.conn.execute('INSERT INTO invalid_records(page_id,data_json) VALUES(?,?)',(page,json_value(evidence)))
                    continue
                uri = record.get('post_uri')
                if not uri:
                    self.conn.execute('INSERT INTO invalid_records(page_id,data_json) VALUES(?,?)',(page,json_value(dict(record_index=record_index,reason_kind='missing_post_uri'))))
                    continue
                accepted.append(record)
            if self.merge_mode == 'deferred':
                uris={record['post_uri'] for record in accepted}
                known=self.known_task_uris(task_id,uris)
                task_new=len(uris-known)
                self.conn.execute('INSERT INTO pending_pages VALUES(?,?)',(page,json_value(accepted)))
                self.conn.executemany('INSERT INTO pending_task_hits VALUES(?,?,?)',
                                      ((task_id,uri,page) for uri in uris-known))
                global_new=None
            else:
                task_new,global_new=self._merge_records(task,page,accepted,stamp)
            queued=int(self.merge_mode=='deferred')
            self.conn.execute('''UPDATE materialization_control SET total_pages=total_pages+1,returned=returned+?,
                last_page_id=?,pending_pages=pending_pages+?,pending_records=pending_records+? WHERE id=1''',
                (len(records),page,queued,queued*len(accepted)))
            self.conn.execute('''UPDATE merge_run_status SET total_pages=total_pages+1,returned=returned+?,
                pending_pages=pending_pages+?,pending_records=pending_records+? WHERE run_id=?''',
                (len(records),queued,queued*len(accepted),task['run_id']))
            if fail_hook:
                fail_hook()
            self.conn.execute('UPDATE page_audit SET task_new=?,global_new=? WHERE page_id=?',(task_new,global_new,page))
            self.conn.execute('''UPDATE tasks SET cursor=?,page_count=page_count+1,
                hits_first=CASE WHEN page_count=0 THEN ? ELSE hits_first END,hits_last=?,state='running',
                reason=CASE WHEN reason='resumed_after_recovery_preflight' THEN NULL ELSE reason END,
                coverage_quality='unknown' WHERE task_id=?''',
                (output_cursor,hits_total,hits_total,task_id))
            if attempt_id is not None:
                self.conn.execute('''UPDATE request_attempts SET outcome='committed',completed_at=?,http_status=COALESCE(http_status,200),
                    disposition=COALESCE(disposition,'page_committed'),committed_page_id=? WHERE attempt_id=?''',(stamp,page,attempt_id))
            self.conn.execute('''UPDATE request_metrics SET committed_pages=COALESCE(committed_pages,0)+1,
                quarantined_records=COALESCE(quarantined_records,0)+? WHERE run_id=?''',(len(quarantined),task['run_id']))
            error_task=(task['run_id'],task_id)
            checked_error=False
            if error_task not in self._resolved_error_tasks and self.conn.execute(
                    'SELECT 1 FROM errors WHERE run_id=? AND task_id=? LIMIT 1',error_task).fetchone():
                checked_error=True
                from .recovery import _persist_resolved_error_dispositions
                _persist_resolved_error_dispositions(self.conn,task['run_id'])
                from .recovery import RECOVERY_RESOLVED_EVENT
                unresolved=self.conn.execute('''SELECT 1 FROM errors e WHERE e.run_id=? AND e.task_id=?
                    AND NOT EXISTS(SELECT 1 FROM run_events v WHERE v.run_id=e.run_id AND v.kind=?
                    AND CASE WHEN json_valid(v.details_json) THEN json_extract(v.details_json,'$.error_id') END=e.error_id)
                    LIMIT 1''',(*error_task,RECOVERY_RESOLVED_EVENT)).fetchone()
            else:
                unresolved=None
            self.conn.execute("""UPDATE tasks SET execution_state='active',coverage_quality='interrupted',
                review_priority=CASE WHEN review_priority=3 OR ? THEN 3 ELSE 2 END WHERE task_id=?""",(bool(quarantined),task_id))
            if anomaly or not output_cursor or task.get('coverage_quality')=='pagination_anomaly':
                self._refresh_task_quality(task_id)
        self.last_commit_seconds=time.monotonic()-started
        if checked_error and unresolved is None:
            if len(self._resolved_error_tasks)>=256:
                self._resolved_error_tasks.clear()
            self._resolved_error_tasks.add(error_task)
        return task_new, global_new

    def valid_count(self, run_id=None):
        if run_id is None:
            return self.conn.execute('SELECT count(*) FROM posts WHERE valid=1').fetchone()[0]
        if getattr(self,'_valid_count_run',None)==run_id:
            return self.conn.execute('SELECT amount FROM temp.valid_count_cache WHERE run_id=?',(run_id,)).fetchone()[0]
        return self.conn.execute('SELECT count(*) FROM post_run_quality WHERE valid=1 AND run_id=?',(run_id,)).fetchone()[0]

    def enable_valid_count_cache(self, run_id):
        """Maintain the exact budget count transactionally for this connection."""
        if getattr(self,'_valid_count_run',None)==run_id:
            return
        with self.conn:
            self.conn.execute('CREATE TEMP TABLE IF NOT EXISTS valid_count_cache(run_id INTEGER PRIMARY KEY,amount INTEGER NOT NULL)')
            self.conn.execute('''CREATE TEMP TRIGGER IF NOT EXISTS valid_count_insert AFTER INSERT ON main.post_run_quality
                BEGIN UPDATE valid_count_cache SET amount=amount+CASE WHEN NEW.valid=1 THEN 1 ELSE 0 END
                WHERE run_id=NEW.run_id; END''')
            self.conn.execute('''CREATE TEMP TRIGGER IF NOT EXISTS valid_count_delete AFTER DELETE ON main.post_run_quality
                BEGIN UPDATE valid_count_cache SET amount=amount-CASE WHEN OLD.valid=1 THEN 1 ELSE 0 END
                WHERE run_id=OLD.run_id; END''')
            self.conn.execute('''CREATE TEMP TRIGGER IF NOT EXISTS valid_count_update AFTER UPDATE OF valid,run_id ON main.post_run_quality
                BEGIN UPDATE valid_count_cache SET amount=amount-CASE WHEN OLD.valid=1 THEN 1 ELSE 0 END WHERE run_id=OLD.run_id;
                UPDATE valid_count_cache SET amount=amount+CASE WHEN NEW.valid=1 THEN 1 ELSE 0 END WHERE run_id=NEW.run_id; END''')
            self.conn.execute('DELETE FROM temp.valid_count_cache')
            self.conn.execute('''INSERT INTO temp.valid_count_cache SELECT ?,COUNT(*) FROM post_run_quality
                WHERE run_id=? AND valid=1''',(run_id,run_id))
        self._valid_count_run=run_id

    def seed_plan(self, run_id, preview):
        """All root tasks and day mappings commit together, including config freeze."""
        if self.conn.execute('SELECT 1 FROM run_control WHERE run_id=?',(run_id,)).fetchone():
            return
        with self.transaction():
            self.conn.execute('INSERT INTO run_control(run_id,config_json) VALUES(?,?)',(run_id,json_value(preview['config'])))
            self.conn.execute('INSERT INTO request_metrics(run_id) VALUES(?)',(run_id,))
            for root in preview['roots']:
                old = self.conn.execute('SELECT q FROM keywords WHERE keyword_id=?',(root['keyword_id'],)).fetchone()
                if old and old[0] != root['q']:
                    raise ValueError('关键词ID已绑定其他原始查询')
                self.conn.execute('INSERT OR IGNORE INTO keywords VALUES(?,?)',(root['keyword_id'],root['q']))
                task_id = self.conn.execute('INSERT INTO tasks(run_id,keyword_id,q,since,until) VALUES(?,?,?,?,?)',(run_id,root['keyword_id'],root['q'],root['since'],root['until'])).lastrowid
                self.conn.execute('INSERT INTO daily_plans VALUES(?,?,?,?,?,?)',(run_id,root['keyword_id'],root['local_date'],root['since'],root['until'],task_id))
                self.conn.execute('INSERT INTO task_plans(task_id,local_date,depth,initial_minutes) VALUES(?,?,0,?)',(task_id,root['local_date'],root['initial_minutes']))

    def partition_task(self, task_id, windows, fail_hook=None):
        from .parser import parse_time
        parent = self.task(task_id)
        plan = self.conn.execute('SELECT * FROM task_plans WHERE task_id=?',(task_id,)).fetchone()
        existing = self.conn.execute('SELECT task_id FROM task_plans WHERE parent_task_id=? ORDER BY task_id',(task_id,)).fetchall()
        if existing:
            return [row[0] for row in existing]
        if len(windows) < 2 or parse_time(windows[0][0]) != parse_time(parent['since']) or parse_time(windows[-1][1]) != parse_time(parent['until']):
            raise ValueError('子窗口必须精确覆盖父窗口并严格细化')
        for i, (since, until) in enumerate(windows):
            if parse_time(since) >= parse_time(until) or (i and parse_time(windows[i-1][1]) != parse_time(since)):
                raise ValueError('子窗口空洞、重叠或范围错误')
        ids = []
        with self.conn:
            for since, until in windows:
                child = self.conn.execute('INSERT INTO tasks(run_id,keyword_id,q,since,until,lang) VALUES(?,?,?,?,?,?)',(parent['run_id'],parent['keyword_id'],parent['q'],since,until,parent['lang'])).lastrowid
                self.conn.execute('INSERT INTO task_plans(task_id,parent_task_id,local_date,depth) VALUES(?,?,?,?)',(child,task_id,plan['local_date'],plan['depth']+1))
                ids.append(child)
            self.conn.execute("UPDATE tasks SET state='partitioned',reason='normal_density_partition',execution_state='partitioned',coverage_quality='partitioned' WHERE task_id=?",(task_id,))
            self.conn.execute('UPDATE task_plans SET probe_source=? WHERE task_id=?',(int(parent['page_count']>0),task_id))
            self._refresh_task_quality(task_id)
            if fail_hook:
                fail_hook()
        return ids
