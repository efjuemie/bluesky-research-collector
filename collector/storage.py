"""SQLite page-level commits. Each Store belongs to exactly one thread."""
import hashlib
import json
import sqlite3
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
CREATE TABLE IF NOT EXISTS tasks(task_id INTEGER PRIMARY KEY,run_id INTEGER REFERENCES runs,keyword_id TEXT REFERENCES keywords,q TEXT,since TEXT,until TEXT,lang TEXT,state TEXT DEFAULT 'pending',cursor TEXT,page_count INTEGER DEFAULT 0,hits_first INTEGER,hits_last INTEGER,reason TEXT,UNIQUE(run_id,keyword_id,since,until,lang));
CREATE TABLE IF NOT EXISTS posts(post_uri TEXT PRIMARY KEY,author_did TEXT,created_at_utc TEXT,valid INTEGER,text_valid INTEGER,data_json TEXT NOT NULL,observed_at TEXT);
CREATE TABLE IF NOT EXISTS post_keyword(post_uri TEXT REFERENCES posts,keyword_id TEXT REFERENCES keywords,first_run INTEGER REFERENCES runs,last_run INTEGER REFERENCES runs,hit_count INTEGER DEFAULT 1,PRIMARY KEY(post_uri,keyword_id));
CREATE TABLE IF NOT EXISTS page_audit(page_id INTEGER PRIMARY KEY,run_id INTEGER REFERENCES runs,task_id INTEGER REFERENCES tasks,page_number INTEGER,input_cursor_hash TEXT,output_cursor_hash TEXT,fingerprint TEXT,returned_count INTEGER,task_new INTEGER,global_new INTEGER,hits_total INTEGER,http_status INTEGER,elapsed_seconds REAL,observed_at TEXT,anomaly TEXT);
CREATE TABLE IF NOT EXISTS page_captures(page_id INTEGER PRIMARY KEY REFERENCES page_audit,raw_count INTEGER NOT NULL,captured_at TEXT NOT NULL,warning_scan_version INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS page_records(page_id INTEGER REFERENCES page_audit,record_index INTEGER,post_uri TEXT,created_at_raw TEXT,indexed_at TEXT,record_json TEXT NOT NULL,PRIMARY KEY(page_id,record_index));
CREATE TABLE IF NOT EXISTS page_warnings(warning_id INTEGER PRIMARY KEY,page_id INTEGER REFERENCES page_audit,kind TEXT NOT NULL,count INTEGER NOT NULL,created_at TEXT NOT NULL,details_json TEXT NOT NULL,UNIQUE(page_id,kind));
CREATE INDEX IF NOT EXISTS warnings_page ON page_warnings(page_id,kind);
CREATE TABLE IF NOT EXISTS page_time_bounds(page_id INTEGER PRIMARY KEY REFERENCES page_audit,first_created_at TEXT,last_created_at TEXT);
CREATE TABLE IF NOT EXISTS post_hits(post_uri TEXT REFERENCES posts,task_id INTEGER REFERENCES tasks,run_id INTEGER REFERENCES runs,page_id INTEGER REFERENCES page_audit,PRIMARY KEY(post_uri,task_id));
CREATE TABLE IF NOT EXISTS post_observations(observation_id INTEGER PRIMARY KEY,post_uri TEXT REFERENCES posts,post_cid TEXT,observed_at TEXT,data_json TEXT);
CREATE TABLE IF NOT EXISTS errors(error_id INTEGER PRIMARY KEY,run_id INTEGER,task_id INTEGER,kind TEXT,created_at TEXT);
CREATE TABLE IF NOT EXISTS error_details(error_id INTEGER PRIMARY KEY REFERENCES errors,diagnostic_json TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS invalid_records(record_id INTEGER PRIMARY KEY,page_id INTEGER REFERENCES page_audit,data_json TEXT);
CREATE INDEX IF NOT EXISTS posts_author_time ON posts(author_did,created_at_utc);
CREATE INDEX IF NOT EXISTS posts_time ON posts(created_at_utc);
CREATE INDEX IF NOT EXISTS hits_task ON post_hits(task_id,post_uri);
CREATE INDEX IF NOT EXISTS tasks_state ON tasks(state,keyword_id);
CREATE INDEX IF NOT EXISTS audit_run_task ON page_audit(run_id,task_id);
CREATE TABLE IF NOT EXISTS daily_plans(run_id INTEGER REFERENCES runs,keyword_id TEXT REFERENCES keywords,local_date TEXT,since TEXT,until TEXT,root_task_id INTEGER REFERENCES tasks,PRIMARY KEY(run_id,keyword_id,local_date));
CREATE TABLE IF NOT EXISTS task_plans(task_id INTEGER PRIMARY KEY REFERENCES tasks,parent_task_id INTEGER REFERENCES tasks,local_date TEXT,depth INTEGER,probe_source INTEGER DEFAULT 0,rule_version INTEGER DEFAULT 1,initial_minutes INTEGER);
CREATE INDEX IF NOT EXISTS task_plan_parent ON task_plans(parent_task_id);
CREATE TABLE IF NOT EXISTS run_control(run_id INTEGER PRIMARY KEY REFERENCES runs,config_json TEXT NOT NULL,active_seconds REAL DEFAULT 0,last_active_at TEXT);
CREATE TABLE IF NOT EXISTS request_metrics(run_id INTEGER PRIMARY KEY REFERENCES runs,probe_search_calls INTEGER DEFAULT 0,pagination_search_calls INTEGER DEFAULT 0,logical_search_calls INTEGER DEFAULT 0,http_calls INTEGER DEFAULT 0,login_calls INTEGER DEFAULT 0,refresh_calls INTEGER DEFAULT 0,failed_calls INTEGER DEFAULT 0);
CREATE TABLE IF NOT EXISTS post_run_quality(post_uri TEXT REFERENCES posts,run_id INTEGER REFERENCES runs,valid INTEGER,text_valid INTEGER,PRIMARY KEY(post_uri,run_id));
CREATE TABLE IF NOT EXISTS run_events(event_id INTEGER PRIMARY KEY,run_id INTEGER REFERENCES runs,kind TEXT,created_at TEXT,details_json TEXT);
'''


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


class Store:
    def __init__(self, db_path, migration_hook=None):
        self.path = Path(db_path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.lock = FileLock(str(self.path) + '.lock').acquire()
        try:
            self.conn = sqlite3.connect(str(self.path), timeout=5)
            self.conn.row_factory = sqlite3.Row
            self.conn.execute('PRAGMA foreign_keys=ON')
            self.conn.execute('PRAGMA journal_mode=WAL')
            self.conn.execute('PRAGMA busy_timeout=5000')
            version = self.conn.execute('PRAGMA user_version').fetchone()[0]
            if version not in (0, 1, 2, 3, 4, 5):
                raise ValueError('未知数据库 schema 版本')
            if version in (1, 2, 3, 4):
                backup_path = Path(str(self.path) + '.backup-v%s-%s' % (version, datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%f')))
                with sqlite3.connect(str(backup_path)) as backup:
                    self.conn.backup(backup)
            with self.conn:
                self.conn.execute('BEGIN')
                for statement in SCHEMA.split(';'):
                    if statement.strip():
                        self.conn.execute(statement)
                self.conn.execute('INSERT OR IGNORE INTO post_run_quality SELECT DISTINCT p.post_uri,h.run_id,p.valid,p.text_valid FROM posts p JOIN post_hits h USING(post_uri)')
                from .diagnostics import safe_diagnostic, ACTIONS
                for error in self.conn.execute('SELECT error_id,kind FROM errors WHERE error_id NOT IN (SELECT error_id FROM error_details)').fetchall():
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
                if self.conn.execute('PRAGMA foreign_key_check').fetchone():
                    raise ValueError('迁移外键检查失败')
                if version in (1, 2, 3, 4) and self.conn.execute('PRAGMA integrity_check').fetchone()[0] != 'ok':
                    raise ValueError('迁移完整性检查失败')
                self.conn.execute('PRAGMA user_version=5')
                self.conn.execute("UPDATE tasks SET state='partial',reason='interrupted' WHERE state='running'")
        except BaseException:
            if hasattr(self, 'conn'):
                self.conn.close()
            self.lock.release()
            raise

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

    def record_error(self, run_id, task_id, kind, diagnostic=None):
        from .diagnostics import safe_diagnostic, ACTIONS
        diagnostic = diagnostic if isinstance(diagnostic, dict) else {}
        allowed_kinds = set(ACTIONS) | {'temporary_server','local_error','malformed_response','malformed_posts','malformed_hits_total','malformed_post'}
        kind = kind if kind in allowed_kinds else 'malformed_or_unknown_response'
        stage = diagnostic.get('stage')
        if stage not in ('search','auth_refresh','auth_restore_session','auth_create_session','local','collection'):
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
        safe = safe_diagnostic(kind, stage, status, diagnostic.get('official_error_code'), request)
        with self.transaction():
            error_id = self.conn.execute('INSERT INTO errors(run_id,task_id,kind,created_at) VALUES(?,?,?,?)',(run_id,task_id,kind,now())).lastrowid
            self.conn.execute('INSERT INTO error_details VALUES(?,?)',(error_id,json_value(safe)))
        return safe

    def set_state(self, task_id, state, reason=None):
        with self.conn:
            self.conn.execute('UPDATE tasks SET state=?,reason=? WHERE task_id=?',(state,reason,task_id))

    def record_page(self, task_id, records, output_cursor, hits_total, fingerprint, elapsed=0, anomaly=None, fail_hook=None, raw_posts=None, warnings=None):
        task = self.task(task_id)
        task_new = global_new = 0
        stamp = now()
        with self.conn:
            page = self.conn.execute('INSERT INTO page_audit(run_id,task_id,page_number,input_cursor_hash,output_cursor_hash,fingerprint,returned_count,hits_total,http_status,elapsed_seconds,observed_at,anomaly) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)',
                (task['run_id'],task_id,task['page_count']+1,cursor_hash(task['cursor']),cursor_hash(output_cursor),fingerprint,len(records),hits_total,200,elapsed,stamp,anomaly)).lastrowid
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
            for record in records:
                uri = record.get('post_uri')
                if not uri:
                    self.conn.execute('INSERT INTO invalid_records(page_id,data_json) VALUES(?,?)',(page,json_value(record)))
                    continue
                previous = self.conn.execute('SELECT data_json FROM posts WHERE post_uri=?',(uri,)).fetchone()
                merged = json.loads(previous[0]) if previous else {}
                # Missing values do not erase known fields; counts are latest, not max.
                merged.update({k:v for k,v in record.items() if v is not None})
                encoded = json_value(merged)
                global_new += int(previous is None)
                if previous and previous[0] != encoded:
                    self.conn.execute('INSERT INTO post_observations(post_uri,post_cid,observed_at,data_json) VALUES(?,?,?,?)',(uri,json.loads(previous[0]).get('post_cid'),stamp,previous[0]))
                self.conn.execute('INSERT INTO posts VALUES(?,?,?,?,?,?,?) ON CONFLICT(post_uri) DO UPDATE SET author_did=excluded.author_did,created_at_utc=excluded.created_at_utc,valid=excluded.valid,text_valid=excluded.text_valid,data_json=excluded.data_json,observed_at=excluded.observed_at',
                    (uri,merged.get('author_did'),merged.get('created_at_utc'),record['valid'],record['text_valid'],encoded,stamp))
                fresh = self.conn.execute('INSERT OR IGNORE INTO post_hits VALUES(?,?,?,?)',(uri,task_id,task['run_id'],page)).rowcount
                self.conn.execute('INSERT INTO post_run_quality VALUES(?,?,?,?) ON CONFLICT(post_uri,run_id) DO UPDATE SET valid=excluded.valid,text_valid=excluded.text_valid',(uri,task['run_id'],record['valid'],record['text_valid']))
                task_new += fresh
                if fresh:
                    self.conn.execute('INSERT INTO post_keyword VALUES(?,?,?,?,1) ON CONFLICT(post_uri,keyword_id) DO UPDATE SET last_run=excluded.last_run,hit_count=hit_count+1',(uri,task['keyword_id'],task['run_id'],task['run_id']))
            if fail_hook:
                fail_hook()
            self.conn.execute('UPDATE page_audit SET task_new=?,global_new=? WHERE page_id=?',(task_new,global_new,page))
            self.conn.execute('UPDATE tasks SET cursor=?,page_count=page_count+1,hits_first=CASE WHEN page_count=0 THEN ? ELSE hits_first END,hits_last=?,state=? WHERE task_id=?',(output_cursor,hits_total,hits_total,'running',task_id))
        return task_new, global_new

    def valid_count(self, run_id=None):
        if run_id is None:
            return self.conn.execute('SELECT count(*) FROM posts WHERE valid=1').fetchone()[0]
        return self.conn.execute('SELECT count(*) FROM post_run_quality WHERE valid=1 AND run_id=?',(run_id,)).fetchone()[0]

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
            self.conn.execute("UPDATE tasks SET state='partitioned',reason='normal_density_partition' WHERE task_id=?",(task_id,))
            self.conn.execute('UPDATE task_plans SET probe_source=? WHERE task_id=?',(int(parent['page_count']>0),task_id))
            if fail_hook:
                fail_hook()
        return ids
