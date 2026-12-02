"""SQLite page-level commits. Each Store belongs to exactly one thread."""
import hashlib
import json
import sqlite3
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
CREATE TABLE IF NOT EXISTS page_time_bounds(page_id INTEGER PRIMARY KEY REFERENCES page_audit,first_created_at TEXT,last_created_at TEXT);
CREATE TABLE IF NOT EXISTS post_hits(post_uri TEXT REFERENCES posts,task_id INTEGER REFERENCES tasks,run_id INTEGER REFERENCES runs,page_id INTEGER REFERENCES page_audit,PRIMARY KEY(post_uri,task_id));
CREATE TABLE IF NOT EXISTS post_observations(observation_id INTEGER PRIMARY KEY,post_uri TEXT REFERENCES posts,post_cid TEXT,observed_at TEXT,data_json TEXT);
CREATE TABLE IF NOT EXISTS errors(error_id INTEGER PRIMARY KEY,run_id INTEGER,task_id INTEGER,kind TEXT,created_at TEXT);
CREATE TABLE IF NOT EXISTS invalid_records(record_id INTEGER PRIMARY KEY,page_id INTEGER REFERENCES page_audit,data_json TEXT);
CREATE INDEX IF NOT EXISTS posts_author_time ON posts(author_did,created_at_utc);
CREATE INDEX IF NOT EXISTS posts_time ON posts(created_at_utc);
CREATE INDEX IF NOT EXISTS hits_task ON post_hits(task_id,post_uri);
CREATE INDEX IF NOT EXISTS tasks_state ON tasks(state,keyword_id);
CREATE INDEX IF NOT EXISTS audit_run_task ON page_audit(run_id,task_id);
'''


def cursor_hash(value):
    return hashlib.sha256(value.encode()).hexdigest() if value else None


class Store:
    def __init__(self, db_path):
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
            if version not in (0, 1, 2):
                raise ValueError('未知数据库 schema 版本')
            self.conn.executescript(SCHEMA)
            with self.conn:
                self.conn.execute('PRAGMA user_version=2')
                self.conn.execute("UPDATE tasks SET state='partial',reason='interrupted' WHERE state='running'")
        except BaseException:
            self.lock.release()
            raise

    def close(self):
        self.conn.close()
        self.lock.release()

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.close()

    def create_run(self, config):
        # Whitelist snapshots to prevent accidentally storing login material.
        allowed = {'timezone','study_start','study_end','start_local','end_local_exclusive','keywords','page_size','request_interval_seconds','max_search_requests','max_unique_posts','max_runtime_minutes','default_slice_minutes','global_overrides','min_slice_minutes','coverage_warning_hits','mode'}
        snapshot = json_value({k: v for k,v in config.items() if k in allowed})
        if any(word in snapshot.lower() for word in ('app_password', 'accessjwt', 'refreshjwt', 'session_string')):
            raise ValueError('配置快照不能包含凭据')
        digest = hashlib.sha256(snapshot.encode()).hexdigest()
        with self.conn:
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
        return dict(row)

    def set_state(self, task_id, state, reason=None):
        with self.conn:
            self.conn.execute('UPDATE tasks SET state=?,reason=? WHERE task_id=?',(state,reason,task_id))

    def record_page(self, task_id, records, output_cursor, hits_total, fingerprint, elapsed=0, anomaly=None, fail_hook=None):
        task = self.task(task_id)
        task_new = global_new = 0
        stamp = now()
        with self.conn:
            page = self.conn.execute('INSERT INTO page_audit(run_id,task_id,page_number,input_cursor_hash,output_cursor_hash,fingerprint,returned_count,hits_total,http_status,elapsed_seconds,observed_at,anomaly) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)',
                (task['run_id'],task_id,task['page_count']+1,cursor_hash(task['cursor']),cursor_hash(output_cursor),fingerprint,len(records),hits_total,200,elapsed,stamp,anomaly)).lastrowid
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
        return self.conn.execute('SELECT count(DISTINCT p.post_uri) FROM posts p JOIN post_hits h USING(post_uri) WHERE p.valid=1 AND h.run_id=?',(run_id,)).fetchone()[0]
