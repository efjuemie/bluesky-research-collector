"""Small offline comparison. Run from the checkout being measured."""
import argparse
import hashlib
import inspect
import json
import math
from pathlib import Path
import socket
import sys
import tempfile
import time
from unittest.mock import patch

sys.path.insert(0, str(Path.cwd()))
from scripts.phase_c_performance import FakeAPI, _hardware, _peak_rss_mib, no_network
from collector.export import export_project
from collector.monitor import window_diagnostics
from collector.parser import normalize_post
from collector.scheduler import initialize_run, snapshot
from collector.storage import Store


def summary(samples):
    values = sorted(samples)
    return {f'p{p}_ms': round(values[math.ceil(len(values)*p/100)-1]*1000, 3)
            for p in (50, 95, 99)}


def checkpoint_calls(root):
    # A virtual two seconds elapse per request, without sleeping or logging in.
    from collector import scheduler
    with Store(root/'worker.sqlite3') as store:
        run = initialize_run(store, dict(start_date='2026-11-04', end_date='2026-11-04',
            timezone='UTC', keywords=['mock'], mode='fixed', fixed_minutes=1440))
        api = FakeAPI(400, 100)
        with patch.object(scheduler, 'snapshot', wraps=snapshot) as counter:
            options = {'return_snapshot': False} if 'return_snapshot' in inspect.signature(scheduler.run_collection).parameters else {}
            scheduler.run_collection(store, api, run, clock=lambda: api.requests*2, **options)
            assert api.requests == 4
            return counter.call_count


def measure(root, pages, deferred):
    db = root / 'mock.sqlite3'
    config = dict(start_date='2026-11-04', end_date='2026-11-04', timezone='UTC',
                  keywords=[dict(id=k, q=k) for k in ('alpha', 'beta')],
                  mode='fixed', fixed_minutes=1440, page_size=100,
                  request_interval_seconds=2, candidate_max_hits=9999,
                  reported_saturation_threshold=10000)
    samples = {name: [] for name in ('normalize', 'commit', 'snapshot', 'diagnostics')}
    clock = time.perf_counter
    cpu = time.process_time()
    with Store(db) as store:
        run = initialize_run(store, config)
        tasks = list(store.conn.execute('SELECT root_task_id FROM daily_plans ORDER BY keyword_id'))
        if deferred:
            store.merge_mode = 'deferred'
        started = clock()
        for j, (task,) in enumerate(tasks):
            api = FakeAPI(pages*100, 100)
            cursor = None
            for i in range(pages):
                token = f'mock-{j}-{i}'
                store.begin_attempt(task, token)
                response = api.search({'cursor': cursor})
                raw = response['posts']
                if j:
                    for post in raw:
                        post['likeCount'] += 1
                cursor = response['cursor']
                store.update_attempt(token, outcome='response_received', http_status=200)
                digest = hashlib.sha256('\n'.join(p['uri'] for p in raw).encode()).hexdigest()
                t = clock()
                records = [normalize_post(p, '2026-11-04T00:00:00Z', '2026-11-05T00:00:00Z') for p in raw]
                samples['normalize'].append(clock()-t)
                t = clock()
                store.record_page(task, records, cursor, pages*100, digest, raw_posts=raw,
                                  warnings=[], attempt_id=token)
                samples['commit'].append(clock()-t)
            store.set_state(task, 'complete_reported')
        ingest = clock()-started
        staging_bytes = db.stat().st_size
        wal_bytes = Path(str(db)+'-wal').stat().st_size
        t = clock()
        if deferred:
            assert not store.conn.execute('SELECT 1 FROM posts LIMIT 1').fetchone()
            while store.materialize_pending():
                pass
        merge = clock()-t
        from collector import monitor
        if hasattr(monitor, 'light_snapshot'):
            samples['light'] = []
        for _ in range(7):
            if 'light' in samples:
                t = clock()
                monitor.light_snapshot(store.conn, run)
                samples['light'].append(clock()-t)
            t = clock()
            counts = snapshot(store, run)['counts']
            samples['snapshot'].append(clock()-t)
            t = clock()
            window_diagnostics(store.conn, run)
            samples['diagnostics'].append(clock()-t)
        assert counts['unique_posts'] == pages*100 and counts['associations'] == pages*200
        assert not store.conn.execute('PRAGMA foreign_key_check').fetchone()
        plan = [r[3] for r in store.conn.execute('EXPLAIN QUERY PLAN SELECT COUNT(DISTINCT p.author_did) FROM posts p JOIN post_run_quality q USING(post_uri) WHERE q.run_id=?', (run,))]
    t = clock()
    manifest = export_project(db, root/'out', run_id=run)
    export = clock()-t
    assert manifest['files']['posts.csv']['rows'] == pages*100
    cpu_seconds = time.process_time()-cpu
    return dict(worker_snapshots=checkpoint_calls(root), machine=_hardware(), deferred=deferred, counts=counts, author_plan=plan,
                timings={k: summary(v) for k,v in samples.items()},
                ingest_s=round(ingest, 4), merge_s=round(merge, 4), csv_s=round(export, 4),
                records_per_s=round(pages*200/ingest), cpu_s=round(cpu_seconds, 3),
                peak_rss_mib=round(_peak_rss_mib(), 2), db_before_merge=staging_bytes,
                wal_before_merge=wal_bytes, final_db_bytes=db.stat().st_size)


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--pages', type=int, default=12, help='100 records per page per keyword')
    parser.add_argument('--deferred', action='store_true')
    args = parser.parse_args()
    if args.pages < 1:
        parser.error('pages must be positive')
    socket.socket.connect = socket.socket.connect_ex = no_network
    with tempfile.TemporaryDirectory() as directory:
        print(json.dumps(measure(Path(directory), args.pages, args.deferred), indent=2))
