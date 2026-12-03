"""Offline v6 page commit, monitoring, and CSV/XLSX export benchmark."""
import argparse
import csv
from datetime import datetime, timedelta, timezone
import hashlib
import json
import os
from pathlib import Path
import platform
import resource
import socket
import sqlite3
import sys
import tempfile
import time

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))


def no_network(*args, **kwargs):
    raise RuntimeError('Synthetic phase C benchmark must not access the network')


class FakeAPI:
    def __init__(self, size, page_size):
        self.size = size
        self.page_size = page_size
        self.requests = 0

    @staticmethod
    def _post(index):
        created = datetime(2026, 11, 4, tzinfo=timezone.utc) + timedelta(seconds=index % 86400)
        did = 'did:plc:synthetic%08d' % (index % 10000)
        record = {
            '$type': 'app.bsky.feed.post',
            'text': 'Synthetic benchmark row %d 😀 #research' % index,
            'createdAt': created.isoformat().replace('+00:00', 'Z'),
            'langs': ['en'],
        }
        return {
            'uri': 'at://%s/app.bsky.feed.post/synthetic%09d' % (did, index),
            'cid': 'synthetic-cid-%d' % index,
            'author': {'did': did, 'handle': 'synthetic%08d.invalid' % (index % 10000)},
            'record': record,
            'indexedAt': created.isoformat().replace('+00:00', 'Z'),
            'likeCount': index % 20,
            'replyCount': index % 7,
            'repostCount': index % 4,
        }

    def search(self, params):
        self.requests += 1
        cursor = params.get('cursor')
        offset = int(cursor.split(':', 1)[1]) if cursor else 0
        stop = min(offset + self.page_size, self.size)
        return {
            'posts': [self._post(index) for index in range(offset, stop)],
            'cursor': 'synthetic:%d' % stop if stop < self.size else None,
            'hitsTotal': self.size,
        }


def _peak_rss_mib():
    peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return peak / (1024 * 1024) if sys.platform == 'darwin' else peak / 1024


def _hardware():
    memory_bytes = None
    try:
        memory_bytes = os.sysconf('SC_PAGE_SIZE') * os.sysconf('SC_PHYS_PAGES')
    except (AttributeError, OSError, ValueError):
        pass
    return {
        'platform': platform.platform(),
        'processor': platform.processor() or None,
        'logical_cpus': os.cpu_count(),
        'physical_memory_mib': round(memory_bytes / (1024 * 1024), 1) if memory_bytes else None,
        'python': platform.python_version(),
        'sqlite': sqlite3.sqlite_version,
    }


def measure(size):
    if isinstance(size, bool) or not isinstance(size, int) or size < 1:
        raise ValueError('size must be a positive integer')

    from openpyxl import load_workbook
    from collector.export import export_project
    from collector.parser import normalize_post
    from collector.scheduler import initialize_run, snapshot
    from collector.storage import Store

    socket.socket.connect = no_network
    socket.socket.connect_ex = no_network
    socket.socket.sendto = no_network
    socket.create_connection = no_network

    page_size = 100
    start, end = '2026-11-04T00:00:00Z', '2026-11-05T00:00:00Z'
    config = {
        'start_date': '2026-11-04', 'end_date': '2026-11-04', 'timezone': 'UTC',
        'keywords': [{'id': 'synthetic', 'q': 'synthetic benchmark'}],
        'mode': 'fixed', 'fixed_minutes': 1440, 'page_size': page_size,
        'candidate_max_hits': max(size, 9999),
        'reported_saturation_threshold': max(size, 9999) + 1,
        'request_interval_seconds': 0.001,
    }
    with tempfile.TemporaryDirectory(prefix='bluesky-phase-c-') as temporary:
        base = Path(temporary)
        db_path = base / 'synthetic.sqlite3'
        api = FakeAPI(size, page_size)
        ingest_started = time.perf_counter()
        with Store(db_path) as store:
            run_id = initialize_run(store, config)
            task_id = store.conn.execute(
                'SELECT root_task_id FROM daily_plans WHERE run_id=?', (run_id,)
            ).fetchone()[0]
            task = store.task(task_id)
            page_count = 0
            while True:
                attempt_id = 'synthetic-page-%06d' % (page_count + 1)
                store.begin_attempt(task_id, attempt_id)
                response = api.search({'cursor': task['cursor'], 'limit': page_size})
                raw_posts = response['posts']
                records = [normalize_post(post, start, end) for post in raw_posts]
                response_bytes = len(json.dumps(response, ensure_ascii=False).encode('utf-8'))
                store.update_attempt(attempt_id, outcome='response_received', http_status=200,
                                     http_attempt_count=1, response_bytes=response_bytes,
                                     content_type_class='json')
                fingerprint = hashlib.sha256(
                    '\n'.join(post['uri'] for post in raw_posts).encode('utf-8')
                ).hexdigest()
                store.record_page(task_id, records, response['cursor'], response['hitsTotal'],
                                  fingerprint, raw_posts=raw_posts, warnings=[],
                                  attempt_id=attempt_id)
                page_count += 1
                task = store.task(task_id)
                if response['cursor'] is None:
                    break
            store.set_state(task_id, 'complete_reported')
            ingest_seconds = time.perf_counter() - ingest_started

            assert store.valid_count(run_id) == size
            assert store.conn.execute('SELECT COUNT(*) FROM page_audit WHERE run_id=?', (run_id,)).fetchone()[0] == page_count
            assert store.conn.execute('PRAGMA integrity_check').fetchone()[0] == 'ok'
            assert not store.conn.execute('PRAGMA foreign_key_check').fetchall()
            store.conn.execute('PRAGMA wal_checkpoint(TRUNCATE)')
            database_bytes = db_path.stat().st_size

            monitor_started = time.perf_counter()
            monitoring = snapshot(store, run_id)
            monitor_seconds = time.perf_counter() - monitor_started
            assert monitoring['counts']['unique_posts'] == size
            assert monitoring['counts']['returned'] == size
            assert monitoring['metrics']['logical_search_calls'] == api.requests
            assert monitoring['metrics']['committed_pages'] == page_count

        output = base / 'export'
        export_started = time.perf_counter()
        manifest = export_project(db_path, output, formats=('csv', 'xlsx'), run_id=run_id)
        export_seconds = time.perf_counter() - export_started
        assert manifest['files']['posts.csv']['rows'] == size
        assert manifest['files']['posts.xlsx']['rows'] == size

        csv_rows = 0
        with (output / 'posts.csv').open(encoding='utf-8-sig', newline='') as stream:
            for row in csv.DictReader(stream):
                assert row['post_uri']
                csv_rows += 1
        book = load_workbook(output / 'posts.xlsx', read_only=True, data_only=False)
        xlsx_rows = 0
        for sheet in book.worksheets:
            rows = iter(sheet.iter_rows())
            next(rows, None)
            xlsx_rows += sum(1 for _ in rows)
        book.close()
        assert csv_rows == xlsx_rows == size

        return {
            'kind': 'synthetic_offline_v6',
            'unique_posts': size,
            'page_size': page_size,
            'pages': page_count,
            'fake_api_requests': api.requests,
            'actual_network_requests': 0,
            'ingest_seconds': round(ingest_seconds, 3),
            'ingest_posts_per_second': round(size / ingest_seconds, 1) if ingest_seconds else None,
            'monitor_snapshot_seconds': round(monitor_seconds, 4),
            'export_csv_xlsx_seconds': round(export_seconds, 3),
            'peak_rss_mib': round(_peak_rss_mib(), 2),
            'database_mib': round(database_bytes / (1024 * 1024), 2),
            'export_bundle_mib': round(sum(path.stat().st_size for path in output.rglob('*') if path.is_file()) / (1024 * 1024), 2),
            'csv_readback_rows': csv_rows,
            'xlsx_readback_rows': xlsx_rows,
            'monitor': {
                'returned': monitoring['counts']['returned'],
                'unique_posts': monitoring['counts']['unique_posts'],
                'logical_search_calls': monitoring['metrics']['logical_search_calls'],
                'committed_pages': monitoring['metrics']['committed_pages'],
                'verified_fraction': monitoring['verified_fraction'],
            },
            'hardware': _hardware(),
            'passed': True,
        }


def main():
    parser = argparse.ArgumentParser(description='离线测量 v6 页面事务、监控响应和 CSV/XLSX 导出')
    parser.add_argument('--size', type=int, default=115283, help='合成帖子数（默认 115283）')
    parser.add_argument('--report', type=Path, help='写入 JSON 测量报告')
    args = parser.parse_args()
    result = measure(args.size)
    encoded = json.dumps(result, ensure_ascii=False, indent=2)
    print(encoded)
    if args.report:
        args.report.parent.mkdir(parents=True, exist_ok=True)
        args.report.write_text(encoded + '\n', encoding='utf-8')


if __name__ == '__main__':
    main()
