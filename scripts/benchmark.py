"""Offline synthetic scale check; use production parser, page commits and CSV exporter.

Each scale runs in a fresh child process so peak RSS is independent. Databases and
exports live in TemporaryDirectory and are deleted even after assertion failures.
"""
import argparse
import csv
import hashlib
from importlib.metadata import version
import json
from pathlib import Path
import platform
import resource
import socket
import subprocess
import sys
import tempfile
import time
from datetime import datetime, timezone

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))


def no_network(*args, **kwargs):
    raise RuntimeError('Synthetic benchmark must never access the network')


def view(index):
    did = 'did:plc:synthetic%08d' % (index % 10000)
    record = {'$type': 'app.bsky.feed.post',
              'text': '合成研究 fixture 😀 #midterms\n"quoted", row %d' % index,
              'createdAt': '2026-11-04T04:%02d:%02d.967Z' % ((index // 60) % 60, index % 60),
              'langs': ['en', 'zh'],
              'facets': [{'features': [{'$type': 'app.bsky.richtext.facet#link',
                                        'uri': 'https://example.invalid/synthetic/%d' % index}]}]}
    if index % 5 == 0:
        parent = 'at://did:plc:syntheticparent/app.bsky.feed.post/parent'
        record['reply'] = {'parent': {'uri': parent}, 'root': {'uri': parent}}
    if index % 7 == 0:
        record['embed'] = {'$type': 'app.bsky.embed.record',
                           'record': {'uri': 'at://did:plc:syntheticquote/app.bsky.feed.post/quote'}}
    return {'uri': 'at://%s/app.bsky.feed.post/synthetic%09d' % (did, index),
            'cid': 'synthetic-cid-%d' % index,
            'author': {'did': did, 'handle': 'synthetic%08d.invalid' % (index % 10000)},
            'record': record, 'indexedAt': '2026-11-04T05:00:01.123Z',
            'likeCount': index % 20, 'replyCount': 0}


def measure(count):
    # Fail closed even if an imported production module accidentally tries I/O.
    socket.socket = no_network
    socket.create_connection = no_network
    from collector.parser import normalize_post
    from collector.storage import Store
    from collector.pilot_export import export_csv

    start, end = '2026-11-04T04:00:00Z', '2026-11-04T05:00:00Z'
    secondary = (count + 9) // 10
    with tempfile.TemporaryDirectory(prefix='bluesky-synthetic-') as directory:
        db = Path(directory) / 'synthetic.sqlite3'
        began = time.perf_counter()
        with Store(db) as store:
            run_id = store.create_run({'mode': 'synthetic_benchmark', 'study_start': start,
                                       'study_end': end, 'timezone': 'America/New_York'})
            primary = store.add_task(run_id, 'synthetic-primary', '合成 primary', start, end)
            overlap = store.add_task(run_id, 'synthetic-secondary', '合成 secondary', start, end)
            for task, indices in ((primary, range(count)), (overlap, range(0, count, 10))):
                total = count if task == primary else secondary
                page = []
                completed = 0
                for index in indices:
                    page.append(normalize_post(view(index), start, end))
                    if len(page) == 100 or completed + len(page) == total:
                        completed += len(page)
                        fingerprint = hashlib.sha256('\n'.join(x['post_uri'] for x in page).encode()).hexdigest()
                        store.record_page(task, page, str(completed) if completed < total else None,
                                          total, fingerprint)
                        page = []
                store.set_state(task, 'complete_reported')
            ingest_seconds = time.perf_counter() - began
            assert store.valid_count() == count
            for table, expected in [('posts', count), ('post_keyword', count + secondary),
                                    ('post_hits', count + secondary), ('post_observations', 0)]:
                assert store.conn.execute('SELECT COUNT(*) FROM ' + table).fetchone()[0] == expected, table
            assert store.conn.execute('PRAGMA integrity_check').fetchone()[0] == 'ok'
            assert not store.conn.execute('PRAGMA foreign_key_check').fetchall()
            # Measure checkpointed main DB and live WAL separately, while no reader
            # holds a snapshot. The export opens its own consistent read connection.
            wal = Path(str(db) + '-wal')
            live_wal_bytes = wal.stat().st_size if wal.exists() else 0
            store.conn.execute('PRAGMA wal_checkpoint(TRUNCATE)')
            db_bytes = db.stat().st_size
            export_started = time.perf_counter()
            destination = Path(directory) / 'export'
            manifest = export_csv(db, destination, run_id=run_id)
            export_seconds = time.perf_counter() - export_started
            assert manifest['files']['posts.csv']['rows'] == count
            assert manifest['files']['post_keywords.csv']['rows'] == count + secondary
            keyword_counts = sorted(x['rows'] for key, x in manifest['files'].items()
                                    if key.startswith('by_keyword/'))
            assert keyword_counts == sorted([count, secondary])
            # Stream the exported main table; do not materialize its rows in RAM.
            seen = overlap_rows = 0
            previous_uri = ''
            with (destination / 'posts.csv').open(encoding='utf-8-sig', newline='') as stream:
                for row in csv.DictReader(stream):
                    seen += 1
                    assert row['post_uri'] > previous_uri, 'main CSV must have unique sorted URIs'
                    previous_uri = row['post_uri']
                    links = json.loads(row['keyword_ids_json'])
                    assert len(links) == int(row['keyword_count'])
                    assert 'synthetic-primary' in links
                    index = int(row['post_uri'].rsplit('synthetic', 1)[1])
                    assert ('synthetic-secondary' in links) == (index % 10 == 0)
                    overlap_rows += int('synthetic-secondary' in links)
            assert seen == count and overlap_rows == secondary
            for filename, keyword in manifest['keyword_file_map'].items():
                subset_count = 0
                with (destination / 'by_keyword' / filename).open(encoding='utf-8-sig', newline='') as stream:
                    for row in csv.DictReader(stream):
                        subset_count += 1
                        assert row['query_keyword'] == keyword['q']
                        assert keyword['keyword_id'] in json.loads(row['keyword_ids_json'])
                        index = int(row['post_uri'].rsplit('synthetic', 1)[1])
                        assert 0 <= index < count
                        if keyword['keyword_id'] == 'synthetic-secondary':
                            assert index % 10 == 0
                assert subset_count == (count if keyword['keyword_id'] == 'synthetic-primary' else secondary)
            export_bytes = sum(path.stat().st_size for path in destination.rglob('*') if path.is_file())
            pages = store.conn.execute('SELECT COUNT(*) FROM page_audit').fetchone()[0]
        rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        rss_bytes = rss if sys.platform == 'darwin' else rss * 1024
        return {'synthetic': True, 'unique_posts': count, 'source_links': count + secondary,
                'pages': pages, 'ingest_seconds': round(ingest_seconds, 3),
                'ingest_unique_per_second': round(count / ingest_seconds, 1),
                'csv_export_seconds': round(export_seconds, 3),
                'peak_rss_mib': round(rss_bytes / 1024**2, 2),
                'database_mib': round(db_bytes / 1024**2, 2),
                'live_wal_mib': round(live_wal_bytes / 1024**2, 2),
                'csv_bundle_mib': round(export_bytes / 1024**2, 2),
                'validation': 'PASS', 'actual_api_requests': 0}


def main():
    parser = argparse.ArgumentParser(description='纯离线合成规模验证，不读取凭据、不联网')
    parser.add_argument('--sizes', nargs='+', type=int, default=[1000, 50000, 100000])
    parser.add_argument('--include-500k', action='store_true')
    parser.add_argument('--report', type=Path, help='可选JSON测量报告路径')
    parser.add_argument('--one', type=int, help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.one is not None:
        if args.one <= 0:
            parser.error('size must be positive')
        print(json.dumps(measure(args.one), ensure_ascii=False))
        return
    sizes = list(dict.fromkeys(args.sizes + ([500000] if args.include_500k else [])))
    if any(size <= 0 for size in sizes):
        parser.error('sizes must be positive')
    report = {'measured_at_utc': datetime.now(timezone.utc).isoformat(),
              'python': sys.version.split()[0], 'platform': platform.platform(),
              'installed_atproto': version('atproto'),
              'kind': 'offline_synthetic_production_path', 'results': []}
    for size in sizes:
        child = subprocess.run([sys.executable, str(Path(__file__).resolve()), '--one', str(size)],
                               check=True, capture_output=True, text=True)
        result = json.loads(child.stdout)
        report['results'].append(result)
        print(json.dumps(result, ensure_ascii=False), flush=True)
    if args.report:
        args.report.write_text(json.dumps(report, ensure_ascii=False, indent=2) + '\n', encoding='utf-8')


if __name__ == '__main__':
    main()
