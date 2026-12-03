import csv
import hashlib
import json
import sqlite3
from pathlib import Path

from openpyxl import load_workbook

from collector.export import export_project
from collector.parser import normalize_post
from collector.storage import Store


START = '2026-11-04T04:00:00Z'
END = '2026-11-04T05:00:00Z'
CURSOR_SENTINEL = 'CURSOR_SENTINEL_do_not_export_opaque_v6'
AUTH_SENTINEL = 'AUTH_SENTINEL_should_not_export_v6'


def raw_post(index):
    return {
        'uri': 'at://did:plc:fixture/app.bsky.feed.post/p%d' % index,
        'cid': 'cid-%d' % index,
        'author': {'did': 'did:plc:fixture', 'handle': 'fixture.test'},
        'record': {'text': 'synthetic post %d' % index, 'createdAt': '2026-11-04T04:30:00Z'},
        'indexedAt': '2026-11-04T04:30:01Z',
        'likeCount': 0,
    }


def add_page(store, task_id, attempt_number, raws, cursor, hits_total, quarantine=None):
    attempt_id = '%032x' % attempt_number
    store.begin_attempt(task_id, attempt_id)
    store.update_attempt(attempt_id, outcome='response_received', http_status=200,
                         http_attempt_count=1, response_bytes=123, content_type_class='json')
    records = [normalize_post(raw, START, END) for raw in raws]
    fingerprint = hashlib.sha256('\n'.join(raw['uri'] for raw in raws).encode()).hexdigest()
    store.record_page(task_id, records, cursor, hits_total, fingerprint, raw_posts=raws,
                      warnings=[], attempt_id=attempt_id, quarantine=quarantine)
    return attempt_id


def csv_rows(path):
    with path.open(encoding='utf-8-sig', newline='') as stream:
        return list(csv.DictReader(stream))


def workbook_rows(path):
    book = load_workbook(path, read_only=True, data_only=False)
    result = []
    for sheet in book.worksheets:
        rows = iter(sheet.iter_rows(values_only=True))
        fields = next(rows, ())
        result.extend(dict(zip(fields, row)) for row in rows)
    book.close()
    return result


def test_v6_audits_redact_cursors_and_preserve_manifest_integrity(tmp_path):
    db = tmp_path / 'research.sqlite'
    with Store(db) as store:
        run = store.create_run({'study_start': START, 'study_end': END})
        task = store.add_task(run, 'kw1', 'first query', START, END)
        raw = [raw_post(1), raw_post(2)]
        digest = hashlib.sha256(json.dumps(raw[1], sort_keys=True).encode()).hexdigest()
        first_attempt = add_page(store, task, 1, raw, CURSOR_SENTINEL, 3,
            quarantine=[dict(record_index=1, reason_kind='malformed_post',
                             field_path='post.record.text', record_sha256=digest)])
        add_page(store, task, 2, [raw_post(3)], None, 3)
        store.set_state(task, 'complete_reported')
        wait_id = store.begin_access_wait(run, 'rate_limited_429', 1790000000, True,
                                          task_id=task, attempt_id=first_attempt, attempt_number=1)
        store.finish_access_wait(wait_id, 'finished', 'retry_pending')
        store.record_error(run, task, 'malformed_or_unknown_response', {
            'stage': 'search', 'http_status': 200, 'request_category': 'search',
            'request_path': '/xrpc/app.bsky.feed.searchPosts', 'exception_class': 'ValidationError',
            'field_path': 'posts', 'error_type': 'model_type', 'input': AUTH_SENTINEL,
            'ctx': {'token': AUTH_SENTINEL}, 'raw_exception': CURSOR_SENTINEL,
        })
        with store.conn:
            store.conn.execute('INSERT INTO run_events(run_id,kind,created_at,details_json) VALUES(?,?,?,?)',
                (run, 'same_run_recovery_preflight_approved', START, json.dumps({
                    'evidence_digest': 'a' * 64,
                    'page_count': 1638,
                    'target': {'task_id': task, 'state': 'failed', 'page_count': 2,
                               'next_page_number': 3, 'cursor_present': False,
                               'cursor_hash': None, 'expected_action': 'finish_from_committed_pages_locally'},
                    'opaque_cursor': CURSOR_SENTINEL, 'authorization': AUTH_SENTINEL,
                })))

        cursor_task = store.add_task(run, 'kw_cursor', 'cursor fixture', START, END)
        add_page(store, cursor_task, 4, [raw_post(4)], CURSOR_SENTINEL, 1)

        other_run = store.create_run({'study_start': START, 'study_end': END, 'timezone': 'UTC'})
        other_task = store.add_task(other_run, 'kw3', 'other run', START, END)
        add_page(store, other_task, 3, [raw_post(30)], None, 1)
        store.set_state(other_task, 'complete_reported')

    output = tmp_path / 'export'
    manifest = export_project(db, output, ('csv', 'xlsx'), run_id=run)
    expected_new = {'window_quality', 'recovery_audit', 'request_attempts', 'access_waits', 'quarantine_summary'}
    assert expected_new <= {Path(name).stem for name in manifest['files']}
    assert manifest['schema_version'] == 6
    assert manifest['export_schema_version'] == 6
    assert manifest['cursor_redaction']['raw_cursor_exported'] is False
    assert manifest['cursor_redaction']['hash_algorithm'] == 'SHA-256'
    assert manifest['files']['posts.csv']['rows'] == 3
    assert manifest['files']['posts.xlsx']['rows'] == 3

    sliced = csv_rows(output / 'slice_coverage.csv')
    assert len(sliced) == 2
    cursor_row = next(row for row in sliced if row['task_id'] == str(cursor_task))
    assert cursor_row['cursor'] == '[REDACTED]'
    assert cursor_row['cursor_present'] == 'True'
    assert cursor_row['cursor_hash'] == hashlib.sha256(CURSOR_SENTINEL.encode()).hexdigest()
    assert {'cursor', 'cursor_present', 'cursor_hash'} <= set(cursor_row)

    quality = csv_rows(output / 'window_quality.csv')
    assert len(quality) == 2
    task_quality = next(row for row in quality if row['task_id'] == str(task))
    assert task_quality['execution_state'] == 'cursor_exhausted'
    assert task_quality['coverage_quality'] == 'exhausted_quarantined'
    assert task_quality['reported_count'] == '3' and task_quality['actual_count'] == '2'
    assert task_quality['count_gap'] == '1' and task_quality['report_stable'] == 'True'
    assert task_quality['cursor_exhausted'] == 'True' and task_quality['critical_date'] == 'True'

    attempts = csv_rows(output / 'request_attempts.csv')
    assert len(attempts) == 3
    continuation = next(row for row in attempts if row['task_id'] == str(task) and row['page_number'] == '2')
    assert continuation['cursor_hash'] == hashlib.sha256(CURSOR_SENTINEL.encode()).hexdigest()
    waits = csv_rows(output / 'access_waits.csv')
    assert len(waits) == 1 and waits[0]['run_id'] == str(run)
    quarantine = csv_rows(output / 'quarantine_summary.csv')
    assert len(quarantine) == 1
    assert quarantine[0]['reason_kind'] == 'malformed_post'
    assert quarantine[0]['quarantined_records'] == '1'
    assert quarantine[0]['parse_status'] == 'quarantined'
    recovery = csv_rows(output / 'recovery_audit.csv')
    assert len(recovery) == 1
    assert recovery[0]['old_state'] == 'failed' and recovery[0]['new_state'] == 'partial'
    assert recovery[0]['page_count'] == '2' and recovery[0]['next_page_number'] == '3'
    assert recovery[0]['page_sequence'] == '[1,2]' and recovery[0]['last_page_number'] == '2'
    assert recovery[0]['replayed'] == 'False'

    for filename, entry in manifest['files'].items():
        path = output / filename
        digest = hashlib.sha256(path.read_bytes()).hexdigest()
        assert digest == entry['sha256']
        if filename.endswith('.csv'):
            assert len(csv_rows(path)) == entry['rows']
        elif filename.endswith('.xlsx'):
            assert len(workbook_rows(path)) == entry['rows']

    for path in output.rglob('*.csv'):
        contents = path.read_text(encoding='utf-8-sig')
        assert CURSOR_SENTINEL not in contents
        assert AUTH_SENTINEL not in contents
    for name in ('manifest.json', 'export_manifest.json'):
        contents = (output / name).read_text(encoding='utf-8')
        assert CURSOR_SENTINEL not in contents and AUTH_SENTINEL not in contents
    for path in output.rglob('*.xlsx'):
        values = workbook_rows(path)
        assert all(CURSOR_SENTINEL not in str(value) and AUTH_SENTINEL not in str(value)
                   for row in values for value in row.values() if value is not None)


def test_new_audits_respect_keyword_filter(tmp_path):
    db = tmp_path / 'filtered.sqlite'
    with Store(db) as store:
        run = store.create_run({'study_start': START, 'study_end': END})
        task1 = store.add_task(run, 'kw1', 'first', START, END)
        aid1 = add_page(store, task1, 1, [raw_post(1)], None, 1)
        store.set_state(task1, 'complete_reported')
        store.begin_access_wait(run, 'rate_limited_429', 1790000000, True,
                                task_id=task1, attempt_id=aid1)
        task2 = store.add_task(run, 'kw2', 'second', START, END)
        aid2 = add_page(store, task2, 2, [raw_post(2)], None, 1)
        store.set_state(task2, 'complete_reported')
        store.begin_access_wait(run, 'server_retry_wait', 1790000000, True,
                                task_id=task2, attempt_id=aid2)

    output = tmp_path / 'keyword-only'
    export_project(db, output, ('csv',), keywords=['kw2'])
    assert {row['task_id'] for row in csv_rows(output / 'window_quality.csv')} == {str(task2)}
    assert {row['task_id'] for row in csv_rows(output / 'request_attempts.csv')} == {str(task2)}
    assert {row['task_id'] for row in csv_rows(output / 'access_waits.csv')} == {str(task2)}
    assert csv_rows(output / 'recovery_audit.csv') == []
    assert csv_rows(output / 'quarantine_summary.csv') == []


def test_legacy_schema_exports_mark_v6_counts_unknown_without_migration(tmp_path):
    db = tmp_path / 'legacy.sqlite'
    with Store(db) as store:
        run = store.create_run({'study_start': START, 'study_end': END})
        task = store.add_task(run, 'kw', 'legacy', START, END)
        add_page(store, task, 1, [raw_post(1)], None, 1)
        store.set_state(task, 'complete_reported')
        with store.conn:
            store.conn.execute('DROP TABLE access_waits')
            store.conn.execute('DROP TABLE request_attempts')
            store.conn.execute('DROP TABLE quarantine_records')
            store.conn.execute('PRAGMA user_version=5')

    output = tmp_path / 'legacy-export'
    manifest = export_project(db, output, ('csv',), run_id=run)
    assert manifest['schema_version'] == 5
    assert manifest['legacy_unknown_counts']['response_decode_failures'] is None
    assert manifest['request_counters']['transport_failures']['value'] is None
    assert csv_rows(output / 'request_attempts.csv')[0]['status'] == 'unavailable_legacy_schema'
    assert csv_rows(output / 'access_waits.csv')[0]['status'] == 'unavailable_legacy_schema'
    assert csv_rows(output / 'quarantine_summary.csv')[0]['status'] == 'unavailable_legacy_schema'
    assert csv_rows(output / 'recovery_audit.csv')[0]['status'] == 'unavailable_legacy_schema'
    with sqlite3.connect(db) as conn:
        assert conn.execute('PRAGMA user_version').fetchone()[0] == 5


def test_quarantined_completed_window_is_unknown_in_quality_daily_and_manifest(tmp_path):
    from collector.scheduler import initialize_run

    db = tmp_path / 'strict-coverage.sqlite'
    with Store(db) as store:
        run = initialize_run(store, {
            'start_date': '2026-11-04', 'end_date': '2026-11-04', 'timezone': 'UTC',
            'keywords': ['fixture'], 'mode': 'fixed', 'fixed_minutes': 1440,
        })
        task = store.conn.execute('SELECT root_task_id FROM daily_plans WHERE run_id=?', (run,)).fetchone()[0]
        task_row = store.task(task)
        raws = [raw_post(41), raw_post(42)]
        records = [normalize_post(raw, task_row['since'], task_row['until']) for raw in raws]
        quarantined_hash = hashlib.sha256(json.dumps(raws[1], sort_keys=True).encode()).hexdigest()
        store.record_page(task, records, None, 2, 'fixture-fingerprint', raw_posts=raws, warnings=[],
                          quarantine=[dict(record_index=1, reason_kind='malformed_post',
                                           field_path='post.record.text', record_sha256=quarantined_hash)])
        store.set_state(task, 'complete_reported')

    output = tmp_path / 'strict-coverage-export'
    manifest = export_project(db, output, ('csv',), run_id=run)
    quality = csv_rows(output / 'window_quality.csv')
    daily = csv_rows(output / 'daily_coverage.csv')
    assert len(quality) == len(daily) == 1
    assert quality[0]['coverage_quality'] == 'exhausted_quarantined'
    assert quality[0]['execution_state'] == 'cursor_exhausted'
    assert quality[0]['cursor_exhausted'] == 'True'
    assert daily[0]['verified_seconds'] == '0'
    assert daily[0]['status'] == 'coverage_unknown'
    assert manifest['partial'] is True


def test_empty_reported_state_without_page_evidence_is_not_complete(tmp_path):
    from collector.scheduler import initialize_run

    db = tmp_path / 'unpaged-empty.sqlite'
    with Store(db) as store:
        run = initialize_run(store, {
            'start_date': '2026-11-04', 'end_date': '2026-11-04', 'timezone': 'UTC',
            'keywords': ['fixture'], 'mode': 'fixed', 'fixed_minutes': 1440,
        })
        task = store.conn.execute('SELECT root_task_id FROM daily_plans WHERE run_id=?', (run,)).fetchone()[0]
        store.set_state(task, 'empty_reported')

    output = tmp_path / 'unpaged-empty-export'
    manifest = export_project(db, output, ('csv',), run_id=run)
    quality = csv_rows(output / 'window_quality.csv')
    daily = csv_rows(output / 'daily_coverage.csv')
    assert quality[0]['execution_state'] == 'interrupted'
    assert quality[0]['cursor_exhausted'] == 'False'
    assert daily[0]['verified_seconds'] == '0'
    assert daily[0]['status'] == 'coverage_unknown'
    assert manifest['partial'] is True


def test_pending_window_without_page_evidence_marks_manifest_partial(tmp_path):
    db = tmp_path / 'pending-without-pages.sqlite'
    with Store(db) as store:
        run = store.create_run({'study_start': START, 'study_end': END})
        store.add_task(run, 'kw', 'pending window', START, END)

    output = tmp_path / 'pending-without-pages-export'
    manifest = export_project(db, output, ('csv',), run_id=run)
    quality = csv_rows(output / 'window_quality.csv')
    assert quality[0]['execution_state'] == 'pending'
    assert quality[0]['cursor_exhausted'] == 'False'
    assert manifest['partial'] is True


def test_approved_legacy_time_warning_matches_monitor_and_export_without_rewriting_audit(tmp_path):
    from collector.recovery import review_task
    from collector.scheduler import initialize_run, snapshot

    db = tmp_path / 'approved-legacy-warning.sqlite'
    with Store(db) as store:
        run = initialize_run(store, {
            'start_date': '2026-11-04', 'end_date': '2026-11-04', 'timezone': 'UTC',
            'keywords': ['approved', 'unapproved'], 'mode': 'fixed', 'fixed_minutes': 1440,
        })
        task_rows = list(store.conn.execute(
            'SELECT task_id,q,keyword_id FROM tasks WHERE run_id=?', (run,)))
        tasks = {row['q']: row['task_id'] for row in task_rows}
        keyword_ids = {row['q']: row['keyword_id'] for row in task_rows}
        page_ids = {}
        for attempt, query in enumerate(('approved', 'unapproved'), start=10):
            task_id = tasks[query]
            raw = raw_post(attempt)
            task_row = store.task(task_id)
            record = normalize_post(raw, task_row['since'], task_row['until'])
            fingerprint = hashlib.sha256(record['post_uri'].encode()).hexdigest()
            store.begin_attempt(task_id, '%032x' % attempt)
            store.update_attempt('%032x' % attempt, outcome='response_received',
                                 http_status=200, http_attempt_count=1, response_bytes=123,
                                 content_type_class='json')
            store.record_page(task_id, [record], None, 1, fingerprint, raw_posts=[raw],
                              warnings=[], attempt_id='%032x' % attempt,
                              anomaly='nonmonotonic_declared_time')
            page_ids[query] = store.conn.execute(
                'SELECT page_id FROM page_audit WHERE task_id=?', (task_id,)).fetchone()[0]
            store.set_state(task_id, 'incomplete', 'nonmonotonic_declared_time')
        with store.conn:
            store.conn.execute("UPDATE runs SET state='coverage_requires_review',reason='nonmonotonic_declared_time',search_requests=2 WHERE run_id=?", (run,))
            store.conn.execute('UPDATE request_metrics SET logical_search_calls=2,probe_search_calls=2 WHERE run_id=?', (run,))

        review_task(store, tasks['approved'], confirmed=True, access_status={})
        approved_quality = store._refresh_task_quality(tasks['approved'])
        unapproved_quality = store._refresh_task_quality(tasks['unapproved'])
        assert approved_quality['coverage_quality'] == 'report_matched'
        assert approved_quality['cursor_exhausted'] is True
        assert unapproved_quality['coverage_quality'] == 'pagination_anomaly'

        monitor_days = snapshot(store, run)['daily_coverage']
        monitor_verified = {day['keyword_id']: day['verified_seconds'] for day in monitor_days}

    output = tmp_path / 'approved-legacy-warning-export'
    manifest = export_project(db, output, ('csv',), run_id=run)
    quality = {row['q']: row for row in csv_rows(output / 'window_quality.csv')}
    daily = {row['keyword_id']: row for row in csv_rows(output / 'daily_coverage.csv')}
    ids = keyword_ids
    assert quality['approved']['coverage_quality'] == 'report_matched'
    assert quality['approved']['cursor_exhausted'] == 'True'
    assert quality['unapproved']['coverage_quality'] == 'pagination_anomaly'
    assert float(daily[ids['approved']]['verified_seconds']) == monitor_verified[ids['approved']] == 86400
    assert float(daily[ids['unapproved']]['verified_seconds']) == monitor_verified[ids['unapproved']] == 0
    assert manifest['partial'] is True

    raw_audit = {int(row['page_id']): row for row in csv_rows(output / 'page_audit.csv')}
    assert raw_audit[page_ids['approved']]['anomaly'] == 'nonmonotonic_declared_time'

    approved_only = tmp_path / 'approved-legacy-warning-only'
    approved_manifest = export_project(db, approved_only, ('csv',), run_id=run,
                                       keywords=[keyword_ids['approved']])
    assert approved_manifest['partial'] is False
    approved_daily = csv_rows(approved_only / 'daily_coverage.csv')
    assert len(approved_daily) == 1
    assert float(approved_daily[0]['verified_seconds']) == 86400
