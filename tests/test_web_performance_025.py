"""Offline tests for performance settings, monitoring and export coordination."""
import re
import threading
from concurrent.futures import ThreadPoolExecutor

import pytest

from collector.scheduler import initialize_run
from collector.storage import Store
from collector.web import create_app


@pytest.fixture
def project(tmp_path):
    app = create_app(tmp_path)
    client = app.test_client()
    host = {'Host': '127.0.0.1'}
    token = re.search(r'name="csrf-token" content="([^"]+)"', client.get('/', headers=host).text)[1]
    headers = dict(host, **{'X-CSRF-Token': token})
    p = client.post('/api/projects', headers=headers, json={
        'name': '离线测试', 'config': {'start_date': '2026-11-03', 'end_date': '2026-11-03'}
    }).json
    db = tmp_path / 'projects' / 'web' / p['id'] / 'research.sqlite3'
    with Store(db) as store:
        run = initialize_run(store, p['config'])
    return app, client, headers, '/api/projects/' + p['id'], run, db


def test_preferences_and_light_status_do_not_compute_snapshot(project, monkeypatch):
    app, client, headers, url, run, db = project
    import collector.scheduler as scheduler
    monkeypatch.setattr(scheduler, 'snapshot', lambda *a: pytest.fail('unexpected full snapshot'))
    assert client.get(url + '/performance', headers=headers).json['stats_interval'] == 30
    for interval in (2, 5, 10, 20, 30, 60, 300, 600, None):
        result = client.post(url + '/performance', headers=headers, json={'stats_interval': interval})
        assert result.status_code == 200 and result.json['stats_interval'] == interval
    assert client.post(url + '/performance', headers=headers, json={'stats_interval': 0}).status_code == 400
    assert client.get(url + '/status?light=1&run_id=' + str(run), headers=headers).status_code == 200
    assert client.post(url + '/runs/%s/statistics' % run, headers=headers, json={'manual': False}).status_code == 409


def test_singleflight_manual_refresh_and_cache(project, monkeypatch):
    app, client, headers, url, run, db = project
    import collector.scheduler as scheduler
    real = scheduler.snapshot
    entered, release = threading.Event(), threading.Event()
    calls = []
    def slow(*args, **kwargs):
        calls.append(1)
        entered.set()
        assert release.wait(5)
        return real(*args, **kwargs)
    monkeypatch.setattr(scheduler, 'snapshot', slow)
    def fetch():
        with app.test_client() as c:
            return c.post(url + '/runs/%s/statistics' % run, headers=headers, json={'manual': False})
    with ThreadPoolExecutor(max_workers=2) as pool:
        first = pool.submit(fetch)
        assert entered.wait(5)
        second = pool.submit(fetch)
        release.set()
        assert first.result().status_code == second.result().status_code == 200
    assert len(calls) == 1
    cached = client.post(url + '/runs/%s/statistics' % run, headers=headers, json={'manual': False}).json
    assert cached['cached'] and 'daily_coverage' not in cached['snapshot']
    manual = client.post(url + '/runs/%s/statistics' % run, headers=headers, json={'manual': True})
    assert manual.status_code == 200 and len(calls) == 2
    client.post(url + '/performance', headers=headers, json={'exact_policy': 'manual'})
    nonexact = fetch().json
    assert nonexact['exact_updated_at'] and nonexact['snapshot']['counts']['unique_posts'] == manual.json['snapshot']['counts']['unique_posts']
    assert client.post(url + '/runs/%s/statistics' % run, headers=headers, json={'manual': True}).status_code == 200


def test_details_are_separate_and_paged(project):
    app, client, headers, url, run, db = project
    for kind in ('daily', 'windows', 'recovery'):
        result = client.get(url + '/runs/%s/details/%s' % (run, kind), headers=headers)
        assert result.status_code == 200, result.json
        assert len(result.json['rows']) <= 50
    assert client.get(url + '/runs/%s/details/unknown' % run, headers=headers).status_code == 404
    assert client.get(url + '/posts?after=', headers=headers).json == {'rows': [], 'next_cursor': None}


def test_export_excludes_start_and_can_cancel(project, monkeypatch):
    app, client, headers, url, run, db = project
    import collector.export as export
    entered, release = threading.Event(), threading.Event()
    def slow(*args, cancel=None, **kwargs):
        entered.set()
        assert release.wait(5)
        if cancel():
            raise ValueError('导出已取消')
        return {}
    monkeypatch.setattr(export, 'export_project', slow)
    result = client.post(url + '/export', headers=headers, json={'async': True})
    assert result.status_code == 202
    job = result.json['job_id']
    assert entered.wait(5)
    assert client.post(url + '/materialize', headers=headers, json={}).status_code == 409
    assert client.post(url + '/start', headers=headers, json={}).status_code == 409
    assert client.post('/api/export/' + job, headers=headers, json={}).status_code == 200
    release.set()
    app.extensions['collector_state']['export_thread'].join(5)
    assert client.get('/api/export/' + job, headers=headers).json['status'] == 'cancelled'


def test_deferred_watermark_and_export_gate(project):
    from collector.parser import normalize_post
    app, client, headers, url, run, db = project
    raw = {'uri': 'at://did:plc:fixture/app.bsky.feed.post/one',
           'author': {'did': 'did:plc:fixture'},
           'record': {'text': '合成样本', 'createdAt': '2026-11-03T12:00:00Z'}}
    post = normalize_post(raw, '2026-11-03T05:00:00Z', '2026-11-04T05:00:00Z')
    with Store(db) as store:
        task = store.conn.execute('SELECT MIN(task_id) FROM tasks WHERE run_id=?', (run,)).fetchone()[0]
        store.merge_mode = 'deferred'
        store.record_page(task, [post], None, 1, 'fixture-one', raw_posts=[raw])
    status = client.get(url + '/status?light=1', headers=headers).json
    assert status['merge']['pending_pages'] == 1
    windows = client.get(url + '/runs/%s/details/windows' % run, headers=headers).json['rows']
    assert next(row for row in windows if row['task_id'] == task)['unique_uris'] is None
    assert client.post(url + '/export', headers=headers, json={'async': True}).status_code == 409
    assert client.get(url + '/runs/%s/details/recovery' % run, headers=headers).status_code == 409
    merged = client.post(url + '/materialize', headers=headers, json={})
    assert merged.status_code == 200 and merged.json['processed'] == 1
    assert merged.json['merge']['pending_pages'] == 0
    assert len(client.get(url + '/posts?after=', headers=headers).json['rows']) == 1
