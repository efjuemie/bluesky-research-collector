import csv
import json
from pathlib import Path

import pytest

import pilot
from collector.pilot_export import export_csv, safe_cell, safe_filename
from collector.storage import Store


def test_plan_and_authorization_do_not_read_secrets(tmp_path, monkeypatch):
    monkeypatch.setattr(pilot, 'ROOT', tmp_path)
    def forbidden(*args):
        raise AssertionError('secret requested')
    assert pilot.main(['--plan'], ask=forbidden, secret=forbidden) == 0
    assert pilot.main([], ask=lambda _: '拒绝', secret=forbidden) == 0
    assert list(tmp_path.iterdir()) == []


def test_stages_have_correct_scope():
    assert pilot.make_plan('A1')[0]['one_page']
    assert len(pilot.make_plan('A2')) == 3
    assert [x['target'] for x in pilot.make_plan('A4')] == [200, 1000]
    assert len(pilot.make_plan('A5')) == 2
    with pytest.raises(ValueError):
        pilot.make_plan('A5', ['midterms'])
    with pytest.raises(ValueError):
        pilot.make_plan('A5', [' x', 'x '])


def test_a3_plan_has_tail_and_no_gaps():
    plan = pilot.make_plan('A3', low_end='2026-10-15T04:25:00Z')
    low = [x for x in plan if x['label'] == '低热度候选日']
    assert len(low) == 3
    assert low[-1]['until'] == '2026-10-15T04:25:00Z'
    assert all(a['until'] == b['since'] for a, b in zip(low, low[1:]))


@pytest.mark.parametrize('arguments', [
    ['--max-requests', '0'], ['--max-minutes', 'nan'], ['--interval', '0'],
    ['--project', '../escape'], ['--slice-minutes', '-1'],
    ['--proxy-mode', 'manual', '--proxy-url', 'http://user:secret@localhost:7890'],
])
def test_invalid_options_fail_before_authorization(arguments):
    with pytest.raises(SystemExit):
        pilot.main(arguments, ask=lambda _: pytest.fail('asked before validation'))


def test_budget_shared_and_failed_attempt_counted():
    clock = [10]
    budget = pilot.RunBudget(2, 1, clock=lambda: clock[0])
    class API:
        def search(self, params):
            raise OSError('offline fixture')
    api = pilot.BudgetAPI(API(), budget)
    for _ in range(2):
        with pytest.raises(OSError):
            api.search({})
    assert budget.exhausted()
    with pytest.raises(RuntimeError):
        api.search({})
    assert budget.search_requests == 2
    runtime = pilot.RunBudget(10, 1, clock=lambda: clock[0])
    clock[0] = 70
    assert runtime.exhausted()


def fixture_db(path):
    store = Store(path)
    first = store.create_run({'mode': 'offline_test'})
    second = store.create_run({'mode': 'offline_test'})
    for run, kw, q, text in [(first, 'k1', '../=evil', '=HYPERLINK("bad")\n中文😀'),
                              (first, 'k2', 'midterms', '=HYPERLINK("bad")\n中文😀'),
                              (second, 'k3', 'other', 'other run')]:
        task = store.add_task(run, kw, q, '2026-11-04T04:50:00Z', '2026-11-04T05:00:00Z')
        uri = 'at://did:plc:test/app.bsky.feed.post/' + ('one' if run == first else 'two')
        store.record_page(task, [dict(post_uri=uri, author_did='did:plc:test',
                                     valid=1, text_valid=1, text=text, like_count=0,
                                     reply_count=None)], None, 1, 'fixture')
    store.close()
    return first


def read_csv(path):
    with Path(path).open(encoding='utf-8-sig', newline='') as stream:
        return list(csv.DictReader(stream))


def test_csv_three_sources_run_filter_and_safety(tmp_path):
    db = tmp_path / 'test.sqlite'
    run = fixture_db(db)
    output = tmp_path / 'export'
    manifest = export_csv(db, output, run_id=run)
    posts = read_csv(output / 'posts.csv')
    links = read_csv(output / 'post_keywords.csv')
    assert len(posts) == 1 and len(links) == 2
    assert posts[0]['text'] == '\'=HYPERLINK("bad")\n中文😀'
    assert posts[0]['like_count'] == '0' and posts[0]['reply_count'] == ''
    assert json.loads(posts[0]['keyword_ids_json']) == ['k1', 'k2']
    assert posts[0]['keyword_count'] == '2'
    assert (output / 'posts.csv').read_bytes().startswith(b'\xef\xbb\xbf')
    assert sum(len(read_csv(path)) for path in (output / 'by_keyword').glob('*.csv')) == 2
    assert manifest['files']['posts.csv']['rows'] == 1
    assert len(manifest['keyword_file_map']) == 2
    assert '../' not in ''.join(manifest['keyword_file_map'])
    assert all(row['run_id'] == str(run) for row in read_csv(output / 'slice_coverage.csv'))
    with pytest.raises(FileExistsError):
        export_csv(db, output)


def test_raw_csv_and_reversible_prefix(tmp_path):
    db = tmp_path / 'test.sqlite'
    fixture_db(db)
    output = tmp_path / 'raw'
    export_csv(db, output, excel_safe=False)
    assert read_csv(output / 'posts.csv')[0]['text'].startswith('=')
    for value in ('=1', '+1', '-1', '@x', "'abc", '\t=1', ' =1'):
        assert safe_cell(value) == "'" + value
    assert safe_cell('normal') == 'normal'
    assert safe_filename('a/b', 'one') != safe_filename('a/b', 'two')


@pytest.mark.parametrize('stage,kind', [(stage, 'normal') for stage in ['A1', 'A2', 'A3', 'A4', 'A5']] +
                         [('A2', 'incomplete'), ('A3', 'denied'), ('A4', 'undersized'),
                          ('A5', 'export_failed'), ('A2', 'budget')])
def test_cli_stages_real_sdk_mock_http(tmp_path, monkeypatch, stage, kind):
    """Actual SDK serialization, session persistence, HTTP hooks; no real sockets."""
    import base64
    import time
    import httpx
    from collector.auth import save_credentials

    monkeypatch.setattr(pilot, 'ROOT', tmp_path)
    save_credentials(tmp_path / 'config', 'offline.test', 'offline-fixture-password')
    payload = base64.urlsafe_b64encode(json.dumps({'exp': int(time.time()) + 86400,
                                                  'sub': 'did:plc:offline'}).encode()).decode().rstrip('=')
    token = 'e30.' + payload + '.offline'
    calls = []
    def handler(request):
        calls.append(request.url.path.rsplit('/', 1)[-1])
        if calls[-1] == 'com.atproto.server.createSession':
            return httpx.Response(200, json={'did': 'did:plc:offline', 'handle': 'offline.test',
                                             'accessJwt': token, 'refreshJwt': token, 'active': True})
        assert calls[-1] == 'app.bsky.feed.searchPosts'
        if kind == 'denied':
            return httpx.Response(403, json={'error': 'Forbidden', 'message': 'fixture'})
        params = request.url.params
        page = int(params.get('cursor', '0'))
        stamp = pilot.iso(pilot.utc(params['until']) - pilot.timedelta(seconds=1))
        size = 5 if kind in ('undersized', 'incomplete') else 100
        posts = [dict(uri='at://did:plc:offline/app.bsky.feed.post/p%s' % (page*100+i),
                      cid='bafyreiaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa',
                      author={'did': 'did:plc:offline', 'handle': 'offline.test'},
                      record={'$type': 'app.bsky.feed.post', 'text': 'fixture', 'createdAt': stamp},
                      indexedAt=stamp) for i in range(size)]
        if stage == 'A2' and kind == 'normal' and page == 0:
            posts[0]['record']['createdAt'] = pilot.iso(pilot.utc(params['until']) + pilot.timedelta(milliseconds=967))
        response = {'posts': posts, 'hitsTotal': 1000}
        if kind == 'undersized':
            response['hitsTotal'] = 5
        if page < 9 and kind not in ('undersized', 'incomplete'):
            response['cursor'] = str(page+1)
        return httpx.Response(200, json=response)
    original_client = httpx.Client
    def client(*args, **kwargs):
        kwargs['transport'] = httpx.MockTransport(handler)
        kwargs['trust_env'] = False
        return original_client(*args, **kwargs)
    monkeypatch.setattr(httpx, 'Client', client)
    if kind == 'export_failed':
        def export_failure(*args, **kwargs):
            raise OSError('synthetic export error')
        monkeypatch.setattr('collector.pilot_export.export_csv', export_failure)
    options = ['--stage', stage, '--max-requests', '100', '--interval', '0.000001',
               '--low-end', '2026-10-15T04:10:00Z']
    if kind == 'budget':
        options += ['--max-requests', '1']
    assert pilot.main(options, ask=lambda _: '同意真实请求') == (0 if kind == 'normal' else 1)
    reports = list((tmp_path / 'projects').rglob('pilot_report.json'))
    assert len(reports) == 1
    report = json.loads(reports[0].read_text())
    expected = {'normal': 'planned_observations_finished', 'incomplete': 'coverage_requires_review',
                'denied': 'access_paused', 'undersized': 'target_not_reached',
                'export_failed': 'export_failed', 'budget': 'budget_exhausted'}
    assert report['stop_reason'] == expected[kind]
    assert report['observed_api_counters']['http'] == len(calls)
    assert calls.count('com.atproto.server.createSession') == 1
    assert report['search_calls_including_failures'] == calls.count('app.bsky.feed.searchPosts')
    if stage == 'A1':
        assert report['session_restore_check'] == 'restored'
        assert calls.count('app.bsky.feed.searchPosts') == 1
    if stage == 'A2' and kind == 'normal':
        assert report['database_counts']['test']['valid'] == 1000
    if kind == 'undersized':
        assert len(report['tasks']) == 1
        assert 'target-1000' not in report['database_counts']
    if stage == 'A4' and kind == 'normal':
        assert report['metrics']['target-200']['target_reached']
        assert report['metrics']['target-1000']['target_reached']
        assert report['metrics']['target-200']['valid_candidates_per_search'] == 100
        assert report['metrics']['target-1000']['valid_candidates_per_search'] == 100
    if stage == 'A5' and kind == 'normal':
        exported = Path(report['exports']['test'])
        assert len(read_csv(exported / 'posts.csv')) == 1000
        assert len(read_csv(exported / 'post_keywords.csv')) == 2000
        assert read_csv(exported / 'run_summary.csv')[0]['state'] == 'planned_observations_finished'
    import sqlite3
    for database in reports[0].parent.glob('*.sqlite'):
        with sqlite3.connect(database) as conn:
            assert conn.execute('SELECT state FROM runs').fetchone()[0] != 'running'
    assert 'offline-fixture-password' not in reports[0].read_text()
    assert token not in reports[0].read_text()


@pytest.mark.parametrize('until,confirmation,expected', [(None, 'no', 1), (None, '已复核官方条件并恢复', 0),
                                                       (9999999999, '已复核官方条件并恢复', 1),
                                                       (1, '已复核官方条件并恢复', 0)])
def test_offline_resume_requires_confirmation_and_wait(tmp_path, monkeypatch, until, confirmation, expected):
    from collector.auth import atomic_json, read_private
    monkeypatch.setattr(pilot, 'ROOT', tmp_path)
    private = tmp_path / 'config'
    atomic_json(private / 'access.local.json', {'reason': 'rate_limited_429', 'until': until})
    assert pilot.main(['resume-access'], ask=lambda _: confirmation) == expected
    assert bool(read_private(private / 'access.local.json')) == bool(expected)
    assert not (private / 'credentials.local.json').exists()
    if expected == 0:
        assert read_private(private / 'access_recovery.local.json')[0]['prior_pause']['reason'] == 'rate_limited_429'


def test_resume_cannot_run_under_active_session(tmp_path, monkeypatch):
    from collector.auth import FileLock, atomic_json, read_private
    monkeypatch.setattr(pilot, 'ROOT', tmp_path)
    private = tmp_path / 'config'
    atomic_json(private / 'access.local.json', {'reason': 'access_denied_403'})
    with FileLock(private / 'session.lock'):
        assert pilot.main(['resume-access'], ask=lambda _: pytest.fail('must reject before prompt')) == 1
    assert read_private(private / 'access.local.json')['reason'] == 'access_denied_403'


def test_query_window_not_used_as_research_inclusion_bounds(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(pilot, 'ROOT', tmp_path)
    assert pilot.main(['--stage', 'A2', '--plan']) == 0
    output = capsys.readouterr().out
    assert pilot.STUDY_START in output and pilot.STUDY_END in output
    with pytest.raises(SystemExit):
        pilot.main(['--plan', '--study-end', '2026-11-01T00:00:00Z'])


def test_zero_hit_keyword_still_has_export_file_and_mapping(tmp_path):
    db = tmp_path / 'test.sqlite'
    run = fixture_db(db)
    with Store(db) as store:
        task = store.add_task(run, 'empty', 'empty query', '2026-11-04T04:50:00Z', '2026-11-04T05:00:00Z')
        store.record_page(task, [], None, 0, 'empty')
        store.set_state(task, 'empty_reported')
    out = tmp_path / 'export'
    manifest = export_csv(db, out, run_id=run)
    filename = next(name for name, item in manifest['keyword_file_map'].items() if item['keyword_id'] == 'empty')
    assert read_csv(out / 'by_keyword' / filename) == []
    assert manifest['files']['by_keyword/' + filename]['rows'] == 0


def test_research_upper_bound_excluded_and_fractional_utc_parses():
    from collector.parser import normalize_post
    view = {'uri': 'at://did:plc:offline/app.bsky.feed.post/one', 'author': {'did': 'did:plc:offline'},
            'record': {'text': 'fixture', 'createdAt': pilot.STUDY_END}}
    assert normalize_post(view, pilot.STUDY_START, pilot.STUDY_END)['valid'] == 0
    for fraction in ('1', '12', '123', '1234', '12345', '123456'):
        assert pilot.utc('2026-11-04T05:00:00.' + fraction + 'Z').microsecond == int(fraction.ljust(6, '0'))
