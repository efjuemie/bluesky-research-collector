import json

import pytest

from collector.api import CollectorError
from collector.scheduler import circuit_resume_eligibility, initialize_run, run_collection, snapshot
from collector.storage import Store, now
from collector.worker import collect_task


def _make_transient_deferred(store, run_id, task_id, reason='timeout', attempts=3):
    for number in range(attempts):
        attempt_id = 'synthetic-%s-%s' % (task_id, number + 1)
        store.begin_attempt(task_id, attempt_id)
        store.update_attempt(
            attempt_id,
            'failed' if number + 1 == attempts else 'retry_wait',
            error_kind=reason,
            retry_allowed=number + 1 < attempts,
            disposition='window_deferred' if number + 1 == attempts else 'retry_scheduled',
        )
    store.set_state(task_id, 'window_deferred', reason)


def _resume_event(store, run_id, reason='consecutive_local_window_failures'):
    with store.conn:
        store.conn.execute("UPDATE runs SET state='finished_with_unresolved_windows',reason=? WHERE run_id=?",
                           (reason, run_id))
        cursor = store.conn.execute(
            'INSERT INTO run_events(run_id,kind,created_at,details_json) VALUES(?,?,?,?)',
            (run_id, 'circuit_breaker_resumed', now(), json.dumps({
                'previous_state': 'finished_with_unresolved_windows',
                'previous_reason': reason,
                'authorization': 'explicit',
            }, sort_keys=True)),
        )
    return cursor.lastrowid


def test_circuit_resume_eligibility_requires_resumable_leaf_or_tail(tmp_path):
    with Store(tmp_path / 'eligibility.sqlite') as store:
        run_id = initialize_run(store, {
            'start_date': '2026-11-04', 'end_date': '2026-11-04',
            'keywords': ['pending', 'partial', 'structure', 'exhausted'],
        })
        tasks = {row['q']: row['task_id'] for row in store.conn.execute(
            'SELECT q,task_id FROM tasks WHERE run_id=?', (run_id,))}
        store.set_state(tasks['partial'], 'partial', 'interrupted')
        store.set_state(tasks['structure'], 'window_deferred', 'malformed_response')
        store.set_state(tasks['exhausted'], 'incomplete', 'reported_count_discrepancy')
        with store.conn:
            store.conn.execute("UPDATE runs SET state='finished_with_unresolved_windows' WHERE run_id=?", (run_id,))

        result = circuit_resume_eligibility(store.conn, run_id)

        assert result['eligible'] is True
        assert result['pending_windows'] == 1
        assert result['partial_windows'] == 1
        assert result['tail_review_windows'] == 1
        assert result['transient_tail_windows'] == 0

        for query in ('pending', 'partial', 'structure'):
            store.set_state(tasks[query], 'incomplete', 'reported_count_discrepancy')
        result = circuit_resume_eligibility(store.conn, run_id)
        assert result['eligible'] is False
        assert 'no_resumable_windows' in result['blockers']


def test_transient_tail_requires_three_pure_attempts_and_has_one_lifetime_use(tmp_path):
    with Store(tmp_path / 'transient-eligibility.sqlite') as store:
        run_id = initialize_run(store, {
            'start_date': '2026-11-04', 'end_date': '2026-11-04',
            'keywords': ['pure', 'mixed'],
        })
        tasks = {row['q']: row['task_id'] for row in store.conn.execute(
            'SELECT q,task_id FROM tasks WHERE run_id=?', (run_id,))}
        _make_transient_deferred(store, run_id, tasks['pure'])
        _make_transient_deferred(store, run_id, tasks['mixed'], attempts=2)
        extra = store.begin_attempt(tasks['mixed'], 'synthetic-mixed-3')
        store.update_attempt(extra['attempt_id'], 'failed', error_kind='invalid_cursor')
        store.set_state(tasks['mixed'], 'window_deferred', 'network')
        _resume_event(store, run_id)

        result = circuit_resume_eligibility(store.conn, run_id)
        assert result['eligible'] is True
        assert result['tail_review_windows'] == 1
        assert result['transient_tail_windows'] == 1
        assert result['transient_tail_run_remaining'] == 20

        with store.conn:
            store.conn.execute(
                'INSERT INTO run_events(run_id,kind,created_at,details_json) VALUES(?,?,?,?)',
                (run_id, 'transient_tail_review_started', now(),
                 json.dumps({'task_id': tasks['pure']})),
            )
        result = circuit_resume_eligibility(store.conn, run_id)
        assert result['eligible'] is False
        assert result['transient_tail_windows'] == 0


def test_explicit_continuation_tail_tries_transients_once_after_pending_work(tmp_path):
    with Store(tmp_path / 'continuation.sqlite') as store:
        run_id = initialize_run(store, {
            'start_date': '2026-11-04', 'end_date': '2026-11-04',
            'keywords': ['transient', 'pending'],
        })
        tasks = {row['q']: row['task_id'] for row in store.conn.execute(
            'SELECT q,task_id FROM tasks WHERE run_id=?', (run_id,))}
        _make_transient_deferred(store, run_id, tasks['transient'], 'network')
        _resume_event(store, run_id)
        calls = []

        class API:
            def search(self, params):
                calls.append(params['q'])
                return {'posts': [], 'hitsTotal': 0}

        result = run_collection(store, API(), run_id)

        assert result['state'] == 'completed_reported'
        assert calls == ['pending', 'transient']
        attempts = store.conn.execute(
            'SELECT attempt_number,error_kind FROM request_attempts WHERE task_id=? AND page_number=1 ORDER BY attempt_number',
            (tasks['transient'],),
        ).fetchall()
        assert [tuple(row) for row in attempts] == [
            (1, 'network'), (2, 'network'), (3, 'network'), (4, None),
        ]
        events = [row['kind'] for row in store.conn.execute(
            'SELECT kind FROM run_events WHERE run_id=? ORDER BY event_id', (run_id,))]
        assert events.count('circuit_breaker_resumed') == 1
        assert events.count('transient_tail_review_started') == 1
        assert events.count('transient_tail_review_finished') == 1
        assert snapshot(store, run_id)['circuit_breaker']['transient_tail_reviews_used'] == 1


def test_transient_tail_failure_streak_stops_at_resume_boundary(tmp_path):
    with Store(tmp_path / 'streak-boundary.sqlite') as store:
        run_id = initialize_run(store, {
            'start_date': '2026-11-04', 'end_date': '2026-11-04',
            'keywords': ['old-%d' % index for index in range(4)] + ['transient'],
        })
        tasks = {row['q']: row['task_id'] for row in store.conn.execute(
            'SELECT q,task_id FROM tasks WHERE run_id=?', (run_id,))}
        with store.conn:
            for query in ('old-0', 'old-1', 'old-2', 'old-3'):
                store.conn.execute("UPDATE tasks SET state='window_deferred',reason='invalid_cursor' WHERE task_id=?",
                                   (tasks[query],))
                store.conn.execute(
                    'INSERT INTO run_events(run_id,kind,created_at,details_json) VALUES(?,?,?,?)',
                    (run_id, 'window_deferred', now(), json.dumps({
                        'task_id': tasks[query], 'reason': 'invalid_cursor', 'category': 'local',
                    })),
                )
                store.conn.execute(
                    'INSERT INTO run_events(run_id,kind,created_at,details_json) VALUES(?,?,?,?)',
                    (run_id, 'deferred_tail_review_started', now(), json.dumps({'task_id': tasks[query]})),
                )
        _make_transient_deferred(store, run_id, tasks['transient'], 'timeout')
        _resume_event(store, run_id)

        class API:
            def search(self, params):
                raise CollectorError('timeout')

        result = run_collection(store, API(), run_id)

        assert result['state'] == 'finished_with_unresolved_windows'
        assert result['reason'] == '其余计划已处理；未完成窗口保留待复核'
        assert store.conn.execute('SELECT COUNT(*) FROM request_attempts WHERE task_id=?',
                                  (tasks['transient'],)).fetchone()[0] == 4
        assert store.conn.execute("SELECT COUNT(*) FROM run_events WHERE run_id=? AND kind='window_deferred'",
                                  (run_id,)).fetchone()[0] == 5


def test_transient_tail_run_cap_is_enforced(tmp_path):
    with Store(tmp_path / 'run-cap.sqlite') as store:
        run_id = initialize_run(store, {
            'start_date': '2026-11-04', 'end_date': '2026-11-04',
            'keywords': ['transient-a', 'transient-b'],
        })
        tasks = {row['q']: row['task_id'] for row in store.conn.execute(
            'SELECT q,task_id FROM tasks WHERE run_id=?', (run_id,))}
        _make_transient_deferred(store, run_id, tasks['transient-a'])
        _make_transient_deferred(store, run_id, tasks['transient-b'])
        with store.conn:
            for index in range(19):
                store.conn.execute(
                    'INSERT INTO run_events(run_id,kind,created_at,details_json) VALUES(?,?,?,?)',
                    (run_id, 'transient_tail_review_started', now(),
                     json.dumps({'task_id': 10000 + index})),
                )
        _resume_event(store, run_id)
        result = circuit_resume_eligibility(store.conn, run_id)
        assert result['eligible'] is True
        assert result['transient_tail_run_remaining'] == 1
        assert result['transient_tail_windows'] == 1

        calls = []

        class API:
            def search(self, params):
                calls.append(params['q'])
                return {'posts': [], 'hitsTotal': 0}

        run_result = run_collection(store, API(), run_id)
        assert run_result['state'] == 'finished_with_unresolved_windows'
        assert calls == ['transient-a']
        assert store.conn.execute(
            "SELECT COUNT(*) FROM run_events WHERE run_id=? AND kind='transient_tail_review_started'",
            (run_id,),
        ).fetchone()[0] == 20

        _resume_event(store, run_id)
        blocked_calls = []

        class NoMoreAPI:
            def search(self, params):
                blocked_calls.append(params['q'])
                raise AssertionError('the run cap must prevent another transient tail request')

        run_collection(store, NoMoreAPI(), run_id)
        assert blocked_calls == []


def test_finished_run_needs_a_fresh_resume_event(tmp_path):
    with Store(tmp_path / 'finished-needs-resume.sqlite') as store:
        run_id = initialize_run(store, {
            'start_date': '2026-11-04', 'end_date': '2026-11-04',
            'keywords': ['pending'],
        })
        with store.conn:
            store.conn.execute("UPDATE runs SET state='finished_with_unresolved_windows' WHERE run_id=?",
                               (run_id,))
        calls = []

        class API:
            def search(self, params):
                calls.append(params['q'])
                raise AssertionError('finished runs need a new explicit resume event')

        result = run_collection(store, API(), run_id)
        assert result['state'] == 'finished_with_unresolved_windows'
        assert calls == []

        resume_event_id = _resume_event(store, run_id)
        with store.conn:
            store.conn.execute(
                'INSERT INTO run_events(run_id,kind,created_at,details_json) VALUES(?,?,?,?)',
                (run_id, 'circuit_breaker_resume_started', now(),
                 json.dumps({'resume_event_id': resume_event_id})),
            )
        result = run_collection(store, API(), run_id)
        assert result['state'] == 'finished_with_unresolved_windows'
        assert calls == []


@pytest.mark.parametrize(('initial_state', 'reason'), [
    ('paused_manual', 'paused_by_user'),
    ('paused_budget', 'max_runtime_minutes'),
    ('failed', 'authentication_401'),
])
def test_unconsumed_circuit_authorization_survives_login_pause(tmp_path, initial_state, reason):
    with Store(tmp_path / ('login-pause-%s.sqlite' % initial_state)) as store:
        run_id = initialize_run(store, {
            'start_date': '2026-11-04', 'end_date': '2026-11-04',
            'keywords': ['pending', 'transient'],
        })
        tasks = {row['q']: row['task_id'] for row in store.conn.execute(
            'SELECT q,task_id FROM tasks WHERE run_id=?', (run_id,))}
        _make_transient_deferred(store, run_id, tasks['transient'], 'network')
        resume_event_id = _resume_event(store, run_id)
        with store.conn:
            store.conn.execute('UPDATE runs SET state=?,reason=? WHERE run_id=?',
                               (initial_state, reason, run_id))

        calls = []

        class API:
            def search(self, params):
                calls.append(params['q'])
                return {'posts': [], 'hitsTotal': 0}

        result = run_collection(store, API(), run_id)

        assert result['state'] == 'completed_reported'
        assert calls == ['pending', 'transient']
        started = store.conn.execute(
            "SELECT details_json FROM run_events WHERE run_id=? AND kind='circuit_breaker_resume_started'",
            (run_id,),
        ).fetchone()
        assert json.loads(started['details_json'])['resume_event_id'] == resume_event_id
        assert snapshot(store, run_id)['circuit_breaker']['transient_tail_reviews_used'] == 1


def test_circuit_tail_authorization_survives_pause_after_scheduler_consumes_it(tmp_path):
    with Store(tmp_path / 'budget-pause.sqlite') as store:
        run_id = initialize_run(store, {
            'start_date': '2026-11-04', 'end_date': '2026-11-04',
            'keywords': ['pending', 'transient'],
        })
        tasks = {row['q']: row['task_id'] for row in store.conn.execute(
            'SELECT q,task_id FROM tasks WHERE run_id=?', (run_id,))}
        _make_transient_deferred(store, run_id, tasks['transient'], 'network')
        resume_event_id = _resume_event(store, run_id)
        calls = []

        class API:
            def search(self, params):
                calls.append(params['q'])
                return {'posts': [], 'hitsTotal': 0}

        paused = run_collection(store, API(), run_id, should_stop=lambda: True)
        assert paused['state'] == 'paused_manual'
        assert calls == []
        started = store.conn.execute(
            "SELECT details_json FROM run_events WHERE run_id=? AND kind='circuit_breaker_resume_started'",
            (run_id,),
        ).fetchone()
        assert json.loads(started['details_json'])['resume_event_id'] == resume_event_id

        result = run_collection(store, API(), run_id)

        assert result['state'] == 'completed_reported'
        assert calls == ['pending', 'transient']
        assert snapshot(store, run_id)['circuit_breaker']['transient_tail_reviews_used'] == 1


def test_collect_task_rejects_old_circuit_authorization_after_run_finishes(tmp_path):
    with Store(tmp_path / 'stale-direct-tail.sqlite') as store:
        run_id = initialize_run(store, {
            'start_date': '2026-11-04', 'end_date': '2026-11-04',
            'keywords': ['transient'],
        })
        task_id = store.conn.execute('SELECT task_id FROM tasks WHERE run_id=?', (run_id,)).fetchone()[0]
        _make_transient_deferred(store, run_id, task_id, 'network')
        resume_event_id = _resume_event(store, run_id)
        with store.conn:
            store.conn.execute("UPDATE runs SET state='finished_with_unresolved_windows' WHERE run_id=?",
                               (run_id,))
            store.conn.execute(
                'INSERT INTO run_events(run_id,kind,created_at,details_json) VALUES(?,?,?,?)',
                (run_id, 'circuit_breaker_resume_started', now(),
                 json.dumps({'resume_event_id': resume_event_id})),
            )

        class API:
            def search(self, params):
                raise AssertionError('stale authorization must not issue a tail request')

        result = collect_task(
            store, API(), task_id, '2026-11-04T05:00:00Z', '2026-11-05T05:00:00Z',
            max_pages=1, allow_transient_tail=True,
        )

        assert result['state'] == 'window_deferred'
        assert store.conn.execute("SELECT COUNT(*) FROM run_events WHERE run_id=? AND kind='transient_tail_review_started'",
                                  (run_id,)).fetchone()[0] == 0
