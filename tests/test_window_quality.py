from collector.quality import classify_window


def page(number, input_hash, output_hash, hits_total=10, **extra):
    return dict(page_number=number, input_cursor_hash=input_hash,
                output_cursor_hash=output_hash, hits_total=hits_total, **extra)


def test_q01_exhausted_large_gap_preserves_legacy_task_state():
    task = dict(task_id=1, state='incomplete', reason='reported_count_discrepancy',
                since='2026-11-06T04:00:00Z', until='2026-11-07T05:00:00Z')
    result = classify_window(task, 27, [page(1, None, None, 36)])
    assert result == dict(execution_state='cursor_exhausted', coverage_quality='exhausted_large_gap',
                          review_priority=3, reported_count=36, actual_count=27, count_gap=9,
                          gap_fraction=0.25, report_stable=True, cursor_exhausted=True)
    assert task['state'] == 'incomplete'
    assert task['reason'] == 'reported_count_discrepancy'


def test_q02_multipage_stable_report_uses_independent_actual_count():
    pages = [page(1, None, 'cursor-a', 1000), page(2, 'cursor-a', None, 1000)]
    result = classify_window(dict(task_id=2, state='complete_reported'), 980, pages)
    assert result['execution_state'] == 'cursor_exhausted'
    assert result['coverage_quality'] == 'exhausted_minor_gap'
    assert result['reported_count'] == 1000
    assert result['count_gap'] == 20
    assert result['gap_fraction'] == 0.02


def test_q03_unstable_missing_zero_and_signed_over_report_cases():
    changed = classify_window({}, 9, [page(1, None, 'a', 10), page(2, 'a', None, 12)])
    missing = classify_window({}, 9, [page(1, None, None, None)])
    zero = classify_window({}, 5, [page(1, None, None, 0)])
    over_report = classify_window({}, 12, [page(1, None, None, 10)])

    for result in (changed, missing):
        assert not result['report_stable']
        assert result['reported_count'] is None
        assert result['count_gap'] is None
        assert result['gap_fraction'] is None
        assert result['coverage_quality'] == 'exhausted_count_unverified'
    assert zero['coverage_quality'] == 'exhausted_count_unverified'
    assert zero['reported_count'] == 0 and zero['count_gap'] == -5
    assert zero['gap_fraction'] is None
    assert over_report['count_gap'] == -2
    assert over_report['gap_fraction'] == -0.2
    assert over_report['coverage_quality'] == 'exhausted_count_unverified'


def test_q04_quarantine_precedes_report_match():
    result = classify_window({}, 10, [page(1, None, None, 10)], quarantined_count=2)
    assert result['coverage_quality'] == 'exhausted_quarantined'
    assert result['review_priority'] == 3


def test_q05_partitioned_parent_and_key_window_priority():
    parent = classify_window(dict(state='partitioned', local_date='2026-11-03'), 10,
                             [page(1, None, None, 10)])
    child = classify_window(dict(state='incomplete', local_date='2026-11-03'), 9,
                            [page(1, None, None, 10)])
    assert parent['execution_state'] == 'partitioned'
    assert parent['coverage_quality'] == 'pending'
    assert not parent['cursor_exhausted']
    assert child['cursor_exhausted'] and child['review_priority'] == 3


def test_reported_complete_state_does_not_replace_a_valid_page_chain():
    missing_chain = classify_window(dict(state='complete_reported'), 10, [])
    broken_chain = classify_window(dict(state='complete_reported'), 10,
                                   [page(1, None, 'a'), page(3, 'wrong', None)])
    open_chain = classify_window(dict(state='partial', cursor_present=True, page_count=1), 10,
                                 [page(1, None, 'a')])
    assert missing_chain['execution_state'] == 'interrupted'
    assert not missing_chain['cursor_exhausted']
    assert broken_chain['coverage_quality'] == 'pagination_anomaly'
    assert not broken_chain['cursor_exhausted']
    assert open_chain['execution_state'] == 'recovery_pending'


def test_page_21_alone_cannot_prove_exhaustion():
    result = classify_window(dict(state='complete_reported'), 10,
                             [page(21, None, None)])
    assert not result['cursor_exhausted']
    assert result['coverage_quality'] == 'pagination_anomaly'


def test_chain_cannot_continue_after_empty_cursor():
    result = classify_window(dict(state='complete_reported'), 10,
                             [page(1, None, None), page(2, None, None)])
    assert not result['cursor_exhausted']
    assert result['coverage_quality'] == 'pagination_anomaly'


def test_repeated_or_cyclic_cursor_hashes_are_blocking():
    pages = [page(1, None, 'a'), page(2, 'a', 'a'), page(3, 'a', None)]
    result = classify_window(dict(state='complete_reported'), 10, pages)
    assert not result['cursor_exhausted']
    assert result['coverage_quality'] == 'pagination_anomaly'


def test_task_cursor_and_page_count_must_match_page_chain():
    result = classify_window(dict(state='complete_reported', cursor='opaque', page_count=1),
                             10, [page(1, None, None)])
    assert not result['cursor_exhausted']
    assert result['coverage_quality'] == 'pagination_anomaly'


def test_nonblocking_warning_metadata_does_not_break_exhaustion():
    task = dict(state='complete_reported', cursor=None, page_count=2)
    pages = [page(1, None, 'a', warnings=['nonmonotonic_declared_time']),
             page(2, 'a', None, warnings=['missing_time'])]
    result = classify_window(task, 10, pages)
    assert result['cursor_exhausted']
    assert result['coverage_quality'] == 'report_matched'
