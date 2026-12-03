"""Pure classification of task execution and reported-count quality."""

import hashlib
from datetime import date, datetime, timedelta, timezone
from zoneinfo import ZoneInfo


def _as_dict(row):
    if isinstance(row, dict):
        return row
    return dict(row)


def _empty_hash(value):
    # storage.cursor_hash(None) returns None; accept legacy empty strings too.
    return value is None or value == ''


def _normalized_hash(value):
    return None if _empty_hash(value) else value


def _task_cursor_present(task):
    if 'cursor_present' in task:
        return task['cursor_present'] is True
    if 'cursor_hash' in task:
        return not _empty_hash(task['cursor_hash'])
    return bool(task.get('cursor'))


def _page_chain(pages, task):
    if not pages:
        return False, False, False
    try:
        numbered = sorted((int(page['page_number']), page) for page in pages)
    except (KeyError, TypeError, ValueError):
        return False, False, any(bool(page.get('anomaly')) for page in pages)

    valid = numbered[0][0] == 1 and _empty_hash(numbered[0][1].get('input_cursor_hash'))
    seen_outputs = set()
    for index, (number, page) in enumerate(numbered):
        input_hash = _normalized_hash(page.get('input_cursor_hash'))
        output_hash = _normalized_hash(page.get('output_cursor_hash'))
        if number != index + 1:
            valid = False
        if index and _normalized_hash(numbered[index - 1][1].get('output_cursor_hash')) != input_hash:
            valid = False
        if index < len(numbered) - 1 and output_hash is None:
            valid = False
        if output_hash is not None and (output_hash == input_hash or output_hash in seen_outputs):
            valid = False
        if output_hash is not None:
            seen_outputs.add(output_hash)
        status = page.get('http_status')
        if status is not None and not 200 <= int(status) < 300:
            valid = False

    anomaly = any(bool(page.get('anomaly')) for _, page in numbered)
    last_number, last_page = numbered[-1]
    last_hash = _normalized_hash(last_page.get('output_cursor_hash'))
    if 'cursor_hash' in task:
        if _normalized_hash(task['cursor_hash']) != last_hash:
            valid = False
    elif 'cursor_present' in task:
        if not isinstance(task['cursor_present'], bool) or task['cursor_present'] != (last_hash is not None):
            valid = False
    elif 'cursor' in task:
        cursor = task['cursor']
        cursor_hash = hashlib.sha256(cursor.encode()).hexdigest() if cursor else None
        if _normalized_hash(cursor_hash) != last_hash:
            valid = False
    if 'page_count' in task:
        try:
            if int(task['page_count']) != last_number:
                valid = False
        except (TypeError, ValueError):
            valid = False
    valid = valid and not anomaly
    exhausted = valid and last_hash is None
    return valid, exhausted, anomaly


def _critical_window(task):
    local_date = task.get('local_date')
    if local_date:
        try:
            day = date.fromisoformat(str(local_date)[:10])
            return day.month == 11 and 3 <= day.day <= 5
        except ValueError:
            pass

    try:
        start = datetime.fromisoformat(str(task['since']).replace('Z', '+00:00'))
        end = datetime.fromisoformat(str(task['until']).replace('Z', '+00:00'))
        start = start.replace(tzinfo=timezone.utc) if start.tzinfo is None else start
        end = end.replace(tzinfo=timezone.utc) if end.tzinfo is None else end
        zone = ZoneInfo(task.get('timezone') or 'America/New_York')
        first_day = start.astimezone(zone).date()
        last_day = (end - timedelta(microseconds=1)).astimezone(zone).date()
    except (KeyError, TypeError, ValueError):
        return False
    return any(first_day <= date(year, 11, day) <= last_day
               for year in range(first_day.year, last_day.year + 1)
               for day in (3, 4, 5))


def classify_window(task, actual_count, pages, quarantined_count=0):
    """Classify one task without mutating inputs or reading external state.

    Only a continuous page chain whose first input cursor is empty and whose
    last output cursor is empty proves cursor exhaustion. ``reported_count``
    and its gap are withheld when page reports are missing or changed.
    """
    task = _as_dict(task)
    pages = [_as_dict(page) for page in pages]
    task_id = task.get('task_id')
    generation = task.get('chain_generation')
    if task_id is not None:
        pages = [page for page in pages
                 if page.get('task_id') is None or page.get('task_id') == task_id]
    if generation is not None:
        pages = [page for page in pages
                 if page.get('chain_generation') is None or page.get('chain_generation') == generation]

    chain_valid, ended, page_anomaly = _page_chain(pages, task)
    state = task.get('state') or 'pending'
    partitioned = state == 'partitioned'
    cursor_exhausted = ended and not partitioned
    chain_problem = bool(pages) and not chain_valid

    if partitioned:
        execution_state = 'partitioned'
    elif cursor_exhausted:
        execution_state = 'cursor_exhausted'
    elif state in ('pending', 'queued'):
        execution_state = 'pending'
    elif state in ('running', 'active', 'probing'):
        execution_state = 'active'
    elif state == 'retry_wait':
        execution_state = 'retry_wait'
    elif state == 'window_deferred':
        execution_state = 'window_deferred'
    elif _task_cursor_present(task):
        execution_state = 'recovery_pending'
    else:
        execution_state = 'interrupted'

    reports = [page.get('hits_total') for page in pages]
    report_stable = bool(reports) and all(value is not None for value in reports) and all(
        value == reports[0] for value in reports)
    reported_count = reports[0] if report_stable else None
    count_gap = gap_fraction = None
    if report_stable and actual_count is not None:
        count_gap = reported_count - actual_count
        gap_fraction = count_gap / reported_count if reported_count else None

    if partitioned or execution_state == 'pending':
        coverage_quality = 'pending'
    elif page_anomaly or chain_problem:
        coverage_quality = 'pagination_anomaly'
    elif not cursor_exhausted:
        coverage_quality = 'interrupted'
    elif quarantined_count:
        coverage_quality = 'exhausted_quarantined'
    elif not report_stable or actual_count is None or reported_count == 0 and actual_count != 0:
        coverage_quality = 'exhausted_count_unverified'
    elif count_gap == 0:
        coverage_quality = 'empty_reported' if reported_count == 0 else 'report_matched'
    elif reported_count == 0 or count_gap < 0:
        coverage_quality = 'exhausted_count_unverified'
    else:
        fraction = abs(gap_fraction)
        if fraction <= 0.05:
            coverage_quality = 'exhausted_minor_gap'
        elif fraction <= 0.10:
            coverage_quality = 'exhausted_moderate_gap'
        else:
            coverage_quality = 'exhausted_large_gap'

    if execution_state in ('partitioned', 'pending'):
        review_priority = 0
    elif page_anomaly or chain_problem or quarantined_count:
        review_priority = 3
    elif coverage_quality == 'interrupted' or execution_state == 'window_deferred':
        review_priority = 2
    elif count_gap is None or coverage_quality == 'exhausted_count_unverified':
        review_priority = 3 if count_gap is not None and abs(count_gap) >= 100 else 2
    elif count_gap == 0:
        review_priority = 0
    elif abs(count_gap) >= 100 or abs(gap_fraction) > 0.10:
        review_priority = 3
    elif abs(count_gap) <= 10 and abs(gap_fraction) <= 0.05:
        review_priority = 1
    else:
        review_priority = 2
    if _critical_window(task) and execution_state not in ('partitioned', 'pending'):
        review_priority = 3

    return {
        'execution_state': execution_state,
        'coverage_quality': coverage_quality,
        'review_priority': review_priority,
        'reported_count': reported_count,
        'actual_count': actual_count,
        'count_gap': count_gap,
        'gap_fraction': gap_fraction,
        'report_stable': report_stable,
        'cursor_exhausted': cursor_exhausted,
    }
