"""Read-only window diagnostics. No raw opaque cursor leaves this helper."""
import json


def window_diagnostics(conn, run_id):
    control = conn.execute('SELECT config_json FROM run_control WHERE run_id=?', (run_id,)).fetchone()
    saturation = json.loads(control[0]).get('reported_saturation_threshold',10000) if control else 10000
    rows = conn.execute('''SELECT t.task_id,t.q,t.since,t.until,t.state,t.cursor,t.page_count,
        t.hits_first,t.hits_last,t.reason,
        (SELECT COUNT(*) FROM post_hits h WHERE h.task_id=t.task_id) unique_uris,
        (SELECT COUNT(DISTINCT hits_total) FROM page_audit a WHERE a.task_id=t.task_id) report_values,
        (SELECT COUNT(*) FROM page_audit a WHERE a.task_id=t.task_id AND hits_total IS NULL) missing_reports,
        (SELECT COALESCE(SUM(CASE WHEN instr(','||COALESCE(json_extract(p.data_json,'$.time_quality'),'')||',',',missing_time,')>0 OR instr(','||COALESCE(json_extract(p.data_json,'$.time_quality'),'')||',',',invalid_time,')>0 OR instr(','||COALESCE(json_extract(p.data_json,'$.time_quality'),'')||',',',outside_study,')>0 THEN 1 ELSE 0 END),0)
         FROM post_hits h JOIN posts p USING(post_uri) WHERE h.task_id=t.task_id) declared_time_anomalies
        FROM tasks t WHERE t.run_id=? ORDER BY t.task_id DESC LIMIT 100''', (run_id,))
    result = []
    for row in rows:
        value = dict(row)
        value['cursor_exhausted'] = value.pop('cursor') is None and value['page_count'] > 0
        stable = value['page_count'] > 0 and value['report_values'] == 1 and value['missing_reports'] == 0
        discrepancy = value['state'] == 'incomplete' and value['reason'] == 'reported_count_discrepancy'
        final = value['cursor_exhausted'] and (value['state'] in ('complete_reported','empty_reported') or discrepancy)
        unsaturated = stable and value['hits_last'] < saturation
        comparable = stable and final and unsaturated
        value['current_reported_gap'] = value['hits_last']-value['unique_uris'] if stable else None
        value['report_comparison'] = ('终态稳定且未饱和；报告与实际不一致，覆盖不足' if comparable and discrepancy else
            '终态稳定且未饱和；仅API报告匹配口径' if comparable else
            '不可比：疑似饱和' if stable and not unsaturated else
            '不可比：尚在分页或父窗已替换；差额仅当前进度' if stable and not final else
            '不可比：报告缺失、变化或尚未返回')
        value['reported_minus_unique'] = value['hits_last']-value['unique_uris'] if comparable else None
        result.append(value)
    return result


REASONS = {
    'nonmonotonic_time': '旧版本将声明时间逆序当作分页异常；需核对已保存页证据后人工复核。',
    'nonmonotonic_time_across_pages': '旧版本因跨页声明时间逆序停止；这本身不能证明服务端分页顺序错误。',
    'nonmonotonic_declared_time': '声明时间createdAt与检索排序时刻可能不同；保留为非致命质量警告。',
    'nonmonotonic_declared_time_across_pages': '跨页声明时间逆序，仅作非致命质量提示；继续遵守正常cursor。',
    'repeated_cursor': '服务端返回重复游标，不能自动继续；保留现场复核分页证据。',
    'repeated_page': '返回重复页指纹，不能据声明时间异常申请恢复。',
    'reported_count_discrepancy': '游标已正常耗尽，但实际独立URI与报告数不一致，覆盖仍不足。',
    'hits_total_missing': '报告计数缺失，无法证明覆盖匹配；不能视为零帖。',
    'hits_total_changed': '各页报告计数变化，不能直接比较最终差值。',
}


def quality_summary(conn, run_id):
    """Legacy-safe local summary: absence of captured warnings means unknown."""
    tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    pages = conn.execute('SELECT COUNT(*) FROM page_audit WHERE run_id=?', (run_id,)).fetchone()[0]
    captured = 0
    warnings = []
    if 'page_captures' in tables:
        captured = conn.execute('SELECT COUNT(*) FROM page_captures c JOIN page_audit a USING(page_id) WHERE a.run_id=? AND c.warning_scan_version>=1', (run_id,)).fetchone()[0]
    if 'page_warnings' in tables:
        warnings = [dict(r) for r in conn.execute('''SELECT w.kind,SUM(w.count) count,COUNT(DISTINCT w.page_id) pages
            FROM page_warnings w JOIN page_audit a USING(page_id) WHERE a.run_id=? GROUP BY w.kind''', (run_id,))]
    for warning in warnings:
        warning['explanation'] = REASONS.get(warning['kind'], '已保存的非致命质量警告；不代表访问限制已解除。')
    states = {r[0]:r[1] for r in conn.execute("SELECT state,COUNT(*) FROM tasks WHERE run_id=? AND state NOT IN ('partitioned','superseded') GROUP BY state", (run_id,))}
    return {'pages_saved': pages, 'pages_warning_scanned': captured, 'pages_warning_unknown': max(0,pages-captured),
            'warnings': warnings, 'completed_windows': sum(states.get(k,0) for k in ('complete_reported','empty_reported')),
            'review_windows': sum(states.get(k,0) for k in ('incomplete','exhausted_unverified','failed','paused_access')),
            'remaining_windows': sum(states.get(k,0) for k in ('pending','running','partial','paused_manual','paused_budget')),
            'warning_coverage': '历史页未保存原始顺序/警告扫描证据，未知不能算0' if captured < pages else '已保存页均有警告扫描证据'}


def recovery_candidates(conn, run_id, access_status):
    from .recovery import inspect_task, DECLARED_ORDER
    # All exception leaves are visible, independently of the recent-window LIMIT.
    tasks = conn.execute("SELECT task_id,run_id,q,since,until,state,reason,page_count,cursor IS NOT NULL cursor_present FROM tasks WHERE run_id=? AND state IN ('incomplete','exhausted_unverified','failed','paused_access') ORDER BY task_id", (run_id,))
    result = []
    for task in tasks:
        value = dict(task)
        value['explanation'] = REASONS.get(value['reason'], '此窗口未完成或受限；先核对安全原因，不能自动认定可恢复。')
        if value['state'] == 'incomplete' and value['reason'] in DECLARED_ORDER:
            value['review'] = inspect_task(conn, value['task_id'], access_status)
        else:
            value['review'] = {'eligible':False,'blockers':['not_a_legacy_declared_time_stop'],
                'page_count':value['page_count'],'cursor_present':bool(value['cursor_present'])}
        result.append(value)
    return result
