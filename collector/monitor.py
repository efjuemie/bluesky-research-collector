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
