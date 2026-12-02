"""Offline natural-day plans. Density is never inferred between keywords."""
from datetime import date, datetime, timedelta, timezone
import hashlib
import math
from zoneinfo import ZoneInfo

from .parser import parse_time

HIERARCHY = [720, 360, 180, 60, 30, 15, 10, 5, 1]


def iso(stamp):
    return stamp.astimezone(timezone.utc).isoformat().replace('+00:00', 'Z')


def positive(value, name, integer=False):
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or value <= 0 or (integer and int(value) != value):
        raise ValueError(name + ' 必须为正数' + ('整数' if integer else ''))
    return int(value) if integer else value


def normalize_config(config):
    c = dict(config)
    start = date.fromisoformat(c.get('start_date', '2026-10-01'))
    end = date.fromisoformat(c.get('end_date', c.get('end_date_inclusive', '2026-11-15')))
    if start > end:
        raise ValueError('开始日必须不晚于结束日')
    tz = c.get('timezone', 'America/New_York')
    ZoneInfo(tz)
    keywords = []
    for item in c.get('keywords', c.get('queries', ['midterms'])):
        if isinstance(item, str):
            item = {'q': item}
        if not item.get('enabled', True):
            continue
        q = item.get('q', '').strip()
        if not q or any(x['q'] == q for x in keywords):
            raise ValueError('查询不能为空或完全重复')
        identity = item.get('id') or 'kw_' + hashlib.sha256(q.encode()).hexdigest()[:16]
        if any(x['id'] == identity for x in keywords):
            raise ValueError('关键词ID重复')
        keywords.append({'id': identity, 'q': q, 'enabled': True})
    if not keywords:
        raise ValueError('至少需要一个启用关键词')
    mode = c.get('slice_mode', c.get('mode', 'adaptive'))
    if mode in ('production', 'test'):
        mode = 'adaptive'
    if mode not in ('adaptive', 'daily_uniform', 'fixed'):
        raise ValueError('未知采集精度模式')
    minimum = positive(c.get('min_slice_minutes', 1), '最小粒度', True)
    hierarchy = c.get('slice_hierarchy_minutes', c.get('slice_minutes', HIERARCHY))
    if not isinstance(hierarchy, list) or not hierarchy:
        raise ValueError('层级必须为非空列表')
    hierarchy = [positive(x, '层级', True) for x in hierarchy]
    if any(a <= b for a, b in zip(hierarchy, hierarchy[1:])):
        raise ValueError('层级必须严格递减')
    hierarchy = [x for x in hierarchy if x >= minimum]
    if minimum not in hierarchy:
        hierarchy.append(minimum)
    rules = []
    for raw in c.get('rules', c.get('time_rules', [])):
        a, b = date.fromisoformat(raw['start_date']), date.fromisoformat(raw.get('end_date', raw.get('end_date_inclusive', raw['start_date'])))
        keyword = raw.get('keyword_id') or None
        if a < start or b > end or a > b:
            raise ValueError('规则日期越界或颠倒')
        if keyword and keyword not in {x['id'] for x in keywords}:
            raise ValueError('规则引用未知关键词ID')
        for prior in rules:
            if prior['keyword_id'] == keyword and not (b.isoformat() < prior['start_date'] or a.isoformat() > prior['end_date']):
                raise ValueError('同级日期规则重叠')
        rules.append({'start_date': a.isoformat(), 'end_date': b.isoformat(),
                      'keyword_id': keyword, 'minutes': positive(raw['minutes'], '规则粒度', True)})
    result = dict(start_date=start.isoformat(), end_date=end.isoformat(), timezone=tz,
                  keywords=keywords, mode=mode, rules=rules,
                  fixed_minutes=positive(c.get('fixed_minutes', 60), '固定粒度', True),
                  slice_hierarchy_minutes=hierarchy, min_slice_minutes=minimum,
                  candidate_max_hits=positive(c.get('candidate_max_hits', 9999), '候选上界', True),
                  reported_saturation_threshold=positive(c.get('reported_saturation_threshold', 10000), '疑似饱和值', True),
                  page_size=positive(c.get('page_size', 100), '每页数量', True),
                  request_interval_seconds=positive(c.get('request_interval_seconds', 2), '请求间隔'),
                  validated_max_hits=c.get('validated_max_hits'),
                  max_search_requests=c.get('max_search_requests'),
                  max_runtime_minutes=c.get('max_runtime_minutes'),
                  max_unique_posts=c.get('max_unique_posts', c.get('max_posts')),
                  key_date=c.get('key_date'), order=c.get('order', 'ascending'))
    if result['page_size'] > 100 or result['candidate_max_hits'] >= result['reported_saturation_threshold']:
        raise ValueError('每页不超过100；候选上界必须低于疑似饱和值')
    for name in ('validated_max_hits', 'max_search_requests', 'max_runtime_minutes', 'max_unique_posts'):
        if result[name] is not None:
            result[name] = positive(result[name], name, name != 'max_runtime_minutes')
    return result


def natural_days(start_date, end_date, timezone_name='America/New_York'):
    tz = ZoneInfo(timezone_name)
    current, end = date.fromisoformat(start_date), date.fromisoformat(end_date)
    if current > end:
        raise ValueError('日期范围颠倒')
    def midnight(day):
        naive = datetime.combine(day, datetime.min.time())
        local = naive.replace(tzinfo=tz)
        back = local.astimezone(timezone.utc).astimezone(tz)
        if back.replace(tzinfo=None) != naive or local.utcoffset() != naive.replace(tzinfo=tz, fold=1).utcoffset():
            raise ValueError('本地午夜不存在或有歧义；请选择明确时区/日期')
        return iso(local)
    while current <= end:
        since, until = midnight(current), midnight(current + timedelta(days=1))
        yield {'local_date': current.isoformat(), 'since': since, 'until': until,
               'seconds': (parse_time(until)-parse_time(since)).total_seconds()}
        current += timedelta(days=1)


def split_window(since, until, minutes):
    positive(minutes, '切片分钟数', True)
    cursor, end = parse_time(since), parse_time(until)
    if cursor >= end:
        raise ValueError('窗口范围无效')
    result = []
    while cursor < end:
        stop = min(end, cursor + timedelta(minutes=minutes))
        result.append((iso(cursor), iso(stop)))
        cursor = stop
    return result


def initial_minutes(config, keyword_id, local_date):
    matching = [r for r in config['rules'] if r['start_date'] <= local_date <= r['end_date'] and r['keyword_id'] in (None, keyword_id)]
    matching.sort(key=lambda r: r['keyword_id'] is not None, reverse=True)
    return matching[0]['minutes'] if matching else config['fixed_minutes'] if config['mode'] == 'fixed' else None


def research_phase(config, local_date):
    if (config['start_date'], config['end_date'], config['timezone']) != ('2026-10-01','2026-11-15','America/New_York'):
        return None
    if local_date <= '2026-10-24':
        return '选前常态期'
    if local_date <= '2026-11-02':
        return '选前冲刺期'
    if local_date <= '2026-11-05':
        return '选举核心期'
    return '选后讨论期'


def preview_plan(config):
    c = normalize_config(config)
    days = list(natural_days(c['start_date'], c['end_date'], c['timezone']))
    roots = [dict(day, keyword_id=keyword['id'], q=keyword['q'],
                  research_phase=research_phase(c, day['local_date']),
                  initial_minutes=initial_minutes(c, keyword['id'], day['local_date']))
             for day in days for keyword in c['keywords']]
    if c['order'] == 'key_first':
        roots.sort(key=lambda r: (r['local_date'] != c['key_date'], r['local_date']))
    return {'config': c, 'days': len(days), 'keywords': len(c['keywords']), 'root_tasks': len(roots),
            'roots': roots, 'study_start': days[0]['since'], 'study_end': days[-1]['until'],
            'total_seconds': sum(day['seconds'] for day in days) * len(c['keywords']),
            'probe_search_estimate_minimum': sum(len(split_window(r['since'], r['until'], r['initial_minutes'])) if r['initial_minutes'] else 1 for r in roots),
            'pagination_search_estimate': None, 'threshold_evidence': '候选阈值未经本轮真实分页验证；validated_max_hits仅使用明确配置值'}
