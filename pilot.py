"""User-authorized Phase A experiments. Import and --plan never access the API."""
import argparse
from datetime import datetime, timedelta, timezone
from getpass import getpass
import json
from pathlib import Path
import re
import time

ROOT = Path(__file__).resolve().parent
KEY_START = '2026-11-04T04:50:00Z'
KEY_END = '2026-11-04T05:00:00Z'
STUDY_START = '2026-10-01T04:00:00Z'
STUDY_END = '2026-11-16T05:00:00Z'


def utc(value):
    from collector.parser import parse_time
    return parse_time(value)


def iso(value):
    return value.isoformat().replace('+00:00', 'Z')


def windows(start, end, minutes):
    start, end = utc(start), utc(end)
    if start >= end or minutes <= 0:
        raise ValueError('起止时间和窗口长度无效')
    while start < end:
        stop = min(start + timedelta(minutes=minutes), end)
        yield iso(start), iso(stop)
        start = stop


def make_plan(stage, queries=None, low_start='2026-10-15T04:00:00Z',
              low_end='2026-10-15T05:00:00Z', key_start=KEY_START,
              key_end=KEY_END, slice_minutes=10):
    queries = [q.strip() for q in (queries or ['midterms', 'midterm election'])]
    if not all(q.strip() for q in queries) or len(set(queries)) != len(queries):
        raise ValueError('关键词不可为空或完全重复')
    tasks = []
    def add(label, q, start, end, target=None, one_page=False):
        if utc(start) >= utc(end):
            raise ValueError('起点必须早于终点')
        tasks.append(dict(label=label, q=q, since=start, until=end,
                          target=target, one_page=one_page))
    if stage == 'A1':
        add('认证与历史参照单页', queries[0], '2026-11-03T05:00:00Z',
            '2026-11-04T05:00:00Z', one_page=True)
    elif stage == 'A2':
        for minutes in (10, 5, 1):
            add('%s分钟完整分页' % minutes, queries[0],
                iso(utc(KEY_END) - timedelta(minutes=minutes)), KEY_END)
    elif stage == 'A3':
        for label, start, end in [('低热度候选日', low_start, low_end),
                                   ('关键日', key_start, key_end)]:
            for since, until in windows(start, end, slice_minutes):
                add(label, queries[0], since, until)
    elif stage == 'A4':
        for target in (200, 1000):
            add('%s条独立有效候选持续测试' % target, queries[0],
                '2026-11-03T05:00:00Z', KEY_END, target=target)
    elif stage == 'T3':
        add('近万条候选窗口专项正常分页（不自动扩展）',queries[0],iso(utc(KEY_END)-timedelta(hours=1)) if key_start==KEY_START else key_start,key_end)
    elif stage == 'A5':
        if len(queries) < 2:
            raise ValueError('A5 至少需要两个不同关键词')
        for q in queries:
            add('多关键词关联', q, key_start, key_end)
    else:
        raise ValueError('未知阶段')
    return tasks


class RunBudget:
    """Shared budget across all databases in one invocation."""
    def __init__(self, max_requests, minutes, clock=time.monotonic):
        self.max_requests = max_requests
        self.minutes = minutes
        self.clock = clock
        self.started = clock()
        self.search_requests = 0

    def exhausted(self):
        return (self.search_requests >= self.max_requests or
                self.clock() - self.started >= self.minutes * 60)


class BudgetAPI:
    def __init__(self, api, budget):
        self.api, self.budget = api, budget

    def search(self, params):
        if self.budget.exhausted():
            raise RuntimeError('本次预实验总预算已达到')
        try:
            return self.api.search(params)
        finally:
            self.budget.search_requests += 1

    def __getattr__(self, name):
        return getattr(self.api, name)


def positive(value):
    number = float(value)
    if number <= 0 or not __import__('math').isfinite(number):
        raise argparse.ArgumentTypeError('必须为有限正数')
    return number


def parser():
    p = argparse.ArgumentParser(description='Phase A 官方API预实验；真实请求前必须交互授权')
    p.add_argument('command', nargs='?', choices=['collect', 'resume-access', 'diagnose'], default='collect')
    p.add_argument('--stage', choices=['A1', 'A2', 'A3', 'A4', 'A5', 'T3'], default='A1')
    p.add_argument('--plan', action='store_true', help='只打印计划，不读凭据、不联网')
    p.add_argument('--query', action='append', help='每次一个原始查询；可重复提供')
    p.add_argument('--max-requests', type=int, default=20, help='本次所有测试合计搜索请求预算，默认20')
    p.add_argument('--max-minutes', type=positive, default=10, help='本次运行时间预算，默认10分钟')
    p.add_argument('--interval', type=positive, default=2, help='每个实际请求的最小间隔秒数')
    p.add_argument('--proxy-mode', choices=['direct', 'environment', 'manual'], default='environment')
    p.add_argument('--proxy-url', default='', help='manual模式使用；不应包含用户名或密码')
    p.add_argument('--project', default='phase-a-test', help='测试项目名称，仅字母数字下划线和短横线')
    p.add_argument('--low-start', default='2026-10-15T04:00:00Z')
    p.add_argument('--low-end', default='2026-10-15T05:00:00Z')
    p.add_argument('--key-start', default=KEY_START)
    p.add_argument('--key-end', default=KEY_END)
    p.add_argument('--slice-minutes', type=int, default=10)
    p.add_argument('--prior-stages-reviewed',action='store_true',help='T3前研究者已复核A1–A5及访问条件；不等于程序验证通过')
    p.add_argument('--configure', action='store_true', help='本地录入或替换App Password')
    p.add_argument('--study-start', default=STUDY_START, help='独立研究纳入下界，默认10月1日美国东部零点')
    p.add_argument('--study-end', default=STUDY_END, help='独立研究纳入排他上界，默认11月16日美国东部零点')
    return p


def resume_access(private, ask):
    """Offline explicit recovery; share the live SDK session's exclusive lock."""
    from collector.api import NetworkGate, AccessPaused
    from collector.auth import FileLock, atomic_json, read_private
    try:
        with FileLock(private / 'session.lock'):
            gate = NetworkGate(private / 'access.local.json')
            if not gate.state.get('reason'):
                print('当前没有全局访问暂停；未修改状态，未联网。')
                return 0
            print('暂停原因：' + str(gate.state.get('reason')))
            print('服务器等待截止（UTC epoch，空表示未知）：' + str(gate.state.get('until')))
            if gate.state.get('until') and gate.wall() < gate.state['until']:
                print('服务器等待时间未结束，拒绝恢复。')
                return 1
            print('仅在已人工检查官方访问条件、确认允许恢复后继续；此命令不登录、不联网。')
            if ask('输入“已复核官方条件并恢复”以解除全局暂停：').strip() != '已复核官方条件并恢复':
                print('未确认；保留暂停。')
                return 1
            audit_path = private / 'access_recovery.local.json'
            audit = read_private(audit_path) or []
            audit.append({'event': 'user_confirmed_resume', 'at_utc': iso(datetime.now(timezone.utc)),
                          'prior_pause': gate.state})
            atomic_json(audit_path, audit)
            gate.resume_access(confirmed_after_restart=True)
            print('已解除全局暂停；没有发起请求。后续采集仍须单独授权。')
            return 0
    except (RuntimeError, PermissionError, AccessPaused) as exc:
        print('拒绝恢复：' + type(exc).__name__ + '；可能仍有采集进程、权限错误或等待未结束。')
        return 1


def task_outcome(stage, item, result, valid_count):
    state = result.get('state')
    if state == 'paused_access':
        return 'access_paused'
    if state == 'failed':
        return 'task_failed'
    if state in ('incomplete', 'exhausted_unverified'):
        return 'coverage_requires_review'
    if stage == 'T3' and any((result.get(key) or 0) >= 10000 for key in ('hits_first','hits_last')):
        return 'saturation_not_validated'
    if stage == 'A4':
        return 'target_reached' if valid_count >= item['target'] else 'target_not_reached'
    if stage == 'A1' and result.get('page_count', 0) >= 1:
        return 'single_page_observed'
    if state in ('complete_reported', 'empty_reported'):
        return 'reported_pagination_finished'
    return 'budget_or_user_interrupted'


def main(argv=None, ask=input, secret=getpass):
    p = parser()
    args = p.parse_args(argv)
    if args.command == 'diagnose':
        from collector.diagnostics import offline_diagnose
        print(json.dumps(offline_diagnose(ROOT),ensure_ascii=False,indent=2))
        return 0
    if args.command == 'resume-access':
        return resume_access(ROOT / 'config', ask)
    if args.max_requests <= 0 or args.slice_minutes <= 0:
        p.error('搜索请求预算和切片分钟数必须为正整数')
    if not re.fullmatch(r'[A-Za-z0-9_-]+', args.project):
        p.error('项目名仅允许字母数字下划线和短横线')
    if args.proxy_mode == 'manual':
        from urllib.parse import urlparse
        proxy = urlparse(args.proxy_url)
        if proxy.scheme not in ('http', 'https') or not proxy.hostname or proxy.username or proxy.password:
            p.error('请输入无登录信息的 HTTP(S) 代理URL')
    try:
        tasks = make_plan(args.stage, args.query, args.low_start, args.low_end,
                          args.key_start, args.key_end, args.slice_minutes)
        study_start, study_end = iso(utc(args.study_start)), iso(utc(args.study_end))
        if utc(study_start) >= utc(study_end):
            raise ValueError('研究纳入范围必须 start < end')
        if any(utc(item['since']) < utc(study_start) or utc(item['until']) > utc(study_end) for item in tasks):
            raise ValueError('查询窗口应位于明确配置的研究范围内')
    except ValueError as exc:
        p.error(str(exc))
    print(json.dumps({'stage': args.stage, 'test_only': True, 'tasks': tasks,
                      'max_search_requests': args.max_requests,
                      'study_start': study_start, 'study_end': study_end,
                      'max_runtime_minutes': args.max_minutes}, ensure_ascii=False, indent=2))
    if args.stage == 'T3':
        print('T3只处理上述单个明确窗口；candidate_max_hits=9999，validated_max_hits尚待真实证据。')
    print('历史385/200/38仅作参照；当前实际结果可能不同。搜索命中不等于主题相关性已核验。')
    if args.plan:
        return 0
    if args.stage == 'T3' and not args.prior_stages_reviewed:
        print('T3须先复核A1–A5及访问条件，使用 --prior-stages-reviewed 显式确认；未读取凭据、未联网。')
        return 1
    print('将读取本机凭据并向官方API发起真实请求。403/429将停止。')
    print('A1会重新创建客户端以检查会话恢复；请求预算仅计搜索，认证另计。')
    if ask('仅当同意以上计划及预算时输入“同意真实请求”：').strip() != '同意真实请求':
        print('未授权，未读取凭据，未发起请求。')
        return 0
    from collector.auth import save_credentials
    from collector.api import BlueskyAPI
    from collector.storage import Store
    from collector.worker import collect_task
    private = ROOT / 'config'
    stamp = datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%fZ')
    destination = ROOT / 'projects' / args.project / stamp
    destination.mkdir(parents=True, exist_ok=False)
    report = {'stage': args.stage, 'kind': 'real_api_experiment',
              'study_start': study_start, 'study_end': study_end,
              'historical_reference_only': {'10_minutes': 385, '5_minutes': 200, '1_minute': 38},
              'authorized_search_budget': args.max_requests, 'planned_tasks': tasks, 'tasks': [],
              'started_at_utc': iso(datetime.now(timezone.utc)),
              'topic_relevance_reviewed': False, 'actual_http_requests': '见 API 观测计数；不可用时仅 SDK 逻辑调用',
              'research_50000_acceptance': '未完成'}
    budget = RunBudget(args.max_requests, args.max_minutes)
    api = None
    stores = {}
    database_times = {}
    api_counts = {}
    def capture_api_counts():
        counters = getattr(getattr(api, 'guard', None), 'counters', {})
        for key, value in counters.items():
            api_counts[key] = api_counts.get(key, 0) + value
    try:
        api = BlueskyAPI(private, network={'proxy_mode': args.proxy_mode,
                         'proxy_url': args.proxy_url, 'request_interval_seconds': args.interval})
        api.guard.should_stop = budget.exhausted
        if args.configure or not (private/'credentials.local.json').exists():
            print('将验证候选凭据；只有登录成功才替换本机凭据和旧会话。App Password以明文私有文件保存。')
            handle=ask('Bluesky Handle：')
            password=secret('App Password（隐藏输入）：')
            try:
                api.configure_credentials(handle,password)
            finally:
                del password
        else:
            api.login()
        report['first_session_mode'] = getattr(api, 'session_mode', 'unobserved')
        if args.stage == 'A1' and not budget.exhausted():
            capture_api_counts()
            last_request = api.guard.last
            api.close()
            api = BlueskyAPI(private, network={'proxy_mode': args.proxy_mode,
                             'proxy_url': args.proxy_url, 'request_interval_seconds': args.interval})
            api.guard.last = last_request
            api.guard.should_stop = budget.exhausted
            api.login()
            report['session_restore_check'] = getattr(api, 'session_mode', 'unobserved')
        guarded = BudgetAPI(api, budget)
        for item in tasks:
            if budget.exhausted():
                report['stop_reason'] = 'budget_exhausted'
                break
            name = 'target-%s' % item['target'] if item['target'] else 'test'
            if name not in stores:
                store = Store(destination / (name + '.sqlite'))
                run_id = store.create_run({'mode': 'phase_a_test', 'study_start': study_start,
                                           'study_end': study_end, 'keywords': list(dict.fromkeys(t['q'] for t in tasks)),
                                           'max_search_requests': args.max_requests,
                                           'max_runtime_minutes': args.max_minutes,
                                           'request_interval_seconds': args.interval})
                stores[name] = store, run_id
                database_times[name] = [budget.clock(), budget.clock()]
            store, run_id = stores[name]
            keyword_id = 'kw%03d' % (list(dict.fromkeys(t['q'] for t in tasks)).index(item['q']) + 1)
            task_id = store.add_task(run_id, keyword_id, item['q'], item['since'], item['until'])
            before = budget.search_requests
            result = collect_task(store, guarded, task_id, study_start, study_end,
                                  max_unique_posts=item['target'],
                                  max_search_requests=1 if item['one_page'] else None,
                                  should_stop=budget.exhausted)
            report['tasks'].append(dict(item, result=dict(result), search_calls=budget.search_requests-before,
                                        database=str(destination / (name + '.sqlite'))))
            database_times[name][1] = budget.clock()
            outcome = task_outcome(args.stage, item, dict(result), store.valid_count(run_id))
            report['tasks'][-1]['outcome'] = outcome
            if result.get('diagnostic'):
                report['diagnostic']=result['diagnostic']
                report['safe_error_kind']=result['diagnostic'].get('safe_error_kind')
                print(json.dumps(result['diagnostic'],ensure_ascii=False,indent=2))
            if outcome not in ('target_reached', 'single_page_observed', 'reported_pagination_finished'):
                report['stop_reason'] = 'budget_exhausted' if budget.exhausted() else outcome
                break
        report.setdefault('stop_reason', 'planned_observations_finished')
    except KeyboardInterrupt:
        report['stop_reason'] = 'user_interrupted'
    except Exception as exc:
        # SDK exceptions may contain request bodies or tokens: never serialize their text.
        report['stop_reason'] = 'error_requires_review'
        report['error_class'] = type(exc).__name__
        if hasattr(exc, 'kind'):
            report['safe_error_kind'] = exc.kind
        from collector.diagnostics import safe_diagnostic
        report['diagnostic'] = getattr(exc,'diagnostic',safe_diagnostic(getattr(exc,'kind','local_error')))
        print(json.dumps(report['diagnostic'],ensure_ascii=False,indent=2))
    finally:
        if api is not None:
            capture_api_counts()
            api.close()
        report['observed_api_counters'] = api_counts
        report['search_calls_including_failures'] = budget.search_requests
        report['elapsed_seconds'] = round(budget.clock() - budget.started, 3)
        for name, (store, run_id) in stores.items():
            entries = [item for item in report['tasks'] if item['database'] == str(store.path)]
            run_state = report['stop_reason']
            expected_count = sum(1 for item in tasks if ('target-%s' % item['target'] if item['target'] else 'test') == name)
            if len(entries) == expected_count and all(item['outcome'] in ('target_reached', 'single_page_observed', 'reported_pagination_finished') for item in entries):
                run_state = 'planned_observations_finished'
            with store.conn:
                store.conn.execute('UPDATE runs SET state=?,reason=? WHERE run_id=?', (run_state, '仅记录本阶段观测；不代表真实全量或主题相关性验收', run_id))
            counts = store.conn.execute('SELECT COUNT(*) AS returned, SUM(valid) AS valid, SUM(text_valid) AS text_valid, COUNT(DISTINCT author_did) AS authors FROM posts').fetchone()
            report.setdefault('database_counts', {})[name] = dict(counts)
            audit = store.conn.execute('SELECT COALESCE(SUM(returned_count),0), COALESCE(SUM(task_new),0), COALESCE(SUM(global_new),0) FROM page_audit WHERE run_id=?', (run_id,)).fetchone()
            returned, task_new, global_new = audit
            searches = store.conn.execute('SELECT search_requests FROM runs WHERE run_id=?', (run_id,)).fetchone()[0]
            duration = database_times[name][1] - database_times[name][0]
            report.setdefault('metrics', {})[name] = {
                'returned_with_duplicates': returned, 'task_distinct_sum': task_new,
                'global_distinct_new': global_new,
                'duplicate_fraction': (returned-global_new)/returned if returned else None,
                'search_calls': searches, 'elapsed_seconds': round(duration, 3),
                'valid_candidates_per_search': counts['valid']/searches if searches and counts['valid'] is not None else None,
                'valid_candidates_per_minute': counts['valid']*60/max(duration, 0.001) if counts['valid'] is not None else None,
                'target_reached': counts['valid'] >= int(name.split('-')[1]) if name.startswith('target-') and counts['valid'] is not None else None}
            if args.stage == 'A5':
                try:
                    from collector.pilot_export import export_csv
                    export_csv(store.path, destination / (name + '-csv'), run_id=run_id)
                    report.setdefault('exports', {})[name] = str(destination / (name + '-csv'))
                except Exception as exc:
                    report.setdefault('export_errors', {})[name] = type(exc).__name__
                    report['stop_reason'] = 'export_failed'
                    with store.conn:
                        store.conn.execute("UPDATE runs SET state='export_failed' WHERE run_id=?", (run_id,))
            if args.stage == 'T3':
                report.setdefault('page_observations',{})[name]=[dict(row) for row in store.conn.execute('SELECT * FROM page_audit WHERE run_id=?',(run_id,))]
            store.close()
        report_path = destination / 'pilot_report.json'
        if args.stage == 'T3':
            report['candidate_max_hits']=9999
            report['validated_max_hits']=None
            report['threshold_promotion']='不自动提升；研究者需复核完整分页、逐页计数、时间质量及访问条件'
        report['phase_a_acceptance'] = '需研究者复核真实结果；程序流程结束不表示实测验收通过'
        report['exit_code'] = 0 if report['stop_reason'] == 'planned_observations_finished' else 1
        report_path.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding='utf-8')
        print('真实实验报告：' + str(report_path))
    return report['exit_code']


if __name__ == '__main__':
    raise SystemExit(main())
