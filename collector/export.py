"""Streaming CSV/XLSX research exports from a single consistent SQLite snapshot."""
import csv
from datetime import date, datetime, timedelta, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import sqlite3
import tempfile
from zoneinfo import ZoneInfo

from .parser import parse_time
from .quality import classify_window

XLSX_MAX_ROWS = 1048576
POST_FIELDS = ['post_uri','post_cid','post_url','text','created_at_raw','created_at_utc',
               'created_at_local','indexed_at','time_quality','query_time_quality',
               'indexed_delta_seconds','minute_bucket_utc','author_did','author_handle',
               'author_display_name','author_created_at','author_labels_json','like_count',
               'reply_count','repost_count','quote_count','langs_json','hashtags_json',
               'urls_json','mentions_json','alt_texts_json','is_reply','reply_parent_uri',
               'reply_root_uri','reply_parent_cid','reply_root_cid','reply_parent_did',
               'is_quote','quote_uri','quote_author_did','has_media','embed_type',
               'valid','text_valid','topic_review_status','keyword_ids_json',
               'matched_keywords_json','keyword_count','source_count']


def safe_cell(value):
    if isinstance(value,str) and (value.startswith("'") or value.lstrip(' \t\r\n').startswith(('=','+','-','@')) or value.startswith(('\t','\r','\n'))):
        return "'"+value
    return value


def safe_filename(q, keyword_id):
    slug=re.sub(r'[^\w-]+','_',q,flags=re.UNICODE).strip('_')[:50] or 'query'
    return slug+'__'+hashlib.sha256(keyword_id.encode()).hexdigest()[:12]+'.csv'


def _cursor_hash(value):
    return hashlib.sha256(value.encode()).hexdigest() if isinstance(value, str) and value else None


def _critical_date(task, timezone_name):
    if task.get('local_date'):
        try:
            local_day = date.fromisoformat(str(task['local_date'])[:10])
            return local_day.month == 11 and 3 <= local_day.day <= 5
        except ValueError:
            return None
    try:
        start, end = parse_time(task['since']), parse_time(task['until'])
        zone = ZoneInfo(timezone_name or 'America/New_York')
        first = start.astimezone(zone).date()
        last = (end - timedelta(microseconds=1)).astimezone(zone).date()
        return any(first.year <= year <= last.year and
                   first <= date(year, 11, day) <= last
                   for year in range(first.year, last.year + 1) for day in (3, 4, 5))
    except (KeyError, TypeError, ValueError, OSError):
        return None


def export_project(db_path, output_dir, formats=('csv',), run_id=None, keywords=None,
                   start=None, end=None, valid_only=True, text_only=False, excel_safe=True, cancel=None):
    def check_cancel():
        if cancel and cancel():
            raise ValueError('导出已取消')
    check_cancel()
    formats=tuple(dict.fromkeys(formats))
    if not formats or any(x not in ('csv','xlsx') for x in formats):
        raise ValueError('formats须为csv、xlsx或两者')
    low,high=parse_time(start) if start else None,parse_time(end) if end else None
    if low and high and low>=high:
        raise ValueError('日期过滤须start < end，使用带时区ISO时间')
    if isinstance(keywords,str):
        raise ValueError('keywords须为稳定ID列表')
    keywords=list(dict.fromkeys(keywords)) if keywords is not None else None
    db_path,output_dir=Path(db_path).resolve(),Path(output_dir).resolve()
    if output_dir.exists():
        raise FileExistsError('导出目录已存在，请使用新目录')
    output_dir.parent.mkdir(parents=True,exist_ok=True)
    temporary=Path(tempfile.mkdtemp(prefix='.export-',dir=str(output_dir.parent)))
    conn=None
    files={}
    long_stream=None
    long_count=0
    try:
        conn=sqlite3.connect(db_path.as_uri()+'?mode=ro',uri=True)
        conn.row_factory=sqlite3.Row
        conn.execute('PRAGMA busy_timeout=5000')
        if cancel:
            conn.set_progress_handler(lambda: int(cancel()), 10000)
        conn.execute('BEGIN')
        conn.execute('SELECT 1 FROM posts LIMIT 1').fetchone()
        snapshot_at=datetime.now(timezone.utc).isoformat()
        tables={r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        if 'pending_pages' in tables and conn.execute('SELECT 1 FROM pending_pages LIMIT 1').fetchone():
            raise ValueError('项目有待归并页，请完成归并后再导出')
        def table_columns(table):
            if table not in tables:
                return set()
            return {row[1] for row in conn.execute('PRAGMA table_info('+table+')')}
        schema=conn.execute('PRAGMA user_version').fetchone()[0]
        def in_range(value):
            try:
                stamp=parse_time(value)
                return int((low is None or stamp>=low) and (high is None or stamp<high))
            except (ValueError,TypeError):
                return int(low is None and high is None)
        conn.create_function('export_in_range',1,in_range)
        task_conditions=[]; params=[]
        if run_id is not None:
            if not conn.execute('SELECT 1 FROM runs WHERE run_id=?',(run_id,)).fetchone():
                raise ValueError('未知run_id')
            task_conditions.append('t.run_id=?');params.append(run_id)
        if keywords is not None:
            known={r[0] for r in conn.execute('SELECT keyword_id FROM keywords')}
            if set(keywords)-known:
                raise ValueError('未知keyword_id')
            task_conditions.append('t.keyword_id IN (%s)'%(','.join('?'*len(keywords)) or 'NULL'));params.extend(keywords)
        # Audit keeps original boundaries of tasks intersecting the selected range.
        def intersects(since,until):
            return int((low is None or parse_time(until)>low) and (high is None or parse_time(since)<high))
        conn.create_function('export_intersects',2,intersects)
        source_where=' AND '.join(task_conditions) or '1=1'
        conn.execute('CREATE TEMP TABLE source_tasks AS SELECT t.* FROM tasks t WHERE '+source_where,params)
        task_conditions.append('export_intersects(t.since,t.until)')
        where=' AND '.join(task_conditions)
        conn.execute('CREATE TEMP TABLE selected_tasks AS SELECT t.* FROM tasks t WHERE '+where,params)
        conn.execute('CREATE INDEX temp.selected_tasks_id ON selected_tasks(task_id)')
        # Sources follow selected run/keywords; declaration-time filters apply to posts.
        conn.execute('CREATE TEMP TABLE selected_sources AS SELECT h.*,t.keyword_id FROM post_hits h JOIN source_tasks t USING(task_id)')
        conn.execute('CREATE INDEX temp.selected_source_uri ON selected_sources(post_uri)')
        quality='q.valid,q.text_valid' if 'post_run_quality' in tables else 'p.valid,p.text_valid'
        qjoin=' JOIN post_run_quality q ON q.post_uri=h.post_uri AND q.run_id=h.run_id' if 'post_run_quality' in tables else ' JOIN posts p USING(post_uri)'
        conn.execute('CREATE TEMP TABLE selected_quality AS SELECT h.post_uri,MAX(%s) valid,MAX(%s) text_valid FROM selected_sources h%s GROUP BY h.post_uri'%(quality.split(',')[0],quality.split(',')[1],qjoin))
        valid_filter=' AND q.valid=1' if valid_only else ''
        if low or high:
            valid_filter+=' AND export_in_range(p.created_at_utc)'
        if text_only:
            valid_filter+=' AND q.text_valid=1'
        conn.execute('CREATE TEMP TABLE selected_posts AS SELECT p.post_uri,p.author_did,p.created_at_utc,q.valid selected_valid,q.text_valid selected_text_valid FROM posts p JOIN selected_quality q USING(post_uri) WHERE 1'+valid_filter)
        conn.execute('CREATE UNIQUE INDEX temp.selected_post_uri ON selected_posts(post_uri)')
        conn.execute('INSERT INTO selected_tasks SELECT t.* FROM source_tasks t WHERE NOT EXISTS(SELECT 1 FROM selected_tasks s WHERE s.task_id=t.task_id) AND EXISTS(SELECT 1 FROM selected_sources h JOIN selected_posts p USING(post_uri) WHERE h.task_id=t.task_id)')
        conn.execute('CREATE TEMP TABLE selected_links AS SELECT h.post_uri,h.keyword_id,k.q,MIN(h.run_id) first_run,MAX(h.run_id) last_run,COUNT(*) source_count FROM selected_sources h JOIN selected_posts p USING(post_uri) JOIN keywords k USING(keyword_id) GROUP BY h.post_uri,h.keyword_id')
        conn.execute('CREATE INDEX temp.selected_links_uri ON selected_links(post_uri,keyword_id)')
        conn.execute('CREATE INDEX temp.links_keyword ON selected_links(keyword_id,post_uri)')
        def rows(sql,args=()):
            return (dict(row) for row in conn.execute(sql,args))
        def posts(keyword_id=None):
            sql='SELECT p.*,b.data_json FROM selected_posts p JOIN posts b USING(post_uri)'
            args=()
            if keyword_id is not None:
                sql+=' JOIN selected_links l USING(post_uri) WHERE l.keyword_id=?';args=(keyword_id,)
            order='l.post_uri' if keyword_id is not None else 'p.post_uri'
            cursor=conn.execute(sql+' ORDER BY '+order,args)
            while batch:=cursor.fetchmany(100):
                grouped={}
                placeholders=','.join('?' for _ in batch)
                for link in conn.execute('SELECT post_uri,keyword_id,q,source_count FROM selected_links WHERE post_uri IN ('+placeholders+') ORDER BY post_uri,keyword_id',
                                         [row['post_uri'] for row in batch]):
                    grouped.setdefault(link['post_uri'],[]).append(link)
                for row in batch:
                    data=json.loads(row['data_json'])
                    links=grouped[row['post_uri']]
                    data.update(valid=row['selected_valid'],text_valid=row['selected_text_valid'],
                                topic_review_status=data.get('topic_review_status') or 'unreviewed',
                                keyword_ids_json=json.dumps([x['keyword_id'] for x in links],ensure_ascii=False),
                                matched_keywords_json=json.dumps([x['q'] for x in links],ensure_ascii=False),
                                keyword_count=len(links),source_count=sum(x['source_count'] for x in links))
                    if keyword_id is not None:
                        data['query_keyword']=next(x['q'] for x in links if x['keyword_id']==keyword_id)
                    yield data
        def checksum(relative, count, fields, **extra):
            digest=hashlib.sha256()
            with (temporary/relative).open('rb') as stream:
                for block in iter(lambda:stream.read(1024*1024),b''):
                    check_cancel()
                    digest.update(block)
            files[relative]=dict(rows=count,sha256=digest.hexdigest(),columns=fields,**extra)
        def write(base,fields,iterator):
            nonlocal long_stream,long_count
            csv_stream=None;book=None;sheet=None;sheet_number=0;sheet_row=0;sheet_counts={}
            relative_csv=base+'.csv';relative_xlsx=base+'.xlsx'
            (temporary/base).parent.mkdir(parents=True,exist_ok=True)
            if 'csv' in formats:
                csv_stream=(temporary/relative_csv).open('w',encoding='utf-8-sig',newline='')
                writer=csv.writer(csv_stream);writer.writerow(fields)
            if 'xlsx' in formats:
                from openpyxl import Workbook
                from openpyxl.cell import WriteOnlyCell
                book=Workbook(write_only=True)
            def append_xlsx(values,row_number):
                nonlocal sheet,sheet_number,sheet_row,long_stream,long_count
                if sheet is None or sheet_row>=XLSX_MAX_ROWS:
                    sheet_number+=1
                    title=re.sub(r'[\\/*?:\[\]]','_',Path(base).name)[:24]+'_'+str(sheet_number)
                    sheet=book.create_sheet(title=title[:31]);sheet_row=1
                    header=[]
                    for field in fields:
                        cell=WriteOnlyCell(sheet,value=field);cell.data_type='s';header.append(cell)
                    sheet.append(header);sheet_counts[sheet.title]=0
                cells=[]
                for field,value in zip(fields,values):
                    if isinstance(value,str) and (len(value.encode('utf-16-le',errors='surrogatepass'))//2>32767 or re.search(r'[\x00-\x08\x0b\x0c\x0e-\x1f\ud800-\udfff\ufffe\uffff]',value)):
                        if long_stream is None:
                            long_stream=(temporary/'long_values.jsonl').open('w',encoding='utf-8')
                        long_count+=1
                        long_stream.write(json.dumps(dict(id=long_count,dataset=base,row=row_number,column=field,value=value),ensure_ascii=True)+'\n')
                        value='完整值见 long_values.jsonl #'+str(long_count)
                    cell=WriteOnlyCell(sheet,value=value)
                    if isinstance(value,str):
                        cell.data_type='s'
                    cells.append(cell)
                sheet.append(cells);sheet_row+=1;sheet_counts[sheet.title]+=1
            count=0
            try:
                for row in iterator:
                    check_cancel()
                    values=[row.get(field) for field in fields];count+=1
                    if csv_stream:
                        writer.writerow([safe_cell(v) for v in values] if excel_safe else values)
                    if book:
                        append_xlsx(values,count)
                if book and sheet is None:
                    sheet=book.create_sheet('data_1');sheet.append(fields);sheet_counts={'data_1':0}
                if book:
                    book.save(temporary/relative_xlsx)
            finally:
                if csv_stream:
                    csv_stream.close()
                if book:
                    # openpyxl write-only sheets use temporary XML files outside
                    # the export directory; cleanup also on cancellation/disk errors.
                    for pending_sheet in book.worksheets:
                        try:
                            if not pending_sheet.closed:
                                pending_sheet.close()
                            pending_writer=getattr(pending_sheet,'_writer',None)
                            if pending_writer and os.path.exists(pending_writer.out):
                                pending_writer.cleanup()
                        except (OSError,ValueError):
                            pass
                    book.close()
            if 'csv' in formats:
                checksum(relative_csv,count,fields)
            if 'xlsx' in formats:
                checksum(relative_xlsx,count,fields,sheets=sheet_counts)
        field_counts={field:0 for field in POST_FIELDS};quality_counts={};daily={}
        count=0
        def counted_posts():
            nonlocal count
            for data in posts():
                count+=1
                for field in POST_FIELDS:
                    if data.get(field) is not None:
                        field_counts[field]+=1
                quality=data.get('time_quality') or 'unknown';quality_counts[quality]=quality_counts.get(quality,0)+1
                date=(data.get('created_at_local') or data.get('created_at_utc') or 'unknown')[:10]
                daily[date]=daily.get(date,0)+1
                yield data
        write('posts',POST_FIELDS,counted_posts())
        write('post_keywords',['post_uri','keyword_id','q','first_run','last_run','source_count'],rows('SELECT * FROM selected_links ORDER BY post_uri,keyword_id'))
        keyword_map={}
        for keyword in conn.execute('SELECT DISTINCT k.* FROM keywords k JOIN selected_tasks t USING(keyword_id) ORDER BY keyword_id'):
            base='by_keyword/'+safe_filename(keyword['q'],keyword['keyword_id'])[:-4]
            for fmt in formats:
                keyword_map[Path(base).name+'.'+fmt]=dict(keyword)
            write(base,POST_FIELDS+['query_keyword'],posts(keyword['keyword_id']))
        task_fields=[row[1] for row in conn.execute('PRAGMA table_info(tasks)')]
        extras=['parent_task_id','local_date','depth','probe_source','rule_version','initial_minutes'] if 'task_plans' in tables else []
        task_sql='SELECT t.*'+(',p.parent_task_id,p.local_date,p.depth,p.probe_source,p.rule_version,p.initial_minutes' if extras else '')+' FROM selected_tasks t'+(' LEFT JOIN task_plans p USING(task_id)' if extras else '')+' ORDER BY t.run_id,t.since,t.keyword_id'
        slice_fields=task_fields+extras+['cursor_present','cursor_hash']
        def slice_rows():
            for row in conn.execute(task_sql):
                value=dict(row)
                cursor=value.get('cursor')
                value['cursor_present']=cursor is not None
                value['cursor_hash']=_cursor_hash(cursor)
                if 'cursor' in value:
                    value['cursor']='[REDACTED]' if cursor else None
                yield value
        write('slice_coverage',slice_fields,slice_rows())

        window_quality_by_task={}
        def window_quality_rows():
            has_plans='task_plans' in tables
            plan_join=' LEFT JOIN task_plans p USING(task_id)' if has_plans else ''
            local_date='p.local_date' if has_plans else 'NULL'
            timezone_by_run={}
            if 'run_control' in tables:
                for control in conn.execute('SELECT run_id,config_json FROM run_control'):
                    try:
                        timezone_by_run[control['run_id']]=json.loads(control['config_json']).get('timezone')
                    except (TypeError,ValueError):
                        timezone_by_run[control['run_id']]=None
            actual_counts={row['task_id']:row['actual_count'] for row in conn.execute('''
                SELECT task_id,COUNT(DISTINCT post_uri) actual_count FROM post_hits
                WHERE task_id IN (SELECT task_id FROM selected_tasks) GROUP BY task_id''')} if 'post_hits' in tables else {}
            quarantined_counts={}
            if 'quarantine_records' in tables and 'page_audit' in tables:
                quarantined_counts={row['task_id']:row['quarantined_count'] for row in conn.execute('''
                    SELECT a.task_id,COUNT(*) quarantined_count FROM quarantine_records q
                    JOIN page_audit a USING(page_id) JOIN selected_tasks t USING(task_id)
                    GROUP BY a.task_id''')}
            page_columns=table_columns('page_audit')
            page_names=('page_id','task_id','page_number','input_cursor_hash','output_cursor_hash','hits_total',
                        'http_status','anomaly','chain_generation','returned_count','task_new','quarantined_count')
            if 'page_audit' in tables:
                page_select=','.join('a.'+name if name in page_columns else 'NULL AS '+name for name in page_names)
                page_order=','.join('a.'+name for name in ('task_id','chain_generation','page_number') if name in page_columns) or '1'
                page_sql='SELECT '+page_select+' FROM page_audit a WHERE a.task_id=? ORDER BY '+page_order
            if 'run_events' in tables and 'page_id' in page_columns:
                from .recovery import DECLARED_ORDER, declared_time_review_approved
            task_select='SELECT t.*,'+local_date+' local_date FROM selected_tasks t'+plan_join+' ORDER BY t.run_id,t.since,t.keyword_id'
            for row in conn.execute(task_select):
                task=dict(row)
                cursor=task.get('cursor')
                task['cursor_present']=cursor is not None
                task['cursor_hash']=_cursor_hash(cursor)
                task.pop('cursor',None)
                actual=actual_counts.get(task['task_id'],0)
                task_id=task['task_id']
                pages=[dict(p) for p in conn.execute(page_sql,(task_id,))] if page_columns else []
                if 'run_events' in tables and 'page_id' in page_columns:
                    for page in pages:
                        if page.get('anomaly') in DECLARED_ORDER and declared_time_review_approved(conn,task_id,page['page_id']):
                            # Only the classification view applies the approval.
                            page['anomaly']=None
                quarantine_count=quarantined_counts.get(task['task_id'])
                if quarantine_count is None:
                    quarantine_count=sum(page.get('quarantined_count') or 0 for page in pages)
                result=classify_window(task,actual,pages,quarantine_count)
                window_quality_by_task[task['task_id']]=result
                yield {
                    'task_id':task.get('task_id'),'q':task.get('q'),'local_date':task.get('local_date'),
                    'since':task.get('since'),'until':task.get('until'),
                    'execution_state':result['execution_state'],'coverage_quality':result['coverage_quality'],
                    'reported_count':result['reported_count'],'actual_count':result['actual_count'],
                    'count_gap':result['count_gap'],'gap_fraction':result['gap_fraction'],
                    'report_stable':result['report_stable'],'page_count':task.get('page_count') or 0,
                    'cursor_exhausted':result['cursor_exhausted'],'review_priority':result['review_priority'],
                    'critical_date':_critical_date(task,timezone_by_run.get(task.get('run_id'))),
                }
        write('window_quality',['task_id','q','local_date','since','until','execution_state','coverage_quality',
              'reported_count','actual_count','count_gap','gap_fraction','report_stable','page_count',
              'cursor_exhausted','review_priority','critical_date'],window_quality_rows())
        def strict_report_verified(task_id):
            result=window_quality_by_task.get(task_id)
            return bool(result and result['cursor_exhausted'] and
                        result['coverage_quality'] in ('report_matched','empty_reported'))

        if 'request_attempts' in tables:
            attempt_fields=[field for field in conn.execute('PRAGMA table_info(request_attempts)')
                            if field[1] != 'cursor']
            attempt_fields=[field[1] for field in attempt_fields]
            def attempt_rows():
                sql='SELECT a.* FROM request_attempts a JOIN selected_tasks t USING(task_id) ORDER BY a.started_at,a.attempt_id'
                for row in conn.execute(sql):
                    value=dict(row)
                    value['attempt_id']=value.get('attempt_id') if re.fullmatch(r'[0-9a-f]{32}',str(value.get('attempt_id') or '')) else None
                    value['cursor_hash']=value.get('cursor_hash') if re.fullmatch(r'[0-9a-f]{64}',str(value.get('cursor_hash') or '')) else None
                    for field in ('exception_class','error_type'):
                        if value.get(field) is not None and not re.fullmatch(r'[A-Za-z_][A-Za-z0-9_]{0,79}',str(value[field])):
                            value[field]=None
                    for field in ('error_kind','disposition'):
                        if value.get(field) is not None and not re.fullmatch(r'[a-z][a-z0-9_]{0,79}',str(value[field])):
                            value[field]=None
                    for field in ('sdk_version','pydantic_version'):
                        if value.get(field) is not None and not re.fullmatch(r'[0-9][A-Za-z0-9.+_-]{0,39}',str(value[field])):
                            value[field]=None
                    safe_paths={'posts','cursor','hitsTotal','uri','cid','record','author','createdAt','indexedAt','text',
                                'posts.uri','posts.record','posts.record.createdAt','posts.indexedAt','posts.author'}
                    if value.get('field_path') not in safe_paths:
                        value['field_path']='other' if value.get('field_path') is not None else None
                    if value.get('content_type_class') not in ('json','text','html','other','missing','unknown'):
                        value['content_type_class']='other' if value.get('content_type_class') is not None else None
                    for field in ('started_at','completed_at','next_retry_at'):
                        if value.get(field) is not None:
                            try:
                                parse_time(value[field])
                            except (TypeError,ValueError):
                                value[field]=None
                    yield value
            write('request_attempts',attempt_fields,attempt_rows())
        else:
            write('request_attempts',['run_id','task_id','attempt_id','page_number','cursor_hash','outcome','status'],
                  iter([dict(status='unavailable_legacy_schema')]))

        if 'access_waits' in tables:
            wait_fields=[row[1] for row in conn.execute('PRAGMA table_info(access_waits)') if row[1] != 'cursor']
            def wait_rows():
                sql='''SELECT w.* FROM access_waits w WHERE w.task_id IN (SELECT task_id FROM selected_tasks)
                    OR (w.task_id IS NULL AND w.run_id IN (SELECT DISTINCT run_id FROM source_tasks)) ORDER BY w.started_at,w.wait_id'''
                for row in conn.execute(sql):
                    value=dict(row)
                    value['attempt_id']=value.get('attempt_id') if re.fullmatch(r'[0-9a-f]{32}',str(value.get('attempt_id') or '')) else None
                    for field in ('started_at','ended_at'):
                        if value.get(field) is not None:
                            try:
                                parse_time(value[field])
                            except (TypeError,ValueError):
                                value[field]=None
                    if value.get('reason') not in ('rate_limited_429','server_retry_wait','temporary_server'):
                        value['reason']='other'
                    if value.get('status') not in ('waiting','finished','cancelled','manual_review'):
                        value['status']='other'
                    if value.get('outcome') not in ('retry_succeeded','retry_pending','paused_manual','attempt_limit','deadline_unknown','access_changed'):
                        value['outcome']='other' if value.get('outcome') is not None else None
                    yield value
            write('access_waits',wait_fields,wait_rows())
        else:
            write('access_waits',['wait_id','run_id','task_id','reason','started_at','deadline_utc','status','outcome'],
                  iter([dict(status='unavailable_legacy_schema')]))

        if 'quarantine_records' in tables and 'page_audit' in tables:
            def quarantine_rows():
                sql='''SELECT a.run_id,a.task_id,a.page_id,a.page_number,t.keyword_id,t.q,t.since,t.until,
                    q.reason_kind,q.field_path,COUNT(*) quarantined_records,a.raw_count,a.parsed_count,
                    a.quarantined_count page_quarantined_count
                    FROM quarantine_records q JOIN page_audit a USING(page_id)
                    JOIN selected_tasks t USING(task_id)
                    GROUP BY a.run_id,a.task_id,a.page_id,a.page_number,t.keyword_id,t.q,t.since,t.until,
                    q.reason_kind,q.field_path,a.raw_count,a.parsed_count,a.quarantined_count
                    ORDER BY a.run_id,a.task_id,a.page_number,q.reason_kind'''
                allowed_paths={'post.uri','post.cid','post.author.did','post.record','post.record.createdAt',
                               'post.indexedAt','post.author','other'}
                for row in conn.execute(sql):
                    value=dict(row)
                    if value.get('field_path') not in allowed_paths:
                        value['field_path']='other' if value.get('field_path') is not None else None
                    value['parse_status']='quarantined' if value.get('quarantined_records') else 'parsed'
                    yield value
            write('quarantine_summary',['run_id','task_id','page_id','page_number','keyword_id','q','since','until',
                  'reason_kind','field_path','quarantined_records','raw_count','parsed_count','page_quarantined_count',
                  'parse_status'],quarantine_rows())
        else:
            write('quarantine_summary',['run_id','task_id','page_id','page_number','reason_kind','field_path',
                  'quarantined_records','parse_status','status'],iter([dict(status='unavailable_legacy_schema')]))

        if schema >= 6 and 'run_events' in tables:
            recovery_kinds={'legacy_declared_time_review_approved','same_run_recovery_preflight_approved'}
            def recovery_rows():
                run_ids=[row[0] for row in conn.execute('SELECT DISTINCT run_id FROM source_tasks')]
                if not run_ids:
                    return
                placeholders=','.join('?' for _ in run_ids)
                sql='SELECT * FROM run_events WHERE kind IN (?,?) AND run_id IN ('+placeholders+') ORDER BY event_id'
                for event in conn.execute(sql,tuple(sorted(recovery_kinds))+tuple(run_ids)):
                    try:
                        details=json.loads(event['details_json']) if event['details_json'] else {}
                    except (TypeError,ValueError):
                        details={}
                    if not isinstance(details,dict):
                        details={}
                    target=details.get('target') if isinstance(details.get('target'),dict) else {}
                    task_id=details.get('task_id') or target.get('task_id')
                    if isinstance(task_id,bool) or not isinstance(task_id,int):
                        task_id=None
                    if task_id is not None and not conn.execute('SELECT 1 FROM selected_tasks WHERE task_id=?',(task_id,)).fetchone():
                        continue
                    page_count=target.get('page_count',details.get('page_count'))
                    if isinstance(page_count,bool) or not isinstance(page_count,int) or page_count<0:
                        page_count=None
                    last_page_id=details.get('last_page_id')
                    if isinstance(last_page_id,bool) or not isinstance(last_page_id,int):
                        last_page_id=None
                    last_page=conn.execute('SELECT page_number FROM page_audit WHERE page_id=?',(last_page_id,)).fetchone() if last_page_id is not None else None
                    page_sequence=[]
                    if task_id is not None and page_count:
                        page_query='SELECT page_number FROM page_audit WHERE task_id=?'
                        page_args=[task_id]
                        if 'chain_generation' in table_columns('tasks') and 'chain_generation' in table_columns('page_audit'):
                            generation=conn.execute('SELECT chain_generation FROM tasks WHERE task_id=?',(task_id,)).fetchone()
                            if generation:
                                page_query+=' AND chain_generation=?';page_args.append(generation[0])
                        page_query+=' AND page_number<=? ORDER BY page_number';page_args.append(page_count)
                        page_sequence=[row[0] for row in conn.execute(page_query,page_args)]
                    if last_page is None and page_sequence:
                        last_page={'page_number':page_sequence[-1]}
                    next_page=target.get('next_page_number')
                    if isinstance(next_page,bool) or not isinstance(next_page,int) or next_page<1:
                        next_page=None
                    if next_page is None and isinstance(page_count,int) and not isinstance(page_count,bool):
                        next_page=page_count+1
                    expected=details.get('expected_action',target.get('expected_action'))
                    if expected not in ('continue_saved_cursor','finish_from_committed_pages_locally'):
                        expected='unknown'
                    digest=details.get('evidence_digest')
                    if not re.fullmatch(r'[0-9a-f]{64}',str(digest or '')):
                        digest=None
                    cursor_hash=target.get('cursor_hash')
                    if not re.fullmatch(r'[0-9a-f]{64}',str(cursor_hash or '')):
                        cursor_hash=None
                    old_state=details.get('task_state',target.get('state'))
                    allowed_states={'pending','running','partial','complete_reported','empty_reported','failed',
                                    'paused_access','paused_manual','paused_budget','partitioned','superseded',
                                    'incomplete','exhausted_unverified','window_deferred'}
                    if old_state not in allowed_states:
                        old_state='unknown'
                    cursor_present=target.get('cursor_present')
                    if not isinstance(cursor_present,bool):
                        cursor_present=None
                    yield dict(event_id=event['event_id'],run_id=event['run_id'],task_id=task_id,
                        kind=event['kind'],recovery_at=event['created_at'],
                        old_state=old_state,new_state='partial',
                        verification_basis='declared_time_review' if event['kind']=='legacy_declared_time_review_approved' else 'same_run_preflight',
                        evidence_digest=digest,page_count=page_count,
                        last_page_number=last_page['page_number'] if last_page else None,
                        page_sequence=json.dumps(page_sequence,separators=(',',':')),
                        next_page_number=next_page,cursor_present=cursor_present,cursor_hash=cursor_hash,
                        expected_action=expected,replayed=False)
            write('recovery_audit',['event_id','run_id','task_id','kind','recovery_at','old_state','new_state',
                  'verification_basis','evidence_digest','page_count','page_sequence','last_page_number','next_page_number',
                  'cursor_present','cursor_hash','expected_action','replayed'],recovery_rows())
        else:
            write('recovery_audit',['event_id','run_id','task_id','kind','recovery_at','old_state','new_state',
                  'verification_basis','evidence_digest','page_count','page_sequence','cursor_present','cursor_hash','expected_action',
                  'replayed','status'],iter([dict(status='unavailable_legacy_schema')]))
        for table,base in [('page_audit','page_audit'),('errors','errors'),('runs','run_summary'),('request_metrics','request_metrics')]:
            if table not in tables:
                write(base,['run_id','status'],iter([dict(run_id=run_id,status='unavailable_legacy_schema')]))
                continue
            fields=[r[1] for r in conn.execute('PRAGMA table_info('+table+')')]
            if table=='errors':
                has_details='error_details' in tables
                if has_details:
                    fields.append('diagnostic_json')
                sql='SELECT a.*'+(',d.diagnostic_json' if has_details else '')+' FROM errors a'+(' LEFT JOIN error_details d USING(error_id)' if has_details else '')+' WHERE a.task_id IN (SELECT task_id FROM selected_tasks) OR (a.task_id IS NULL AND a.run_id IN (SELECT DISTINCT run_id FROM selected_tasks))'
                if run_id is not None:
                    sql+=' OR (a.task_id IS NULL AND a.run_id='+str(int(run_id))+')'
                elif keywords is None and low is None and high is None:
                    sql+=' OR a.task_id IS NULL'
            elif table=='page_audit':
                sql='SELECT a.* FROM page_audit a JOIN selected_tasks t ON t.task_id=a.task_id'
            else:
                sql='SELECT a.* FROM '+table+' a WHERE a.run_id IN (SELECT DISTINCT run_id FROM selected_tasks)'
                if run_id is not None:
                    sql+=' OR a.run_id='+str(int(run_id))
                elif keywords is None and low is None and high is None:
                    sql='SELECT a.* FROM '+table+' a'
            write(base,fields,rows(sql))
        summary_sql="""SELECT k.keyword_id,k.q,COUNT(l.post_uri) unique_posts,COALESCE(SUM(l.source_count),0) sources,
            COUNT(DISTINCT p.author_did) authors,
            COALESCE(SUM(CASE WHEN (SELECT COUNT(*) FROM selected_links other WHERE other.post_uri=l.post_uri)>1 THEN 1 ELSE 0 END),0) overlap_posts,
            (SELECT COALESCE(SUM(a.returned_count),0) FROM page_audit a JOIN selected_tasks t USING(task_id) WHERE t.keyword_id=k.keyword_id) returned_with_duplicates,
            (SELECT COALESCE(SUM(a.global_new),0) FROM page_audit a JOIN selected_tasks t USING(task_id) WHERE t.keyword_id=k.keyword_id) global_new_received,
            (SELECT COUNT(*) FROM selected_tasks t WHERE t.keyword_id=k.keyword_id AND t.state IN ('complete_reported','empty_reported')) reported_finished_windows
            FROM (SELECT DISTINCT keyword_id FROM selected_tasks) s JOIN keywords k USING(keyword_id)
            LEFT JOIN selected_links l USING(keyword_id) LEFT JOIN selected_posts p USING(post_uri)
            GROUP BY k.keyword_id,k.q ORDER BY k.keyword_id"""
        write('keyword_summary',['keyword_id','q','unique_posts','sources','authors','overlap_posts','returned_with_duplicates','global_new_received','reported_finished_windows'],rows(summary_sql))
        write('daily_keyword_counts',['keyword_id','q','local_date','unique_posts'],rows("SELECT l.keyword_id,l.q,SUBSTR(COALESCE(json_extract(b.data_json,'$.created_at_local'),p.created_at_utc,'unknown'),1,10) local_date,COUNT(*) unique_posts FROM selected_links l JOIN selected_posts p USING(post_uri) JOIN posts b USING(post_uri) GROUP BY l.keyword_id,l.q,local_date ORDER BY local_date,l.keyword_id"))
        write('field_coverage',['field','non_null','rows','fraction'],(dict(field=key,non_null=value,rows=count,fraction=value/count if count else None) for key,value in field_counts.items()))
        write('time_quality',['time_quality','unique_posts'],(dict(time_quality=k,unique_posts=v) for k,v in sorted(quality_counts.items())))
        write('daily_counts',['local_date','unique_posts','coverage_note'],(dict(local_date=k,unique_posts=v,coverage_note='实际返回；缺失区间不补零，见daily_coverage') for k,v in sorted(daily.items())))
        # Derive clipped leaf duration from plans; old projects without a day plan
        # remain explicitly unknown rather than inventing covered zeroes.
        day_fields=['run_id','keyword_id','research_phase','local_date','since','until','planned_seconds','verified_seconds','plan_contiguous','status']
        def day_rows():
            if 'daily_plans' not in tables:
                yield dict(run_id=run_id,status='coverage_unknown_legacy_schema');return
            found_day=False
            for day in conn.execute('SELECT d.* FROM daily_plans d WHERE EXISTS(SELECT 1 FROM selected_tasks t WHERE t.run_id=d.run_id AND t.keyword_id=d.keyword_id AND export_intersects(d.since,d.until)) ORDER BY d.run_id,d.local_date,d.keyword_id'):
                found_day=True
                ds,de=parse_time(day['since']),parse_time(day['until'])
                ds=max(ds,low) if low else ds;de=min(de,high) if high else de
                if ds>=de:
                    continue
                config={}
                if 'run_control' in tables:
                    control=conn.execute('SELECT config_json FROM run_control WHERE run_id=?',(day['run_id'],)).fetchone()
                    config=json.loads(control[0]) if control else {}
                ceiling=config.get('validated_max_hits') or config.get('candidate_max_hits',9999)
                saturation=config.get('reported_saturation_threshold',10000)
                leaves=list(conn.execute('SELECT t.* FROM selected_tasks t JOIN task_plans p USING(task_id) WHERE t.run_id=? AND t.keyword_id=? AND p.local_date=? AND NOT EXISTS(SELECT 1 FROM task_plans child WHERE child.parent_task_id=t.task_id) ORDER BY t.since',(day['run_id'],day['keyword_id'],day['local_date'])))
                edges=[];verified=0
                for leaf in leaves:
                    ls,le=max(ds,parse_time(leaf['since'])),min(de,parse_time(leaf['until']))
                    if ls>=le:
                        continue
                    edges.append((ls,le))
                    if (leaf['hits_first'] is not None and leaf['hits_first']<=ceiling and
                            leaf['hits_first']<saturation and strict_report_verified(leaf['task_id'])):
                        verified+=(le-ls).total_seconds()
                contiguous=bool(edges) and edges[0][0]==ds and edges[-1][1]==de and all(a[1]==b[0] for a,b in zip(edges,edges[1:]))
                duration=(de-ds).total_seconds()
                phase=None
                if 'run_control' in tables:
                    from .planner import research_phase
                    control=conn.execute('SELECT config_json FROM run_control WHERE run_id=?',(day['run_id'],)).fetchone()
                    if control:
                        phase=research_phase(json.loads(control[0]),day['local_date'])
                yield dict(run_id=day['run_id'],keyword_id=day['keyword_id'],research_phase=phase,local_date=day['local_date'],since=ds.isoformat(),until=de.isoformat(),planned_seconds=duration,verified_seconds=verified,plan_contiguous=contiguous,status='reported_verified' if contiguous and verified==duration else 'coverage_unknown')
            if not found_day:
                yield dict(run_id=run_id,status='coverage_unknown_no_day_plan')
        write('daily_coverage',day_fields,day_rows())
        write('post_hits',['post_uri','task_id','run_id','page_id','keyword_id'],rows('SELECT h.* FROM selected_sources h JOIN selected_posts p USING(post_uri) ORDER BY h.post_uri,h.task_id'))
        if long_stream:
            long_stream.close();long_stream=None
            checksum('long_values.jsonl',long_count,['id','dataset','row','column','value'])
        selected_run_ids=[row[0] for row in conn.execute('SELECT DISTINCT run_id FROM source_tasks ORDER BY run_id')]
        metric_columns=table_columns('request_metrics')
        def total_metric(column,available_since):
            if column not in metric_columns or not selected_run_ids or schema < available_since:
                return None
            placeholders=','.join('?' for _ in selected_run_ids)
            values=conn.execute('SELECT run_id,'+column+' FROM request_metrics WHERE run_id IN ('+placeholders+')',selected_run_ids).fetchall()
            by_run={row['run_id']:row[column] for row in values}
            if any(run not in by_run or by_run[run] is None for run in selected_run_ids):
                return None
            return sum(by_run[run] for run in selected_run_ids)
        counter_sources={
            'logical_search_attempts':('logical_search_calls',6,'v6每个已登记搜索尝试；包含重试尝试。'),
            'probe_attempts':('probe_search_calls',6,'v6探测搜索尝试。'),
            'pagination_attempts':('pagination_search_calls',6,'v6后续页搜索尝试。'),
            'actual_http_attempts':('http_calls',3,'NetworkGate观测到的HTTP请求发送；含认证/刷新及传输重试。'),
            'http_non_success':('failed_calls',3,'收到HTTP错误状态的响应数；不含无响应传输失败。'),
            'response_decode_failures':('response_decode_failures',6,'响应解码失败；旧版不可回填。'),
            'sdk_validation_failures':('sdk_validation_failures',6,'SDK模型校验失败；旧版不可回填。'),
            'application_parse_failures':('application_parse_failures',6,'应用层响应解析失败；NULL保持未知。'),
            'quarantined_records':('quarantined_records',6,'隔离记录数。'),
            'committed_pages':('committed_pages',6,'成功原子提交的页面数。'),
            'replayed_requests':('replayed_requests',6,'因重放而重复发送的请求数；NULL保持未知。'),
            'login_attempts':('login_calls',3,'观测到的登录HTTP请求数。'),
            'refresh_attempts':('refresh_calls',3,'观测到的会话刷新HTTP请求数。'),
            'rate_limit_events':('rate_limit_events',6,'429/临时等待事件数。'),
            'retry_attempts':('retry_attempts',6,'已记录的有限重试数。'),
            'waiting_seconds':('waiting_seconds',6,'等待秒数；NULL保持未知。'),
        }
        counters={name:{'value':total_metric(column,available_since),'source_column':column,
                        'available_since_schema':available_since,'meaning':meaning}
                  for name,(column,available_since,meaning) in counter_sources.items()}
        counters['transport_failures']={'value':None,'source_column':None,'available_since_schema':None,
                                        'meaning':'没有独立可靠计数；不从错误总数推算。'}
        legacy_unknown={name:None for name,(column,available_since,_) in counter_sources.items()
                        if available_since==6 and schema<6}
        partial=False
        for task in conn.execute('SELECT task_id,state FROM selected_tasks'):
            if task['state'] in ('partitioned','superseded'):
                continue
            if not strict_report_verified(task['task_id']):
                partial=True
                break
        manifest=dict(kind='research_export',snapshot_at_utc=snapshot_at,schema_version=schema,
                      filters=dict(run_id=run_id,keywords=keywords,start=start,end=end,valid_only=valid_only,text_only=text_only),
                      files=files,keyword_file_map=keyword_map,partial=partial,
                      null='空字段为NULL；0保持0；CSV空字符串与NULL需结合JSON/质量判断',time='声明时间，半开区间[start,end)；内容为最新观测，来源/有效性按所选run',
                      validity_source='post_run_quality' if 'post_run_quality' in tables else 'legacy_latest_post_quality',
                      audit_scope='与日期过滤相交的任务保留原始窗口；daily_coverage按过滤边界裁剪；请求计数为所选run整体计数',
                      formula_protection='CSV危险前缀可逆添加一个单引号；XLSX所有文本强制字符串' if excel_safe else 'CSV原文无公式防护；XLSX文本仍强制字符串',
                      long_values='XLSX超长或XML不可表示字符的单元格用编号引用完整long_values.jsonl；CSV保留完整正文',
                      coverage_warning='正常分页不是平台全量保证；主题相关性默认未审核；缺失窗口不补零',
                      export_schema_version=6,
                      new_audit_files_since_v6=['window_quality','recovery_audit','request_attempts','access_waits','quarantine_summary'],
                      cursor_redaction=dict(raw_cursor_exported=False,legacy_column='slice_coverage.cursor',
                          redacted_value='[REDACTED]',presence_column='cursor_present',hash_column='cursor_hash',hash_algorithm='SHA-256'),
                      request_counters=counters,legacy_unknown_counts=legacy_unknown,
                      counter_scope='所选来源运行的整次运行计数；不按关键词或日期拆分；NULL表示历史或埋点无法核验，不表示0。',
                      prior_exports='本次仅创建新的独立输出目录，不覆写或删除此前导出；分享前检查历史副本。')
        for filename in ('export_manifest.json','manifest.json'):
            (temporary/filename).write_text(json.dumps(manifest,ensure_ascii=False,indent=2),encoding='utf-8')
        conn.rollback()
        if output_dir.exists():
            raise FileExistsError('导出目录已存在')
        check_cancel()
        os.rename(temporary,output_dir)
        return manifest
    except BaseException as exc:
        if long_stream:
            long_stream.close()
        shutil.rmtree(temporary,ignore_errors=True)
        if isinstance(exc, sqlite3.OperationalError):
            check_cancel()
        raise
    finally:
        if conn:
            conn.close()
