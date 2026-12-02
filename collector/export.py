"""Streaming CSV/XLSX research exports from a single consistent SQLite snapshot."""
import csv
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import sqlite3
import tempfile

from .parser import parse_time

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


def export_project(db_path, output_dir, formats=('csv',), run_id=None, keywords=None,
                   start=None, end=None, valid_only=True, text_only=False, excel_safe=True):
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
        conn.execute('BEGIN')
        conn.execute('SELECT COUNT(*) FROM posts').fetchone()
        snapshot_at=datetime.now(timezone.utc).isoformat()
        tables={r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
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
        qjoin=' JOIN post_run_quality q ON q.post_uri=h.post_uri AND q.run_id=h.run_id' if 'post_run_quality' in tables else ''
        conn.execute('CREATE TEMP TABLE selected_quality AS SELECT h.post_uri,MAX(%s) valid,MAX(%s) text_valid FROM selected_sources h JOIN posts p USING(post_uri)%s GROUP BY h.post_uri'%(quality.split(',')[0],quality.split(',')[1],qjoin))
        valid_filter=' AND q.valid=1' if valid_only else ''
        if text_only:
            valid_filter+=' AND q.text_valid=1'
        conn.execute('CREATE TEMP TABLE selected_posts AS SELECT p.*,q.valid selected_valid,q.text_valid selected_text_valid FROM posts p JOIN selected_quality q USING(post_uri) WHERE export_in_range(p.created_at_utc)'+valid_filter)
        conn.execute('CREATE UNIQUE INDEX temp.selected_post_uri ON selected_posts(post_uri)')
        conn.execute('INSERT INTO selected_tasks SELECT t.* FROM source_tasks t WHERE NOT EXISTS(SELECT 1 FROM selected_tasks s WHERE s.task_id=t.task_id) AND EXISTS(SELECT 1 FROM selected_sources h JOIN selected_posts p USING(post_uri) WHERE h.task_id=t.task_id)')
        conn.execute('CREATE TEMP TABLE selected_links AS SELECT h.post_uri,h.keyword_id,k.q,MIN(h.run_id) first_run,MAX(h.run_id) last_run,COUNT(*) source_count FROM selected_sources h JOIN selected_posts p USING(post_uri) JOIN keywords k USING(keyword_id) GROUP BY h.post_uri,h.keyword_id')
        conn.execute('CREATE INDEX temp.selected_links_uri ON selected_links(post_uri,keyword_id)')
        def rows(sql,args=()):
            return (dict(row) for row in conn.execute(sql,args))
        def posts(keyword_id=None):
            sql='SELECT p.* FROM selected_posts p'
            args=()
            if keyword_id is not None:
                sql+=' JOIN selected_links l USING(post_uri) WHERE l.keyword_id=?';args=(keyword_id,)
            for row in conn.execute(sql+' ORDER BY p.post_uri',args):
                data=json.loads(row['data_json'])
                links=list(conn.execute('SELECT * FROM selected_links WHERE post_uri=? ORDER BY keyword_id',(row['post_uri'],)))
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
        write('posts',POST_FIELDS,posts())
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
        write('slice_coverage',task_fields+extras,rows(task_sql))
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
        write('daily_keyword_counts',['keyword_id','q','local_date','unique_posts'],rows("SELECT l.keyword_id,l.q,SUBSTR(COALESCE(json_extract(p.data_json,'$.created_at_local'),p.created_at_utc,'unknown'),1,10) local_date,COUNT(*) unique_posts FROM selected_links l JOIN selected_posts p USING(post_uri) GROUP BY l.keyword_id,l.q,local_date ORDER BY local_date,l.keyword_id"))
        field_counts={field:0 for field in POST_FIELDS};quality_counts={};daily={}
        count=0
        for data in posts():
            count+=1
            for field in POST_FIELDS:
                if data.get(field) is not None:
                    field_counts[field]+=1
            quality=data.get('time_quality') or 'unknown';quality_counts[quality]=quality_counts.get(quality,0)+1
            date=(data.get('created_at_local') or data.get('created_at_utc') or 'unknown')[:10]
            daily[date]=daily.get(date,0)+1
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
                    if leaf['state'] in ('complete_reported','empty_reported') and leaf['hits_first'] is not None and leaf['hits_first']<=ceiling and leaf['hits_first']<saturation:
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
        manifest=dict(kind='research_export',snapshot_at_utc=snapshot_at,schema_version=schema,
                      filters=dict(run_id=run_id,keywords=keywords,start=start,end=end,valid_only=valid_only,text_only=text_only),
                      files=files,keyword_file_map=keyword_map,partial=bool(conn.execute("SELECT 1 FROM selected_tasks WHERE state NOT IN ('complete_reported','empty_reported','superseded','partitioned') LIMIT 1").fetchone()),
                      null='空字段为NULL；0保持0；CSV空字符串与NULL需结合JSON/质量判断',time='声明时间，半开区间[start,end)；内容为最新观测，来源/有效性按所选run',
                      validity_source='post_run_quality' if 'post_run_quality' in tables else 'legacy_latest_post_quality',
                      audit_scope='与日期过滤相交的任务保留原始窗口；daily_coverage按过滤边界裁剪；请求计数为所选run整体计数',
                      formula_protection='CSV危险前缀可逆添加一个单引号；XLSX所有文本强制字符串' if excel_safe else 'CSV原文无公式防护；XLSX文本仍强制字符串',
                      long_values='XLSX超长或XML不可表示字符的单元格用编号引用完整long_values.jsonl；CSV保留完整正文',
                      coverage_warning='正常分页不是平台全量保证；主题相关性默认未审核；缺失窗口不补零')
        for filename in ('export_manifest.json','manifest.json'):
            (temporary/filename).write_text(json.dumps(manifest,ensure_ascii=False,indent=2),encoding='utf-8')
        conn.rollback()
        if output_dir.exists():
            raise FileExistsError('导出目录已存在')
        os.rename(temporary,output_dir)
        return manifest
    except BaseException:
        if long_stream:
            long_stream.close()
        shutil.rmtree(temporary,ignore_errors=True)
        raise
    finally:
        if conn:
            conn.close()
