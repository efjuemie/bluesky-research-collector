"""Offline schema-current CSV/XLSX production export and read-back benchmark."""
import argparse
import csv
import json
from pathlib import Path
import resource
import socket
import subprocess
import sys
import tempfile
import time

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT))


def forbidden(*args,**kwargs):
    raise AssertionError('Synthetic benchmark must not connect to network')


def measure(size, example_dir=None):
    socket.socket.connect=forbidden;socket.socket.connect_ex=forbidden
    from benchmark import view
    from collector.parser import normalize_post
    from collector.storage import Store
    from collector.export import export_project
    from openpyxl import load_workbook
    start,end='2026-11-04T04:00:00Z','2026-11-04T05:00:00Z'
    with tempfile.TemporaryDirectory(prefix='bluesky-phase-b-synthetic-') as temporary:
        db=Path(temporary)/'synthetic.sqlite'
        began=time.perf_counter()
        with Store(db) as store:
            run=store.create_run(dict(mode='synthetic',study_start=start,study_end=end))
            tasks=[store.add_task(run,'primary','合成primary',start,end),store.add_task(run,'secondary','合成secondary',start,end)]
            for task,indices in zip(tasks,(range(size),range(0,size,10))):
                page=[]
                for i in indices:
                    item=view(i)
                    if i==0:
                        item['record']['text']='=SUM(1,2)\n合成😀 "quote"'
                    page.append(normalize_post(item,start,end))
                    if len(page)==100:
                        store.record_page(task,page,'next',size,'synthetic');page=[]
                if page:
                    store.record_page(task,page,None,size,'tail')
                store.set_state(task,'complete_reported')
            ingest=time.perf_counter()-began
            associations=size+(size+9)//10
            assert store.valid_count(run)==size
            assert store.conn.execute('SELECT COUNT(*) FROM post_hits').fetchone()[0]==associations
            assert store.conn.execute('PRAGMA integrity_check').fetchone()[0]=='ok'
            assert not store.conn.execute('PRAGMA foreign_key_check').fetchall()
            schema=store.conn.execute('PRAGMA user_version').fetchone()[0]
            pages=store.conn.execute('SELECT COUNT(*) FROM page_audit').fetchone()[0]
            store.conn.execute('PRAGMA wal_checkpoint(TRUNCATE)')
            db_size=db.stat().st_size
        output=Path(example_dir) if example_dir else Path(temporary)/'export'
        began=time.perf_counter()
        manifest=export_project(db,output,formats=('csv','xlsx'),run_id=run)
        exported=time.perf_counter()-began
        began=time.perf_counter()
        csv_count=xlsx_count=0
        with (output/'posts.csv').open(encoding='utf-8-sig',newline='') as stream:
            last=''
            for row in csv.DictReader(stream):
                assert row['post_uri']>last
                assert json.loads(row['keyword_ids_json'])==(['primary','secondary'] if int(row['post_uri'].rsplit('synthetic',1)[1])%10==0 else ['primary'])
                last=row['post_uri'];csv_count+=1
        book=load_workbook(output/'posts.xlsx',read_only=True,data_only=False)
        for sheet in book:
            rows=iter(sheet.iter_rows());fields=[cell.value for cell in next(rows)]
            for row in rows:
                assert row[fields.index('post_uri')].data_type=='s'
                assert row[fields.index('text')].data_type=='s'
                assert row[fields.index('created_at_raw')].value.endswith('.967Z')
                xlsx_count+=1
        book.close()
        for suffix in ('csv','xlsx'):
            assert manifest['files']['post_keywords.'+suffix]['rows']==associations
            assert manifest['files']['posts.'+suffix]['rows']==size
        for relative,entry in manifest['files'].items():
            if relative.startswith('by_keyword/'):
                if relative.endswith('.csv'):
                    with (output/relative).open(encoding='utf-8-sig',newline='') as stream:
                        actual=sum(1 for row in csv.DictReader(stream))
                else:
                    book=load_workbook(output/relative,read_only=True)
                    actual=0
                    for sheet in book:
                        actual+=sum(1 for _ in sheet.values)-1
                    book.close()
                assert actual==entry['rows']
        for suffix in ('csv','xlsx'):
            if suffix=='csv':
                stream=(output/'post_keywords.csv').open(encoding='utf-8-sig',newline='')
                association_rows=csv.DictReader(stream)
                book=None
            else:
                book=load_workbook(output/'post_keywords.xlsx',read_only=True)
                def workbook_rows():
                    for sheet in book:
                        iterator=iter(sheet.values)
                        fields=next(iterator)
                        for values in iterator:
                            yield dict(zip(fields,values))
                association_rows=workbook_rows()
                stream=None
            actual=0;last=None
            for row in association_rows:
                key=(row['post_uri'],row['keyword_id'])
                assert last is None or key>last
                index=int(row['post_uri'].rsplit('synthetic',1)[1])
                assert row['keyword_id']=='primary' or row['keyword_id']=='secondary' and index%10==0
                last=key;actual+=1
            if stream: stream.close()
            if book: book.close()
            assert actual==associations
        assert csv_count==xlsx_count==size
        verified=time.perf_counter()-began
        return dict(kind='synthetic_no_platform_requests',schema=schema,unique_posts=size,associations=associations,pages=pages,
                    ingest_seconds=round(ingest,3),export_csv_xlsx_seconds=round(exported,3),readback_seconds=round(verified,3),
                    peak_rss_mib=round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss/1024/1024,2),db_mib=round(db_size/1024/1024,2),
                    total_export_mib=round(sum(p.stat().st_size for p in output.rglob('*') if p.is_file())/1024/1024,2),
                    csv_readback=csv_count,xlsx_readback=xlsx_count,passed=True)


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument('--sizes',nargs='+',type=int,default=[200,1000,50000])
    parser.add_argument('--worker',type=int)
    parser.add_argument('--examples',type=Path,help='持久化小规模合成样例到新目录')
    parser.add_argument('--report',type=Path)
    args=parser.parse_args()
    if args.worker is not None:
        print(json.dumps(measure(args.worker,args.examples),ensure_ascii=False));return
    results=[]
    for size in args.sizes:
        command=[sys.executable,__file__,'--worker',str(size)]
        if args.examples and len(args.sizes)==1:
            command+=['--examples',str(args.examples)]
        process=subprocess.run(command,check=True,capture_output=True,text=True)
        result=json.loads(process.stdout)
        results.append(result)
        print(json.dumps(result,ensure_ascii=False),flush=True)
    if args.report:
        args.report.write_text(json.dumps(results,ensure_ascii=False,indent=2),encoding='utf-8')


if __name__=='__main__':
    main()
