import csv
import json
from pathlib import Path

from openpyxl import load_workbook
import pytest

from collector.export import export_project
from collector.parser import normalize_post
from collector.storage import Store

START='2026-11-04T04:00:00Z';END='2026-11-04T05:00:00Z'


def record(index,text='=SUM(1,2)\n中文😀',created='2026-11-04T04:59:00.1Z'):
    view={'uri':'at://did:plc:fixture/app.bsky.feed.post/p'+str(index),'cid':'fixture',
          'record':{'text':text,'createdAt':created,'embed':{'$type':'app.bsky.embed.images','images':[{'alt':'替代文本🙂'}]},
                    'reply':{'parent':{'uri':'at://did:plc:parent/app.bsky.feed.post/p','cid':'parent-cid'},'root':{'uri':'at://did:plc:root/app.bsky.feed.post/r','cid':'root-cid'}}},
          'author':{'did':'did:plc:fixture','handle':'fixture.test'},'likeCount':0}
    return normalize_post(view,START,END)


@pytest.fixture
def db(tmp_path):
    with Store(tmp_path/'sample.sqlite') as store:
        run=store.create_run({'study_start':START,'study_end':END})
        task=store.add_task(run,'kw1','../危险 =query',START,END)
        store.record_page(task,[record(1),record(2,'second')],None,2,'fp')
        store.set_state(task,'complete_reported')
        yield store,run


def csv_rows(path):
    with path.open(encoding='utf-8-sig',newline='') as stream:
        return list(csv.DictReader(stream))


def test_csv_xlsx_match_and_no_formulas(db,tmp_path):
    store,run=db
    out=tmp_path/'both'
    manifest=export_project(store.path,out,('csv','xlsx'),run_id=run)
    rows=csv_rows(out/'posts.csv')
    assert len(rows)==2 and rows[0]['text'].startswith("'=SUM")
    assert rows[0]['reply_parent_cid']=='parent-cid'
    assert json.loads(rows[0]['alt_texts_json'])==['替代文本🙂']
    assert rows[0]['topic_review_status']=='unreviewed'
    assert rows[0]['like_count']=='0' and rows[0]['reply_count']==''
    book=load_workbook(out/'posts.xlsx',read_only=True,data_only=False)
    sheet=book.active
    values=list(sheet.iter_rows())
    fields=[cell.value for cell in values[0]]
    cell=values[1][fields.index('text')]
    assert cell.value.startswith('=SUM') and cell.data_type=='s'
    assert values[1][fields.index('created_at_raw')].value.endswith('.1Z')
    book.close()
    assert manifest['files']['posts.xlsx']['rows']==2
    assert (out/'posts.csv').read_bytes().startswith(b'\xef\xbb\xbf')
    for audit in ('daily_coverage','slice_coverage','keyword_summary','page_audit','run_summary','field_coverage','time_quality','errors','request_metrics','post_hits'):
        assert (out/(audit+'.csv')).exists() and (out/(audit+'.xlsx')).exists()


def test_run_quality_overrides_latest_post_quality(db,tmp_path):
    store,first=db
    second=store.create_run({'study_start':'2026-10-01T00:00:00Z','study_end':'2026-10-02T00:00:00Z'})
    task=store.add_task(second,'kw2','second',START,END)
    changed=record(1);changed['valid']=0;changed['text_valid']=0
    store.record_page(task,[changed],None,1,'second')
    out=tmp_path/'first'
    export_project(store.path,out,run_id=first)
    assert len(csv_rows(out/'posts.csv'))==2
    assert csv_rows(out/'posts.csv')[0]['valid']=='1'
    out2=tmp_path/'second'
    export_project(store.path,out2,run_id=second)
    assert csv_rows(out2/'posts.csv')==[]


def test_keyword_and_date_filters_keep_cross_query_source(db,tmp_path):
    store,run=db
    other=store.add_task(run,'kw2','other query','2026-11-04T03:00:00Z',START)
    store.record_page(other,[record(1)],None,1,'other')
    out=tmp_path/'filtered'
    export_project(store.path,out,keywords=['kw2'],start=START,end=END)
    rows=csv_rows(out/'posts.csv')
    assert len(rows)==1 and json.loads(rows[0]['keyword_ids_json'])==['kw2']
    assert csv_rows(out/'post_keywords.csv')[0]['keyword_id']=='kw2'
    assert csv_rows(out/'slice_coverage.csv')[0]['task_id']==str(other)
    assert len(list((out/'by_keyword').glob('*.csv')))==1


def test_long_text_and_illegal_xml_have_lossless_sidecar(db,tmp_path):
    store,run=db
    task=store.add_task(run,'long','long',START,END)
    long='🙂'*17000+'tail'
    illegal='before\x01after'
    store.record_page(task,[record(3,long),record(4,illegal)],None,2,'long')
    out=tmp_path/'long'
    export_project(store.path,out,('csv','xlsx'))
    assert long in [row['text'] for row in csv_rows(out/'posts.csv')]
    sidecars=[json.loads(line) for line in (out/'long_values.jsonl').read_text().splitlines()]
    assert long in [row['value'] for row in sidecars] and illegal in [row['value'] for row in sidecars]
    book=load_workbook(out/'posts.xlsx',read_only=True)
    values=list(book.active.values);fields=values[0]
    assert all(str(row[fields.index('text')]).startswith('完整值见') for row in values[3:])
    book.close()


def test_excel_sheet_split_includes_header(db,tmp_path,monkeypatch):
    import collector.export as module
    monkeypatch.setattr(module,'XLSX_MAX_ROWS',2)
    store,_=db
    out=tmp_path/'split'
    manifest=export_project(store.path,out,('xlsx',))
    book=load_workbook(out/'posts.xlsx',read_only=True)
    assert len(book.worksheets)==2
    assert [len(list(sheet.values)) for sheet in book.worksheets]==[2,2]
    assert sum(manifest['files']['posts.xlsx']['sheets'].values())==2
    book.close()


def test_empty_filtered_export_has_header_no_fake_row(db,tmp_path):
    store,_=db
    out=tmp_path/'empty'
    manifest=export_project(store.path,out,('csv','xlsx'),keywords=[])
    assert manifest['files']['posts.xlsx']['rows']==0
    book=load_workbook(out/'posts.xlsx',read_only=True)
    assert len(list(book.active.values))==1
    book.close()


def test_old_schema_export_is_readonly_compatible(db,tmp_path):
    store,_=db
    store.conn.execute('DROP TABLE post_run_quality');store.conn.commit()
    before=store.conn.execute('PRAGMA user_version').fetchone()[0]
    out=tmp_path/'legacy'
    manifest=export_project(store.path,out)
    assert manifest['validity_source']=='legacy_latest_post_quality'
    assert len(csv_rows(out/'posts.csv'))==2
    assert store.conn.execute('PRAGMA user_version').fetchone()[0]==before


def test_snapshot_does_not_include_page_committed_mid_export(db,tmp_path,monkeypatch):
    import collector.export as module
    store,run=db
    task=store.add_task(run,'new','new',START,END)
    original=module.safe_cell
    done=[]
    def mutate(value):
        if not done:
            done.append(True)
            store.record_page(task,[record(3)],None,1,'later')
        return original(value)
    monkeypatch.setattr(module,'safe_cell',mutate)
    out=tmp_path/'snapshot'
    export_project(store.path,out)
    assert len(csv_rows(out/'posts.csv'))==2 and store.valid_count()==3


def test_invalid_filter_and_existing_directory_leave_no_partial(db,tmp_path):
    store,_=db
    with pytest.raises(ValueError):
        export_project(store.path,tmp_path/'bad',keywords=['missing'])
    assert not (tmp_path/'bad').exists() and not list(tmp_path.glob('.export-*'))
    exists=tmp_path/'exists';exists.mkdir()
    with pytest.raises(FileExistsError):
        export_project(store.path,exists)


def test_partitioned_parent_complete_children_not_partial(db,tmp_path):
    store,run=db
    parent=store.add_task(run,'parent','parent',START,END)
    child=store.add_task(run,'child','child',START,END)
    store.set_state(parent,'partitioned')
    store.record_page(child,[record(5)],None,1,'child')
    store.set_state(child,'complete_reported')
    complete=export_project(store.path,tmp_path/'complete',run_id=run)
    assert complete['partial'] is False
    store.set_state(child,'pending')
    incomplete=export_project(store.path,tmp_path/'incomplete',run_id=run)
    # A lagging task state does not invalidate a complete, matching page chain.
    assert incomplete['partial'] is False


def test_run_level_auth_error_without_task_is_exported(db,tmp_path):
    store,run=db
    with store.conn:
        store.conn.execute('INSERT INTO errors(run_id,task_id,kind,created_at) VALUES(?,NULL,?,?)',(run,'authentication_401',START))
    export_project(store.path,tmp_path/'errors',run_id=run)
    errors=csv_rows(tmp_path/'errors'/'errors.csv')
    assert len(errors)==1 and errors[0]['kind']=='authentication_401' and errors[0]['task_id']==''


def test_xlsx_only_mapping_refers_to_actual_keyword_files(db,tmp_path):
    store,run=db
    out=tmp_path/'mapping'
    manifest=export_project(store.path,out,('xlsx',),run_id=run)
    assert manifest['keyword_file_map']
    assert all(name.endswith('.xlsx') and (out/'by_keyword'/name).exists() for name in manifest['keyword_file_map'])


def test_cancelled_export_cleans_output_and_openpyxl_xml(db,tmp_path,monkeypatch):
    import collector.export as module
    from openpyxl.worksheet._writer import ALL_TEMP_FILES
    store,_=db
    before=set(ALL_TEMP_FILES)
    original=module.safe_cell
    visits=[]
    def interrupt(value):
        if isinstance(value,str) and value.endswith('/p2'):
            raise KeyboardInterrupt()
        return original(value)
    monkeypatch.setattr(module,'safe_cell',interrupt)
    with pytest.raises(KeyboardInterrupt):
        export_project(store.path,tmp_path/'cancelled',('csv','xlsx'))
    assert not (tmp_path/'cancelled').exists() and not list(tmp_path.glob('.export-*'))
    assert set(ALL_TEMP_FILES)==before


def test_export_safe_error_details_when_present(db,tmp_path):
    store,run=db
    with store.conn:
        error=store.conn.execute('INSERT INTO errors(run_id,task_id,kind,created_at) VALUES(?,NULL,?,?)',(run,'authentication_401',START)).lastrowid
        store.conn.execute('INSERT INTO error_details(error_id,diagnostic_json) VALUES(?,?)',(error,json.dumps({'stage':'auth_refresh','safe_error_kind':'authentication_401'})))
    out=tmp_path/'details'
    export_project(store.path,out,run_id=run)
    assert json.loads(csv_rows(out/'errors.csv')[0]['diagnostic_json'])['stage']=='auth_refresh'


def test_text_filter_and_exclusive_declaration_end(db,tmp_path):
    store,run=db
    task=store.add_task(run,'media','media',START,END)
    store.record_page(task,[record(3,''),record(4,'at upper bound',END)],None,2,'media')
    out=tmp_path/'text-only'
    export_project(store.path,out,run_id=run,text_only=True)
    assert len(csv_rows(out/'posts.csv'))==2
    out=tmp_path/'bounded'
    export_project(store.path,out,valid_only=False,start=START,end='2026-11-04T04:59:00.1Z')
    assert csv_rows(out/'posts.csv')==[]


def test_daily_coverage_clips_elapsed_dst_day(tmp_path):
    from collector.scheduler import initialize_run
    with Store(tmp_path/'day.sqlite') as store:
        run=initialize_run(store,{'start_date':'2026-11-01','end_date':'2026-11-01','timezone':'America/New_York','keywords':['fixture']})
        task=store.conn.execute('SELECT root_task_id FROM daily_plans WHERE run_id=?',(run,)).fetchone()[0]
        store.record_page(task,[],None,0,'empty-page',raw_posts=[],warnings=[])
        store.set_state(task,'empty_reported')
        out=tmp_path/'day'
        export_project(store.path,out,run_id=run,start='2026-11-01T05:00:00Z',end='2026-11-02T05:00:00Z')
        coverage=csv_rows(out/'daily_coverage.csv')
        assert len(coverage)==1
        assert float(coverage[0]['planned_seconds'])==24*3600
        assert float(coverage[0]['verified_seconds'])==24*3600
        assert coverage[0]['status']=='reported_verified'
        assert coverage[0]['research_phase']==''


def test_export_cancellation_discards_partial_output(db,tmp_path):
    store,run=db
    calls=0
    def cancel():
        nonlocal calls
        calls+=1
        return calls>=3
    with pytest.raises(ValueError,match='导出已取消'):
        export_project(store.path,tmp_path/'cancelled',run_id=run,cancel=cancel)
    assert not (tmp_path/'cancelled').exists()
    assert not list(tmp_path.glob('.export-*'))
    assert store.conn.execute('SELECT COUNT(*) FROM posts').fetchone()[0]==2


def test_deferred_export_requires_complete_project_and_matches_live(tmp_path,monkeypatch):
    monkeypatch.setattr('collector.storage.now',lambda:'2026-11-05T00:00:00+00:00')
    for mode in ('realtime','deferred'):
        with Store(tmp_path/(mode+'.sqlite')) as store:
            store.merge_mode=mode
            run=store.create_run({'study_start':START,'study_end':END})
            for index in range(2):
                task=store.add_task(run,'kw'+str(index),'query'+str(index),START,END)
                posts=[record(i) for i in range(index,102+index)]
                store.record_page(task,posts,None,len(posts),'fp'+str(index))
                store.set_state(task,'complete_reported')
            if mode=='deferred':
                with pytest.raises(ValueError,match='待归并'):
                    export_project(store.path,tmp_path/'incomplete')
                assert not (tmp_path/'incomplete').exists()
                store.drain_pending()
            export_project(store.path,tmp_path/mode)
    for name in ('posts','post_keywords','post_hits','window_quality','page_audit',
                 'field_coverage','daily_counts','daily_keyword_counts','keyword_summary'):
        assert csv_rows(tmp_path/'deferred'/(name+'.csv'))==csv_rows(tmp_path/'realtime'/(name+'.csv'))
