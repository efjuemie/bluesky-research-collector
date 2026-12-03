import csv
import json

from openpyxl import load_workbook

from collector.export import export_project
from collector.scheduler import initialize_run
from collector.storage import Store
from collector.worker import collect_task


START = '2026-11-04T04:00:00Z'
END = '2026-11-04T05:00:00Z'


class API:
    def __init__(self, response):
        self.response = response

    def search(self, params):
        return self.response


def test_optional_non_scalar_fields_are_null_and_exportable(tmp_path):
    raw = {
        'uri': 'at://did:plc:fixture/app.bsky.feed.post/scalars',
        'cid': {'bad': 'cid'},
        'author': {'did': 'did:plc:fixture', 'displayName': {'bad': 'name'},
                   'createdAt': ['bad'], 'handle': ['bad']},
        'record': {'text': 'offline scalar regression', 'createdAt': {'bad': 'timestamp'},
                   'reply': {'parent': {'cid': {'bad': 'parent'}},
                             'root': {'cid': ['bad']}}},
        'embed': None,
        'indexedAt': {'bad': 'indexed'},
        'likeCount': {'bad': 'count'},
    }
    raw['record']['embed'] = {'$type': {'bad': 'embed-type'}}
    db = tmp_path / 'research.sqlite'
    with Store(db) as store:
        run = initialize_run(store, {'start_date': '2026-11-04', 'end_date': '2026-11-04',
                                     'keywords': ['fixture']})
        task = store.conn.execute('SELECT task_id FROM tasks WHERE run_id=?', (run,)).fetchone()[0]
        result = collect_task(store, API({'posts': [raw], 'hitsTotal': 1}), task,
                              START, END, sleep=lambda _: None)
        row = store.conn.execute('SELECT data_json FROM posts WHERE post_uri=?', (raw['uri'],)).fetchone()
        assert result['state'] == 'complete_reported'
        normalized = json.loads(row['data_json'])
        optional_fields = ('post_cid', 'created_at_raw', 'indexed_at', 'author_handle',
                           'author_display_name', 'author_created_at', 'reply_parent_cid',
                           'reply_root_cid', 'embed_type', 'like_count')
        assert all(normalized.get(field) is None for field in optional_fields)
        assert normalized['time_quality'] == 'invalid_time'
        assert {'invalid_post_cid', 'invalid_created_at_raw', 'invalid_indexed_at',
                'invalid_author_handle', 'invalid_author_display_name',
                'invalid_author_created_at', 'invalid_reply_parent_cid',
                'invalid_reply_root_cid', 'invalid_embed_type',
                'invalid_like_count'} <= set(normalized['quality_warnings'])
        warning_kinds = {row[0] for row in store.conn.execute('SELECT kind FROM page_warnings')}
        assert 'invalid_embed_type' in warning_kinds and 'invalid_like_count' in warning_kinds

    output = tmp_path / 'export'
    export_project(db, output, ('csv', 'xlsx'), run_id=run, valid_only=False)
    with (output / 'posts.csv').open(encoding='utf-8-sig', newline='') as stream:
        csv_row = next(csv.DictReader(stream))
    book = load_workbook(output / 'posts.xlsx', read_only=True, data_only=False)
    sheet = book['posts_1']
    fields = next(sheet.iter_rows(values_only=True))
    values = next(sheet.iter_rows(min_row=2, values_only=True))
    xlsx_row = dict(zip(fields, values))
    book.close()
    assert all(csv_row[field] == '' and xlsx_row[field] is None for field in optional_fields)
