"""Phase A streaming CSV exports from a consistent SQLite read snapshot."""
import argparse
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

POST_FIELDS = ['post_uri', 'post_cid', 'post_url', 'text', 'created_at_raw',
               'created_at_utc', 'created_at_local', 'indexed_at', 'time_quality',
               'query_time_quality', 'indexed_delta_seconds', 'minute_bucket_utc',
               'author_did', 'author_handle', 'author_display_name', 'author_created_at',
               'author_labels_json', 'like_count', 'reply_count', 'repost_count',
               'quote_count', 'langs_json', 'hashtags_json', 'urls_json',
               'mentions_json', 'is_reply', 'reply_parent_uri', 'reply_root_uri',
               'reply_parent_did', 'is_quote', 'quote_uri', 'quote_author_did',
               'has_media', 'embed_type', 'valid', 'text_valid',
               'keyword_ids_json', 'matched_keywords_json', 'keyword_count']


def safe_cell(value):
    # Prefix also original leading apostrophes, making the transform reversible.
    if isinstance(value, str) and (value.startswith("'") or
                                    value.lstrip(' \t\r\n').startswith(('=', '+', '-', '@')) or
                                    value.startswith(('\t', '\r', '\n'))):
        return "'" + value
    return value


def safe_filename(q, keyword_id):
    slug = re.sub(r'[^\w-]+', '_', q, flags=re.UNICODE).strip('_')[:50] or 'query'
    identity = hashlib.sha256(keyword_id.encode()).hexdigest()[:12]
    return slug + '__' + identity + '.csv'


def export_csv(db_path, output_dir, run_id=None, valid_only=True, excel_safe=True):
    """Create a new directory atomically; never export credentials or overwrite."""
    db_path, output_dir = Path(db_path).resolve(), Path(output_dir).resolve()
    if output_dir.exists():
        raise FileExistsError('导出目录已存在，请使用新目录')
    output_dir.parent.mkdir(parents=True, exist_ok=True)
    temporary = Path(tempfile.mkdtemp(prefix='.export-', dir=str(output_dir.parent)))
    try:
        conn = sqlite3.connect(db_path.as_uri() + '?mode=ro', uri=True)
    except BaseException:
        shutil.rmtree(temporary, ignore_errors=True)
        raise
    conn.row_factory = sqlite3.Row
    files = {}
    def write(relative, fields, rows):
        path = temporary / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        count = 0
        with path.open('w', encoding='utf-8-sig', newline='') as stream:
            writer = csv.writer(stream)
            writer.writerow(fields)
            for row in rows:
                values = [row.get(field) for field in fields]
                writer.writerow([safe_cell(x) for x in values] if excel_safe else values)
                count += 1
        digest = hashlib.sha256()
        with path.open('rb') as stream:
            for block in iter(lambda: stream.read(1024*1024), b''):
                digest.update(block)
        files[relative] = {'rows': count, 'sha256': digest.hexdigest(), 'columns': fields}
    try:
        conn.execute('BEGIN')
        # First read establishes the WAL snapshot before any output is written.
        conn.execute('SELECT COUNT(*) FROM posts').fetchone()
        snapshot_at = datetime.now(timezone.utc).isoformat()
        run_filter = ' AND h.run_id=?' if run_id is not None else ''
        args = (run_id,) if run_id is not None else ()
        valid_filter = ' AND p.valid=1' if valid_only else ''
        selected = 'SELECT DISTINCT p.* FROM posts p JOIN post_hits h ON p.post_uri=h.post_uri WHERE 1=1' + run_filter + valid_filter
        link_sql = ('SELECT k.keyword_id,k.q,MIN(h.run_id) first_run,MAX(h.run_id) last_run '
                    'FROM post_hits h JOIN tasks t USING(task_id) JOIN keywords k USING(keyword_id) '
                    'WHERE h.post_uri=?' + run_filter + ' GROUP BY k.keyword_id,k.q ORDER BY k.keyword_id')
        def post_rows(keyword_id=None):
            for row in conn.execute(selected + ' ORDER BY p.post_uri', args):
                links = list(conn.execute(link_sql, (row['post_uri'],) + args))
                if keyword_id is not None and keyword_id not in [x['keyword_id'] for x in links]:
                    continue
                data = json.loads(row['data_json'])
                data.update(keyword_ids_json=json.dumps([x['keyword_id'] for x in links], ensure_ascii=False),
                            matched_keywords_json=json.dumps([x['q'] for x in links], ensure_ascii=False),
                            keyword_count=len(links))
                yield data
        write('posts.csv', POST_FIELDS, post_rows())
        def links_rows():
            for row in conn.execute(selected + ' ORDER BY p.post_uri', args):
                for link in conn.execute(link_sql, (row['post_uri'],) + args):
                    yield dict(link, post_uri=row['post_uri'])
        write('post_keywords.csv', ['post_uri', 'keyword_id', 'q', 'first_run', 'last_run'], links_rows())
        keyword_map = {}
        keyword_filter = ' WHERE t.run_id=?' if run_id is not None else ''
        for keyword in conn.execute('SELECT DISTINCT k.* FROM keywords k JOIN tasks t USING(keyword_id)' + keyword_filter + ' ORDER BY k.keyword_id', args):
            filename = safe_filename(keyword['q'], keyword['keyword_id'])
            keyword_map[filename] = dict(keyword)
            def keyword_rows():
                for row in post_rows(keyword['keyword_id']):
                    yield dict(row, query_keyword=keyword['q'])
            write('by_keyword/' + filename, POST_FIELDS + ['query_keyword'], keyword_rows())
        for table in ('tasks', 'page_audit', 'errors', 'runs'):
            fields = [x[1] for x in conn.execute('PRAGMA table_info(' + table + ')')]
            where = ' WHERE run_id=?' if run_id is not None else ''
            write({'tasks': 'slice_coverage.csv', 'runs': 'run_summary.csv'}.get(table, table + '.csv'),
                  fields, (dict(x) for x in conn.execute('SELECT * FROM ' + table + where, args)))
        manifest = {'kind': 'phase_a_csv_export', 'snapshot_at_utc': snapshot_at,
                    'filters': {'run_id': run_id, 'valid_only': valid_only},
                    'files': files, 'keyword_file_map': keyword_map,
                    'null': 'CSV空字段；互动数0保持0', 'time': '原始时间与UTC字符串；区间[start,end)',
                    'formula_protection': '危险前缀及原始首字符为单引号的文本添加一个单引号；去掉对应防护前缀可还原' if excel_safe else '无防护原始CSV，请用程序读取',
                    'coverage_warning': '分页终止不是平台全量保证；查看slice_coverage.csv。搜索命中尚未经主题相关性审核。'}
        (temporary / 'export_manifest.json').write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding='utf-8')
        conn.rollback()
        os.rename(str(temporary), str(output_dir))
        return manifest
    except BaseException:
        shutil.rmtree(temporary, ignore_errors=True)
        raise
    finally:
        conn.close()


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description='离线导出预实验数据库，不联网')
    parser.add_argument('database')
    parser.add_argument('output_directory')
    parser.add_argument('--run-id', type=int)
    parser.add_argument('--all-records', action='store_true')
    parser.add_argument('--raw', action='store_true', help='不做Excel公式防护；请用程序读取')
    args = parser.parse_args()
    export_csv(args.database, args.output_directory, args.run_id, not args.all_records, not args.raw)
    print('导出完成：' + str(Path(args.output_directory).resolve()))
