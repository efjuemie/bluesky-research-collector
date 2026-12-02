"""Backward-compatible offline CSV export entry point."""
import argparse
from pathlib import Path
from .export import POST_FIELDS, safe_cell, safe_filename, export_project


def export_csv(db_path, output_dir, run_id=None, valid_only=True, excel_safe=True):
    return export_project(db_path,output_dir,formats=('csv',),run_id=run_id,valid_only=valid_only,excel_safe=excel_safe)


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
