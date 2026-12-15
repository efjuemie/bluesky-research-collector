"""Run from the original checkout with the original venv, only after shutdown."""
import argparse
from contextlib import ExitStack, closing
import hashlib
import os
from pathlib import Path
import shutil
import sqlite3
import subprocess
import sys
import tempfile

SOURCE = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(SOURCE))
from collector.auth import FileLock, FileLockBusyError

BASE = '05195885f2f61fbfd49e37ed1bae7e0ae80128a6'


def git(root, *args):
    return subprocess.check_output(['git', *args], cwd=root, text=True).strip()


def inspect_database(path, rollback):
    with closing(sqlite3.connect(path.as_uri()+'?mode=ro', uri=True)) as db:
        db.execute('BEGIN')
        version = db.execute('PRAGMA user_version').fetchone()[0]
        if 1 <= version < 6:
            print(path.parent.name, '旧项目，首次写入时由 Store 单独备份并迁移')
            return False
        if version != 6:
            raise SystemExit(f'{path} 不是 Schema 6，请单独检查后再切换')
        pending = 0
        if db.execute("SELECT 1 FROM sqlite_master WHERE name='pending_pages'").fetchone():
            pending = db.execute('SELECT COUNT(*) FROM pending_pages').fetchone()[0]
        if pending and rollback:
            raise SystemExit('仍有待归并页，请在新版中完成归并后再回退')
        print(path.parent.name, '待归并页', pending)
        for run, state, digest, pages, todo in db.execute("""
            SELECT r.run_id,r.state,c.hash,
                (SELECT COUNT(*) FROM page_audit a WHERE a.run_id=r.run_id),
                (SELECT COUNT(*) FROM tasks t WHERE t.run_id=r.run_id AND t.state IN
                 ('pending','partial','paused_manual','paused_budget','window_deferred','running'))
            FROM runs r JOIN config_versions c USING(config_id) ORDER BY r.run_id"""):
            print(f'Run {run} {state} 配置 {digest[:12]} 已提交页 {pages} 待处理窗口 {todo}')
            last = db.execute('''SELECT a.task_id,a.page_number,t.cursor FROM page_audit a
                JOIN tasks t USING(task_id) WHERE a.run_id=? ORDER BY a.page_id DESC LIMIT 1''',(run,)).fetchone()
            if last:
                cursor = hashlib.sha256(last[2].encode()).hexdigest()[:12] if last[2] else '无'
                print(f'最后提交任务 {last[0]} 第 {last[1]} 页，当前游标摘要 {cursor}')
    return True


def backup_database(path):
    # SQLite backup includes committed WAL frames. Never overwrite an older copy.
    with closing(sqlite3.connect(path.as_uri()+'?mode=ro', uri=True)) as db:
        size = db.execute('PRAGMA page_count').fetchone()[0] * db.execute('PRAGMA page_size').fetchone()[0]
        if shutil.disk_usage(path.parent).free < size + 64*1024**2:
            raise SystemExit(f'{path} 备份空间不足，未切换')
        fd, name = tempfile.mkstemp(dir=path.parent, prefix=path.name+'.backup-pre025-')
        os.close(fd)
        try:
            with closing(sqlite3.connect(name)) as copy:
                db.backup(copy)
                copy.execute("PRAGMA journal_mode=DELETE")
                if copy.execute('PRAGMA integrity_check').fetchone()[0] != 'ok' or copy.execute('PRAGMA foreign_key_check').fetchone():
                    raise SystemExit('备份完整性或外键检查失败，未切换')
        except BaseException:
            Path(name).unlink(missing_ok=True)
            raise
        print('已验证备份', name, flush=True)


def switch(root, rollback):
    target = git(SOURCE, 'rev-parse', 'HEAD')
    if (git(SOURCE, 'branch', '--show-current') != 'codex/perf025'
            or git(root, 'rev-parse', 'codex/perf025') != target
            or git(root, 'rev-parse', target+'^') != BASE
            or git(SOURCE, 'status', '--porcelain', '-uno')):
        raise SystemExit('请使用已交付的干净 v0.2.5 工作树')
    branch = git(root, 'branch', '--show-current')
    reapply = not rollback and not branch and git(root, 'rev-parse', 'main') == target
    if (branch != 'main' and not reapply
            or git(root, 'rev-parse', 'HEAD') != (target if rollback else BASE)
            or git(root, 'status', '--porcelain', '-uno')):
        raise SystemExit('原目录分支、提交或已跟踪文件有变化，未切换')
    for name in git(root, 'diff', '--name-only', '--diff-filter=A', BASE, target).splitlines():
        if not rollback and os.path.lexists(root/name):
            raise SystemExit('与本地文件冲突，未切换 '+name)
    if git(root, 'diff', '--name-only', BASE, target, '--', 'requirements.txt'):
        raise SystemExit('依赖发生变化，未切换')
    # Check processes before opening any database, including during app startup.
    for line in subprocess.check_output(['ps','-Ao','pid=,command='], text=True).splitlines():
        parts = line.split(None, 1)
        if len(parts) != 2:
            continue
        pid, command = parts
        if 'app.py' in command and ('python' in command.lower() or 'caffeinate' in command):
            cwd = subprocess.run(['lsof','-a','-p',pid,'-d','cwd','-Fn'], capture_output=True, text=True)
            if 'n'+str(root) in cwd.stdout.splitlines() or str(root/'app.py') in command:
                raise SystemExit('请先正常暂停采集并退出原 app.py')
    with ExitStack() as locks:
        for name in ('web.lock', 'session.lock'):
            locks.enter_context(FileLock(root/'config'/name))
        paths = sorted((root/'projects'/'web').glob('*/research.sqlite3'))
        for path in paths:
            locks.enter_context(FileLock(str(path)+'.lock'))
        current = [path for path in paths if inspect_database(path, rollback)]
        if shutil.disk_usage(root).free < 64*1024**2:
            raise SystemExit('可用空间不足 64 MiB，未切换')
        if rollback:
            git(root, 'switch', '--detach', BASE)
        else:
            for path in current:
                backup_database(path)
            if reapply:
                git(root, 'switch', 'main')
            else:
                git(root, 'merge', '--ff-only', target)
        print('已切换到', git(root, 'rev-parse', '--short', 'HEAD'), flush=True)


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--rollback', action='store_true')
    args = parser.parse_args()
    try:
        switch(Path.cwd(), args.rollback)
    except FileLockBusyError:
        raise SystemExit('网页、会话或项目锁仍被占用。请正常退出后重试，勿删除锁文件。')
    os.execlp('caffeinate', 'caffeinate', '-i', sys.executable, 'app.py')
