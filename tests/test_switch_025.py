import sqlite3
from contextlib import closing

import pytest

from collector.auth import FileLock, FileLockBusyError
from collector.storage import Store
from scripts import switch_025 as deploy


def test_switch_and_rollback_in_temporary_repo(tmp_path, monkeypatch):
    root = tmp_path/'original'
    root.mkdir()
    git = deploy.git
    git(root, 'init', '-q', '-b', 'main')
    def commit(folder):
        git(folder, 'add', 'app.py')
        git(folder, '-c', 'user.name=Test', '-c', 'user.email=test@example.invalid',
            '-c', 'commit.gpgsign=false', 'commit', '-qm', 'fixture')
    (root/'app.py').write_text('old')
    commit(root)
    monkeypatch.setattr(deploy, 'BASE', git(root, 'rev-parse', 'HEAD'))
    source = tmp_path/'source'
    git(root, 'clone', '-q', str(root), str(source))
    git(source, 'switch', '-qc', 'codex/perf025')
    (source/'app.py').write_text('new')
    commit(source)
    git(root, 'fetch', '-q', str(source), 'codex/perf025:codex/perf025')
    monkeypatch.setattr(deploy, 'SOURCE', source)
    db = root/'projects'/'web'/'fixture'/'research.sqlite3'
    with Store(db) as store:
        store.create_run({'sample': True})
        with pytest.raises(FileLockBusyError):
            deploy.switch(root, False)
    (root/'local.py').write_text('preserved')
    with FileLock(root/'config'/'web.lock'), pytest.raises(FileLockBusyError):
        deploy.switch(root, False)
    assert not list(db.parent.glob('*.backup-pre025-*'))
    deploy.switch(root, False)
    assert (root/'app.py').read_text() == 'new'
    backup, = (p for p in db.parent.glob('*.backup-pre025-*') if not p.name.endswith(('-wal','-shm')))
    with closing(sqlite3.connect(backup)) as copy:
        assert copy.execute('SELECT run_id FROM runs').fetchone()[0] == 1
    with closing(sqlite3.connect(db)) as conn:
        conn.execute('CREATE TABLE IF NOT EXISTS pending_pages(page_id INTEGER PRIMARY KEY)')
        # Use a separate fixture table so the test is independent of queue columns.
        conn.execute('ALTER TABLE pending_pages RENAME TO original_queue')
        conn.execute('CREATE TABLE pending_pages(page_id INTEGER PRIMARY KEY)')
        conn.execute('INSERT INTO pending_pages VALUES(1)')
        conn.commit()
        with pytest.raises(SystemExit, match='待归并'):
            deploy.switch(root, True)
        conn.execute('DELETE FROM pending_pages')
        conn.commit()
    deploy.switch(root, True)
    assert (root/'app.py').read_text() == 'old'
    assert (root/'local.py').read_text() == 'preserved'
    deploy.switch(root, False)
    assert git(root, 'branch', '--show-current') == 'main'
    assert (root/'app.py').read_text() == 'new'
