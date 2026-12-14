"""Private local configuration. Never include these files in research output."""
import json
import errno
import os
import re
import stat
import tempfile
from pathlib import Path


def atomic_json(path, value):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    if os.name != 'nt':
        os.chmod(path.parent, 0o700)
    fd, name = tempfile.mkstemp(prefix='.' + path.name, dir=str(path.parent))
    try:
        with os.fdopen(fd, 'w', encoding='utf-8') as stream:
            json.dump(value, stream, ensure_ascii=False)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(name, path)
        if os.name != 'nt':
            os.chmod(path, 0o600)
    finally:
        if os.path.exists(name):
            os.unlink(name)


def read_private(path):
    path = Path(path)
    if not path.exists():
        return None
    if os.name != 'nt':
        if stat.S_IMODE(path.stat().st_mode) & 0o077 or stat.S_IMODE(path.parent.stat().st_mode) & 0o077:
            raise PermissionError('私有目录应为0700，凭据和会话文件应为0600；请修正权限')
    with path.open(encoding='utf-8') as stream:
        return json.load(stream)


def save_credentials(private_dir, handle, app_password, service_url='https://bsky.social'):
    handle = normalize_handle(handle)
    if not app_password or not app_password.strip():
        raise ValueError('Handle 和 App Password 不能为空')
    if service_url != 'https://bsky.social':
        raise ValueError('Phase A 仅支持已验证的 https://bsky.social 认证入口')
    root = Path(private_dir)
    # Holding the session lock prevents replacing credentials under a live client.
    with FileLock(root / 'session.lock'):
        atomic_json(root / 'credentials.local.json', dict(handle=handle.strip(), app_password=app_password, service_url=service_url))
        (root / 'session.local.json').unlink(missing_ok=True)


class FileLock:
    """OS advisory exclusive lock, released automatically on process death."""
    def __init__(self, path):
        self.path = Path(path)
        self.stream = None

    def acquire(self):
        self.path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        self.stream = open(self.path, 'a+b')
        try:
            if os.name == 'nt':
                import msvcrt
                self.stream.seek(0)
                if not self.stream.read(1):
                    self.stream.write(b'0')
                    self.stream.flush()
                self.stream.seek(0)
                try:
                    msvcrt.locking(self.stream.fileno(), msvcrt.LK_NBLCK, 1)
                except OSError as exc:
                    if _lock_contention(exc):
                        raise FileLockBusyError() from None
                    raise
            else:
                import fcntl
                os.fchmod(self.stream.fileno(), 0o600)
                try:
                    fcntl.flock(self.stream.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                except OSError as exc:
                    if _lock_contention(exc):
                        raise FileLockBusyError() from None
                    raise
        except BaseException:
            self.stream.close()
            self.stream = None
            raise
        return self

    def release(self):
        if self.stream:
            stream, self.stream = self.stream, None
            try:
                if os.name == 'nt':
                    import msvcrt
                    stream.seek(0)
                    msvcrt.locking(stream.fileno(), msvcrt.LK_UNLCK, 1)
                else:
                    import fcntl
                    fcntl.flock(stream.fileno(), fcntl.LOCK_UN)
            finally:
                stream.close()

    @classmethod
    def is_locked(cls, path):
        """Probe an existing lock file without creating or modifying it."""
        try:
            stream = open(path, 'r+b')
        except FileNotFoundError:
            return False
        try:
            if os.name == 'nt':
                import msvcrt
                stream.seek(0)
                if not stream.read(1):
                    return False
                stream.seek(0)
                try:
                    msvcrt.locking(stream.fileno(), msvcrt.LK_NBLCK, 1)
                except OSError as exc:
                    if _lock_contention(exc):
                        return True
                    raise
                msvcrt.locking(stream.fileno(), msvcrt.LK_UNLCK, 1)
            else:
                import fcntl
                try:
                    fcntl.flock(stream.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                except OSError as exc:
                    if _lock_contention(exc):
                        return True
                    raise
                fcntl.flock(stream.fileno(), fcntl.LOCK_UN)
            return False
        finally:
            stream.close()

    def __enter__(self):
        return self.acquire()

    def __exit__(self, *args):
        self.release()


class FileLockBusyError(RuntimeError):
    """A nonblocking OS lock request found another holder."""


def _lock_contention(exc):
    if os.name == 'nt':
        return (exc.errno == errno.EACCES or
                getattr(exc, 'winerror', None) in (33, 36))
    return exc.errno in (errno.EACCES, errno.EAGAIN, errno.EWOULDBLOCK)


def normalize_handle(handle):
    handle = handle.strip().removeprefix('@') if isinstance(handle,str) else ''
    if not handle or not re.fullmatch(r'[A-Za-z0-9.-]+',handle):
        raise ValueError('Handle 不能为空或包含URL、空白')
    return handle


def credential_status(private_dir):
    root = Path(private_dir)
    result = {}
    for name, key in [('credentials.local.json','credentials'),('session.local.json','session'),('access.local.json','access_pause')]:
        path = root/name
        result[key+'_exists'] = path.is_file()
        result[key+'_permissions_ok'] = (not path.exists() or os.name=='nt' or not (stat.S_IMODE(path.stat().st_mode)&0o077 or stat.S_IMODE(root.stat().st_mode)&0o077))
    return result


def validate_and_save_credentials(private_dir, handle, app_password, network=None):
    """Explicit user action: validate candidate before touching saved credentials."""
    from .api import BlueskyAPI, CollectorError
    try:
        handle=normalize_handle(handle)
        if not isinstance(app_password,str) or not app_password.strip():
            raise ValueError('empty password')
    except ValueError:
        raise CollectorError('invalid_credentials') from None
    api=BlueskyAPI(private_dir, network)
    try:
        api.configure_credentials(handle,app_password)
        return {'configured':True,'authentication_verified':True,'observed_api_counters':dict(api.guard.counters)}
    finally:
        api.close()
