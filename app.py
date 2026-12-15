"""Start the local research UI; never starts collection automatically."""
import argparse
from pathlib import Path
import threading
import webbrowser
from werkzeug.serving import make_server
from collector.auth import FileLock
from collector.web import create_app


def main():
    parser = argparse.ArgumentParser(description='Bluesky 本机研究采集器')
    parser.add_argument('--port', type=int, default=8765)
    parser.add_argument('--no-browser', action='store_true')
    args = parser.parse_args()
    root = Path(__file__).resolve().parent
    app = create_app(root)
    try:
        with FileLock(root / 'config' / 'web.lock'):
            server = make_server('127.0.0.1', args.port, app, threaded=True)
            print('本地界面：http://127.0.0.1:%d；关闭终端前请先暂停采集。' % args.port)
            if not args.no_browser:
                threading.Timer(0.5, lambda: webbrowser.open('http://127.0.0.1:%d' % args.port)).start()
            try:
                server.serve_forever()
            except KeyboardInterrupt:
                app.extensions['collector_stop'].set()
                app.extensions['export_cancel'].set()
                for key in ('thread', 'export_thread'):
                    thread = app.extensions['collector_state'].get(key)
                    if thread and thread.is_alive():
                        thread.join()
            finally:
                server.server_close()
    except (OSError, RuntimeError):
        raise SystemExit('启动失败：端口被占用或已有应用实例。关闭原实例或使用 --port 8766。')


if __name__ == '__main__':
    main()
