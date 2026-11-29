#hub_server.py
# Small zero-dependency web server for datahub.arciumsignals.com: serves the public pages in web/.
#
#   python hub_server.py          -> http://127.0.0.1:8091
#
# Binds to 127.0.0.1 by default; on the server it sits behind nginx with HTTPS
# (see deploy/). Settings: HUB_HOST, PORT (or HUB_PORT).
#
# It also runs the services' watchdog (hub_services/common/watchdog.py): a background service that
# stops ticking is restarted through pm2. GET /status shows each service's health (no errors or
# settings, just status, seconds since its last tick and its counters) and recent restarts.
import json
import mimetypes
import os
from http import HTTPStatus
from http.server import ThreadingHTTPServer, BaseHTTPRequestHandler

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
WEB_DIR = os.path.join(BASE_DIR, 'web')
PAGES = {'/': 'index.html'}
WATCHDOG = None


class Handler(BaseHTTPRequestHandler):
    server_version = 'datahub'

    def send_file(self, rel):
        path = os.path.realpath(os.path.join(WEB_DIR, rel))
        if not path.startswith(WEB_DIR + os.sep) or not os.path.isfile(path):
            return self.send_error(HTTPStatus.NOT_FOUND)
        with open(path, 'rb') as f:
            body = f.read()
        ctype = mimetypes.guess_type(path)[0] or 'application/octet-stream'
        self.send_response(HTTPStatus.OK)
        self.send_header('Content-Type', ctype + ('; charset=utf-8' if ctype.startswith('text/') else ''))
        self.send_header('Content-Length', str(len(body)))
        self.send_header('X-Content-Type-Options', 'nosniff')
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        path = self.path.split('?', 1)[0]
        if path == '/healthz':
            body = b'ok'
            self.send_response(HTTPStatus.OK)
            self.send_header('Content-Type', 'text/plain')
            self.send_header('Content-Length', str(len(body)))
            self.end_headers()
            return self.wfile.write(body)
        if path == '/status':
            data = WATCHDOG.status() if WATCHDOG else {'error': 'the watchdog is not running here'}
            body = json.dumps(data, default=str).encode()
            self.send_response(HTTPStatus.OK if WATCHDOG else HTTPStatus.SERVICE_UNAVAILABLE)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Cache-Control', 'no-store')
            self.send_header('Content-Length', str(len(body)))
            self.end_headers()
            return self.wfile.write(body)
        self.send_file(PAGES.get(path, path.lstrip('/')))

    def log_message(self, fmt, *args):
        print(f'[{self.log_date_time_string()}] {self.address_string()} {fmt % args}', flush=True)


def start_watchdog():
    global WATCHDOG
    try:
        from hub_services.common.watchdog import Watchdog
        WATCHDOG = Watchdog(BASE_DIR)
        WATCHDOG.start()
        print(f'watchdog: {len(WATCHDOG.processes)} services, '
              f"{'restarts via pm2' if WATCHDOG.can_restart else 'report only (no pm2 or site name)'}", flush=True)
    except Exception as exc:   # the public pages keep working without it
        print(f'watchdog off: {type(exc).__name__}: {exc}', flush=True)


def main():
    start_watchdog()
    host = os.environ.get('HUB_HOST', '127.0.0.1')
    # PORT is what the server's add-site assigns; HUB_PORT for running by hand.
    port = int(os.environ.get('PORT') or os.environ.get('HUB_PORT') or '8091')
    server = ThreadingHTTPServer((host, port), Handler)
    print(f'datahub on http://{host}:{port}', flush=True)
    server.serve_forever()


if __name__ == '__main__':
    main()
