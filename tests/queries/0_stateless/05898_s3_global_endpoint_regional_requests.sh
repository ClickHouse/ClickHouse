#!/usr/bin/env bash
# Tags: no-fasttest

# A client of the global endpoint `s3.amazonaws.com` learns the bucket region with `HeadBucket`,
# then sends the requests for objects to the regional endpoint `s3.<region>.amazonaws.com`.
# The proxy below stands in for S3 and records the host and path of every request.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

PORT_FILE=$(mktemp "${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}.XXXXXX.port")

python3 -c "
import threading
import urllib.parse
from http.server import ThreadingHTTPServer, BaseHTTPRequestHandler

requests = set()
lock = threading.Lock()

class Handler(BaseHTTPRequestHandler):
    protocol_version = 'HTTP/1.1'

    def answer(self, code, headers = {}, body = b''):
        self.send_response(code)
        for name, value in headers.items():
            self.send_header(name, value)
        self.send_header('Content-Length', str(len(body)))
        self.end_headers()
        if self.command != 'HEAD':
            self.wfile.write(body)

    def drain(self):
        if self.headers.get('Transfer-Encoding', '').lower() == 'chunked':
            while True:
                size = int(self.rfile.readline().split(b';')[0], 16)
                self.rfile.read(size + 2)
                if size == 0:
                    break
        else:
            self.rfile.read(int(self.headers.get('Content-Length', 0)))

    def reply(self):
        self.drain()
        if self.path in ('/log', '/reset'):
            with lock:
                body = ''.join(line + '\n' for line in sorted(requests)).encode()
                if self.path == '/reset':
                    requests.clear()
            self.answer(200, body = body)
            return

        url = urllib.parse.urlsplit(self.path)
        with lock:
            requests.add(f'{self.command} {url.hostname} {url.path}')

        is_bucket = url.path == '/' or (url.hostname.startswith('s3.') and url.path.count('/') == 1)
        if self.command == 'HEAD' and is_bucket:
            self.answer(200, {'x-amz-bucket-region': 'us-west-2'})
        elif self.command == 'HEAD':
            self.answer(404)
        elif self.command == 'PUT':
            self.answer(200, {'ETag': '\"0\"'})
        else:
            self.answer(200)

    do_GET = do_HEAD = do_PUT = do_POST = do_DELETE = reply

    def log_message(self, *args):
        pass

server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
with open('$PORT_FILE', 'w') as f:
    f.write(str(server.server_address[1]))
server.serve_forever()
" &
PROXY_PID=$!

trap 'kill $PROXY_PID 2>/dev/null; wait $PROXY_PID 2>/dev/null; rm -f "$PORT_FILE"' EXIT

for _ in {1..300}; do
    [ -s "$PORT_FILE" ] && break
    sleep 0.1
done
PROXY_PORT=$(cat "$PORT_FILE")
[ -n "$PROXY_PORT" ] || { echo 'the proxy did not start'; exit 1; }

for url in \
    'http://bucket.s3.amazonaws.com/data.csv' \
    'http://s3.amazonaws.com/bucket/data.csv' \
    'http://bucket.s3.eu-central-1.amazonaws.com/data.csv'
do
    echo "$url"
    http_proxy="http://127.0.0.1:${PROXY_PORT}" no_proxy="" ${CLICKHOUSE_LOCAL} --query "INSERT INTO FUNCTION s3('$url', NOSIGN, 'CSV', 'x UInt8') VALUES (1)"
    ${CLICKHOUSE_CURL} -sS "http://127.0.0.1:${PROXY_PORT}/reset"
done
