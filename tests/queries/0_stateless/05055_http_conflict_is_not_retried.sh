#!/usr/bin/env bash
# Tags: no-fasttest

# `409 Conflict` reports a state mismatch on the server, so resending the same bytes cannot succeed.
# Retrying it only postpones the error the caller has to act on: an Iceberg REST catalog commit
# refused with `409` was resent `http_max_tries` times with backoff, adding ~32 seconds per conflict.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

PORT_FILE=$(mktemp "${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}.XXXXXX.port")

python3 -c "
import threading
from http.server import ThreadingHTTPServer, BaseHTTPRequestHandler

requests = 0
lock = threading.Lock()

class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        global requests
        if self.path == '/requests':
            with lock:
                body = str(requests).encode()
            self.send_response(200)
        else:
            with lock:
                requests += 1
            body = b'{\"error\": \"conflict\"}'
            self.send_response(409)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Content-Length', str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):
        pass

server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
with open('$PORT_FILE', 'w') as f:
    f.write(str(server.server_address[1]))
server.serve_forever()
" &
HTTP_PID=$!

trap 'kill $HTTP_PID 2>/dev/null; wait $HTTP_PID 2>/dev/null; rm -f "$PORT_FILE"' EXIT

for _ in {1..300}; do
    [ -s "$PORT_FILE" ] && break
    sleep 0.1
done
HTTP_PORT=$(cat "$PORT_FILE")
[ -n "$HTTP_PORT" ] || { echo 'the HTTP server did not start'; exit 1; }

${CLICKHOUSE_CLIENT} --query "SELECT * FROM url('http://127.0.0.1:${HTTP_PORT}/data', JSONEachRow, 'x Int32')" 2>&1 | grep -o "HTTP status code: 409" | head -n 1

echo "requests: $(${CLICKHOUSE_CURL} -s "http://127.0.0.1:${HTTP_PORT}/requests")"
