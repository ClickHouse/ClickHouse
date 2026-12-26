#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

PORT_PIPE="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.port"
rm -f "$PORT_PIPE"
mkfifo "$PORT_PIPE"
python3 - > "$PORT_PIPE" <<'MOCK' &
from http.server import BaseHTTPRequestHandler
from socketserver import ThreadingTCPServer


class Handler(BaseHTTPRequestHandler):
    def reply(self, status, body):
        body = body.encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def skip_body(self):
        length = self.headers.get("Content-Length")
        if length is not None:
            self.rfile.read(int(length))
            return
        while True:
            size = int(self.rfile.readline().split(b";")[0], 16)
            self.rfile.read(size + 2)
            if not size:
                return

    def do_GET(self):
        self.reply(200, '{"version":{"number":"8.19.3"}}')

    def do_POST(self):
        self.skip_body()
        self.reply(404, '{}')

    def log_message(self, *args):
        pass


server = ThreadingTCPServer(("127.0.0.1", 0), Handler)
server.handle_error = lambda *args: None
print(server.server_address[1], flush=True)
server.serve_forever()
MOCK
MOCK_PID=$!
trap 'kill $MOCK_PID 2>/dev/null; rm -f "$PORT_PIPE"' EXIT
read -r -t 60 PORT < "$PORT_PIPE"

ES="http://127.0.0.1:${PORT}"

${CLICKHOUSE_CLIENT} --send_logs_level=fatal --enable_elasticsearch 1 -q "SELECT * FROM elasticsearch('${ES}', 'logs?pretty')" 2>&1 | grep -o '/logs%3Fpretty/_pit'
${CLICKHOUSE_CLIENT} --send_logs_level=fatal --enable_elasticsearch 1 -q "SELECT * FROM elasticsearch('${ES}', 'logs#1')" 2>&1 | grep -o '/logs%231/_pit'
