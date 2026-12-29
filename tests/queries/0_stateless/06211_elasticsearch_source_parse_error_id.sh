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
    def reply(self, body):
        body = body.encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def read_body(self):
        length = self.headers.get("Content-Length")
        if length is not None:
            return self.rfile.read(int(length))
        body = b""
        while True:
            size = int(self.rfile.readline().split(b";")[0], 16)
            body += self.rfile.read(size + 2)[:size]
            if not size:
                return body

    def do_GET(self):
        self.reply('{"version":{"number":"7.17.0"}}')

    def do_POST(self):
        body = self.read_body()
        if self.path.split("?")[0].endswith("/_pit"):
            return self.reply('{"id":"p","_shards":{"total":1,"failed":0}}')
        if b'"track_total_hits":true' in body:
            return self.reply('{"_shards":{"total":1,"failed":0},"hits":{"total":{"value":1,"relation":"eq"},"hits":[]},"pit_id":"p"}')
        if self.path.startswith("/source_first/"):
            return self.reply('{"hits":{"hits":[{"_index":"a","_source":{"n":},"_id":"doc-7","sort":[1]}]},"pit_id":"p"}')
        self.reply('{"hits":{"hits":[{"_index":"a","_id":"doc-7","_source":{"n":},"sort":[1]}]},"pit_id":"p"}')

    def do_DELETE(self):
        self.read_body()
        self.reply('{"succeeded":true}')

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

${CLICKHOUSE_CLIENT} --send_logs_level=fatal --enable_elasticsearch 1 -q "SELECT * FROM elasticsearch('http://127.0.0.1:${PORT}', 'idx')" 2>&1 | grep -o "_id 'doc-7'"
${CLICKHOUSE_CLIENT} --send_logs_level=fatal --enable_elasticsearch 1 -q "SELECT * FROM elasticsearch('http://127.0.0.1:${PORT}/source_first', 'idx')" 2>&1 | grep -o "hit #0"
