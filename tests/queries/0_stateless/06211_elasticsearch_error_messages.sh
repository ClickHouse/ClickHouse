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

DEEP_SOURCE = '{"a":' * 1000 + '1' + '}' * 1000

RESPONSES = {
    "shard_failure": '{"_shards":{"total":1,"failed":1,"failures":[1]},"hits":{"hits":[]},"pit_id":"p"}',
    "bad_source": '{"hits":{"hits":[{"_index":"a","_id":"doc-7","_source":{"n":},"sort":[1]}]},"pit_id":"p"}',
    "deep_source": '{"hits":{"hits":[{"_index":"a","_id":"1","_source":%s,"sort":[1]}]},"pit_id":"p"}' % DEEP_SOURCE,
}


class Handler(BaseHTTPRequestHandler):
    def reply(self, body):
        body = body.encode()
        self.send_response(200)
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

    def do_POST(self):
        self.skip_body()
        parts = self.path.split("?")[0].strip("/").split("/")
        if parts[-1] == "_pit":
            return self.reply('{"id":"p","_shards":{"total":1,"failed":0}}')
        self.reply(RESPONSES[parts[0]])

    def do_DELETE(self):
        self.skip_body()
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
ES="http://127.0.0.1:${PORT}"

${CLICKHOUSE_CLIENT} -q "$(cat <<EOF
SET enable_elasticsearch = 1;

SELECT * FROM elasticsearch('http://127.0.0.1:1', 'idx') SETTINGS http_max_tries = 1; -- { serverError NETWORK_ERROR }
SELECT * FROM elasticsearch('${ES}/shard_failure', 'idx'); -- { serverError RECEIVED_ERROR_FROM_REMOTE_IO_SERVER }
SELECT _id, length(toString(document)) FROM elasticsearch('${ES}/deep_source', 'idx');
EOF
)"

${CLICKHOUSE_CLIENT} --enable_elasticsearch 1 -q "SELECT * FROM elasticsearch('${ES}/bad_source', 'idx')" 2>&1 | grep -o -E "_id 'doc-7'|page 1 from Elasticsearch"
