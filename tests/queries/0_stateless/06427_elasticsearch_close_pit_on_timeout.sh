#!/usr/bin/env bash

# A query that was interrupted must still close its point in time in Elasticsearch.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The mock returns a full page to every search, so the read ends only by the time limit.
# Not `ThreadingHTTPServer`: it looks up the host name of its address, which takes 35 s in the
# Tart VM of the macOS fast test.
PORT_PIPE="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.port"
rm -f "$PORT_PIPE"
mkfifo "$PORT_PIPE"
python3 - > "$PORT_PIPE" <<'MOCK' &
from http.server import BaseHTTPRequestHandler
from socketserver import ThreadingTCPServer

opened = []
closed = []


class Handler(BaseHTTPRequestHandler):
    def reply(self, body):
        body = body.encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    # Drain the request body: data left in the socket turns the close of the connection into a reset.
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
        if self.path == "/counters":
            return self.reply("opened %d, closed %d" % (len(opened), len(closed)))
        self.reply('{"version":{"number":"8.19.3"}}')

    def do_POST(self):
        self.read_body()
        if self.path.split("?")[0].endswith("/_pit"):
            opened.append(1)
            return self.reply('{"id":"p","_shards":{"total":1,"failed":0}}')
        self.reply('{"hits":{"hits":[{"_index":"a","_id":"1","sort":[1,1]}]},"pit_id":"p"}')

    def do_DELETE(self):
        self.read_body()
        closed.append(1)
        self.reply('{"succeeded":true}')

    def log_message(self, *args):
        pass


server = ThreadingTCPServer(("127.0.0.1", 0), Handler)
server.handle_error = lambda *args: None  # a client that gave up must not write to stderr
print(server.server_address[1], flush=True)
server.serve_forever()
MOCK
MOCK_PID=$!
trap 'kill $MOCK_PID 2>/dev/null; rm -f "$PORT_PIPE"' EXIT
read -r -t 60 PORT < "$PORT_PIPE"
ES="http://127.0.0.1:${PORT}"

${CLICKHOUSE_CLIENT} -q "
SET enable_elasticsearch = 1;
SELECT _id FROM elasticsearch('${ES}', 'idx', SETTINGS page_size = 1)
SETTINGS elasticsearch_max_streams = 1, max_execution_time = 1, timeout_overflow_mode = 'throw'
FORMAT Null; -- { serverError TIMEOUT_EXCEEDED }
"

# The client can get the exception before the server destroys the pipeline.
for _ in {1..100}
do
    COUNTERS=$(${CLICKHOUSE_CURL} -s "${ES}/counters")
    [[ "$COUNTERS" == "opened 1, closed 1" ]] && break
    sleep 0.1
done
echo "$COUNTERS"
