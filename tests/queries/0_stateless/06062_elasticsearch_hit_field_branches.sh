#!/usr/bin/env bash

# The Elasticsearch engine reads from each hit of a `_search` response only the fields that the query
# needs: `_source` becomes the `JSON` column, `_id` and `_index` are virtual columns. A needed field
# that is missing or present twice is an error; a field that the query does not need is skipped.
#
# Every malformed hit below has exactly one anomaly. The `sort` of the last hit of a page is also
# checked, with the same error code, so the last hit always has a valid `sort`: otherwise a query
# could fail for the wrong reason. This is why the case with two `sort` fields has a second,
# well-formed hit.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# One mock serves every case: the case name is the first path segment of the url, so all three
# requests of a page - open the point in time, search, close it - carry it. The mock binds port 0
# and reports the port through a pipe, so copies of the test do not collide.
# Not `ThreadingHTTPServer`: it looks up the host name of its address, which takes 35 s in the
# Tart VM of the macOS fast test.
PORT_PIPE="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.port"
rm -f "$PORT_PIPE"
mkfifo "$PORT_PIPE"
python3 - > "$PORT_PIPE" <<'MOCK' &
from http.server import BaseHTTPRequestHandler
from socketserver import ThreadingTCPServer

HITS = {
    "well_formed": '{"_index":"a","_id":"1","_source":{"n":"x"},"sort":[1,1]}',
    "two_index": '{"_index":"a","_index":"b","sort":[1,1]}',
    "two_id": '{"_id":"1","_id":"2","sort":[1,1]}',
    "two_source": '{"_source":{"n":"x"},"_source":{"n":"y"},"sort":[1,1]}',
    "two_sort": '{"_id":"1","sort":[1,1],"sort":[2,2]},{"_id":"2","sort":[3,3]}',
    "no_index": '{"_id":"1","sort":[1,1]}',
    "no_id": '{"_index":"a","sort":[1,1]}',
    "no_source": '{"_index":"a","_id":"1","sort":[1,1]}',
    "unread_source": '{"_id":"7","_source":{"n":"x"},"sort":[1,1]}',
}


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
        self.reply('{"version":{"number":"8.19.3"}}')

    def do_POST(self):
        body = self.read_body()
        parts = self.path.split("?")[0].strip("/").split("/")
        if parts[-1] == "_pit":
            return self.reply('{"id":"p","_shards":{"total":1,"failed":0}}')
        if b'"track_total_hits":true' in body:
            return self.reply('{"_shards":{"total":1,"failed":0},"hits":{"total":{"value":1,"relation":"eq"},"hits":[]},"pit_id":"p"}')
        self.reply('{"hits":{"hits":[%s]},"pit_id":"p"}' % HITS[parts[0]])

    def do_DELETE(self):
        self.read_body()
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

${CLICKHOUSE_CLIENT} -q "$(cat <<EOF
SET enable_elasticsearch = 1;

SELECT _id, document FROM elasticsearch('${ES}/well_formed', 'idx');

-- A field twice in one hit is rejected, each field only when the query reads it.
SELECT _index FROM elasticsearch('${ES}/two_index', 'idx'); -- { serverError INCORRECT_DATA }
SELECT _id FROM elasticsearch('${ES}/two_id', 'idx'); -- { serverError INCORRECT_DATA }
SELECT document FROM elasticsearch('${ES}/two_source', 'idx'); -- { serverError INCORRECT_DATA }
SELECT _id FROM elasticsearch('${ES}/two_sort', 'idx'); -- { serverError INCORRECT_DATA }

-- A hit without the field the query reads is rejected, '_source' included.
SELECT _index FROM elasticsearch('${ES}/no_index', 'idx'); -- { serverError INCORRECT_DATA }
SELECT _id FROM elasticsearch('${ES}/no_id', 'idx'); -- { serverError INCORRECT_DATA }
SELECT document FROM elasticsearch('${ES}/no_source', 'idx'); -- { serverError INCORRECT_DATA }

-- A '_source' the query does not read is skipped instead of demanded, so the hit is returned.
SELECT _id FROM elasticsearch('${ES}/unread_source', 'idx');
EOF
)"
