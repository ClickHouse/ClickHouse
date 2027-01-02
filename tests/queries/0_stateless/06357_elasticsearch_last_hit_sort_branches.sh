#!/usr/bin/env bash

# `ElasticsearchClient::finishPage` turns the `sort` of the last hit of a page into the
# `search_after` value of the next request. The engine documentation
# (docs/reference/engines/table-engines/integrations/elasticsearch.mdx: documents "are fetched with
# the `_search` API in pages, using a point in time", and "the engine relies on the point in time
# API and on the `_shard_doc` sort field") fixes what that value is: the request sorts by `_doc`
# and `_shard_doc`, so Elasticsearch answers every hit with exactly those two integers, and only
# those two can be sent back. A last hit whose `sort` is not two integers is no usable cursor, and
# the engine rejects the page instead of paging on with a value the server would refuse. Each page
# below carries one such anomaly - a wrong number of values, a null, a string, a fraction - next to
# a well-formed page. Every page holds one hit, fewer than `page_size`, so the scan ends after that
# page and each query is exactly one `finishPage` over the page named in its url.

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

# The `sort` of the single hit of the page, one case per url.
SORTS = {
    "two_integers": "[1,7]",
    "one_value": "[1]",
    "three_values": "[1,2,3]",
    "null_value": "[null,7]",
    "string_value": '["7",7]',
    "fraction": "[1.5,7]",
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

    # The cluster version, read from the root of the url before the first page: from version 8 on the
    # engine sorts by both '_doc' and '_shard_doc', so a 'sort' of two values is the well-formed one.
    def do_GET(self):
        self.reply('{"version":{"number":"8.19.3"}}')

    def do_POST(self):
        self.skip_body()
        parts = self.path.split("?")[0].strip("/").split("/")
        if parts[-1] == "_pit":
            return self.reply('{"id":"p","_shards":{"total":1,"failed":0}}')
        hit = '{"_id":"1","sort":%s}' % SORTS[parts[0]]
        self.reply('{"hits":{"hits":[%s]},"pit_id":"p"}' % hit)

    def do_DELETE(self):
        self.skip_body()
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
ES_URL="http://127.0.0.1:${PORT}"

# Every query reads the virtual column `_id` only, so each hit below is well formed for the reader
# of a hit and its `sort` is the only thing the end of the page can reject.
${CLICKHOUSE_CLIENT} -q "$(cat <<EOF
SET enable_elasticsearch = 1;

-- The two integers the request asked for: the page is accepted and its hit returned.
SELECT _id FROM elasticsearch('${ES_URL}/two_integers', 'idx');

-- Not two values: the cursor does not match the two sort keys '_doc' and '_shard_doc'.
SELECT _id FROM elasticsearch('${ES_URL}/one_value', 'idx'); -- { serverError INCORRECT_DATA }
SELECT _id FROM elasticsearch('${ES_URL}/three_values', 'idx'); -- { serverError INCORRECT_DATA }

-- Two values, but one of them is not an integer and cannot be a '_doc' or '_shard_doc' value.
SELECT _id FROM elasticsearch('${ES_URL}/null_value', 'idx'); -- { serverError INCORRECT_DATA }
SELECT _id FROM elasticsearch('${ES_URL}/string_value', 'idx'); -- { serverError INCORRECT_DATA }
SELECT _id FROM elasticsearch('${ES_URL}/fraction', 'idx'); -- { serverError INCORRECT_DATA }
EOF
)"
