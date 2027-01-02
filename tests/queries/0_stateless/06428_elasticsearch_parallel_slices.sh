#!/usr/bin/env bash

# An index is read in parallel slices of one point in time when the server supports them. The mock
# splits its documents between the slices as Elasticsearch does, and records the requests it gets.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The case name is the first path segment of the url.
# Not `ThreadingHTTPServer`: it looks up the host name of its address, which takes 35 s in the
# Tart VM of the macOS fast test.
PORT_PIPE="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.port"
rm -f "$PORT_PIPE"
mkfifo "$PORT_PIPE"
python3 - > "$PORT_PIPE" <<'MOCK' &
import json
from collections import defaultdict
from http.server import BaseHTTPRequestHandler
from socketserver import ThreadingTCPServer

DOCUMENTS = 1000
SHARDS = 2

# The version of the server; None rejects `GET /` with HTTP 403.
VERSIONS = {
    "v8": "8.19.3",
    "v8_one_stream": "8.19.3",
    "v8_one_page": "8.19.3",
    "v8_open_fails": "8.19.3",
    "v7_15": "7.15.0",
    "v7_14": "7.14.2",
    "unknown_slices": None,
    "unknown_no_slices": None,
    "unknown_probe_fails": None,
}

requests = defaultdict(list)


class Handler(BaseHTTPRequestHandler):
    def reply(self, body, status=200):
        body = body.encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def fail(self, status, reason):
        self.reply(json.dumps({"error": {"reason": reason}, "status": status}), status)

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

    def case_and_action(self):
        parts = self.path.split("?")[0].strip("/").split("/")
        return parts[0], parts[-1]

    def do_GET(self):
        case, action = self.case_and_action()
        if action == "summary":
            seen = requests[case]
            slices = {value for kind, value in seen if kind == "page"}
            counts = {k: sum(kind == k for kind, _ in seen) for k in ("open", "close", "total", "probe")}
            return self.reply(
                "open %(open)d, close %(close)d, total %(total)d, probe %(probe)d, " % counts
                + "slices %d of %s" % (len(slices), sorted({m for _, m in slices}))
            )
        if VERSIONS[case] is None:
            return self.fail(403, "forbidden")
        self.reply(json.dumps({"version": {"number": VERSIONS[case]}}))

    def do_POST(self):
        case, action = self.case_and_action()
        body = self.read_body()
        if action == "_pit":
            requests[case].append(("open", None))
            return self.reply('{"id":"p","_shards":{"total":%d,"failed":0}}' % SHARDS)

        request = json.loads(body)
        response = {"took": 2, "timed_out": False, "_shards": {"total": SHARDS, "failed": 0}, "pit_id": "p"}

        if request["track_total_hits"]:
            requests[case].append(("total", None))
            if case == "v8_open_fails":
                return self.fail(400, "the total is not available")
            response["hits"] = {"total": {"value": DOCUMENTS, "relation": "eq"}, "hits": []}
            return self.reply(json.dumps(response))

        part = request.get("slice")
        if part and request["size"] == 1:
            requests[case].append(("probe", None))
            if case == "unknown_no_slices":
                return self.fail(500, "`slice` cannot be used outside of a scroll context")
            if case == "unknown_probe_fails":
                return self.fail(500, "the probe is broken")
            response["hits"] = {"hits": []}
            return self.reply(json.dumps(response))

        number, count = (part["id"], part["max"]) if part else (0, 1)
        requests[case].append(("page", (number, count)))
        begin = number * DOCUMENTS // count
        end = (number + 1) * DOCUMENTS // count
        if "search_after" in request:
            begin = request["search_after"][-1] + 1
        response["hits"] = {
            "hits": [
                {"_index": "a", "_id": str(i), "sort": [i] * len(request["sort"])}
                for i in range(begin, min(end, begin + request["size"]))
            ]
        }
        self.reply(json.dumps(response))

    def do_DELETE(self):
        case, _ = self.case_and_action()
        self.read_body()
        requests[case].append(("close", None))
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

function run()
{
    local case_name=$1 streams=$2 page_size=$3 expected_error=${4:-}

    echo "-- ${case_name}"
    ${CLICKHOUSE_CLIENT} --query_id "${CLICKHOUSE_TEST_UNIQUE_NAME}_${case_name}" -q "
        SELECT count(), uniqExact(_id), sum(_id::UInt64)
        FROM elasticsearch('${ES}/${case_name}', 'idx', SETTINGS page_size = ${page_size})
        SETTINGS enable_elasticsearch = 1, max_threads = 4, elasticsearch_max_streams = ${streams}; ${expected_error}"

    # The client can get the result before the server closes the point in time.
    for _ in {1..100}
    do
        SUMMARY=$(${CLICKHOUSE_CURL} -s "${ES}/${case_name}/summary")
        [[ "$SUMMARY" == *"close 1"* ]] && break
        sleep 0.1
    done
    echo "$SUMMARY"
}

run v8 4 10
run v7_15 4 10

# No slices: the caller asked for one stream, all documents fit in one page, or the server is too old.
run v8_one_stream 1 10
run v8_one_page 4 1000
run v7_14 4 10

# The version is unknown: a probe request finds out if the server supports slices.
run unknown_slices 4 10
run unknown_no_slices 4 10
run unknown_probe_fails 4 10 "-- { serverError RECEIVED_ERROR_FROM_REMOTE_IO_SERVER }"

# The other streams do not repeat a failed open.
run v8_open_fails 4 10 "-- { serverError RECEIVED_ERROR_FROM_REMOTE_IO_SERVER }"

echo "-- profile events: opened, slices, pages, took, request time, page time"
${CLICKHOUSE_CLIENT} -q "
    SYSTEM FLUSH LOGS query_log;
    SELECT
        ProfileEvents['ElasticsearchPointInTimeOpened'],
        ProfileEvents['ElasticsearchSlices'],
        ProfileEvents['ElasticsearchPages'],
        ProfileEvents['ElasticsearchServerTookMilliseconds'],
        ProfileEvents['ElasticsearchRequestMicroseconds'] > 0,
        ProfileEvents['ElasticsearchReadPageMicroseconds'] >= ProfileEvents['ElasticsearchRequestMicroseconds']
    FROM system.query_log
    WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type = 'QueryFinish'
        AND query_id = '${CLICKHOUSE_TEST_UNIQUE_NAME}_v8'"
