#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The thresholds of a block for a response that arrives slowly or never ends.

PORT_FILE=$(mktemp "./${CLICKHOUSE_DATABASE}.XXXXXX.port")

# `/endless/...` sends 3 rows and keeps the connection open until the client leaves. `/split/...` does the same with the
# line feed of each row in its own chunk, and `/blank/...` then sends an empty line every 50 ms. `/interrupted/...` closes
# the connection in the middle of the response, and `/finite/...` sends 5 rows. `/silent/...` sends nothing after the headers,
# `/partial/...` stops after one row and the first byte of the next chunk, and `/header/...` after the whole header of it.
python3 -u - "$PORT_FILE" <<'EOF' &
import base64
import sys
import time
from collections import Counter
from http.server import BaseHTTPRequestHandler
from socketserver import ThreadingTCPServer

CONTENT_TYPES = {
    "sse": "text/event-stream",
    "clickhouse": "text/event-stream; charset=UTF-8; payload=base64",
    "ndjson": "application/x-ndjson",
    "compact": "application/x-ndjson",
}

requests = Counter()


def row(kind, x):
    data = b'{"x": %d}\n' % x
    if kind == "sse":
        return b"event: message\ndata: " + data + b"\n"
    if kind == "clickhouse":
        return b"event: data\ndata: " + base64.b64encode(data) + b"\n\n"
    if kind == "compact":
        return b'["%d"]\n' % x
    return data


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def chunk(self, data):
        self.wfile.write(b"%x\r\n%s\r\n" % (len(data), data))

    def plain(self, body):
        self.send_response(200)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if self.path == "/health":
            return self.plain(b"OK")
        if self.path.startswith("/requests"):
            return self.plain(str(requests[self.path[len("/requests"):]]).encode())

        requests[self.path] += 1
        _, behavior, kind = self.path.split("/")[:3]
        self.send_response(200)
        self.send_header("Content-Type", CONTENT_TYPES[kind])
        self.send_header("Transfer-Encoding", "chunked")
        self.end_headers()

        for x in range(1, {"finite": 6, "silent": 1, "partial": 2, "header": 2}.get(behavior, 4)):
            data = row(kind, x)
            if behavior in ("split", "blank"):
                self.chunk(data[:-1])
                data = data[-1:]
            self.chunk(data)

        if behavior == "finite":
            self.chunk(b"")
        elif behavior == "interrupted":
            self.close_connection = True
        elif behavior == "endless" and kind == "clickhouse":
            while True:
                time.sleep(0.05)
                self.chunk(b'event: progress\ndata: {"read_rows":"3"}\n\n')
        elif behavior == "blank":
            while True:
                time.sleep(0.05)
                self.chunk(b"\n")
        else:
            if behavior == "partial":
                self.wfile.write(b"1")
            elif behavior == "header":
                self.wfile.write(b"1\r\n")
            self.connection.settimeout(300)
            self.connection.recv(1)
            self.close_connection = True

    def do_HEAD(self):
        self.send_response(200)
        self.end_headers()

    def log_message(self, *args):
        pass


class Server(ThreadingTCPServer):
    daemon_threads = True

    def handle_error(self, *args):
        pass


server = Server(("127.0.0.1", 0), Handler)
with open(sys.argv[1], "w") as f:
    f.write(str(server.server_address[1]))
server.serve_forever()
EOF
SERVER_PID=$!
trap 'kill $SERVER_PID 2>/dev/null; wait $SERVER_PID 2>/dev/null; rm -f "$PORT_FILE"' EXIT

for _ in {1..300}; do [[ -s "$PORT_FILE" ]] && break; sleep 0.1; done
URL="http://127.0.0.1:$(cat "$PORT_FILE")"
for _ in {1..300}; do curl -sS "$URL/health" -o /dev/null 2>/dev/null && break; sleep 0.1; done

# A query that waits for the server is stopped by `timeout`, not by the timeout of the connection.
CLIENT="timeout 120 $CLICKHOUSE_CLIENT"
WAIT="http_receive_timeout = 600"
# Larger than the number of rows, so nothing but the time can end a block.
NO_LIMITS="max_block_size = 65409, input_format_max_block_size_bytes = 0"
SSE="framing_input_format = 'EventStream'"

for case in \
    "endless/sse JSONEachRow" "endless/clickhouse JSONEachRow" "endless/ndjson JSONEachRow" \
    "endless/compact JSONCompactEachRow" "endless/compact JSONCompactStringsEachRow" \
    "split/ndjson JSONEachRow" "split/compact JSONCompactEachRow" "blank/ndjson JSONEachRow" "blank/compact JSONCompactEachRow"
do
    read -r path format <<< "$case"
    framing=$SSE
    [[ $path == */ndjson || $path == */compact ]] && framing="framing_input_format = 'None'"

    echo "--- rows of an endless stream, $case"
    # The filter does not let the source know about the limit. A read through other servers can hold a block back.
    $CLIENT --query "
        SELECT * FROM (SELECT x FROM url('$URL/$path', $format, 'x UInt8') WHERE x > 0) LIMIT 3
        SETTINGS input_format_max_block_wait_ms = 100, input_format_connection_handling = 1, $framing, $NO_LIMITS, $WAIT,
            parallel_replicas_for_cluster_engines = 0" || echo "FAIL: $?"
done

echo "--- an endless stream into a table"
$CLIENT --query "CREATE TABLE stream (x UInt8) ENGINE = MergeTree ORDER BY x"
QUERY_ID="${CLICKHOUSE_DATABASE}_insert"
$CLIENT --query_id "$QUERY_ID" --query "
    INSERT INTO stream SELECT x FROM url('$URL/endless/sse', JSONEachRow, 'x UInt8')
    SETTINGS input_format_max_block_wait_ms = 100, input_format_connection_handling = 1, $SSE, $NO_LIMITS, $WAIT,
        min_insert_block_size_rows = 0, min_insert_block_size_bytes = 0, max_insert_threads = 1, async_insert = 0,
        parallel_replicas_for_cluster_engines = 0" >/dev/null 2>&1 &
QUERY_PID=$!
for _ in {1..300}; do [[ $($CLIENT --query "SELECT count() FROM stream") == 3 ]] && break; sleep 0.1; done
$CLIENT --query "SELECT x FROM stream ORDER BY x"
$CLIENT --query "KILL QUERY WHERE query_id = '$QUERY_ID' SYNC FORMAT Null"
wait $QUERY_PID
$CLIENT --query "DROP TABLE stream"

echo "--- the output of a read that ends blocks by time is not parallelized"
for wait_ms in 0 100
do
    $CLIENT --query "
        SELECT countIf(explain LIKE '%Resize%') > 0
        FROM (EXPLAIN PIPELINE SELECT x FROM url('$URL/endless/sse', JSONEachRow, 'x UInt8') WHERE x > 0)
        SETTINGS input_format_max_block_wait_ms = $wait_ms, input_format_connection_handling = 1, $SSE, max_threads = 4,
            use_concurrency_control_for_max_threads = 0, parallelize_output_from_storages = 1, parallel_replicas_for_cluster_engines = 0"
done

echo "--- the schema of an endless stream"
for kind in sse clickhouse
do
    $CLIENT --query "DESCRIBE url('$URL/endless/$kind', JSONEachRow) SETTINGS $SSE, $WAIT" || echo "FAIL: $?"
done

echo "--- the limits by rows and by bytes"
for kind in sse clickhouse
do
    for limits in "max_block_size = 2, input_format_max_block_size_bytes = 0" "max_block_size = 65409, input_format_max_block_size_bytes = 3"
    do
        $CLIENT --query "SELECT count(), max(blockSize()) FROM url('$URL/finite/$kind', JSONEachRow, 'x UInt8') SETTINGS $SSE, $limits"
    done
done

echo "--- a wait that is longer than the clock can count"
$CLIENT --query "
    SELECT count(), max(blockSize()) FROM url('$URL/finite/sse', JSONEachRow, 'x UInt8')
    SETTINGS input_format_max_block_wait_ms = 18446744073709551615, input_format_connection_handling = 1, $SSE, $NO_LIMITS"

echo "--- a silent server does not hold the query"
TIMEOUT_PIDS=()
for behavior in silent partial header
do
    $CLIENT --query "
        SELECT x FROM url('$URL/$behavior/sse', JSONEachRow, 'x UInt8') FORMAT Null
        SETTINGS max_execution_time = 1, timeout_overflow_mode = 'throw', $SSE, $WAIT" 2>&1 | grep -o -m1 "TIMEOUT_EXCEEDED" &
    TIMEOUT_PIDS+=($!)
done
wait "${TIMEOUT_PIDS[@]}"
$CLIENT --query "
    SELECT x FROM url('$URL/silent/sse', JSONEachRow, 'x UInt8')
    SETTINGS max_execution_time = 1, timeout_overflow_mode = 'break', $SSE, $WAIT" || echo "FAIL: $?"
# The same while the structure is inferred.
$CLIENT --query "
    SELECT x FROM url('$URL/silent/sse', JSONEachRow)
    SETTINGS max_execution_time = 1, timeout_overflow_mode = 'break', $SSE, $WAIT" 2>&1 | grep -o -m1 "CANNOT_EXTRACT_TABLE_STRUCTURE"
$CLIENT --query "SELECT x FROM url('$URL/partial/sse', JSONEachRow, 'x UInt8') LIMIT 1 SETTINGS max_block_size = 1, $SSE, $WAIT" || echo "FAIL: $?"

QUERY_ID="${CLICKHOUSE_DATABASE}_silent"
$CLIENT --query_id "$QUERY_ID" --query "
    SELECT x FROM url('$URL/silent/sse/kill', JSONEachRow, 'x UInt8') SETTINGS $SSE, $WAIT" 2>&1 | grep -o -m1 "QUERY_WAS_CANCELLED" &
QUERY_PID=$!
for _ in {1..300}; do [[ $(curl -sS "$URL/requests/silent/sse/kill") == 1 ]] && break; sleep 0.1; done
$CLIENT --query "KILL QUERY WHERE query_id = '$QUERY_ID' SYNC FORMAT Null" || echo "FAIL: $?"
wait $QUERY_PID

echo "--- a client that resets its connection"
QUERY_ID="${CLICKHOUSE_DATABASE}_reset"
$CLICKHOUSE_CLIENT --query_id "$QUERY_ID" --query "
    SELECT x FROM url('$URL/endless/ndjson/reset', JSONEachRow, 'x UInt8')
    SETTINGS input_format_max_block_wait_ms = 100, input_format_connection_handling = 1, $WAIT,
        parallel_replicas_for_cluster_engines = 0" >/dev/null 2>&1 &
QUERY_PID=$!
disown $QUERY_PID
for _ in {1..300}; do [[ $(curl -sS "$URL/requests/endless/ndjson/reset") == 1 ]] && break; sleep 0.1; done
# The connection is reset, not closed, if the client leaves packets unread.
kill -STOP $QUERY_PID
sleep 1
kill -KILL $QUERY_PID
for _ in {1..300}; do [[ $($CLIENT --query "SELECT count() FROM system.processes WHERE query_id = '$QUERY_ID'" 2>/dev/null) == 0 ]] && break; sleep 0.1; done
$CLIENT --query "SELECT count() FROM system.processes WHERE query_id = '$QUERY_ID'"

echo "--- an interrupted stream is not read again from the start"
$CLIENT --query "SELECT x FROM url('$URL/interrupted/sse', JSONEachRow, 'x UInt8') SETTINGS $SSE, $NO_LIMITS, input_format_connection_handling = 1"
curl -sS "$URL/requests/interrupted/sse"
echo
$CLIENT --query "
    SELECT x FROM url('$URL/interrupted/sse/error', JSONEachRow, 'x UInt8') FORMAT Null
    SETTINGS $SSE, $NO_LIMITS, input_format_connection_handling = 0" 2>&1 | grep -o -m1 "The event stream was interrupted"
curl -sS "$URL/requests/interrupted/sse/error"
echo

echo "--- the wait needs the handling of the connection"
$CLIENT --query "
    SELECT x FROM url('$URL/finite/sse', JSONEachRow, 'x UInt8')
    SETTINGS $SSE, input_format_max_block_wait_ms = 100, input_format_connection_handling = 0" 2>&1 \
    | grep -o -m1 "Setting 'input_format_max_block_wait_ms' requires 'input_format_connection_handling' to be enabled"
