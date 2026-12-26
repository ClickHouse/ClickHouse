#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: needs Avro

# A Confluent schema registry request is retried only when it failed at the transport level
# (src/Processors/Formats/Impl/AvroConfluentSchemaRegistry.cpp:96-98): a socket timeout and the HTTP
# statuses 408, 429 and 5xx are transient, every other answer is fatal at the first attempt. A status
# of 600 is above 500 and still outside the 5xx range, so it is fatal too.
# With `format_avro_schema_registry_max_retries = 1` the user-visible difference is the number of
# requests the registry receives: two for a retried failure, one for a fatal one.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

PORT_FIFO="${CLICKHOUSE_TMP}/avro_registry_port_${CLICKHOUSE_DATABASE}.fifo"
rm -f "$PORT_FIFO"
mkfifo "$PORT_FIFO"

# How long the `stall` case keeps its answer back: several times the receive timeout of one second.
STALL_SECONDS=5

# The registry mock. The first path segment of a request is the case: it counts the request and
# answers with that HTTP status, while `stall` answers only after the client gave up. `/counts/<case>`
# reports a counter. The kernel picks the port, and it is printed once the socket is bound, so the
# queries below cannot race the start of the server. Its own log goes nowhere: a client that ran into
# its timeout leaves a broken pipe behind, and the test asserts the answers, not the mock.
python3 -c "
import threading, time
from http.server import ThreadingHTTPServer, BaseHTTPRequestHandler

counts = {}
lock = threading.Lock()
stall_seconds = float('$STALL_SECONDS')

class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        parts = self.path.strip('/').split('/')
        if parts[0] == 'counts':
            with lock:
                taken = counts.get(parts[1], 0)
            self.answer(200, str(taken).encode())
            return
        with lock:
            counts[parts[0]] = counts.get(parts[0], 0) + 1
        if parts[0] == 'stall':
            time.sleep(stall_seconds)
            self.answer(200, b'{}')
            return
        self.answer(int(parts[0]), b'{}')

    def answer(self, status, body):
        try:
            self.send_response(status)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Content-Length', str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        except OSError:
            pass

    def log_message(self, *args):
        pass

server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
print(server.server_address[1], flush=True)
server.serve_forever()
" > "$PORT_FIFO" 2>/dev/null &
SERVER_PID=$!
trap 'kill $SERVER_PID 2>/dev/null; rm -f "$PORT_FIFO"' EXIT
read -r PORT < "$PORT_FIFO"

# One retry, and no waiting between the attempts. The connection and send timeouts are generous, so
# that only the case that asks for it runs into a timeout.
RETRY_SETTINGS="format_avro_schema_registry_max_retries = 1,
    format_avro_schema_registry_retry_initial_backoff_ms = 1,
    format_avro_schema_registry_connection_timeout = 60,
    format_avro_schema_registry_send_timeout = 60"

# Prints the error code name the query failed with and how many requests the registry received.
check() {
    local case=$1 receive_timeout=$2 name
    name=$(${CLICKHOUSE_CLIENT} -q "SELECT * FROM format(AvroConfluent, 'x Int64', unhex('000000000100'))
        SETTINGS format_avro_schema_registry_url = 'http://127.0.0.1:${PORT}/${case}', ${RETRY_SETTINGS},
        format_avro_schema_registry_receive_timeout = ${receive_timeout}" 2>&1 |
        grep -o -m1 -E 'SOCKET_TIMEOUT|RECEIVED_ERROR_[A-Z_]+')
    echo "$case $name requests=$(${CLICKHOUSE_CURL} -s "http://127.0.0.1:${PORT}/counts/${case}")"
}

check stall 1
check 408 60
check 429 60
check 503 60
check 600 60
