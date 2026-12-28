#!/usr/bin/env bash

# An OTLP/HTTP endpoint that sends its response in a trickle does not hold the exporter past `timeout_milliseconds`,
# nor the server at its stop: the request is given up at the deadline, and so is the one tried at the stop.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}_opentelemetry_span_exporter_deadline"
rm -rf "$DIR"
mkdir -p "$DIR/data"

free_port()
{
    python3 -c "
import socket
s = socket.socket()
s.bind(('127.0.0.1', 0))
print(s.getsockname()[1])
s.close()
"
}

wait_for()
{
    local deadline=$((SECONDS + $1))
    shift
    while [ $SECONDS -lt $deadline ]; do
        "$@" && return 0
        sleep 0.1
    done
    return 1
}

# Reads the request, answers 200, then trickles the header one byte in 50 ms for 10 seconds. Per request, records how
# many bytes it sent before the exporter closed the connection.
RECEIVER_PORT=$(free_port)
python3 - "$DIR" "$RECEIVER_PORT" <<'EOF' > "$DIR/receiver.log" 2>&1 &
import http.server, os, sys, time

directory, port = sys.argv[1], int(sys.argv[2])
trickle_bytes = 200

class Handler(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def do_POST(self):
        self.rfile.read(int(self.headers.get("Content-Length", 0)))
        sent = 0
        try:
            self.connection.sendall(b"HTTP/1.1 200 OK\r\nX-Slow: ")
            for _ in range(trickle_bytes):
                self.connection.sendall(b"a")
                sent += 1
                time.sleep(0.05)
            self.connection.sendall(b"\r\nContent-Length: 0\r\n\r\n")
        except OSError:
            # The exporter closed the connection.
            pass
        with open(os.path.join(directory, "trickled"), "a") as f:
            f.write(f"{sent}\n")
        self.close_connection = True

    def log_message(self, *args):
        pass

http.server.HTTPServer(("127.0.0.1", port), Handler).serve_forever()
EOF
RECEIVER_PID=$!

PORT=$(free_port)
cat > "$DIR/config.xml" <<EOF
<clickhouse>
    <logger><level>information</level><log>$DIR/server.log</log><console>0</console><async>true</async></logger>
    <path>$DIR/data/</path>
    <tcp_port>$PORT</tcp_port>
    <opentelemetry_span_log/>
    <opentelemetry_exporter>
        <endpoint>http://127.0.0.1:$RECEIVER_PORT/v1/traces</endpoint>
        <flush_interval_milliseconds>100</flush_interval_milliseconds>
        <timeout_milliseconds>500</timeout_milliseconds>
    </opentelemetry_exporter>
    <users><default><password></password><profile>default</profile><quota>default</quota></default></users>
    <profiles><default/></profiles>
    <quotas><default/></quotas>
</clickhouse>
EOF

"$CLICKHOUSE_BINARY" server --config-file "$DIR/config.xml" </dev/null > "$DIR/stdout.log" 2>&1 &
SERVER_PID=$!

function finish()
{
    [ -n "$SERVER_PID" ] && kill "$SERVER_PID" 2>/dev/null && wait "$SERVER_PID" 2>/dev/null
    [ -n "$RECEIVER_PID" ] && kill "$RECEIVER_PID" 2>/dev/null && wait "$RECEIVER_PID" 2>/dev/null
    rm -rf "$DIR"
}
trap finish EXIT

if ! wait_for 90 "$CLICKHOUSE_BINARY" client --port "$PORT" --query "SELECT 1" > /dev/null 2>&1; then
    echo "the server did not start:"
    tail -n 20 "$DIR/stdout.log" "$DIR/server.log" 2>/dev/null
    exit 1
fi

T1=0af7651916cd43dd8448eb211c80319c
S1=b7ad6b7169203331
"$CLICKHOUSE_BINARY" client --port "$PORT" --opentelemetry-traceparent "00-$T1-$S1-01" --query "SELECT 1"

# The exporter gives the request up at its deadline.
if ! wait_for 60 test -s "$DIR/trickled"; then
    echo "the exporter did not give the request up:"
    tail -n 20 "$DIR/server.log" "$DIR/receiver.log"
    exit 1
fi

kill "$SERVER_PID"
wait "$SERVER_PID"
echo "server exit code: $?"
SERVER_PID=

# The receiver notices the closed connection of the request tried at the stop a little later.
two_trickles()
{
    [ "$(wc -l < "$DIR/trickled")" -ge 2 ]
}
if ! wait_for 20 two_trickles; then
    echo "the request tried at the stop was not given up:"
    tail -n 20 "$DIR/server.log" "$DIR/receiver.log"
    exit 1
fi

DROPPED="Dropped .* spans: the server is stopping and the OTLP endpoint does not accept them"
echo "retry warnings about the timeout in the server log: $(grep -c "Cannot export .* will retry: Timeout" "$DIR/server.log")"
echo "warnings about the spans dropped at the stop: $(grep -c "$DROPPED" "$DIR/server.log")"
python3 - "$DIR" <<'EOF'
import os, sys

with open(os.path.join(sys.argv[1], "trickled")) as f:
    counts = [int(line) for line in f.read().split()]
# The request and the one tried at the stop. About 10 bytes fit into the deadline of 500 ms; 40 is two seconds.
assert len(counts) >= 2, counts
assert all(count <= 40 for count in counts), counts
print("requests given up at the deadline, before the headers were complete: 2 or more")
EOF
