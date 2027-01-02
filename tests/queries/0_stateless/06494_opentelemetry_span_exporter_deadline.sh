#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: the test starts its own server and a receiver; the fast test limits a test to 15 seconds.

# An OTLP/HTTP endpoint that sends its response in a trickle does not hold the exporter past `timeout_milliseconds`,
# nor the server at its stop: the request is given up at the deadline, and so is the one tried at the stop.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}_opentelemetry_span_exporter_deadline"
rm -rf "$DIR"
mkdir -p "$DIR/data"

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
# many bytes it sent before the exporter closed the connection. Takes a port of the system and prints it.
python3 -u - "$DIR" <<'EOF' > "$DIR/receiver.port" 2> "$DIR/receiver.log" &
import http.server, os, sys, time

directory = sys.argv[1]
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

server = http.server.HTTPServer(("127.0.0.1", 0), Handler)
print(server.server_address[1], flush=True)
server.serve_forever()
EOF
RECEIVER_PID=$!

finish()
{
    [ -n "$SERVER_PID" ] && kill "$SERVER_PID" 2>/dev/null && wait "$SERVER_PID" 2>/dev/null
    [ -n "$RECEIVER_PID" ] && kill "$RECEIVER_PID" 2>/dev/null && wait "$RECEIVER_PID" 2>/dev/null
    rm -rf "$DIR"
}
trap finish EXIT

# Prints the reason, whether the server has already exited, and the tails of the logs.
fail()
{
    echo "$1"
    { [ -z "$SERVER_PID" ] || kill -0 "$SERVER_PID" 2>/dev/null; } || echo "(the server exited before the test stopped it)"
    tail -n 40 "$DIR/stdout.log" "$DIR/server.log" "$DIR/receiver.log" 2>/dev/null
    exit 1
}

# The port is printed once the receiver listens.
wait_for 20 test -s "$DIR/receiver.port" || fail "the receiver did not start:"
RECEIVER_PORT=$(cat "$DIR/receiver.port")

# The system picks the port of the server: a port picked here could be taken by another test before the server binds it.
cat > "$DIR/config.xml" <<EOF
<clickhouse>
    <logger><level>information</level><log>$DIR/server.log</log><console>0</console><async>true</async></logger>
    <listen_host>127.0.0.1</listen_host>
    <tcp_port>0</tcp_port>
    <path>$DIR/data/</path>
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

# The port and the readiness are read from the log of the server.
PORT=
for _ in {1..1200}; do
    PORT=$(grep -oE 'Listening for native protocol \(tcp\): 127\.0\.0\.1:[0-9]+' "$DIR/server.log" 2>/dev/null | head -n1 | grep -oE '[0-9]+$')
    [ -n "$PORT" ] && grep -q 'Ready for connections' "$DIR/server.log" 2>/dev/null && break
    kill -0 "$SERVER_PID" 2>/dev/null || break
    sleep 0.1
done
[ -n "$PORT" ] && grep -q 'Ready for connections' "$DIR/server.log" 2>/dev/null || fail "the server did not start:"

T1=0af7651916cd43dd8448eb211c80319c
S1=b7ad6b7169203331
"$CLICKHOUSE_BINARY" client --host 127.0.0.1 --port "$PORT" --opentelemetry-traceparent "00-$T1-$S1-01" --query "SELECT 1"

# The exporter gives the request up at its deadline.
wait_for 60 test -s "$DIR/trickled" || fail "the exporter did not give the request up:"
kill -0 "$SERVER_PID" 2>/dev/null || fail "cannot stop the server:"
kill "$SERVER_PID"
wait "$SERVER_PID"
code=$?
SERVER_PID=
[ "$code" = 0 ] || fail "the server exited with code $code at its stop:"
echo "server exit code: $code"

# The receiver notices the closed connection of the request tried at the stop a little later.
two_trickles()
{
    [ "$(wc -l < "$DIR/trickled")" -ge 2 ]
}
wait_for 20 two_trickles || fail "the request tried at the stop was not given up:"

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
