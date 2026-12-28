#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: the test starts its own server and a receiver; the fast test limits a test to 15 seconds.

# When the server stops while a request is in flight, the request is completed and one request more is sent: the spans
# queued meanwhile are not dropped.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}_opentelemetry_span_exporter_stop_in_flight"
rm -rf "$DIR"
mkdir -p "$DIR/data" "$DIR/requests"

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

# Stores every request. Holds the answer to the first one until the file `release` appears. Takes a port of the system
# and prints it.
python3 -u - "$DIR" <<'EOF' > "$DIR/receiver.port" 2> "$DIR/receiver.log" &
import gzip, http.server, os, sys, time

directory = sys.argv[1]

class Handler(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def do_POST(self):
        body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
        if self.headers.get("Content-Encoding") == "gzip":
            body = gzip.decompress(body)
        requests = os.path.join(directory, "requests")
        n = len(os.listdir(requests))
        with open(os.path.join(requests, str(n)), "wb") as f:
            f.write(body)
        if n == 0:
            while not os.path.exists(os.path.join(directory, "release")):
                time.sleep(0.05)
        self.send_response(200)
        self.send_header("Content-Length", "0")
        self.end_headers()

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
    <logger><level>debug</level><log>$DIR/server.log</log><console>0</console><async>true</async></logger>
    <listen_host>127.0.0.1</listen_host>
    <tcp_port>0</tcp_port>
    <path>$DIR/data/</path>
    <opentelemetry_span_log/>
    <opentelemetry_exporter>
        <endpoint>http://127.0.0.1:$RECEIVER_PORT/v1/traces</endpoint>
        <flush_interval_milliseconds>20</flush_interval_milliseconds>
        <timeout_milliseconds>30000</timeout_milliseconds>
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

client()
{
    "$CLICKHOUSE_BINARY" client --host 127.0.0.1 --port "$PORT" "$@"
}

TA=0af7651916cd43dd8448eb211c80319c
TB=0af7651916cd43dd8448eb211c80319d
S1=b7ad6b7169203331

client --opentelemetry-traceparent "00-$TA-$S1-01" --query "SELECT 1"
# The receiver holds the answer to the request of the first trace: the request is in flight.
wait_for 60 test -s "$DIR/requests/0" || fail "the first request did not reach the receiver:"
client --opentelemetry-traceparent "00-$TB-$S1-01" --query "SELECT 2"

# The answer is released once the stop has reached the system logs: their shutdown stops the exporter, a moment later.
kill "$SERVER_PID"
stopping()
{
    grep -q "Shutting down system logs" "$DIR/server.log" 2>/dev/null
}
wait_for 20 stopping || fail "the server did not reach the shutdown of the system logs:"
sleep 1
touch "$DIR/release"
wait "$SERVER_PID"
code=$?
SERVER_PID=
[ "$code" = 0 ] || fail "the server exited with code $code at its stop:"
echo "server exit code: $code"

# The request in flight is completed and one request more is sent: the second trace is in the latter.
requests=$(ls "$DIR/requests" | wc -l)
if [ "$requests" -ne 2 ] || grep -q "$TB" "$DIR/requests/0" || ! grep -q "$TB" "$DIR/requests/1"; then
    fail "requests: $requests; the second trace is in: $(grep -l "$TB" "$DIR/requests/"* 2>/dev/null | xargs -n1 basename 2>/dev/null | tr '\n' ' ')"
fi
echo "requests: 2; the trace queued during the request in flight is in the second"
