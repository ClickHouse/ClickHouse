#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: the test starts its own server and a receiver; the fast test limits a test to 15 seconds.

# An endpoint given by a host name works like one given by an address: the name is resolved within the timeout of the
# request, the request goes to the resolved address, and its `Host` header carries the name.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}_opentelemetry_span_exporter_hostname"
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

# Answers 200 to every request and writes its `Host` header, one line per request. Listens on the loopback for both
# address families, as `localhost` may resolve to either. Takes a port of the system and prints it.
python3 -u - "$DIR" <<'EOF' > "$DIR/receiver.port" 2> "$DIR/receiver.log" &
import http.server, os, socket, socketserver, sys

directory = sys.argv[1]

class Handler(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def do_POST(self):
        self.rfile.read(int(self.headers.get("Content-Length", 0)))
        with open(os.path.join(directory, "hosts"), "a") as f:
            f.write(self.headers.get("Host", "") + "\n")
        self.send_response(200)
        self.send_header("Content-Length", "0")
        self.end_headers()

    def address_string(self):
        # Without the reverse lookup of the address of the client.
        return self.client_address[0]

    def log_message(self, *args):
        pass

class Server(http.server.HTTPServer):
    address_family = socket.AF_INET6

    def server_bind(self):
        self.socket.setsockopt(socket.IPPROTO_IPV6, socket.IPV6_V6ONLY, 0)
        socketserver.TCPServer.server_bind(self)

try:
    server = Server(("::", 0), Handler)
except OSError:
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

cat > "$DIR/config.xml" <<EOF
<clickhouse>
    <logger><level>information</level><log>$DIR/server.log</log><console>0</console><async>true</async></logger>
    <listen_host>127.0.0.1</listen_host>
    <tcp_port>0</tcp_port>
    <path>$DIR/data/</path>
    <opentelemetry_span_log/>
    <opentelemetry_exporter>
        <endpoint>http://localhost:$RECEIVER_PORT/v1/traces</endpoint>
        <flush_interval_milliseconds>100</flush_interval_milliseconds>
        <timeout_milliseconds>5000</timeout_milliseconds>
    </opentelemetry_exporter>
    <users><default><password></password><profile>default</profile><quota>default</quota></default></users>
    <profiles><default/></profiles>
    <quotas><default/></quotas>
</clickhouse>
EOF
"$CLICKHOUSE_BINARY" server --config-file "$DIR/config.xml" </dev/null > "$DIR/stdout.log" 2>&1 &
SERVER_PID=$!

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

# The receiver has the request.
wait_for 60 test -s "$DIR/hosts" || fail "the receiver got no request:"
kill -0 "$SERVER_PID" 2>/dev/null || fail "cannot stop the server:"
kill "$SERVER_PID"
wait "$SERVER_PID"
code=$?
SERVER_PID=
[ "$code" = 0 ] || fail "the server exited with code $code at its stop:"
echo "server exit code: $code"

REQUESTS=$(wc -l < "$DIR/hosts" | tr -d ' ')
[ "$REQUESTS" -ge 1 ] || fail "the receiver got no request:"
HOSTS=$(cut -d: -f1 "$DIR/hosts" | sort -u | tr '\n' ' ' | sed 's/ $//')
RETRY_WARNINGS=$(grep -c "Cannot export" "$DIR/server.log")
[ "$HOSTS" = "localhost" ] || fail "the Host header of the requests is '$HOSTS', not the host name of the endpoint:"
[ "$RETRY_WARNINGS" = 0 ] || fail "the exporter could not export to the endpoint given by the host name:"

echo "requests: 1 or more; the Host header of every request: $HOSTS, port aside"
echo "retry warnings in the server log: $RETRY_WARNINGS"
