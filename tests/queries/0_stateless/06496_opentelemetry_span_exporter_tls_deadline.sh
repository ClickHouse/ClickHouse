#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: the test starts its own server and a receiver; the fast test limits a test to 15 seconds.

# An `https` endpoint that sends its response as one TLS record in a trickle does not hold the exporter past
# `timeout_milliseconds`: the deadline holds between the reads of the record too.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}_opentelemetry_span_exporter_tls_deadline"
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
    tail -n 40 "$DIR/stdout.log" "$DIR/server.log" "$DIR/receiver.log" "$DIR/openssl.log" 2>/dev/null
    exit 1
}

# A certificate for 127.0.0.1 that is its own CA, valid for a hundred years: `openssl` issues it by the clock of the
# machine, and the server verifies it by its own clock, which a job of the CI shifts by decades.
openssl req -x509 -newkey rsa:2048 -nodes -keyout "$DIR/key.pem" -out "$DIR/cert.pem" -days 36500 -subj "/CN=127.0.0.1" \
    -addext "subjectAltName=IP:127.0.0.1" -addext "basicConstraints=critical,CA:TRUE" > "$DIR/openssl.log" 2>&1
[ -s "$DIR/cert.pem" ] || fail "openssl did not make the certificate:"

# Reads the request over TLS, then sends the whole answer as one TLS record in pieces of 25 bytes in 50 ms. Per request,
# records how many bytes it sent before the exporter closed the connection. Takes a port of the system and prints it.
python3 -u - "$DIR" <<'EOF' > "$DIR/receiver.port" 2> "$DIR/receiver.log" &
import os, socket, ssl, sys, time

directory = sys.argv[1]
padding = 2000

context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
context.load_cert_chain(os.path.join(directory, "cert.pem"), os.path.join(directory, "key.pem"))
server = socket.socket()
server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
server.bind(("127.0.0.1", 0))
server.listen(8)
print(server.getsockname()[1], flush=True)

def send_encrypted(conn, outgoing):
    data = outgoing.read()
    while data:
        conn.sendall(data)
        data = outgoing.read()

def read_tls(conn, incoming, outgoing, obj, size):
    while True:
        try:
            return obj.read(size)
        except ssl.SSLWantReadError:
            send_encrypted(conn, outgoing)
            data = conn.recv(16384)
            if not data:
                raise EOFError
            incoming.write(data)

def read_request(conn, incoming, outgoing, obj):
    buf = b""
    while b"\r\n\r\n" not in buf:
        buf += read_tls(conn, incoming, outgoing, obj, 65536)
    head, _, rest = buf.partition(b"\r\n\r\n")
    length = next(int(line.split(b":", 1)[1]) for line in head.split(b"\r\n") if line.lower().startswith(b"content-length"))
    while len(rest) < length:
        rest += read_tls(conn, incoming, outgoing, obj, 65536)

while True:
    conn, _ = server.accept()
    incoming, outgoing = ssl.MemoryBIO(), ssl.MemoryBIO()
    obj = context.wrap_bio(incoming, outgoing, server_side=True)
    try:
        while True:
            try:
                obj.do_handshake()
                break
            except ssl.SSLWantReadError:
                send_encrypted(conn, outgoing)
                data = conn.recv(16384)
                if not data:
                    raise EOFError
                incoming.write(data)
        send_encrypted(conn, outgoing)
        read_request(conn, incoming, outgoing, obj)
        obj.write(b"HTTP/1.1 200 OK\r\nX-Padding: " + b"a" * padding + b"\r\nContent-Length: 0\r\n\r\n")
        record = outgoing.read()
        sent = 0
        try:
            for pos in range(0, len(record), 25):
                conn.sendall(record[pos:pos + 25])
                sent = min(pos + 25, len(record))
                time.sleep(0.05)
        except OSError:
            # The exporter closed the connection.
            pass
        with open(os.path.join(directory, "trickled"), "a") as f:
            f.write(f"{sent} of {len(record)}\n")
    except (OSError, EOFError, ssl.SSLError):
        pass
    conn.close()
EOF
RECEIVER_PID=$!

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
        <endpoint>https://127.0.0.1:$RECEIVER_PORT/v1/traces</endpoint>
        <ca_path>$DIR/cert.pem</ca_path>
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

# The exporter gives the request up at its deadline, far before the record is complete.
wait_for 60 test -s "$DIR/trickled" || fail "the exporter did not give the request up:"
python3 - "$DIR" <<'EOF' || fail "the request waited for the whole TLS record:"
import sys
with open(sys.argv[1] + "/trickled") as f:
    sent, record = map(int, f.readline().split(" of "))
sys.exit(0 if sent * 2 <= record else 1)
EOF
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
    trickles = [tuple(map(int, line.split(" of "))) for line in f.read().splitlines()]
# The request and the one tried at the stop: each was given up within about 500 ms of 25 bytes in 50 ms, i.e. far
# before the record of about 2000 bytes was complete.
assert len(trickles) >= 2, trickles
assert all(sent * 2 <= record for sent, record in trickles), trickles
print("requests given up at the deadline, before the TLS record was complete: 2 or more")
EOF
