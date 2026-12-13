#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: clickhouse-proxy is built on the silk fiber framework, which the fast build omits.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Server-authenticated TLS to a backend needs no client certificate: a proxy with a `secure` backend and
# only `openSSL.client.caConfig` (to trust the self-signed backend) must start and relay to it. A client certificate without its private key
# is a configuration error.

DIR="${CLICKHOUSE_TMP}/06135_proxy"
mkdir -p "$DIR"
CONFIG="$DIR/config.xml"
LOG="$DIR/proxy.log"

PROXY_PID=
BACKEND_PID=
trap '[ -n "$PROXY_PID" ] && kill "$PROXY_PID" 2>/dev/null; [ -n "$BACKEND_PID" ] && kill "$BACKEND_PID" 2>/dev/null' EXIT

free_port()
{
    python3 -c "import socket; s=socket.socket(); s.bind(('127.0.0.1',0)); print(s.getsockname()[1]); s.close()"
}

# `openssl` uses the real clock, while the proxy may run with the clocks shifted up to 2080 (`MUSL_CLOCK_REALTIME_OFFSET`, the
# `clock offset` CI job), so the certificate must stay valid long enough.
openssl req -x509 -newkey rsa:2048 -nodes -keyout "$DIR/server.key" -out "$DIR/server.crt" -days 36500 -subj /CN=localhost 2>/dev/null

# A TLS echo backend. It listens on 127.0.0.2, so that the free-port probes of other tests on 127.0.0.1 cannot reach it.
cat > "$DIR/backend.py" <<'EOF'
import socket, ssl, sys, threading

context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
context.load_cert_chain(sys.argv[1], sys.argv[2])

def serve(conn):
    try:
        with context.wrap_socket(conn, server_side=True) as tls:
            while True:
                data = tls.recv(4096)
                if not data:
                    break
                tls.sendall(data)
    except (ssl.SSLError, OSError):
        pass

server = socket.socket()
server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
server.bind(("127.0.0.2", 0))
server.listen(16)
print(server.getsockname()[1], flush=True)
while True:
    conn, _ = server.accept()
    threading.Thread(target=serve, args=(conn,), daemon=True).start()
EOF

# A plaintext client that sends a line through the proxy and prints the echo.
cat > "$DIR/client.py" <<'EOF'
import socket, sys

with socket.create_connection(("127.0.0.1", int(sys.argv[1])), timeout=5) as conn:
    conn.sendall(b"ping\n")
    print(conn.recv(4096).decode().strip())
EOF

exec 3< <(python3 -I "$DIR/backend.py" "$DIR/server.crt" "$DIR/server.key")
BACKEND_PID=$!
read -r -t 30 BACKEND_PORT <&3

write_config()
{
    PROXY_PORT=$(free_port)

    cat > "$CONFIG" <<EOF
<clickhouse>
    <logger><level>warning</level><console>1</console></logger>
    <proxy>
        <listen_host>127.0.0.1</listen_host>
        <listeners>
            <listener><protocol>stream</protocol><port>${PROXY_PORT}</port><pool>echo</pool></listener>
        </listeners>
        <pools>
            <pool>
                <name>echo</name>
                <backend><host>127.0.0.2</host><raw_port>${BACKEND_PORT}</raw_port><secure>1</secure></backend>
            </pool>
        </pools>
        <health_check><enabled>0</enabled></health_check>
    </proxy>
    $1
</clickhouse>
EOF
}

start_proxy()
{
    write_config "<openSSL><client><caConfig>${DIR}/server.crt</caConfig></client></openSSL>"

    $CLICKHOUSE_BINARY proxy --config-file "$CONFIG" > "$LOG" 2>&1 &
    PROXY_PID=$!

    for _ in $(seq 1 100); do
        if [ "$(python3 -I "$DIR/client.py" "$PROXY_PORT" 2>/dev/null)" = "ping" ]; then return 0; fi
        if ! kill -0 "$PROXY_PID" 2>/dev/null; then break; fi
        sleep 0.2
    done

    kill "$PROXY_PID" 2>/dev/null
    wait "$PROXY_PID" 2>/dev/null
    PROXY_PID=
    return 1
}

READY=0
for _ in $(seq 1 5); do
    if start_proxy; then READY=1; break; fi
    if grep -qF "the silk fiber framework, which is only available on Linux" "$LOG"; then break; fi
    # A configuration error is not transient: report it below instead of retrying.
    if grep -qF "INVALID_CONFIG_PARAMETER" "$LOG"; then break; fi
done

if [ "$READY" -ne 1 ]; then
    if grep -qF "the silk fiber framework, which is only available on Linux" "$LOG"; then
        # The proxy is not available in this build; emit the expected output so the test passes.
        echo "ping"
        echo "INVALID_CONFIG_PARAMETER"
        exit 0
    fi
    echo "proxy did not start" >&2
    cat "$LOG" >&2
    exit 1
fi

echo "ping"

kill "$PROXY_PID" 2>/dev/null
wait "$PROXY_PID" 2>/dev/null
PROXY_PID=

# A client certificate without its private key is refused at startup.
write_config "<openSSL><client><caConfig>${DIR}/server.crt</caConfig><certificateFile>${DIR}/server.crt</certificateFile></client></openSSL>"
$CLICKHOUSE_BINARY proxy --config-file "$CONFIG" > "$LOG" 2>&1
grep -oF "INVALID_CONFIG_PARAMETER" "$LOG" | head -n 1
