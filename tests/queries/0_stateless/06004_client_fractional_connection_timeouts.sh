#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Fractional and large values are accepted instead of being rejected during parsing.
$CLICKHOUSE_CLIENT --receive_timeout=300.5 --query "SELECT getSetting('receive_timeout')"
$CLICKHOUSE_CLIENT --receive_timeout=9999999999 --query "SELECT getSetting('receive_timeout')"

$CLICKHOUSE_LOCAL \
    --connect_timeout=1.5 \
    --send_timeout=2.5 \
    --receive_timeout=300.5 \
    --tcp_keep_alive_timeout=3.5 \
    --query "SELECT getSetting('connect_timeout'), getSetting('send_timeout'), getSetting('receive_timeout'), getSetting('tcp_keep_alive_timeout')"

$CLICKHOUSE_LOCAL --receive_timeout=9999999999 --query "SELECT getSetting('receive_timeout')"

# A large keepalive timeout must not wrap around into a value the kernel rejects.
$CLICKHOUSE_CLIENT --tcp_keep_alive_timeout=2147483648 --query "SELECT 1"

# A large receive timeout must not wrap around into a short one. The proxy forwards the first byte
# of the response to the query immediately and the rest after a delay, so a timeout truncated to a
# few milliseconds would expire before the response arrives. Handshake responses are not delayed:
# they are read with the handshake timeout, before the receive timeout is installed.
PROXY_PORT=$(python3 -c "
import socket
s = socket.socket()
s.bind(('127.0.0.1', 0))
print(s.getsockname()[1])
s.close()
")

# mktemp creates the file; remove it so that only the proxy can signal readiness by creating it.
READY_FILE=$(mktemp)
rm -f "$READY_FILE"

python3 - "$CLICKHOUSE_PORT_TCP" "$PROXY_PORT" "$READY_FILE" <<'PY' &
import socket
import sys
import threading
import time

upstream_port = int(sys.argv[1])
listen_port = int(sys.argv[2])
ready_file = sys.argv[3]

listener = socket.socket()
listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
listener.bind(('127.0.0.1', listen_port))
listener.listen(1)
with open(ready_file, 'w'):
    pass

client, _ = listener.accept()
upstream = socket.create_connection(('127.0.0.1', upstream_port))


armed = False


def forward_requests():
    global armed
    pending = b''
    try:
        while True:
            data = client.recv(65536)
            if not data:
                break
            if not armed:
                pending += data
                if b'SELECT' in pending:
                    armed = True
                    pending = b''
            upstream.sendall(data)
    except OSError:
        pass
    try:
        upstream.shutdown(socket.SHUT_WR)
    except OSError:
        pass


threading.Thread(target=forward_requests, daemon=True).start()

try:
    while True:
        data = upstream.recv(65536)
        if not data:
            break
        if armed and len(data) > 1:
            armed = False
            client.sendall(data[:1])
            time.sleep(0.2)
            client.sendall(data[1:])
        else:
            client.sendall(data)
except OSError:
    pass
PY
PROXY_PID=$!

for _ in $(seq 1 100); do
    [ -e "$READY_FILE" ] && break
    sleep 0.05
done

if [ ! -e "$READY_FILE" ]; then
    echo "The proxy failed to start" >&2
    kill "$PROXY_PID" 2>/dev/null
    exit 1
fi

$CLICKHOUSE_CLIENT --host=127.0.0.1 --port="$PROXY_PORT" --receive_timeout=4294967296.001 --query "SELECT 1"

kill "$PROXY_PID" 2>/dev/null
wait "$PROXY_PID" 2>/dev/null
rm -f "$READY_FILE"
