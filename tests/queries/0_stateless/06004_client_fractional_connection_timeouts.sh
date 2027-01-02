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

# A secure test run sets `CLICKHOUSE_PORT_TCP` to the TLS port. The proxy needs plaintext
# to recognize the query, so ask the server for its plain TCP port in that case.
plain_port=$CLICKHOUSE_PORT_TCP
if [[ " $CLICKHOUSE_CLIENT_OPT " == *" --secure "* ]]; then
    plain_port=$($CLICKHOUSE_CLIENT --query "SELECT tcpPort()")
fi

# A receive timeout of 2^32 seconds plus 1 ms can wrap to 1 ms in `poll`. Split a query
# response after its first byte so that the next read has to wait. The handshake uses a different
# timeout, so arm the delay only after seeing the query on the plaintext connection.
# Use the bare binary because `$CLICKHOUSE_CLIENT` can already name a working host and port.
read -ra client_command <<< "$CLICKHOUSE_CLIENT_BINARY"
python3 - "$CLICKHOUSE_HOST" "$plain_port" "${client_command[@]}" \
    --no-secure --host=127.0.0.1 --database="$CLICKHOUSE_DATABASE" \
    --receive_timeout=4294967296.001 --query "SELECT 1" <<'PY'
import select
import socket
import subprocess
import sys
import time


def relay(client, server):
    request = b''
    delayed = False
    while True:
        ready, _, _ = select.select([client, server], [], [], 30)
        if not ready:
            raise TimeoutError('No traffic through the proxy')
        for src in ready:
            data = src.recv(65536)
            if not data:
                if not delayed:
                    raise RuntimeError('The proxy did not delay a query response')
                return
            if src is client:
                request += data
                server.sendall(data)
            else:
                if not delayed and b'SELECT 1' in request:
                    client.sendall(data[:1])
                    time.sleep(0.2)
                    data = data[1:]
                    delayed = True
                client.sendall(data)


with socket.create_server(('127.0.0.1', 0)) as listener:
    listener.settimeout(30)
    port = listener.getsockname()[1]
    with subprocess.Popen([*sys.argv[3:], f'--port={port}'], stdin=subprocess.DEVNULL) as process:
        try:
            client, _ = listener.accept()
            with client, socket.create_connection((sys.argv[1], int(sys.argv[2])), timeout=30) as server:
                relay(client, server)
            sys.exit(process.wait(timeout=30))
        finally:
            if process.poll() is None:
                process.kill()
PY
