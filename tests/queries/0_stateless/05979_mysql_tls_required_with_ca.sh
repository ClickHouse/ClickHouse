#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: the fast test is built with `ENABLE_LIBRARIES=0`, so it has no MySQL client.

# With a CA configured, a MySQL server that does not offer TLS (or a greeting with the TLS capability
# removed on the way) must not get the handshake response with the user and the password.
# A fake MySQL server greets without `CLIENT_SSL` and records the user of every handshake response.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

STUB="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_mysql_stub.py"
LOG="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_mysql_stub.log"

cat > "$STUB" <<'PYEOF'
import socket
import struct
import sys

PORT = int(sys.argv[1])
LOG = sys.argv[2]

# `CLIENT_LONG_PASSWORD | CLIENT_LONG_FLAG | CLIENT_CONNECT_WITH_DB | CLIENT_PROTOCOL_41
# | CLIENT_TRANSACTIONS | CLIENT_SECURE_CONNECTION | CLIENT_PLUGIN_AUTH`, without `CLIENT_SSL`.
CAPABILITIES = 0x1 | 0x4 | 0x8 | 0x200 | 0x2000 | 0x8000 | 0x80000


def recv_exact(sock, size):
    data = b""
    while len(data) < size:
        chunk = sock.recv(size - len(data))
        if not chunk:
            return None
        data += chunk
    return data


def handshake_packet():
    payload = b"\x0a" + b"8.0.0-fake\x00" + struct.pack("<I", 1) + bytes(range(1, 9)) + b"\x00"
    payload += struct.pack("<H", CAPABILITIES & 0xFFFF) + bytes([33]) + struct.pack("<H", 2)
    payload += struct.pack("<H", CAPABILITIES >> 16) + bytes([21]) + b"\x00" * 10
    payload += bytes(range(9, 21)) + b"\x00" + b"mysql_native_password\x00"
    return struct.pack("<I", len(payload))[:3] + b"\x00" + payload


listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
listener.bind(("127.0.0.1", PORT))
listener.listen(16)
while True:
    conn, _ = listener.accept()
    try:
        conn.settimeout(10)
        conn.sendall(handshake_packet())
        header = recv_exact(conn, 4)
        if header is not None:
            payload = recv_exact(conn, header[0] | (header[1] << 8) | (header[2] << 16)) or b""
            # Capabilities, max packet size, character set and 23 reserved bytes precede the user.
            user = payload[32:].split(b"\x00", 1)[0].decode(errors="replace")
            with open(LOG, "a") as log:
                log.write(f"handshake response from user {user}\n")
    except OSError:
        pass
    finally:
        conn.close()
PYEOF

PORT=$(python3 -c "
import socket
s = socket.socket()
s.bind(('127.0.0.1', 0))
print(s.getsockname()[1])
s.close()
")

python3 "$STUB" "$PORT" "$LOG" &
STUB_PID=$!
NC="${CLICKHOUSE_TEST_UNIQUE_NAME}_mysql"
trap 'kill ${STUB_PID} 2>/dev/null; wait ${STUB_PID} 2>/dev/null; rm -f "${STUB}" "${LOG}"; ${CLICKHOUSE_CLIENT} -q "DROP NAMED COLLECTION IF EXISTS ${NC}"' EXIT

for _ in $(seq 1 100); do
    if python3 -c "
import socket, sys
sys.exit(0 if socket.socket().connect_ex(('127.0.0.1', ${PORT})) == 0 else 1)
" 2>/dev/null; then
        break
    fi
    sleep 0.1
done

# A CA path can only be given in a named collection here. The file is not read: the connection fails before TLS would start.
echo "--- with a CA ---"
${CLICKHOUSE_CLIENT} -q "CREATE NAMED COLLECTION ${NC} AS host = '127.0.0.1', port = ${PORT}, database = 'db', table = 't', user = 'user_with_ca', password = 'password', ssl_ca = '/nonexistent/ca.pem'"
ERROR=$(${CLICKHOUSE_CLIENT} -q "SELECT * FROM mysql(${NC})" 2>&1)
if grep -qF "SSL is required, but the server does not support it" <<< "$ERROR"
then
    echo "OK: the connection was refused"
else
    echo "FAIL: got: $ERROR"
fi

# Without TLS credentials TLS is optional, so the handshake response is sent: this shows the server works.
echo "--- without TLS credentials ---"
${CLICKHOUSE_CLIENT} -q "SELECT * FROM mysql('127.0.0.1:${PORT}', 'db', 't', 'user_without_ca', 'password')" > /dev/null 2>&1

echo "--- handshake responses ---"
sort -u "$LOG" 2>/dev/null
