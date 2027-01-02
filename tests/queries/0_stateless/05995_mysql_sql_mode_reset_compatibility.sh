#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: the fast test is built with `ENABLE_LIBRARIES=0`, so it has no MySQL client.

# A MySQL connection turns off `NO_BACKSLASH_ESCAPES` in the session, because the generated queries escape
# string literals with backslashes. Servers that speak the MySQL protocol, like StarRocks, Doris and Manticore,
# may not support system variables or `SET sql_mode`: such a server must still work unless its session uses
# `NO_BACKSLASH_ESCAPES`. A fake MySQL server behaves differently for every user.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

STUB="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_mysql_stub.py"
LOG="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_mysql_stub.log"

cat > "$STUB" <<'PYEOF'
import socket
import struct
import sys
import threading

PORT_FILE = sys.argv[1]
LOG = sys.argv[2]

# `CLIENT_LONG_PASSWORD | CLIENT_LONG_FLAG | CLIENT_CONNECT_WITH_DB | CLIENT_PROTOCOL_41
# | CLIENT_TRANSACTIONS | CLIENT_SECURE_CONNECTION | CLIENT_PLUGIN_AUTH`, without `CLIENT_SSL`.
CAPABILITIES = 0x1 | 0x4 | 0x8 | 0x200 | 0x2000 | 0x8000 | 0x80000
SERVER_STATUS_AUTOCOMMIT = 0x0002
SERVER_STATUS_NO_BACKSLASH_ESCAPES = 0x0200

# For every user: the `sql_mode` it reports (None: no system variables, answered with the given error code),
# what it does with `SET sql_mode` ("reject", "accept", or "ignore": answer OK but keep the mode), and whether the
# session reports `SERVER_STATUS_NO_BACKSLASH_ESCAPES` until `NO_BACKSLASH_ESCAPES` is removed.
USERS = {
    "reject_set": ("ONLY_FULL_GROUP_BY", "reject", False, 1064),
    "no_variables": (None, "reject", False, 1064),
    "no_variables_error_3000": (None, "reject", False, 3000),
    "nbse_accept": ("STRICT_TRANS_TABLES,NO_BACKSLASH_ESCAPES", "accept", True, 1064),
    "nbse_reject_set": ("NO_BACKSLASH_ESCAPES", "reject", False, 1064),
    "nbse_ignores_set": ("no_backslash_escapes", "ignore", False, 1064),
    "nbse_flag_no_variables": (None, "reject", True, 1064),
    # The first session does not use `NO_BACKSLASH_ESCAPES` and is closed after one query, the next ones do.
    "reconnect": ("STRICT_TRANS_TABLES", "accept", False, 1064),
}
connections = {}


def lenenc_str(data):
    assert len(data) < 0xFB
    return bytes([len(data)]) + data


def send_packet(sock, sequence_id, payload):
    sock.sendall(struct.pack("<I", len(payload))[:3] + bytes([sequence_id & 0xFF]) + payload)


def recv_exact(sock, size):
    data = b""
    while len(data) < size:
        chunk = sock.recv(size - len(data))
        if not chunk:
            return None
        data += chunk
    return data


def read_packet(sock):
    header = recv_exact(sock, 4)
    if header is None:
        return None
    payload = recv_exact(sock, header[0] | (header[1] << 8) | (header[2] << 16))
    return None if payload is None else (header[3], payload)


def handshake_packet():
    payload = b"\x0a" + b"8.0.0-fake\x00" + struct.pack("<I", 1) + bytes(range(1, 9)) + b"\x00"
    payload += struct.pack("<H", CAPABILITIES & 0xFFFF) + bytes([33]) + struct.pack("<H", SERVER_STATUS_AUTOCOMMIT)
    payload += struct.pack("<H", CAPABILITIES >> 16) + bytes([21]) + b"\x00" * 10
    payload += bytes(range(9, 21)) + b"\x00" + b"mysql_native_password\x00"
    return payload


def ok_packet(status):
    return b"\x00\x00\x00" + struct.pack("<H", status) + struct.pack("<H", 0)


def eof_packet(status):
    return b"\xfe" + struct.pack("<H", 0) + struct.pack("<H", status)


def error_packet(message, code=1064):
    return b"\xff" + struct.pack("<H", code) + b"#42000" + message.encode()


def send_string_result(sock, sequence_id, value, status):
    column = lenenc_str(b"def") + lenenc_str(b"") * 3 + lenenc_str(b"x") * 2 + b"\x0c"
    column += struct.pack("<H", 33) + struct.pack("<I", 255) + bytes([0xFD]) + struct.pack("<H", 0) + b"\x00\x00\x00"
    send_packet(sock, sequence_id + 1, b"\x01")
    send_packet(sock, sequence_id + 2, column)
    send_packet(sock, sequence_id + 3, eof_packet(status))
    send_packet(sock, sequence_id + 4, lenenc_str(value.encode()))
    send_packet(sock, sequence_id + 5, eof_packet(status))


def serve(sock):
    try:
        send_packet(sock, 0, handshake_packet())
        packet = read_packet(sock)
        if packet is None:
            return
        user = packet[1][32:].split(b"\x00", 1)[0].decode(errors="replace")
        mode, on_set, reports_flag, error_code = USERS[user]
        connections[user] = connections.get(user, 0) + 1
        if user == "reconnect" and connections[user] > 1:
            mode = "STRICT_TRANS_TABLES,NO_BACKSLASH_ESCAPES"

        def status():
            nbse = reports_flag and (mode is None or "NO_BACKSLASH_ESCAPES" in mode.upper())
            return SERVER_STATUS_AUTOCOMMIT | (SERVER_STATUS_NO_BACKSLASH_ESCAPES if nbse else 0)

        send_packet(sock, 2, ok_packet(status()))
        while True:
            packet = read_packet(sock)
            if packet is None or not packet[1] or packet[1][0] == 0x01:  # COM_QUIT
                return
            sequence_id, payload = packet
            query = payload[1:].decode(errors="replace")
            if payload[0] != 0x03:  # Anything but COM_QUERY, like COM_PING, just succeeds.
                send_packet(sock, sequence_id + 1, ok_packet(status()))
            elif "sql_mode" in query and query.upper().startswith("SET"):
                with open(LOG, "a") as log:
                    log.write(f"{user}: {query}\n")
                if on_set == "accept":
                    mode = query.split("'")[1]
                    send_packet(sock, sequence_id + 1, ok_packet(status()))
                elif on_set == "ignore":
                    send_packet(sock, sequence_id + 1, ok_packet(status()))
                else:
                    send_packet(sock, sequence_id + 1, error_packet("syntax error"))
            elif "@@" in query:
                if mode is None:
                    send_packet(sock, sequence_id + 1, error_packet("unknown system variable", error_code))
                else:
                    send_string_result(sock, sequence_id, mode, status())
            elif query.upper().startswith("SELECT"):
                # A generated query must not run in a session with `NO_BACKSLASH_ESCAPES`.
                unsafe = mode is not None and "NO_BACKSLASH_ESCAPES" in mode.upper()
                send_string_result(sock, sequence_id, "unsafe" if unsafe else "ok", status())
                if user == "reconnect" and connections[user] == 1:
                    return
            else:  # `SET NAMES utf8mb4` and the like.
                send_packet(sock, sequence_id + 1, ok_packet(status()))
    except OSError:
        pass
    finally:
        sock.close()


listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
listener.bind(("127.0.0.1", 0))
listener.listen(16)
with open(PORT_FILE, "w") as f:
    f.write(str(listener.getsockname()[1]))
while True:
    conn, _ = listener.accept()
    threading.Thread(target=serve, args=(conn,), daemon=True).start()
PYEOF

PORT_FILE=$(mktemp "${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}.XXXXXX.port")

python3 "$STUB" "$PORT_FILE" "$LOG" &
STUB_PID=$!
trap 'kill ${STUB_PID} 2>/dev/null; wait ${STUB_PID} 2>/dev/null; rm -f "${STUB}" "${LOG}" "${PORT_FILE}"' EXIT

for _ in {1..300}; do
    [ -s "$PORT_FILE" ] && break
    sleep 0.1
done
PORT=$(cat "$PORT_FILE")
[ -n "$PORT" ] || { echo 'the MySQL server did not start'; exit 1; }

for user in reject_set no_variables no_variables_error_3000 nbse_accept nbse_reject_set nbse_ignores_set nbse_flag_no_variables; do
    echo "--- ${user}"
    OUTPUT=$(${CLICKHOUSE_CLIENT} --send_logs_level=none -q "
        DROP TABLE IF EXISTS t_${user};
        CREATE TABLE t_${user} (x String) ENGINE = MySQL('127.0.0.1:${PORT}', 'db', 't', '${user}', 'password');
        SELECT x FROM t_${user};" 2>&1)
    if [ "$OUTPUT" = "ok" ]; then
        echo "ok"
    elif grep -qF "NO_BACKSLASH_ESCAPES" <<< "$OUTPUT"; then
        echo "refused: the session uses NO_BACKSLASH_ESCAPES"
    else
        echo "FAIL: got: $OUTPUT"
    fi
    ${CLICKHOUSE_CLIENT} -q "DROP TABLE IF EXISTS t_${user}"
done

# The pooled connection is closed by the server after the first query; the session the pool opens instead
# must be checked before the second query.
echo "--- reconnect"
${CLICKHOUSE_CLIENT} --send_logs_level=none -q "
    DROP TABLE IF EXISTS t_reconnect;
    CREATE TABLE t_reconnect (x String) ENGINE = MySQL('127.0.0.1:${PORT}', 'db', 't', 'reconnect', 'password')
        SETTINGS connection_auto_close = 0;
    SELECT x FROM t_reconnect;
    SELECT x FROM t_reconnect;
    DROP TABLE t_reconnect;" 2>&1

echo "--- sql_mode set in the sessions of nbse_accept"
grep "^nbse_accept:" "$LOG" 2>/dev/null | sort -u
