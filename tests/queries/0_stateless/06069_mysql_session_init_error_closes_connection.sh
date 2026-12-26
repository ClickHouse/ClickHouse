#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# When the session setup after a MySQL login fails, the server sends an error packet and closes the
# connection, also when the client ignores the error and sends a query. Cases: the default database of
# the user does not exist, and `max_sessions_for_user` is exceeded.

USER_MISSING_DB="user_06069_missing_db_${CLICKHOUSE_DATABASE}"
USER_LIMITED="user_06069_session_limit_${CLICKHOUSE_DATABASE}"
PROFILE_LIMITED="profile_06069_session_limit_${CLICKHOUSE_DATABASE}"
DROPPED_DB="db_06069_dropped_${CLICKHOUSE_DATABASE}"

${CLICKHOUSE_CLIENT} --query "DROP USER IF EXISTS ${USER_MISSING_DB}, ${USER_LIMITED}"
${CLICKHOUSE_CLIENT} --query "DROP SETTINGS PROFILE IF EXISTS ${PROFILE_LIMITED}"
${CLICKHOUSE_CLIENT} --query "CREATE DATABASE ${DROPPED_DB}"
${CLICKHOUSE_CLIENT} --query "CREATE USER ${USER_MISSING_DB} IDENTIFIED WITH no_password DEFAULT DATABASE ${DROPPED_DB}"
${CLICKHOUSE_CLIENT} --query "DROP DATABASE ${DROPPED_DB}"
# `max_sessions_for_user` can only be set in a settings profile.
${CLICKHOUSE_CLIENT} --query "CREATE SETTINGS PROFILE ${PROFILE_LIMITED} SETTINGS max_sessions_for_user = 1"
${CLICKHOUSE_CLIENT} --query "CREATE USER ${USER_LIMITED} IDENTIFIED WITH no_password SETTINGS PROFILE ${PROFILE_LIMITED}"

python3 - "${USER_MISSING_DB}" "${USER_LIMITED}" <<'EOF'
import os
import socket
import struct
import sys

HOST = os.environ.get("CLICKHOUSE_HOST", "127.0.0.1")
PORT = int(os.environ.get("CLICKHOUSE_PORT_MYSQL", 9004))

CLIENT_PROTOCOL_41 = 0x00000200
CLIENT_SECURE_CONNECTION = 0x00008000
CLIENT_PLUGIN_AUTH = 0x00080000
COM_QUERY = 0x03


def recv_exact(sock, n):
    data = b""
    while len(data) < n:
        chunk = sock.recv(n - len(data))
        if not chunk:
            raise ConnectionError("Connection closed by server")
        data += chunk
    return data


def read_packet(sock):
    header = recv_exact(sock, 4)
    return recv_exact(sock, header[0] | (header[1] << 8) | (header[2] << 16))


def send_packet(sock, sequence_id, payload):
    sock.sendall(struct.pack("<I", len(payload))[:3] + bytes([sequence_id]) + payload)


def login(user):
    """Log in with an empty password, return the socket and the first reply packet."""
    sock = socket.create_connection((HOST, PORT), timeout=30)
    read_packet(sock)
    payload = struct.pack("<I", CLIENT_PROTOCOL_41 | CLIENT_SECURE_CONNECTION | CLIENT_PLUGIN_AUTH)
    payload += struct.pack("<I", 0xFFFFFF)  # max_packet_size
    payload += bytes([33])  # character_set
    payload += b"\x00" * 23  # reserved
    payload += user.encode() + b"\x00"
    payload += b"\x00"  # empty auth_response
    payload += b"mysql_native_password\x00"
    send_packet(sock, 1, payload)
    return sock, read_packet(sock)


def describe(packet):
    if packet[0] == 0xFF:
        return f"ERR {struct.unpack('<H', packet[1:3])[0]}"
    if packet[0] == 0x00:
        return "OK"
    return f"packet 0x{packet[0]:02x}"


def check_rejected(name, user):
    """The login must fail with an error packet. Then the server must close the connection,
    also when the client ignores the error and sends a query."""
    sock, reply = login(user)
    try:
        result = [describe(reply)]
        try:
            send_packet(sock, 0, bytes([COM_QUERY]) + b"SELECT 1")
            result.append(describe(read_packet(sock)))
        except OSError:
            result.append("connection closed")
        print(f"{name}: {', '.join(result)}")
    finally:
        sock.close()


user_missing_db, user_limited = sys.argv[1:3]

check_rejected("missing default database", user_missing_db)

first, reply = login(user_limited)
try:
    print(f"first session: {describe(reply)}")
    check_rejected("second session over max_sessions_for_user", user_limited)
finally:
    first.close()
EOF

${CLICKHOUSE_CLIENT} --query "SELECT 'server is alive'"
${CLICKHOUSE_CLIENT} --query "DROP USER ${USER_MISSING_DB}, ${USER_LIMITED}"
${CLICKHOUSE_CLIENT} --query "DROP SETTINGS PROFILE ${PROFILE_LIMITED}"
