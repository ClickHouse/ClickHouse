#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `COM_STMT_PREPARE` of the MySQL protocol only describes the result of the statement, so a query rule must not
# rewrite it into a statement that runs a query while it is built (`EXPLAIN ANALYZE`). That is checked on this
# server, but a `remote` table function asks another server for the structure of the table with `DESC TABLE`,
# and there the description can run a query (a `view` of an `EXPLAIN ANALYZE`). So the structure of a table
# is not requested from another server for such a query. The address uses a port this server does not listen on
# for the native protocol, so that the shard is not local. A local shard is described in this server, under the check.

RULE_REMOTE="rule_prepare_remote_${CLICKHOUSE_DATABASE}"
RULE_LOCAL="rule_prepare_local_${CLICKHOUSE_DATABASE}"

${CLICKHOUSE_CLIENT} -q "
DROP RULE IF EXISTS ${RULE_REMOTE};
DROP RULE IF EXISTS ${RULE_LOCAL};
CREATE RULE ${RULE_REMOTE} AS (SELECT '${RULE_REMOTE}') REWRITE TO (SELECT * FROM remote('127.0.0.1:1', view(SELECT * FROM (EXPLAIN ANALYZE SELECT throwIf(number = 0) FROM numbers(1)))));
CREATE RULE ${RULE_LOCAL} AS (SELECT '${RULE_LOCAL}') REWRITE TO (SELECT * FROM remote('127.0.0.1', view(SELECT * FROM (EXPLAIN ANALYZE SELECT throwIf(number = 0) FROM numbers(1)))));
"

RULE_REMOTE="${RULE_REMOTE}" RULE_LOCAL="${RULE_LOCAL}" python3 - <<'PYTHON'
import os
import socket
import struct

host = os.environ.get("CLICKHOUSE_HOST", "127.0.0.1")
port = int(os.environ.get("CLICKHOUSE_PORT_MYSQL", 9004))
user = os.environ.get("MYSQL_CLIENT_CLICKHOUSE_USER", "default")
database = os.environ.get("CLICKHOUSE_DATABASE", "default")
rule_remote = os.environ["RULE_REMOTE"]
rule_local = os.environ["RULE_LOCAL"]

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


def is_err(payload):
    return payload[0] == 0xFF


def connect():
    sock = socket.create_connection((host, port), timeout=600)
    read_packet(sock)  # The server's initial Handshake packet.
    # CLIENT_PROTOCOL_41 | CLIENT_SECURE_CONNECTION | CLIENT_PLUGIN_AUTH | CLIENT_CONNECT_WITH_DB
    payload = struct.pack("<II", 0x00000200 | 0x00008000 | 0x00080000 | 0x00000008, 0xFFFFFF)
    payload += bytes([33]) + b"\x00" * 23 + user.encode() + b"\x00" + bytes([0])
    payload += database.encode() + b"\x00" + b"mysql_native_password\x00"
    send_packet(sock, 1, payload)
    if is_err(read_packet(sock)):
        raise RuntimeError("Cannot connect")
    return sock


def set_query_rules(sock, rule):
    send_packet(sock, 0, bytes([0x03]) + f"SET query_rules = '{rule}'".encode())  # COM_QUERY
    if is_err(read_packet(sock)):
        raise RuntimeError("SET failed")


def prepare(sock, text):
    send_packet(sock, 0, bytes([0x16]) + text.encode())  # COM_STMT_PREPARE
    response = read_packet(sock)
    if is_err(response):
        message = response[9:].decode("utf-8", errors="replace")
        if "BAD_ARGUMENTS" in message and "EXPLAIN ANALYZE" in message:
            return "refused: EXPLAIN ANALYZE"
        if "BAD_ARGUMENTS" in message and "structure of a table from another server" in message:
            return "refused: structure from another server"
        return "error: " + message
    _, num_columns, _ = struct.unpack_from("<IHH", response, 1)
    for _ in range(num_columns):
        read_packet(sock)
    if num_columns:
        read_packet(sock)  # EOF
    return f"num_columns={num_columns}"


sock = connect()
set_query_rules(sock, rule_remote)
print("Remote shard:", prepare(sock, f"SELECT '{rule_remote}'"))
set_query_rules(sock, rule_local)
print("Local shard:", prepare(sock, f"SELECT '{rule_local}'"))
sock.close()
PYTHON

${CLICKHOUSE_CLIENT} -q "
DROP RULE ${RULE_REMOTE};
DROP RULE ${RULE_LOCAL};
"
