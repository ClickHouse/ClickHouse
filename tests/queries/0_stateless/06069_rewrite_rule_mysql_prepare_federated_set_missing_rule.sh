#!/usr/bin/env bash

# The MySQL handler answers the `SET` statements of a federated server setup (`SET NAMES`,
# `SET FOREIGN_KEY_CHECKS`, ...) with an OK packet, without passing them to `executeQuery`. In the text
# protocol it checks first that every rule listed in `query_rules` exists, as ordinary SQL does.
# `COM_STMT_PREPARE` of the same statement must check that too: otherwise the statement is prepared
# in a session where its execution fails.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

RULE="no_such_rule_${CLICKHOUSE_DATABASE}" python3 - <<'PYTHON'
import os
import socket
import struct

host = os.environ.get("CLICKHOUSE_HOST", "127.0.0.1")
port = int(os.environ.get("CLICKHOUSE_PORT_MYSQL", 9004))
user = os.environ.get("MYSQL_CLIENT_CLICKHOUSE_USER", "default")
database = os.environ.get("CLICKHOUSE_DATABASE", "default")
rule = os.environ["RULE"]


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


def describe_error(payload):
    message = payload[9:].decode("utf-8", errors="replace")
    if "REWRITE_RULE_DOESNT_EXIST" in message and rule in message:
        return "refused: the rule does not exist"
    return "error: " + message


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


def query(sock, text):
    send_packet(sock, 0, bytes([0x03]) + text.encode())  # COM_QUERY
    response = read_packet(sock)
    if is_err(response):
        return describe_error(response)
    return "ok"


def prepare(sock, text):
    send_packet(sock, 0, bytes([0x16]) + text.encode())  # COM_STMT_PREPARE
    response = read_packet(sock)
    if is_err(response):
        return describe_error(response)
    _, num_columns, _ = struct.unpack_from("<IHH", response, 1)
    for _ in range(num_columns):
        read_packet(sock)
    if num_columns:
        read_packet(sock)  # EOF
    return f"prepared, num_columns={num_columns}"


for statement in ["SET NAMES utf8", "SET FOREIGN_KEY_CHECKS = 0"]:
    print(statement)
    # A connection of its own for every statement: once `query_rules` lists a rule that does not exist,
    # every statement of the session fails, `SET query_rules = ''` included.
    sock = connect()
    print("  no rules, text protocol:", query(sock, statement))
    print("  no rules, prepare:", prepare(sock, statement))
    # Setting a rule that does not exist is accepted: the rules are looked up when a statement runs.
    print("  SET query_rules to a missing rule:", query(sock, f"SET query_rules = '{rule}'"))
    print("  missing rule, text protocol:", query(sock, statement))
    print("  missing rule, prepare:", prepare(sock, statement))
    sock.close()
PYTHON
