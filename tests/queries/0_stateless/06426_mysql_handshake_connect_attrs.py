#!/usr/bin/env python3
"""Test that the MySQL handshake accepts connection attributes (`CLIENT_CONNECT_ATTRS`).

Clients like `node-mysql2` send connection attributes after the auth plugin name in the
`HandshakeResponse`, together with `CLIENT_SESSION_TRACK`. The server used to leave the attributes
unread and rejected the connection with "Packet payload is not fully read".

The server now advertises `CLIENT_CONNECT_ATTRS`, skips the attributes, and ignores the client
capabilities it did not advertise (such as `CLIENT_SESSION_TRACK`) when building its replies.

https://github.com/sidorares/node-mysql2/issues/3988
"""

import hashlib
import os
import socket
import struct
import subprocess

# `clickhouse-test` exports the ports, but the defaults keep the test runnable on its own.
HOST = os.environ.get("CLICKHOUSE_HOST", "127.0.0.1")
PORT = int(os.environ.get("CLICKHOUSE_PORT_TCP", 9000))
MYSQL_PORT = int(os.environ.get("CLICKHOUSE_PORT_MYSQL", 9004))
DATABASE = os.environ.get("CLICKHOUSE_DATABASE", "default")
CLIENT = [
    os.environ.get("CLICKHOUSE_BINARY", "clickhouse"),
    "client",
    "--host",
    HOST,
    "--port",
    str(PORT),
    "--database",
    DATABASE,
]

USER = f"user_06426_{DATABASE}"
PASSWORD = b"password"

# Capability flags (see src/Core/MySQL/PacketsGeneric.h).
CLIENT_PROTOCOL_41 = 0x00000200
CLIENT_SECURE_CONNECTION = 0x00008000
CLIENT_PLUGIN_AUTH = 0x00080000
CLIENT_CONNECT_ATTRS = 0x00100000
CLIENT_SESSION_TRACK = 0x00800000
CLIENT_DEPRECATE_EOF = 0x01000000

COM_QUERY = 0x03
SCRAMBLE_LENGTH = 20


def run_query(query):
    subprocess.run(CLIENT + ["--query", query], check=True)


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
    length = header[0] | (header[1] << 8) | (header[2] << 16)
    return header[3], recv_exact(sock, length)


def send_packet(sock, sequence_id, payload):
    header = struct.pack("<I", len(payload))[:3] + bytes([sequence_id])
    sock.sendall(header + payload)


def lenenc_string(data):
    assert len(data) < 251
    return bytes([len(data)]) + data


def parse_handshake(payload):
    """Return the server capabilities and the 20-byte scramble of the Handshake packet."""
    # Protocol version (1 byte), server version + NUL, connection id (4 bytes).
    pos = payload.index(b"\x00", 1) + 1 + 4
    part1 = payload[pos : pos + 8]
    pos += 8 + 1
    capabilities = struct.unpack_from("<H", payload, pos)[0]
    # Lower capabilities (2), character set (1), status (2), then upper capabilities (2).
    capabilities |= struct.unpack_from("<H", payload, pos + 2 + 1 + 2)[0] << 16
    # Upper capabilities (2), the scramble length (1) and 10 reserved bytes.
    pos += 2 + 1 + 2 + 2 + 1 + 10
    return capabilities, part1 + payload[pos : pos + SCRAMBLE_LENGTH - 8]


def native_password_response(scramble):
    """SHA1(password) XOR SHA1(scramble <concat> SHA1(SHA1(password)))."""
    stage1 = hashlib.sha1(PASSWORD).digest()
    token = hashlib.sha1(scramble + hashlib.sha1(stage1).digest()).digest()
    return bytes(a ^ b for a, b in zip(stage1, token))


def connect_and_query():
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.settimeout(10)
    sock.connect((HOST, MYSQL_PORT))
    try:
        _seq, handshake = read_packet(sock)
        server_capabilities, scramble = parse_handshake(handshake)
        print("server advertises CLIENT_CONNECT_ATTRS:", bool(server_capabilities & CLIENT_CONNECT_ATTRS))

        # The default capabilities of `node-mysql2`, including connection attributes and session tracking.
        capability_flags = (
            CLIENT_PROTOCOL_41
            | CLIENT_SECURE_CONNECTION
            | CLIENT_PLUGIN_AUTH
            | CLIENT_CONNECT_ATTRS
            | CLIENT_SESSION_TRACK
            | CLIENT_DEPRECATE_EOF
        )

        attributes = b""
        for key, value in ((b"_client_name", b"Node-MySQL-2"), (b"_client_version", b"3.15.3"), (b"_os", b"linux")):
            attributes += lenenc_string(key) + lenenc_string(value)

        auth_response = native_password_response(scramble)

        payload = bytearray()
        payload += struct.pack("<I", capability_flags)
        payload += struct.pack("<I", 0xFFFFFF)  # max_packet_size
        payload += bytes([255])  # character_set (utf8mb4_0900_ai_ci)
        payload += b"\x00" * 23  # reserved
        payload += USER.encode() + b"\x00"
        payload += bytes([len(auth_response)]) + auth_response
        payload += b"mysql_native_password\x00"
        payload += lenenc_string(attributes)

        send_packet(sock, 1, bytes(payload))

        _seq, response = read_packet(sock)
        if response[0] != 0x00:
            print(f"UNEXPECTED handshake reply: {response!r}")
            return
        print("login succeeded")

        send_packet(sock, 0, bytes([COM_QUERY]) + b"SELECT 42")
        _seq, column_count = read_packet(sock)
        for _ in range(column_count[0]):
            read_packet(sock)
        _seq, row = read_packet(sock)
        print("query result:", row[1 : 1 + row[0]].decode())
        _seq, terminator = read_packet(sock)
        print("result terminated by OK packet:", terminator[0] == 0xFE)
    finally:
        sock.close()


def main():
    run_query(f"DROP USER IF EXISTS {USER}")
    try:
        run_query(f"CREATE USER {USER} IDENTIFIED WITH double_sha1_password BY 'password'")
        connect_and_query()
    finally:
        run_query(f"DROP USER IF EXISTS {USER}")


if __name__ == "__main__":
    main()
