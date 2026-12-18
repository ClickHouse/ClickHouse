#!/usr/bin/env python3
"""Test that the MySQL handshake reads the `auth_response` length as an unsigned byte.

The `CLIENT_SECURE_CONNECTION` path of `HandshakeResponse::readPayloadImpl` used to read
the `auth_response` length into a signed `char` and widen it with `static_cast<unsigned int>`.
A length byte `>= 128` (high bit set) was therefore sign-extended into a multi-gigabyte value,
so such a response could not round-trip at all and the connection failed before authentication.

This sends a handshake response with an `auth_response` whose length byte has the high bit set
and the `mysql_native_password` plugin selected. The server now parses the field correctly and
hands the full N bytes to the auth plugin. The first 20 bytes are the correct answer for the
password, so the login fails only if the plugin received all N bytes and rejected their size. A
misread length would also misplace the plugin name that follows (the server would ask to switch
plugins) or break the parse (the connection closes).

https://github.com/ClickHouse/ClickHouse/pull/107384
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

USER = f"user_04328_{DATABASE}"
PASSWORD = b"password"

# Capability flags (see src/Core/MySQL/PacketsGeneric.h).
CLIENT_PROTOCOL_41 = 0x00000200
CLIENT_SECURE_CONNECTION = 0x00008000
CLIENT_PLUGIN_AUTH = 0x00080000

OK_PACKET = 0x00
AUTHENTICATION_FAILED = 516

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
    """Read one MySQL wire packet, returning (sequence_id, payload)."""
    header = recv_exact(sock, 4)
    length = header[0] | (header[1] << 8) | (header[2] << 16)
    sequence_id = header[3]
    return sequence_id, recv_exact(sock, length)


def send_packet(sock, sequence_id, payload):
    length = len(payload)
    header = struct.pack("<I", length)[:3] + bytes([sequence_id])
    sock.sendall(header + payload)


def parse_err_code(payload):
    """Return the error code of an ERR packet, or None if it is not one."""
    if not payload or payload[0] != 0xFF:
        return None
    # 0xFF, error_code (2 bytes), '#', sql_state (5 bytes), then the message.
    return payload[1] | (payload[2] << 8)


def parse_scramble(payload):
    """Return the 20-byte scramble of the server's Handshake packet."""
    # Protocol version (1 byte), server version + NUL, connection id (4 bytes).
    pos = payload.index(b"\x00", 1) + 1 + 4
    part1 = payload[pos : pos + 8]
    # Part 1 + NUL, capabilities (2), character set (1), status (2), capabilities (2),
    # the scramble length (1) and 10 reserved bytes.
    pos += 8 + 1 + 2 + 1 + 2 + 2 + 1 + 10
    return part1 + payload[pos : pos + SCRAMBLE_LENGTH - 8]


def native_password_response(scramble):
    """SHA1(password) XOR SHA1(scramble <concat> SHA1(SHA1(password)))."""
    stage1 = hashlib.sha1(PASSWORD).digest()
    token = hashlib.sha1(scramble + hashlib.sha1(stage1).digest()).digest()
    return bytes(a ^ b for a, b in zip(stage1, token))


def login(padding_size):
    """Log in with the correct answer followed by `padding_size` more bytes; return the first reply."""
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.settimeout(10)
    sock.connect((HOST, MYSQL_PORT))
    try:
        _seq, handshake = read_packet(sock)
        auth_response = native_password_response(parse_scramble(handshake))
        auth_response += b"x" * padding_size

        username = USER.encode()
        auth_plugin_name = b"mysql_native_password"

        capability_flags = (
            CLIENT_PROTOCOL_41 | CLIENT_SECURE_CONNECTION | CLIENT_PLUGIN_AUTH
        )

        payload = bytearray()
        payload += struct.pack("<I", capability_flags)
        payload += struct.pack("<I", 0xFFFFFF)  # max_packet_size
        payload += bytes([33])  # character_set (utf8_general_ci)
        payload += b"\x00" * 23  # reserved
        payload += username + b"\x00"
        # CLIENT_SECURE_CONNECTION branch: one length byte followed by the data.
        payload += bytes([len(auth_response) & 0xFF])
        payload += auth_response
        payload += auth_plugin_name + b"\x00"

        send_packet(sock, 1, bytes(payload))

        _seq, response = read_packet(sock)
        return response
    finally:
        sock.close()


def main():
    run_query(f"DROP USER IF EXISTS {USER}")
    try:
        run_query(f"CREATE USER {USER} IDENTIFIED WITH double_sha1_password BY 'password'")

        response = login(0)
        if response[0] == OK_PACKET:
            print(f"login with the {SCRAMBLE_LENGTH}-byte response succeeded")
        else:
            print(f"UNEXPECTED control reply: {response!r}")

        # Lengths with the high bit set (>= 128) used to be sign-extended before the fix.
        for size in (128, 200, 255):
            response = login(size - SCRAMBLE_LENGTH)
            if parse_err_code(response) == AUTHENTICATION_FAILED:
                print(f"auth_response length {size} read correctly")
            else:
                print(f"UNEXPECTED for length {size}: {response!r}")
    finally:
        run_query(f"DROP USER IF EXISTS {USER}")


if __name__ == "__main__":
    main()
