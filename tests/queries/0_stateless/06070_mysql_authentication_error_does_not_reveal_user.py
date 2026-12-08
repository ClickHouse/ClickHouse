#!/usr/bin/env python3
# Tags: no-fasttest
# no-fasttest: the `sha256_password` user needs OpenSSL, which the fast test build does not have.
"""Test that a failed login over the MySQL protocol does not reveal whether the user exists.

A user with a password the `mysql_native_password` plugin can check, a user with a `sha256_password`
(the server asks the client to switch plugins first), and a user that nobody has all try to log in
with a wrong password. Every one of them must get the same error as over the native and HTTP
interfaces, apart from the name itself.

The test speaks the MySQL protocol over a raw socket, so it controls exactly what is sent.
"""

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

TIMEOUT = 20

# Capability flags (see src/Core/MySQL/PacketsGeneric.h).
CLIENT_PROTOCOL_41 = 0x00000200
CLIENT_SECURE_CONNECTION = 0x00008000
CLIENT_PLUGIN_AUTH = 0x00080000

ERR_PACKET = 0xFF
AUTH_SWITCH_REQUEST = 0xFE

AUTHENTICATION_FAILED = 516

# The test database is unique per run, so naming the users after it keeps parallel runs apart.
# None of them is `default`, whose error message carries extra password-reset help.
PASSWORD_USER = f"password_user_{DATABASE}"
SHA256_USER = f"sha256_user_{DATABASE}"
UNKNOWN_USER = f"nosuchuser_{DATABASE}"

# A wrong `mysql_native_password` scramble, and a wrong `sha256_password` ciphertext.
WRONG_AUTH_RESPONSE = b"x" * 20


def run_query(query):
    subprocess.run(CLIENT + ["--query", query], check=True)


def recv_exact(sock, size):
    data = b""
    while len(data) < size:
        chunk = sock.recv(size - len(data))
        if not chunk:
            raise EOFError(f"connection closed after {len(data)} of {size} bytes")
        data += chunk
    return data


def read_packet(sock):
    header = recv_exact(sock, 4)
    length = header[0] | (header[1] << 8) | (header[2] << 16)
    return header[3], recv_exact(sock, length)


def send_packet(sock, sequence_id, payload):
    sock.sendall(struct.pack("<I", len(payload))[:3] + bytes([sequence_id]) + payload)


def login(user):
    """Log in as `user` with a wrong password and return the code and message of the error."""
    with socket.create_connection((HOST, MYSQL_PORT), timeout=TIMEOUT) as sock:
        read_packet(sock)  # the server's Handshake

        response = bytearray()
        response += struct.pack(
            "<I", CLIENT_PROTOCOL_41 | CLIENT_SECURE_CONNECTION | CLIENT_PLUGIN_AUTH
        )
        response += struct.pack("<I", 0xFFFFFF)  # max_packet_size
        response += bytes([33])  # character_set (utf8_general_ci)
        response += b"\x00" * 23  # reserved
        response += user.encode() + b"\x00"
        response += bytes([len(WRONG_AUTH_RESPONSE)]) + WRONG_AUTH_RESPONSE
        response += b"mysql_native_password\x00"
        send_packet(sock, 1, bytes(response))

        sequence_id, packet = read_packet(sock)
        if packet[0] == AUTH_SWITCH_REQUEST:
            send_packet(sock, sequence_id + 1, WRONG_AUTH_RESPONSE)
            sequence_id, packet = read_packet(sock)

        assert packet[0] == ERR_PACKET, f"{user}: unexpected packet {packet!r}"
        # 0xFF, the error code (2 bytes), '#', the SQL state (5 bytes), then the message.
        code = packet[1] | (packet[2] << 8)
        return code, packet[9:].decode()


def main():
    run_query(f"DROP USER IF EXISTS {PASSWORD_USER}, {SHA256_USER}")
    try:
        run_query(f"CREATE USER {PASSWORD_USER} IDENTIFIED WITH double_sha1_password BY 'password'")
        run_query(f"CREATE USER {SHA256_USER} IDENTIFIED WITH sha256_password BY 'password'")

        errors = set()
        for user in (PASSWORD_USER, SHA256_USER, UNKNOWN_USER):
            code, message = login(user)
            assert code == AUTHENTICATION_FAILED, f"{user}: error {code}: {message}"
            expected = f"{user}: Authentication failed: password is incorrect, or there is no user with such name"
            assert message == expected, f"{user}: unexpected error: {message}"
            # The name is the one thing the caller already knows, so it may differ - nothing else.
            errors.add(message.replace(user, "USER"))
    finally:
        run_query(f"DROP USER IF EXISTS {PASSWORD_USER}, {SHA256_USER}")

    print("every user got the generic authentication error")
    assert len(errors) == 1, f"the errors differ: {errors}"
    print("the errors are identical apart from the user name")


if __name__ == "__main__":
    main()
