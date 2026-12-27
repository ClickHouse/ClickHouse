#!/usr/bin/env python3
"""Test that a failed login over the MySQL protocol does not reveal whether the user exists.

A user with a password the `mysql_native_password` plugin can check, a user with a `sha256_password`
(the server asks the client to switch plugins first), and a user that nobody has all try to log in
with a wrong password. Every one of them must get the same error as over the native and HTTP
interfaces, apart from the name itself.

The packets before that error must not depend on the user either: whatever the client answers first, every
name it cannot log in as gets the same `AuthSwitchRequest` to `sha256_password`, while a correct
`mysql_native_password` answer still logs a user in at once.

The test speaks the MySQL protocol over a raw socket, so it controls exactly what is sent.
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

TIMEOUT = 20

# Capability flags (see src/Core/MySQL/PacketsGeneric.h).
CLIENT_PROTOCOL_41 = 0x00000200
CLIENT_SECURE_CONNECTION = 0x00008000
CLIENT_PLUGIN_AUTH = 0x00080000

OK_PACKET = 0x00
AUTH_MORE_DATA = 0x01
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

SCRAMBLE_LENGTH = 20
PASSWORD = b"password"
IDENTIFICATIONS = {
    "double_sha1": "double_sha1_password BY 'password'",
    "plaintext": "plaintext_password BY 'password'",
    "sha256": "sha256_password BY 'password'",
    "no_password": "no_password",
}


def users(prefix, kinds):
    """The names of users of the given kinds, plus a name that nobody has."""
    names = {kind: f"{prefix}_{kind}_{DATABASE}" for kind in kinds}
    names["unknown"] = f"{prefix}_nosuchuser_{DATABASE}"
    return names


# The users whose replies are compared, and users that log in only once each, to count their failed logins.
FRAME_USERS = users("frame", IDENTIFICATIONS)
LOG_USERS = users("log", ("double_sha1", "plaintext", "sha256"))
NEW_USERS = [name for names in (FRAME_USERS, LOG_USERS) for kind, name in names.items() if kind != "unknown"]


def run_query(query):
    subprocess.run(CLIENT + ["--query", query], check=True)


def select(query):
    return subprocess.run(CLIENT + ["--query", query], check=True, capture_output=True, text=True).stdout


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


def parse_scramble(handshake):
    """Return the 20-byte scramble of the server's Handshake packet."""
    # Protocol version (1 byte), server version + NUL, connection id (4 bytes).
    pos = handshake.index(b"\x00", 1) + 1 + 4
    part1 = handshake[pos : pos + 8]
    # Part 1 + NUL, capabilities (2), character set (1), status (2), capabilities (2),
    # the scramble length (1) and 10 reserved bytes.
    pos += 8 + 1 + 2 + 1 + 2 + 2 + 1 + 10
    return part1 + handshake[pos : pos + SCRAMBLE_LENGTH - 8]


def native_password_answer(scramble):
    """SHA1(password) XOR SHA1(scramble <concat> SHA1(SHA1(password)))."""
    stage1 = hashlib.sha1(PASSWORD).digest()
    token = hashlib.sha1(scramble + hashlib.sha1(stage1).digest()).digest()
    return bytes(a ^ b for a, b in zip(stage1, token))


def exchange(user, plugin, answer, replies=()):
    """Log in as `user` with the first `answer` made with `plugin`, then send `replies` while the server asks for more.

    `answer` can be a function of the Handshake scramble. Without a `plugin`, the client does not set
    `CLIENT_PLUGIN_AUTH`, as the JavaScript MySQL client. Returns the packets of the server after the Handshake.
    """
    with socket.create_connection((HOST, MYSQL_PORT), timeout=TIMEOUT) as sock:
        _, handshake = read_packet(sock)
        if callable(answer):
            answer = answer(parse_scramble(handshake))

        capabilities = CLIENT_PROTOCOL_41 | CLIENT_SECURE_CONNECTION
        if plugin is not None:
            capabilities |= CLIENT_PLUGIN_AUTH
        response = bytearray()
        response += struct.pack("<I", capabilities)
        response += struct.pack("<I", 0xFFFFFF)  # max_packet_size
        response += bytes([33])  # character_set (utf8_general_ci)
        response += b"\x00" * 23  # reserved
        response += user.encode() + b"\x00"
        response += bytes([len(answer)]) + answer
        if plugin is not None:
            response += plugin.encode() + b"\x00"
        send_packet(sock, 1, bytes(response))

        packets = [read_packet(sock)]
        for reply in replies:
            sequence_id, packet = packets[-1]
            if packet[0] not in (AUTH_SWITCH_REQUEST, AUTH_MORE_DATA):
                break
            send_packet(sock, sequence_id + 1, reply)
            packets.append(read_packet(sock))
        return packets


def describe(user, sequence_id, packet):
    """Describe a packet without the parts that differ by connection (the scramble) or by name."""
    if packet[0] == AUTH_SWITCH_REQUEST:
        plugin, data = packet[1:].split(b"\x00", 1)
        return f"#{sequence_id} switch to {plugin.decode()} with {len(data)} bytes"
    if packet[0] == AUTH_MORE_DATA:
        return f"#{sequence_id} more data"
    if packet[0] == ERR_PACKET:
        code = packet[1] | (packet[2] << 8)
        message = packet[9:].decode().replace(user, "<user>")
        return f"#{sequence_id} error {code}: {message}"
    if packet[0] == OK_PACKET:
        return f"#{sequence_id} OK"
    return f"#{sequence_id} packet {packet[0]:#x}"


def check(title, names, plugin, answer, replies=()):
    """Print the replies to `names` in one line if they are the same for every name, else every one of them."""
    descriptions = {}
    more_data = set()
    for kind, user in names.items():
        packets = exchange(user, plugin, answer, replies)
        descriptions[kind] = ", ".join(describe(user, *packet) for packet in packets)
        more_data.update(packet for _, packet in packets if packet[0] == AUTH_MORE_DATA)
    if len(set(descriptions.values())) == 1 and len(more_data) <= 1:
        print(f"{title}: {descriptions['unknown']}")
    else:
        print(f"{title}: replies differ: " + "; ".join(f"{kind}: {d}" for kind, d in descriptions.items()))


def check_replies():
    native = "mysql_native_password"
    every_name = FRAME_USERS
    with_password = {kind: name for kind, name in FRAME_USERS.items() if kind != "no_password"}

    check("wrong native answer", every_name, native, WRONG_AUTH_RESPONSE, [b""])
    check("empty native answer", with_password, native, b"", [b""])
    check("caching_sha2_password answer", every_name, "caching_sha2_password", b"y" * 32, [WRONG_AUTH_RESPONSE])
    check("answer without a plugin name", every_name, None, WRONG_AUTH_RESPONSE, [b""])
    check("public key request", every_name, native, WRONG_AUTH_RESPONSE, [b"\x01", b""])
    check("malformed native answer", every_name, native, b"z" * 5, [b""])

    # A failed login is authenticated, and so counted, once.
    check("one login each", LOG_USERS, native, WRONG_AUTH_RESPONSE, [b""])
    existing = {kind: name for kind, name in LOG_USERS.items() if kind != "unknown"}
    run_query("SYSTEM FLUSH LOGS session_log")
    rows = select(
        "SELECT user, count() FROM system.session_log WHERE type = 'LoginFailure' AND interface = 'MySQL' "
        f"AND user IN ({', '.join(repr(name) for name in existing.values())}) GROUP BY user"
    )
    counts = dict(row.split("\t") for row in rows.splitlines())
    print("failed logins in session_log: " + ", ".join(f"{kind} {counts.get(name, '0')}" for kind, name in existing.items()))

    # A correct answer still logs in at once.
    for kind in ("double_sha1", "plaintext"):
        packets = exchange(FRAME_USERS[kind], native, native_password_answer)
        print(f"{kind} with the correct native answer: " + ", ".join(describe(FRAME_USERS[kind], *p) for p in packets))
    packets = exchange(FRAME_USERS["double_sha1"], None, native_password_answer)
    print("double_sha1 with the correct answer without a plugin name: " + ", ".join(describe(FRAME_USERS["double_sha1"], *p) for p in packets))
    packets = exchange(FRAME_USERS["no_password"], native, b"")
    print("no_password with an empty answer: " + ", ".join(describe(FRAME_USERS["no_password"], *p) for p in packets))


def main():
    run_query(f"DROP USER IF EXISTS {PASSWORD_USER}, {SHA256_USER}")
    try:
        run_query(f"CREATE USER {PASSWORD_USER} IDENTIFIED WITH double_sha1_password BY 'password'")
        run_query(f"CREATE USER {SHA256_USER} IDENTIFIED WITH sha256_password BY 'password'")

        for user in (PASSWORD_USER, SHA256_USER, UNKNOWN_USER):
            code, message = login(user)
            assert code == AUTHENTICATION_FAILED, f"{user}: error {code}: {message}"
            expected = f"{user}: Authentication failed: password is incorrect, or there is no user with such name"
            assert message == expected, f"{user}: unexpected error: {message}"
    finally:
        run_query(f"DROP USER IF EXISTS {PASSWORD_USER}, {SHA256_USER}")

    print("every user got the generic authentication error")

    run_query(f"DROP USER IF EXISTS {', '.join(NEW_USERS)}")
    try:
        for names in (FRAME_USERS, LOG_USERS):
            for kind, name in names.items():
                if kind != "unknown":
                    run_query(f"CREATE USER {name} IDENTIFIED WITH {IDENTIFICATIONS[kind]}")
        check_replies()
    finally:
        run_query(f"DROP USER IF EXISTS {', '.join(NEW_USERS)}")


if __name__ == "__main__":
    main()
