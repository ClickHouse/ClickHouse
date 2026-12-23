#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: the PostgreSQL compatibility port is not enabled in fasttest, and the sha256_password user needs OpenSSL.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# An unauthenticated PostgreSQL client gets the same authentication failure reply for a user name that does
# not exist, for a user whose authentication method the protocol cannot use, for a user whose
# `scram_sha256_password` configuration the protocol cannot represent, and for a wrong password.

USER_NONEXISTENT="pg_nosuchuser_${CLICKHOUSE_DATABASE}"
USER_SHA256="pg_sha256_${CLICKHOUSE_DATABASE}"
USER_SCRAM="pg_scram_${CLICKHOUSE_DATABASE}"
USER_PLAINTEXT="pg_plaintext_${CLICKHOUSE_DATABASE}"

function drop_users()
{
    $CLICKHOUSE_CLIENT --query "DROP USER IF EXISTS ${USER_NONEXISTENT}, ${USER_SHA256}, ${USER_SCRAM}, ${USER_PLAINTEXT}"
}

drop_users
$CLICKHOUSE_CLIENT --query "CREATE USER ${USER_SHA256} HOST IP '127.0.0.1' IDENTIFIED WITH sha256_password BY 'pass'"
$CLICKHOUSE_CLIENT --query "CREATE USER ${USER_SCRAM} HOST IP '127.0.0.1' IDENTIFIED WITH scram_sha256_password BY 'pass', scram_sha256_password BY 'other'"
$CLICKHOUSE_CLIENT --query "CREATE USER ${USER_PLAINTEXT} HOST IP '127.0.0.1' IDENTIFIED WITH plaintext_password BY 'pass'"

CLICKHOUSE_PORT_POSTGRESQL="$CLICKHOUSE_PORT_POSTGRESQL" USER_NONEXISTENT="$USER_NONEXISTENT" USER_SHA256="$USER_SHA256" \
    USER_SCRAM="$USER_SCRAM" USER_PLAINTEXT="$USER_PLAINTEXT" python3 - <<'PYTHON'
import base64
import hashlib
import hmac
import os
import socket
import struct

port = int(os.environ["CLICKHOUSE_PORT_POSTGRESQL"])


def read_message(sock):
    """Reads one backend message: a type byte, a length that counts itself, and the body."""
    def recv_exactly(size):
        data = b""
        while len(data) < size:
            chunk = sock.recv(size - len(data))
            if not chunk:
                raise AssertionError("the connection closed before a complete message")
            data += chunk
        return data

    message_type = recv_exactly(1)
    (length,) = struct.unpack(">i", recv_exactly(4))
    return message_type, recv_exactly(length - 4)


def describe(message):
    message_type, body = message
    if message_type == b"E":
        fields = {chr(field[0]): field[1:].decode() for field in body.split(b"\x00") if field}
        return f"ErrorResponse S={fields.get('S')} C={fields.get('C')} M={fields.get('M')}"
    if message_type == b"R":
        return f"AuthenticationRequest {struct.unpack('>i', body[:4])[0]}"
    return f"unexpected {message_type!r}"


def send_password_message(sock, body):
    sock.sendall(b"p" + struct.pack(">i", 4 + len(body)) + body)


def first_message(user, password="dummy"):
    """Sends a `StartupMessage` for the user and returns the first backend message. If the server asks for a
    SCRAM-SHA-256 exchange, runs it with the password and returns the message after the final client message instead."""
    sock = socket.create_connection(("127.0.0.1", port), timeout=30)
    sock.settimeout(30)
    payload = ("user\x00" + user + "\x00\x00").encode()
    sock.sendall(struct.pack(">ii", 8 + len(payload), 196608) + payload)
    message = read_message(sock)
    if message[0] == b"R" and struct.unpack(">i", message[1][:4])[0] == 10:
        client_first_bare = "n=,r=" + base64.b64encode(os.urandom(18)).decode()
        client_first = ("n,," + client_first_bare).encode()
        send_password_message(sock, b"SCRAM-SHA-256\x00" + struct.pack(">i", len(client_first)) + client_first)
        server_first = read_message(sock)[1][4:].decode()
        attributes = dict(attribute.split("=", 1) for attribute in server_first.split(","))
        salted_password = hashlib.pbkdf2_hmac(
            "sha256", password.encode(), base64.b64decode(attributes["s"]), int(attributes["i"]))
        client_key = hmac.new(salted_password, b"Client Key", hashlib.sha256).digest()
        client_final_without_proof = "c=biws,r=" + attributes["r"]
        auth_message = ",".join([client_first_bare, server_first, client_final_without_proof]).encode()
        signature = hmac.new(hashlib.sha256(client_key).digest(), auth_message, hashlib.sha256).digest()
        proof = base64.b64encode(bytes(a ^ b for a, b in zip(client_key, signature))).decode()
        send_password_message(sock, (client_final_without_proof + ",p=" + proof).encode())
        message = read_message(sock)
    sock.close()
    return message


replies = [
    ("unknown user", first_message(os.environ["USER_NONEXISTENT"])),
    ("sha256_password user", first_message(os.environ["USER_SHA256"])),
    ("unsupported scram_sha256_password configuration", first_message(os.environ["USER_SCRAM"])),
    ("plaintext_password user, wrong password", first_message(os.environ["USER_PLAINTEXT"], "wrong")),
]

for label, message in replies:
    print(f"{label}: {describe(message)}")

print("all replies identical:", len({message for _, message in replies}) == 1)
PYTHON

drop_users
