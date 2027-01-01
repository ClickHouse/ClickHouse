#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: the PostgreSQL compatibility port is not enabled in fasttest, and SCRAM-SHA-256 needs OpenSSL.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Before the client sends any credential, the PostgreSQL protocol asks every name that cannot log in without a password
# for the same SCRAM-SHA-256 exchange, with a salt of the same format, whether the user exists or not and whatever its
# authentication method is.

UNKNOWN_A="pg_unknown_a_${CLICKHOUSE_DATABASE}"
UNKNOWN_B="pg_unknown_b_${CLICKHOUSE_DATABASE}"
USER_PLAINTEXT="pg_plaintext_${CLICKHOUSE_DATABASE}"
USER_PLAINTEXT_EMPTY="pg_plaintext_empty_${CLICKHOUSE_DATABASE}"
USER_SCRAM="pg_scram_${CLICKHOUSE_DATABASE}"
USER_SHA256="pg_sha256_${CLICKHOUSE_DATABASE}"
USER_TWO_SCRAM="pg_two_scram_${CLICKHOUSE_DATABASE}"
USER_NO_PASSWORD="pg_no_password_${CLICKHOUSE_DATABASE}"
USER_NO_PASSWORD_DENIED="pg_no_password_denied_${CLICKHOUSE_DATABASE}"

SCRAM_SALT="00112233445566778899AABBCCDDEEFF00112233445566778899AABBCCDDEEFF"
SCRAM_HASH=$(python3 -c "import base64, hashlib; print(hashlib.pbkdf2_hmac('sha256', b'scram_pass', base64.b64decode('${SCRAM_SALT}'), 4096).hex())")

function drop_users()
{
    $CLICKHOUSE_CLIENT --query "DROP USER IF EXISTS ${USER_PLAINTEXT}, ${USER_PLAINTEXT_EMPTY}, ${USER_SCRAM}, ${USER_SHA256}, ${USER_TWO_SCRAM}, ${USER_NO_PASSWORD}, ${USER_NO_PASSWORD_DENIED}"
}

drop_users
$CLICKHOUSE_CLIENT --query "CREATE USER ${USER_PLAINTEXT} HOST IP '127.0.0.1' IDENTIFIED WITH plaintext_password BY 'plain_pass'"
$CLICKHOUSE_CLIENT --query "CREATE USER ${USER_PLAINTEXT_EMPTY} HOST IP '127.0.0.1' IDENTIFIED WITH plaintext_password BY ''"
$CLICKHOUSE_CLIENT --query "CREATE USER ${USER_SCRAM} HOST IP '127.0.0.1' IDENTIFIED WITH scram_sha256_hash BY '${SCRAM_HASH}' SALT '${SCRAM_SALT}'"
$CLICKHOUSE_CLIENT --query "CREATE USER ${USER_SHA256} HOST IP '127.0.0.1' IDENTIFIED WITH sha256_password BY 'sha_pass'"
$CLICKHOUSE_CLIENT --query "CREATE USER ${USER_TWO_SCRAM} HOST IP '127.0.0.1' IDENTIFIED WITH scram_sha256_password BY 'p', scram_sha256_password BY 'q'"
$CLICKHOUSE_CLIENT --query "CREATE USER ${USER_NO_PASSWORD} HOST IP '127.0.0.1' IDENTIFIED WITH no_password"
$CLICKHOUSE_CLIENT --query "CREATE USER ${USER_NO_PASSWORD_DENIED} HOST NONE IDENTIFIED WITH no_password"

function run_client()
{
    CLICKHOUSE_PORT_POSTGRESQL="$CLICKHOUSE_PORT_POSTGRESQL" SCRAM_SALT="$SCRAM_SALT" python3 - "$@" <<'PYTHON'
import base64
import hashlib
import hmac
import os
import re
import socket
import struct
import sys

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
        return f"E {fields.get('C')}"
    if message_type == b"R":
        return f"R {struct.unpack('>i', body[:4])[0]}"
    return f"unexpected {message_type!r}"


def send_password_message(sock, body):
    sock.sendall(b"p" + struct.pack(">i", 4 + len(body)) + body)


def connect(user):
    sock = socket.create_connection(("127.0.0.1", port), timeout=30)
    sock.settimeout(30)
    payload = ("user\x00" + user + "\x00\x00").encode()
    sock.sendall(struct.pack(">ii", 8 + len(payload), 196608) + payload)
    return sock


def start_scram(sock, client_first_bare=None):
    """Sends the first client message and returns it without the GS2 header, and the attributes of the server reply."""
    client_first_bare = client_first_bare or "n=,r=" + base64.b64encode(os.urandom(18)).decode()
    client_first = ("n,," + client_first_bare).encode()
    send_password_message(sock, b"SCRAM-SHA-256\x00" + struct.pack(">i", len(client_first)) + client_first)
    message_type, body = read_message(sock)
    assert message_type == b"R" and struct.unpack(">i", body[:4])[0] == 11, describe((message_type, body))
    server_first = body[4:].decode()
    return client_first_bare, server_first, dict(attribute.split("=", 1) for attribute in server_first.split(","))


def probe(user):
    """The first backend message, and for a SCRAM exchange its mechanisms, salt and iteration count."""
    sock = connect(user)
    message = read_message(sock)
    result = {"first": describe(message)}
    if result["first"] == "R 10":
        result["mechanisms"] = message[1][4:]
        _, _, attributes = start_scram(sock)
        result["salt"] = attributes["s"]
        result["iterations"] = attributes["i"]
    sock.close()
    return result


def login(user, password, client_first_bare=None):
    """The backend messages after the final client message of a SCRAM exchange. The server signature of
    `AuthenticationSASLFinal` is checked against the one computed from the password."""
    sock = connect(user)
    message = read_message(sock)
    if describe(message) != "R 10":
        sock.close()
        return describe(message)
    client_first_bare, server_first, attributes = start_scram(sock, client_first_bare)
    salted_password = hashlib.pbkdf2_hmac(
        "sha256", password.encode(), base64.b64decode(attributes["s"]), int(attributes["i"]))
    client_key = hmac.new(salted_password, b"Client Key", hashlib.sha256).digest()
    client_final_without_proof = "c=biws,r=" + attributes["r"]
    auth_message = ",".join([client_first_bare, server_first, client_final_without_proof]).encode()
    signature = hmac.new(hashlib.sha256(client_key).digest(), auth_message, hashlib.sha256).digest()
    proof = base64.b64encode(bytes(a ^ b for a, b in zip(client_key, signature))).decode()
    send_password_message(sock, (client_final_without_proof + ",p=" + proof).encode())
    replies = []
    message = read_message(sock)
    if describe(message) == "R 12":
        server_key = hmac.new(salted_password, b"Server Key", hashlib.sha256).digest()
        server_signature = base64.b64encode(hmac.new(server_key, auth_message, hashlib.sha256).digest())
        replies.append("R 12 verified" if message[1][4:] == b"v=" + server_signature else "R 12 wrong signature")
        message = read_message(sock)
    replies.append(describe(message))
    sock.close()
    return ", ".join(replies)


command = sys.argv[1]
if command == "probe":
    expected_mechanisms = b"SCRAM-SHA-256\x00\x00"
    for argument in sys.argv[2:]:
        label, user = argument.split("=", 1)
        result = probe(user)
        if result["first"] != "R 10":
            print(f"{label}: {result['first']}")
            continue
        salt_format = "hex64" if re.fullmatch("[0-9A-F]{64}", result["salt"]) else f"salt {result['salt']!r}"
        mechanisms = "SASL" if result["mechanisms"] == expected_mechanisms else f"mechanisms {result['mechanisms']!r}"
        print(f"{label}: {mechanisms} {result['iterations']} {salt_format}")
elif command == "salt":
    print(probe(sys.argv[2]).get("salt"))
elif command == "login":
    print(f"{sys.argv[2]}: {login(*sys.argv[3:])}")
PYTHON
}

function same_or_different()
{
    if [[ "$1" == "$2" ]]; then echo "same"; else echo "different"; fi
}

echo "--- the first reply"
run_client probe "unknown=${UNKNOWN_A}" "plaintext_password=${USER_PLAINTEXT}" "scram_sha256_password=${USER_SCRAM}" \
    "sha256_password=${USER_SHA256}" "two scram_sha256_password salts=${USER_TWO_SCRAM}" \
    "no_password, denied=${USER_NO_PASSWORD_DENIED}"
echo "--- a no_password user that can log in is not hidden"
run_client probe "no_password=${USER_NO_PASSWORD}"

echo "--- the salt of a name does not change, and differs between names"
same_or_different "$(run_client salt "${UNKNOWN_A}")" "$(run_client salt "${UNKNOWN_A}")"
same_or_different "$(run_client salt "${UNKNOWN_A}")" "$(run_client salt "${UNKNOWN_B}")"

PLAINTEXT_SALT=$(run_client salt "${USER_PLAINTEXT}")
SHA256_SALT=$(run_client salt "${USER_SHA256}")

echo "--- a scram_sha256_password user shows its own salt"
same_or_different "$(run_client salt "${USER_SCRAM}")" "${SCRAM_SALT}"

echo "--- logins"
run_client login "scram_sha256_password, right password" "${USER_SCRAM}" "scram_pass"
run_client login "scram_sha256_password, wrong password" "${USER_SCRAM}" "wrong"
run_client login "plaintext_password, right password" "${USER_PLAINTEXT}" "plain_pass"
run_client login "plaintext_password, wrong password" "${USER_PLAINTEXT}" "wrong"
run_client login "plaintext_password, empty password" "${USER_PLAINTEXT_EMPTY}" ""
# A nonce is any printable text without a comma (pgjdbc sends such nonces), and a name can end with the letter of an attribute.
run_client login "plaintext_password, 'p=' in the client nonce" "${USER_PLAINTEXT}" "plain_pass" "n=,r=abcp=def"
run_client login "plaintext_password, 'r=' in the client name" "${USER_PLAINTEXT}" "plain_pass" "n=user=3D,r=abcdef"
run_client login "unknown" "${UNKNOWN_A}" "plain_pass"
run_client login "no_password, denied" "${USER_NO_PASSWORD_DENIED}" "x"

drop_users

echo "--- a user without a SCRAM salt of its own shows the salt that its name shows once the user is dropped"
same_or_different "$(run_client salt "${USER_PLAINTEXT}")" "${PLAINTEXT_SALT}"
same_or_different "$(run_client salt "${USER_SHA256}")" "${SHA256_SALT}"
