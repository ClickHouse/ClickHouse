#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: the MySQL client of ClickHouse is not built in the fast test, as in 05962.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -e
PYTHONPATH="$CUR_DIR/helpers" python3 - <<'PY'
"""The MySQL client encrypts the password with the RSA public key of the server (`sha256_password`).

A fake MySQL server which cannot do TLS greets the client with the `sha256_password` plugin. On a
connection which is not encrypted the client asks for the public key of the server (the answer 0x01)
and encrypts the password with it: the password and its terminating zero byte XOR-ed with the
scramble of the server, then RSA with OAEP padding -- "SHA-256 Pluggable Authentication" of the
MySQL manual, and what `mysqlxx::Authentication::encryptPassword` does. The server decrypts the
answer, undoes the XOR and returns what it recovered, so the row the test prints is the password
the client encrypted. One password is shorter than the 20-byte scramble, the other one longer.
"""

import os
import shlex
import socket
import struct
import subprocess
import tempfile
import threading

from fake_mysql_server import SCRAMBLE, Connection, Disconnected
from fake_mysql_server import SERVER_CAPABILITIES as CAPS
from fake_mysql_server import SERVER_STATUS_AUTOCOMMIT as STATUS

CLIENT = shlex.split(os.environ["CLICKHOUSE_CLIENT"])
PASSWORDS = ["secret", "a password of 0123456789 more than twenty bytes 0123456789"]
QUERY, PING = 0x03, 0x0E

# `CAPS` of the fake server has no `CLIENT_SSL`, so the client cannot start TLS and has to encrypt
# the password instead of sending it as it is. The scramble is sent with a terminating zero byte.
GREETING = (
    b"\x0a8.0.0-fake\x00" + struct.pack("<I", 1) + SCRAMBLE[:8]
    + struct.pack("<BHBHHB", 0, CAPS & 0xFFFF, 45, STATUS, CAPS >> 16, len(SCRAMBLE) + 1)
    + b"\x00" * 10 + SCRAMBLE[8:] + b"\x00sha256_password\x00"
)


def openssl(*args, data=None):
    return subprocess.run(["openssl", *args], input=data, capture_output=True, check=True).stdout


KEY = os.path.join(tempfile.mkdtemp(), "key.pem")
DECRYPT = ["pkeyutl", "-decrypt", "-inkey", KEY, "-pkeyopt", "rsa_padding_mode:oaep"]
openssl("genrsa", "-out", KEY, "2048")
PUBLIC_KEY = openssl("rsa", "-in", KEY, "-pubout")


def serve(sock):
    """Answers one client: the greeting, the public key, then the queries it sends."""
    connection = Connection(sock, 1)
    try:
        connection.send(GREETING)
        connection.read_packet()
        connection.send(b"\x01" + PUBLIC_KEY)  # The public key which the client has asked for.
        plain = openssl(*DECRYPT, data=connection.read_packet())
        # The XOR with the scramble, undone. The client XOR-s the terminating zero byte too, so the
        # recovered bytes must be exactly one zero-terminated string; anything else is reported.
        recovered = bytes(b ^ SCRAMBLE[i % len(SCRAMBLE)] for i, b in enumerate(plain))
        terminated = recovered.endswith(b"\x00") and b"\x00" not in recovered[:-1]
        password = recovered[:-1] if terminated else b"not zero-terminated " + recovered.hex().encode()
        connection.ok()

        while True:
            connection.sequence = 0
            packet = connection.read_packet()
            if packet[0] == PING:
                connection.ok()
            elif packet[0] != QUERY:  # The client ends the connection with Quit.
                return
            elif packet[1:] == b"SELECT @@sql_mode":
                connection.result([b"@@sql_mode"], [[b"STRICT_TRANS_TABLES"]])
            elif packet[1:].startswith(b"SET "):
                connection.ok()
            else:
                connection.result([b"s"], [[password]])
    except (Disconnected, OSError):
        pass
    finally:
        sock.close()


def accept(listener):
    while True:
        sock, _ = listener.accept()
        threading.Thread(target=serve, args=(sock,), daemon=True).start()


def main():
    listener = socket.create_server(("127.0.0.1", 0))
    threading.Thread(target=accept, args=(listener,), daemon=True).start()
    port = listener.getsockname()[1]

    # One client for all the statements; every table opens its own MySQL connection.
    numbers = range(len(PASSWORDS))
    statements = [
        f"CREATE TABLE t_rsa_{number} (s Nullable(String)) "
        f"ENGINE = MySQL('127.0.0.1:{port}', 'db', 't', 'u', '{password}') "
        "SETTINGS connection_max_tries = 1, connection_pool_size = 1"
        for number, password in enumerate(PASSWORDS)
    ]
    statements += [f"SELECT s FROM t_rsa_{number}" for number in numbers]
    statements += [f"DROP TABLE t_rsa_{number}" for number in numbers]
    run = subprocess.run(
        CLIENT + ["-q", ";\n".join(statements)], capture_output=True, text=True, check=True
    )
    print(run.stdout.strip())


main()
PY
