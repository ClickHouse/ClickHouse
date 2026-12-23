import base64
import hashlib
import hmac
import os
import re
import socket
import struct

import psycopg2
import pytest

from helpers.cluster import ClickHouseCluster

# The PostgreSQL protocol shows a name that has no SCRAM verifier a salt derived from a secret and the name, so that
# such a name cannot be told from a `scram_sha256_password` user. The secret must be the same after a restart and on
# every server that shares the users, as the salt of a real user is.

SECRET = "8b1f0e0c4a6d4e3f9a2b7c5d1e8f6a3b2c9d0e7f4a1b8c5d2e9f6a3b0c7d4e1f"
SECRET_FILE = "/var/lib/clickhouse/postgresql_mock_salt_secret"
SHORT_SECRET_CONFIG = "/etc/clickhouse-server/config.d/short_mock_salt_secret.xml"
PORT = 5433

cluster = ClickHouseCluster(__file__)
node1 = cluster.add_instance("node1", main_configs=["configs/postgresql.xml", "configs/mock_salt_secret.xml"])
node2 = cluster.add_instance("node2", main_configs=["configs/postgresql.xml", "configs/mock_salt_secret.xml"])
node3 = cluster.add_instance("node3", main_configs=["configs/postgresql.xml"], stay_alive=True)


@pytest.fixture(scope="module", autouse=True)
def started_cluster():
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown()


def read_message(sock):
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


def salt_of(node, user):
    """The salt that the server sends in `AuthenticationSASLContinue` for the name."""
    with socket.create_connection((node.ip_address, PORT), timeout=30) as sock:
        payload = ("user\x00" + user + "\x00\x00").encode()
        sock.sendall(struct.pack(">ii", 8 + len(payload), 196608) + payload)
        message_type, body = read_message(sock)
        assert message_type == b"R" and struct.unpack(">i", body[:4])[0] == 10, (message_type, body)

        client_first = ("n,,n=,r=" + base64.b64encode(os.urandom(18)).decode()).encode()
        body = b"SCRAM-SHA-256\x00" + struct.pack(">i", len(client_first)) + client_first
        sock.sendall(b"p" + struct.pack(">i", 4 + len(body)) + body)
        message_type, body = read_message(sock)
        assert message_type == b"R" and struct.unpack(">i", body[:4])[0] == 11, (message_type, body)
        attributes = dict(attribute.split("=", 1) for attribute in body[4:].decode().split(","))
        assert attributes["i"] == "4096"
        return attributes["s"]


def expected_salt(secret, user):
    return hmac.new(secret.encode(), user.encode(), hashlib.sha256).hexdigest().upper()


def test_shared_secret():
    assert salt_of(node1, "unknown_user") == salt_of(node2, "unknown_user") == expected_salt(SECRET, "unknown_user")

    node1.query("CREATE USER plaintext_user IDENTIFIED WITH plaintext_password BY 'plaintext_pass'")
    try:
        assert salt_of(node1, "plaintext_user") == expected_salt(SECRET, "plaintext_user")

        conn = psycopg2.connect(
            host=node1.ip_address, port=PORT, user="plaintext_user", password="plaintext_pass", dbname="default"
        )
        try:
            cursor = conn.cursor()
            cursor.execute("SELECT currentUser()")
            assert cursor.fetchall() == [("plaintext_user",)]
        finally:
            conn.close()

        with pytest.raises(psycopg2.OperationalError, match="Invalid user or password"):
            psycopg2.connect(host=node1.ip_address, port=PORT, user="plaintext_user", password="wrong", dbname="default")
    finally:
        node1.query("DROP USER plaintext_user")


def test_generated_secret_persists():
    salt = salt_of(node3, "unknown_user")
    assert re.fullmatch("[0-9A-F]{64}", salt)
    assert salt != salt_of(node1, "unknown_user")

    assert node3.exec_in_container(["stat", "-c", "%a", SECRET_FILE]).strip() == "600"
    secret = node3.exec_in_container(["cat", SECRET_FILE])
    assert re.fullmatch("[0-9A-F]{64}", secret)
    assert salt == expected_salt(secret, "unknown_user")

    node3.restart_clickhouse()
    assert salt_of(node3, "unknown_user") == salt


def test_corrupted_secret_file_is_not_replaced():
    salt = salt_of(node3, "unknown_user")
    secret = node3.exec_in_container(["cat", SECRET_FILE])

    node3.stop_clickhouse()
    node3.exec_in_container(["truncate", "-s", "10", SECRET_FILE])
    node3.start_clickhouse(expected_to_fail=True)
    assert node3.grep_in_log(f"The file {SECRET_FILE} must contain the secret of the PostgreSQL protocol")
    assert node3.exec_in_container(["stat", "-c", "%s", SECRET_FILE]).strip() == "10"

    node3.exec_in_container(["bash", "-c", f"printf '%s' '{secret}' > {SECRET_FILE}"])
    node3.start_clickhouse()
    assert salt_of(node3, "unknown_user") == salt


def test_short_configured_secret_is_refused():
    node3.stop_clickhouse()
    node3.replace_config(
        SHORT_SECRET_CONFIG, "<clickhouse><postgresql_mock_salt_secret>0123456789</postgresql_mock_salt_secret></clickhouse>"
    )
    node3.start_clickhouse(expected_to_fail=True)
    assert node3.grep_in_log("postgresql_mock_salt_secret. must be at least 32 characters long")

    node3.exec_in_container(["rm", SHORT_SECRET_CONFIG])
    node3.start_clickhouse()
    assert re.fullmatch("[0-9A-F]{64}", salt_of(node3, "unknown_user"))
