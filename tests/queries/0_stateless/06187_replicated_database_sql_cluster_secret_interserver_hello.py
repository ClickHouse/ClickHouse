#!/usr/bin/env python3
# Tags: zookeeper

# A peer that knows the `cluster_secret` of a cluster can run a query as any user without a password.
# A `Replicated` database ignores a `cluster_secret` from a named collection created with SQL.
# So the server refuses an interserver login that names the cluster of such a database.
# A database that uses a named collection from the server config is the control: the server accepts the login.

import os
import socket
import urllib.parse
import urllib.request

CLICKHOUSE_HOST = os.environ.get("CLICKHOUSE_HOST", "localhost")
CLICKHOUSE_PORT_TCP = int(os.environ.get("CLICKHOUSE_PORT_TCP", "9000"))
CLICKHOUSE_PORT_HTTP = int(os.environ.get("CLICKHOUSE_PORT_HTTP", "8123"))
CLICKHOUSE_DATABASE = os.environ.get("CLICKHOUSE_DATABASE", "default")
HTTP_URL = f"http://{CLICKHOUSE_HOST}:{CLICKHOUSE_PORT_HTTP}/"

# Interserver mode needs at least this revision.
CLIENT_REVISION = 54462
CLIENT_HELLO = 0
SERVER_HELLO = 0

SQL_COLLECTION = f"collection_{CLICKHOUSE_DATABASE}"
# Defined in `tests/config/config.d/named_collection.xml`.
CONFIG_COLLECTION = "replicated_database_cluster_secret"
SQL_COLLECTION_DB = f"{CLICKHOUSE_DATABASE}_sql_collection"
CONFIG_COLLECTION_DB = f"{CLICKHOUSE_DATABASE}_config_collection"
ZK_PATH = f"/test/{CLICKHOUSE_DATABASE}/06187_interserver_hello"


def query(sql):
    # The stress test runs a fuzzer on the server. It runs changed copies of each query.
    # A copy of `DETACH DATABASE` can detach the database again. Then the cleanup does not drop it,
    # and the server cannot load it after a restart, because its named collection is gone.
    url = HTTP_URL + "?" + urllib.parse.urlencode({"user": "default", "ast_fuzzer_runs": 0})
    with urllib.request.urlopen(url, data=sql.encode(), timeout=300) as response:
        return response.read().decode().rstrip("\n")


def varuint(value):
    result = bytearray()
    while value > 0x7F:
        result.append(0x80 | (value & 0x7F))
        value >>= 7
    result.append(value)
    return bytes(result)


def string(value):
    data = value.encode()
    return varuint(len(data)) + data


def interserver_hello(cluster):
    packet = bytearray()
    packet += varuint(CLIENT_HELLO)
    packet += string("interserver hello test")  # Client name.
    packet += varuint(25)  # Major version.
    packet += varuint(1)  # Minor version.
    packet += varuint(CLIENT_REVISION)
    packet += string("")  # Default database.
    packet += string(" INTERSERVER SECRET ")  # This user name starts the interserver mode.
    packet += string("")  # Password.
    packet += string(cluster)
    packet += string("A" * 16)  # Salt.

    with socket.create_connection((CLICKHOUSE_HOST, CLICKHOUSE_PORT_TCP), timeout=60) as sock:
        sock.sendall(packet)
        try:
            reply = sock.recv(1)
        except ConnectionResetError:
            reply = b""

    # The server sends its hello when the cluster has a secret.
    # It closes the connection without an answer when the cluster has no secret.
    if reply == bytes([SERVER_HELLO]):
        return "accepted"
    if not reply:
        return "refused"
    raise AssertionError(f"Unexpected answer to the interserver hello: {reply!r}")


try:
    query(f"CREATE NAMED COLLECTION {SQL_COLLECTION} AS cluster_username = 'default'")
    query(
        f"CREATE DATABASE {SQL_COLLECTION_DB} ENGINE = Replicated('{ZK_PATH}/sql', 's1', 'r1') "
        f"SETTINGS collection_name = '{SQL_COLLECTION}'"
    )
    query(
        f"CREATE DATABASE {CONFIG_COLLECTION_DB} ENGINE = Replicated('{ZK_PATH}/config', 's1', 'r1') "
        f"SETTINGS collection_name = '{CONFIG_COLLECTION}'"
    )

    # The named collection gets the cluster secret later. The database reads it again when it attaches.
    query(f"ALTER NAMED COLLECTION {SQL_COLLECTION} SET cluster_secret = 'secret'")
    query(f"DETACH DATABASE {SQL_COLLECTION_DB}")
    query(f"ATTACH DATABASE {SQL_COLLECTION_DB}")

    # The database is attached and its named collection has the secret. So a refusal is not from an unknown cluster.
    print(query(f"SELECT engine FROM system.databases WHERE name = '{SQL_COLLECTION_DB}'"))
    print(query(f"SELECT mapContains(collection, 'cluster_secret') FROM system.named_collections WHERE name = '{SQL_COLLECTION}'"))

    print("named collection from the server config:", interserver_hello(CONFIG_COLLECTION_DB))
    print("named collection created with SQL:", interserver_hello(SQL_COLLECTION_DB))
finally:
    query(f"DROP DATABASE IF EXISTS {SQL_COLLECTION_DB} SYNC")
    query(f"DROP DATABASE IF EXISTS {CONFIG_COLLECTION_DB} SYNC")
    query(f"DROP NAMED COLLECTION IF EXISTS {SQL_COLLECTION}")
