#!/usr/bin/env python3
# Tags: no-fasttest, no-parallel-replicas
# no-fasttest: requires clickhouse_driver, and the interserver secret requires SSL
# no-parallel-replicas: the test checks the user of the queries that a Distributed table sends to its shards

# A user keeps an open TCP connection. Then an admin renames the user and creates a different user with the old name.
# The later queries of the open connection must use the new name: in `currentUser()`, and as the initial user
# that a cluster with a secret runs the query as on its shards. Otherwise the connection reads the shards with
# the privileges of the other user.

import os
import urllib.parse
import urllib.request

from clickhouse_driver import Client
from clickhouse_driver.errors import ServerException

CLICKHOUSE_HOST = os.environ.get("CLICKHOUSE_HOST", "localhost")
CLICKHOUSE_PORT_TCP = int(os.environ.get("CLICKHOUSE_PORT_TCP", "9000"))
CLICKHOUSE_PORT_HTTP = int(os.environ.get("CLICKHOUSE_PORT_HTTP", "8123"))
CLICKHOUSE_DATABASE = os.environ.get("CLICKHOUSE_DATABASE", "default")
HTTP_URL = f"http://{CLICKHOUSE_HOST}:{CLICKHOUSE_PORT_HTTP}/"

DB = CLICKHOUSE_DATABASE
OLD_NAME = f"u_old_{DB}"
NEW_NAME = f"u_new_{DB}"
LABELS = {OLD_NAME: "old_name", NEW_NAME: "new_name"}


def query(sql):
    url = HTTP_URL + "?" + urllib.parse.urlencode({"user": "default"})
    with urllib.request.urlopen(url, data=sql.encode(), timeout=60) as response:
        return response.read().decode().rstrip("\n")


def connect(user):
    return Client(CLICKHOUSE_HOST, port=CLICKHOUSE_PORT_TCP, user=user, password="")


def user_names(client):
    names = client.execute("SELECT currentUser(), authenticatedUser()")[0]
    return " ".join(LABELS.get(name, name) for name in names)


def remote_count(client, table):
    # Without `prefer_localhost_replica = 0` the local shard is read with the access of the session itself.
    try:
        return client.execute(f"SELECT count() FROM {DB}.{table} SETTINGS prefer_localhost_replica = 0")[0][0]
    except ServerException as e:
        return f"error {e.code}"


def fresh_remote_count(user, table):
    client = connect(user)
    try:
        return remote_count(client, table)
    finally:
        client.disconnect()


for statement in [
    f"CREATE TABLE {DB}.t (x UInt8) ENGINE = MergeTree ORDER BY x",
    f"INSERT INTO {DB}.t VALUES (1)",
    f"CREATE TABLE {DB}.t_dist AS {DB}.t ENGINE = Distributed(test_cluster_interserver_secret, {DB}, t)",
    f"CREATE TABLE {DB}.secret (x UInt8) ENGINE = MergeTree ORDER BY x",
    f"INSERT INTO {DB}.secret VALUES (1)",
    f"CREATE TABLE {DB}.secret_dist AS {DB}.secret ENGINE = Distributed(test_cluster_interserver_secret, {DB}, secret)",
    f"DROP USER IF EXISTS {OLD_NAME}, {NEW_NAME}",
    f"CREATE USER {OLD_NAME} NOT IDENTIFIED",
    f"GRANT SELECT ON {DB}.t TO {OLD_NAME}",
    f"GRANT SELECT ON {DB}.t_dist TO {OLD_NAME}",
    f"GRANT SELECT ON {DB}.secret_dist TO {OLD_NAME}",
]:
    query(statement)

try:
    # `clickhouse_driver` reconnects after any exception, so this connection runs no failing query before its last one.
    conn = connect(OLD_NAME)
    print("--- the open connection before the rename")
    print(user_names(conn))

    print("--- the user may not read the table on the shards")
    print(fresh_remote_count(OLD_NAME, "secret_dist"))

    query(f"ALTER USER {OLD_NAME} RENAME TO {NEW_NAME}")
    query(f"CREATE USER {OLD_NAME} NOT IDENTIFIED")
    query(f"GRANT SELECT ON {DB}.t TO {OLD_NAME}")
    query(f"GRANT SELECT ON {DB}.secret TO {OLD_NAME}")
    query(f"GRANT SELECT ON {DB}.secret_dist TO {OLD_NAME}")

    print("--- a new connection of the renamed user may not read it either")
    print(fresh_remote_count(NEW_NAME, "secret_dist"))
    print("--- a new connection of the other user with the old name may read it")
    print(fresh_remote_count(OLD_NAME, "secret_dist"))

    print("--- the open connection after the rename")
    print(user_names(conn))
    print(remote_count(conn, "t_dist"))
    print(remote_count(conn, "secret_dist"))

    conn.disconnect()
finally:
    query(f"DROP USER IF EXISTS {OLD_NAME}, {NEW_NAME}")
