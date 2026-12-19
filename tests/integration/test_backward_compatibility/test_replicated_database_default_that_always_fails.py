# A replica of a `Replicated` database must apply what its initiator committed, also a column default that the current
# server rejects because it fails every time it is computed (`allow_default_expressions_that_always_fail`): during a
# rolling upgrade the initiator can be a server without that check. The same holds for a new replica, which creates the
# tables from the definitions stored in Keeper. https://github.com/ClickHouse/ClickHouse/issues/44150

import uuid

import pytest

from helpers.cluster import CLICKHOUSE_CI_MIN_TESTED_VERSION, ClickHouseCluster

cluster = ClickHouseCluster(__file__)
node_new = cluster.add_instance("node_new", with_zookeeper=True)
node_old = cluster.add_instance(
    "node_old",
    image="clickhouse/clickhouse-server",
    tag=CLICKHOUSE_CI_MIN_TESTED_VERSION,
    with_installed_binary=True,
    with_zookeeper=True,
)


@pytest.fixture(scope="module")
def start_cluster():
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown()


def drop_databases(db):
    node_old.query(f"DROP DATABASE IF EXISTS {db} SYNC")
    node_new.query(f"DROP DATABASE IF EXISTS {db} SYNC")
    node_new.query(f"DROP DATABASE IF EXISTS {db}_broken_tables SYNC")
    node_new.query(f"DROP DATABASE IF EXISTS {db}_broken_replicated_tables SYNC")


# A replica that cannot apply an entry recovers in the end: it moves its tables to `<db>_broken_tables` and re-creates
# them from Keeper, which also gives the columns. So the tests also check that nothing was moved aside.
def moved_aside(db):
    return node_new.query(
        f"SELECT count() FROM system.databases WHERE startsWith(name, '{db}_broken')"
    )


def test_replica_applies_default_that_always_fails_from_old_initiator(start_cluster):
    db = f"db_{uuid.uuid4().hex[:8]}"
    path = f"/clickhouse/databases/{db}"

    node_new.query(f"CREATE DATABASE {db} ENGINE = Replicated('{path}', 's1', 'new')")
    node_old.query(f"CREATE DATABASE {db} ENGINE = Replicated('{path}', 's1', 'old')")
    try:
        # The old server has no such check, so it accepts both statements. Each query waits until both replicas execute it.
        node_old.query(
            f"CREATE TABLE {db}.t (v Array(Float32), b Float32 DEFAULT v) ENGINE = MergeTree ORDER BY tuple()"
        )
        node_old.query(f"ALTER TABLE {db}.t ADD COLUMN c Float32 DEFAULT v")
        node_new.query(f"SYSTEM SYNC DATABASE REPLICA {db}")
        assert (
            node_new.query(
                f"SELECT name FROM system.columns WHERE database = '{db}' AND table = 't' ORDER BY name"
            )
            == "b\nc\nv\n"
        )
        assert moved_aside(db) == "0\n"
    finally:
        drop_databases(db)


def test_new_replica_creates_table_with_default_that_always_fails(start_cluster):
    db = f"db_{uuid.uuid4().hex[:8]}"
    path = f"/clickhouse/databases/{db}"

    node_old.query(f"CREATE DATABASE {db} ENGINE = Replicated('{path}', 's1', 'old')")
    try:
        node_old.query(
            f"CREATE TABLE {db}.t (v Array(Float32), b Float32 DEFAULT v) ENGINE = MergeTree ORDER BY tuple()"
        )
        node_new.query(f"CREATE DATABASE {db} ENGINE = Replicated('{path}', 's1', 'new')")
        node_new.query(f"SYSTEM SYNC DATABASE REPLICA {db}")
        assert (
            node_new.query(
                f"SELECT name FROM system.columns WHERE database = '{db}' AND table = 't' ORDER BY name"
            )
            == "b\nv\n"
        )
        assert moved_aside(db) == "0\n"
    finally:
        drop_databases(db)
