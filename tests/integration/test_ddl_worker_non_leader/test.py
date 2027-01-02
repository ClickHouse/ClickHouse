import time

import pytest

from helpers.cluster import ClickHouseCluster
from helpers.network import PartitionManager
from helpers.test_tools import assert_eq_with_retry

cluster = ClickHouseCluster(__file__)
node1 = cluster.add_instance(
    "node1", main_configs=["configs/remote_servers.xml"], with_zookeeper=True
)
node2 = cluster.add_instance(
    "node2", main_configs=["configs/remote_servers.xml"], with_zookeeper=True
)


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster.start()

        yield cluster
    finally:
        cluster.shutdown()


def test_non_leader_replica(started_cluster):
    node1.query("DROP TABLE IF EXISTS sometable SYNC")
    node2.query("DROP TABLE IF EXISTS sometable SYNC")
    node1.query("DROP TABLE IF EXISTS new_table_with_ddl")
    node2.query("DROP TABLE IF EXISTS new_table_with_ddl")

    node1.query(
        """CREATE TABLE IF NOT EXISTS sometable(id UInt32, value String)
    ENGINE = ReplicatedMergeTree('/clickhouse/tables/0/sometable', '1') ORDER BY tuple()"""
    )

    node2.query(
        """CREATE TABLE IF NOT EXISTS sometable(id UInt32, value String)
    ENGINE = ReplicatedMergeTree('/clickhouse/tables/0/sometable', '2') ORDER BY tuple() SETTINGS replicated_can_become_leader = 0"""
    )

    node1.query(
        "INSERT INTO sometable SELECT number, toString(number) FROM numbers(100)"
    )
    node2.query("SYSTEM SYNC REPLICA sometable")

    assert node1.query("SELECT COUNT() FROM sometable") == "100\n"
    assert node2.query("SELECT COUNT() FROM sometable") == "100\n"

    with PartitionManager() as pm:
        pm.drop_instance_zk_connections(node1)

        # this query should be executed by leader, but leader partitioned from zookeeper
        with pytest.raises(Exception):
            node2.query(
                "ALTER TABLE sometable ON CLUSTER 'test_cluster' MODIFY COLUMN value UInt64 SETTINGS distributed_ddl_task_timeout=5"
            )

    for _ in range(100):
        if "UInt64" in node1.query(
            "SELECT type FROM system.columns WHERE name='value' and table = 'sometable'"
        ):
            break
        time.sleep(0.1)

    for _ in range(100):
        if "UInt64" in node2.query(
            "SELECT type FROM system.columns WHERE name='value' and table = 'sometable'"
        ):
            break
        time.sleep(0.1)

    assert "UInt64" in node1.query(
        "SELECT type FROM system.columns WHERE name='value' and table = 'sometable'"
    )
    assert "UInt64" in node2.query(
        "SELECT type FROM system.columns WHERE name='value' and table = 'sometable'"
    )

    # Checking that DDLWorker doesn't hung and still able to execute DDL queries
    node1.query(
        "CREATE TABLE new_table_with_ddl ON CLUSTER 'test_cluster' (key UInt32) ENGINE=MergeTree() ORDER BY tuple()",
        settings={"distributed_ddl_task_timeout": "10"},
    )
    assert node1.query("EXISTS new_table_with_ddl") == "1\n"
    assert node2.query("EXISTS new_table_with_ddl") == "1\n"


def test_leader_only_ddl_with_inactive_replica(started_cluster):
    table = "ddl_inactive_replica"
    path = f"/clickhouse/tables/{table}"
    queue = "/clickhouse/task_queue/ddl"
    settings = {
        "lightweight_deletes_sync": 2,
        "alter_sync": 2,
        "mutations_sync": 2,
        "replication_wait_for_inactive_replica_timeout": 0,
    }
    zk = started_cluster.get_kazoo_client("zoo1")
    try:
        node1.query(
            f"CREATE TABLE {table} ON CLUSTER test_cluster (id UInt64) "
            f"ENGINE = ReplicatedMergeTree('{path}', '{{instance}}') ORDER BY id"
        )
        node1.query(f"INSERT INTO {table} VALUES (1), (2), (3)")
        node2.query(f"SYSTEM SYNC REPLICA {table}")

        # Keep both DDL workers online while the table replica is inactive.
        node2.query(f"SYSTEM STOP REPLICATION QUEUES {table}")
        zk.delete(f"{path}/replicas/node2/is_active")
        for query in (
            f"DELETE FROM {table} ON CLUSTER test_cluster WHERE id = 1",
            f"ALTER TABLE {table} ON CLUSTER test_cluster ADD COLUMN c UInt8, DELETE WHERE id = 2",
        ):
            before = set(zk.get_children(queue))
            error = node1.query_and_get_error(query, settings=settings, timeout=30)
            assert "(UNFINISHED)" in error and "replicas are inactive right now" in error
            (entry,) = set(zk.get_children(queue)) - before
            assert zk.exists(f"{queue}/{entry}/shards/node1:9000,node2:9000/executed")

        node2.query(f"SYSTEM START REPLICATION QUEUES {table}")
        node2.query(f"SYSTEM RESTART REPLICA {table}")
        for node in (node1, node2):
            assert_eq_with_retry(node, f"SELECT id, c FROM {table} ORDER BY id", "3\t0\n")
    finally:
        zk.stop()
        zk.close()
        for node in (node1, node2):
            node.query(f"DROP TABLE IF EXISTS {table} SYNC")
