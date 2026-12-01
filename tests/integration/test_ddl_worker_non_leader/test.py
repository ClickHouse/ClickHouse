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
    table = "default.ddl_inactive_replica"
    table_path = "/clickhouse/tables/ddl_inactive_replica"
    ddl_queue = "/clickhouse/task_queue/ddl"
    zk = started_cluster.get_kazoo_client("zoo1")
    try:
        node1.query(
            f"CREATE TABLE {table} ON CLUSTER test_cluster (id UInt64) "
            f"ENGINE = ReplicatedMergeTree('{table_path}', '{{instance}}') ORDER BY id"
        )
        node1.query(f"INSERT INTO {table} VALUES (1)")
        node2.query(f"SYSTEM SYNC REPLICA {table}")

        # Keep both DDL workers online while replication sees node2 as inactive.
        zk.delete(f"{table_path}/replicas/node2/is_active")
        for query in (
            f"DELETE FROM {table} ON CLUSTER test_cluster WHERE id = 1",
            f"ALTER TABLE {table} ON CLUSTER test_cluster ADD COLUMN c UInt8",
        ):
            previous_entries = set(zk.get_children(ddl_queue))
            error = node1.query_and_get_error(
                query,
                settings={
                    "distributed_ddl_task_timeout": 5,
                    "lightweight_deletes_sync": 2,
                    "alter_sync": 2,
                    "replication_wait_for_inactive_replica_timeout": 0,
                },
                timeout=30,
            )
            assert "(UNFINISHED)" in error
            assert "replicas are inactive right now" in error
            (entry,) = set(zk.get_children(ddl_queue)) - previous_entries
            task = f"{ddl_queue}/{entry}"
            assert zk.exists(f"{task}/shards/node1:9000,node2:9000/executed")
            finished = zk.get_children(f"{task}/finished")
            assert set(finished) == {"node1:9000", "node2:9000"}
    finally:
        zk.stop()
        zk.close()
        for node in (node1, node2):
            node.query(f"DROP TABLE IF EXISTS {table} SYNC")


def test_inactive_replica_does_not_skip_later_ddl_steps(started_cluster):
    src = "ddl_move_src"
    dst = "ddl_move_dst"
    settings = {
        "alter_sync": 2,
        "mutations_sync": 2,
        "replication_wait_for_inactive_replica_timeout": 0,
        "distributed_ddl_task_timeout": 10,
    }
    try:
        for table in (src, dst):
            node1.query(
                f"CREATE TABLE {table} ON CLUSTER test_cluster (id UInt64) "
                f"ENGINE = ReplicatedMergeTree('/clickhouse/tables/{table}', '{{instance}}') "
                "PARTITION BY id % 2 ORDER BY id"
            )
        node1.query(f"INSERT INTO {src} VALUES (2), (4)")
        node2.query(f"SYSTEM SYNC REPLICA {src}")
        node2.query(f"DETACH TABLE {dst} SYNC")
        try:
            for query in (
                f"ALTER TABLE {src} ON CLUSTER node1_only MOVE PARTITION 0 TO TABLE {dst}",
                f"ALTER TABLE {dst} ON CLUSTER node1_only ADD COLUMN c UInt8, DELETE WHERE id = 2",
            ):
                error = node1.query_and_get_error(query, settings=settings, timeout=30)
                assert "(UNFINISHED)" in error
                assert "replicas are inactive right now" in error
        finally:
            node2.query(f"ATTACH TABLE {dst}")

        for node in (node1, node2):
            node.query(f"SYSTEM SYNC REPLICA {src}", timeout=30)
            node.query(f"SYSTEM SYNC REPLICA {dst}", timeout=30)
            assert node.query(f"SELECT count() FROM {src}") == "0\n"
            assert_eq_with_retry(node, f"SELECT id, c FROM {dst} ORDER BY id", "4\t0\n")
    finally:
        for node in (node1, node2):
            for table in (src, dst):
                node.query(f"DROP TABLE IF EXISTS {table} SYNC")
