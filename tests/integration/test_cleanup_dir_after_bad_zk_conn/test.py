import time
import uuid

import pytest

from helpers.cluster import ClickHouseCluster
from helpers.network import PartitionManager

cluster = ClickHouseCluster(
    __file__, zookeeper_config_path="configs/fast_zk_timeouts.xml"
)
node1 = cluster.add_instance("node1", with_zookeeper=True)


@pytest.fixture(scope="module")
def start_cluster():
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown()


# This tests if the data directory for a table is cleaned up if there is a Zookeeper
# connection exception during a CreateQuery operation involving ReplicatedMergeTree tables.
# Test flow is as follows:
# 1. Configure cluster with ZooKeeper and create a database.
# 2. Drop all connections to ZooKeeper.
# 3. Try creating the table and there will be a Poco:Exception.
# 4. Try creating the table again and there should not be any error
# that indicates that the directory for table already exists.
# 5. Final step is to restore ZooKeeper connection and verify that
# the table creation works.
def test_cleanup_dir_after_bad_zk_conn(start_cluster):
    node1.query("CREATE DATABASE replica;")
    # One UUID for every attempt keeps the table's data path the same, so a directory left
    # by a failed CREATE makes the next CREATE fail.
    query_create = f"""CREATE TABLE replica.test UUID '{uuid.uuid4()}'
    (
       id Int64,
       event_time DateTime
    )
    Engine=ReplicatedMergeTree('/clickhouse/tables/replica/test', 'node1')
    PARTITION BY toYYYYMMDD(event_time)
    ORDER BY id;"""
    # Fail on the first Keeper error: every retry would reconnect to the unreachable ZooKeeper.
    no_retries = {"keeper_max_retries": 0}
    with PartitionManager() as pm:
        pm.drop_instance_zk_connections(node1)
        # Let the connection-drop rule take effect before issuing the query.
        time.sleep(1)
        error = node1.query_and_get_error(query_create, settings=no_retries)
        # ZooKeeper is still unreachable, no extra settle needed before retrying.
        error = node1.query_and_get_error(query_create, settings=no_retries)
        assert "Directory for table data" not in error
    node1.query_with_retry(query_create)
    node1.query_with_retry("""INSERT INTO replica.test VALUES (1, now())""")
    assert "1\n" in node1.query("""SELECT count() from replica.test FORMAT TSV""")
    node1.query("DROP TABLE replica.test SYNC")
    node1.query("DROP DATABASE replica")


def test_cleanup_dir_after_wrong_replica_name(start_cluster):
    node1.query_with_retry(
        "CREATE TABLE IF NOT EXISTS test2_r1 (n UInt64) ENGINE=ReplicatedMergeTree('/clickhouse/tables/test2/', 'r1') ORDER BY n"
    )
    error = node1.query_and_get_error(
        "CREATE TABLE test2_r2 (n UInt64) ENGINE=ReplicatedMergeTree('/clickhouse/tables/test2/', 'r1') ORDER BY n"
    )
    assert "already exists" in error
    node1.query_with_retry(
        "CREATE TABLE IF NOT EXISTS test_r2 (n UInt64) ENGINE=ReplicatedMergeTree('/clickhouse/tables/test2/', 'r2') ORDER BY n"
    )


def test_cleanup_dir_after_wrong_zk_path(start_cluster):
    test3_r2_uuid = uuid.uuid4()
    node1.query(
        "CREATE TABLE test3_r1 (n UInt64) ENGINE=ReplicatedMergeTree('/clickhouse/tables/test3/', 'r1') ORDER BY n"
    )
    error = node1.query_and_get_error(
        f"CREATE TABLE test3_r2 UUID '{test3_r2_uuid}' (n UInt64) ENGINE=ReplicatedMergeTree('/clickhouse/tables/', 'r2') ORDER BY n"
    )
    assert "Cannot create" in error
    node1.query(
        f"CREATE TABLE test3_r2 UUID '{test3_r2_uuid}' (n UInt64) ENGINE=ReplicatedMergeTree('/clickhouse/tables/test3/', 'r2') ORDER BY n"
    )
    node1.query("DROP TABLE test3_r1 SYNC")
    node1.query("DROP TABLE test3_r2 SYNC")


def test_attach_without_zk(start_cluster):
    node1.query_with_retry(
        "CREATE TABLE test4_r1 (n UInt64) ENGINE=ReplicatedMergeTree('/clickhouse/tables/test4/', 'r1') ORDER BY n"
    )
    node1.query("DETACH TABLE test4_r1")
    with PartitionManager() as pm:
        pm.add_rule(
            {
                "instance": node1,
                "probability": 0.5,
                "source": node1.ip_address,
                "destination_port": 2181,
                "action": "DROP",
                "protocol": "tcp",
            }
        )
        try:
            node1.query("ATTACH TABLE test4_r1")
        except:
            pass
    node1.query("ATTACH TABLE IF NOT EXISTS test4_r1")
    node1.query("SELECT * FROM test4_r1")
    node1.query("DROP TABLE test4_r1 SYNC")
