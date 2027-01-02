import uuid

import pytest

from helpers.cluster import ClickHouseCluster
from helpers.network import PartitionManager
from helpers.test_tools import assert_eq_with_retry


def fill_nodes(nodes, shard):
    for node in nodes:
        node.query(
            """
            CREATE DATABASE test;
            CREATE TABLE test_table(date Date, id UInt32)
            ENGINE = ReplicatedMergeTree('/clickhouse/tables/test{shard}/replicated', '{replica}')
            ORDER BY id PARTITION BY toYYYYMM(date)
            SETTINGS min_replicated_logs_to_keep=3, max_replicated_logs_to_keep=5, cleanup_delay_period=0,
            cleanup_delay_period_random_add=0, cleanup_thread_preferred_points_per_iteration=0;
            """.format(
                shard=shard, replica=node.name
            )
        )


cluster = ClickHouseCluster(__file__)
node1 = cluster.add_instance(
    "node1", main_configs=["configs/remote_servers.xml"], with_zookeeper=True
)
node2 = cluster.add_instance(
    "node2", main_configs=["configs/remote_servers.xml"], with_zookeeper=True
)


@pytest.fixture(scope="module")
def start_cluster():
    try:
        cluster.start()
        fill_nodes([node1, node2], 1)
        yield cluster
    except Exception as ex:
        print(ex)
    finally:
        cluster.shutdown()


def test_inconsistent_parts_if_drop_while_replica_not_active(start_cluster):
    with PartitionManager() as pm:
        # insert into all replicas
        for i in range(10):
            node1.query("INSERT INTO test_table VALUES ('2019-08-16', {})".format(i))
        assert_eq_with_retry(
            node2,
            "SELECT count(*) FROM test_table",
            node1.query("SELECT count(*) FROM test_table"),
        )

        # partition the first replica from the second one and (later) from zk
        pm.partition_instances(node1, node2)

        # insert some parts on the second replica only, we will drop these parts
        for i in range(10):
            node2.query(
                "INSERT INTO test_table VALUES ('2019-08-16', {})".format(10 + i)
            )

        pm.drop_instance_zk_connections(node1, action="REJECT --reject-with tcp-reset")

        # drop all parts on the second replica
        node2.query_with_retry("ALTER TABLE test_table DROP PARTITION 201908")
        assert_eq_with_retry(node2, "SELECT count(*) FROM test_table", "0")

        # insert into the second replica
        # DROP_RANGE will be removed from the replication log and the first replica will be lost
        for i in range(20):
            node2.query(
                "INSERT INTO test_table VALUES ('2019-08-16', {})".format(20 + i)
            )

        assert_eq_with_retry(
            node2,
            "SELECT value FROM system.zookeeper WHERE path='/clickhouse/tables/test1/replicated/replicas/node1' AND name='is_lost'",
            "1",
            retry_count=120,
        )

        node2.wait_for_log_line(
            "Will mark replica node1 as lost", look_behind_lines=100000
        )

        # the first replica will be cloned from the second
        pm.heal_all()
        node2.wait_for_log_line("Sending part")
        assert_eq_with_retry(
            node1,
            "SELECT count(*) FROM test_table",
            node2.query("SELECT count(*) FROM test_table"),
        )

        # ensure replica was cloned
        assert node1.contains_in_log("Will mimic node2")

        # 2 options:
        # - There wasn't a merge in node2. Then node1 should have cloned the 2 parts
        # - There was a merge in progress. node1 might have cloned the new part but still has the original 2 parts
        # in the replication queue until they are finally discarded with a message like:
        #       `Skipping action for part 201908_40_40_0 because part 201908_21_40_4 already exists.`
        #
        # In any case after a short while the replication queue should be empty
        assert_eq_with_retry(
            node1,
            "SELECT count() FROM system.replication_queue WHERE type != 'MERGE_PARTS'",
            "0",
        )
        assert_eq_with_retry(
            node2,
            "SELECT count() FROM system.replication_queue WHERE type != 'MERGE_PARTS'",
            "0",
        )


def wait_for_readonly(node, table, value):
    assert_eq_with_retry(
        node,
        f"SELECT is_readonly FROM system.replicas WHERE database = 'default' AND table = '{table}'",
        value,
        retry_count=120,
    )


def test_alter_after_alter_mutation_killed_while_replica_disconnected(start_cluster):
    table = "t_alter_sequence"
    zk_path = f"/clickhouse/tables/alter_sequence_{uuid.uuid4().hex}/t"
    for node in [node1, node2]:
        node.query(f"DROP TABLE IF EXISTS {table} SYNC")
        node.query(
            f"CREATE TABLE {table} (id Int64, val Int64) "
            f"ENGINE = ReplicatedMergeTree('{zk_path}', '{node.name}') ORDER BY id"
        )

    node2.query(f"INSERT INTO {table} VALUES (1, 10)")
    node1.query(f"SYSTEM SYNC REPLICA {table}")
    for node in [node1, node2]:
        node.query(f"SYSTEM STOP MERGES {table}")

    # Alter version 1: node1 applies the metadata, its mutation stays unfinished.
    node2.query(f"ALTER TABLE {table} MODIFY COLUMN val String SETTINGS alter_sync = 0")
    assert_eq_with_retry(
        node1,
        f"SELECT type FROM system.columns WHERE database = 'default' AND table = '{table}' AND name = 'val'",
        "String",
    )

    with PartitionManager() as pm:
        pm.drop_instance_zk_connections(node1, action="REJECT --reject-with tcp-reset")
        wait_for_readonly(node1, table, "1")
        node2.query(
            f"KILL MUTATION WHERE database = 'default' AND table = '{table}' SYNC"
        )
        pm.heal_all()

    wait_for_readonly(node1, table, "0")
    for node in [node1, node2]:
        node.query(f"SYSTEM START MERGES {table}")

    node2.query(
        f"ALTER TABLE {table} ADD COLUMN w Int64 DEFAULT 0 SETTINGS alter_sync = 0"
    )
    assert_eq_with_retry(
        node1,
        f"SELECT count() FROM system.columns WHERE database = 'default' AND table = '{table}' AND name = 'w'",
        "1",
        retry_count=120,
    )
    assert_eq_with_retry(
        node1,
        f"SELECT count() FROM system.replication_queue WHERE database = 'default' AND table = '{table}' AND type = 'ALTER_METADATA'",
        "0",
    )

    for node in [node1, node2]:
        node.query(f"DROP TABLE {table} SYNC")


def test_merge_after_clone_of_replica_with_queued_drop_part(start_cluster):
    table = "t_drop_part_clone"
    zk_path = f"/clickhouse/tables/drop_part_clone_{uuid.uuid4().hex}/t"
    for node in [node1, node2]:
        node.query(f"DROP TABLE IF EXISTS {table} SYNC")
        node.query(
            f"""
            CREATE TABLE {table} (id UInt32)
            ENGINE = ReplicatedMergeTree('{zk_path}', '{node.name}') ORDER BY id
            SETTINGS min_replicated_logs_to_keep=3, max_replicated_logs_to_keep=5, cleanup_delay_period=0,
            cleanup_delay_period_random_add=0, cleanup_thread_preferred_points_per_iteration=0
            """
        )
        node.query(f"SYSTEM STOP MERGES {table}")

    for i in range(3):
        node2.query(f"INSERT INTO {table} VALUES ({i})")
    node1.query(f"SYSTEM SYNC REPLICA {table}")

    # node1 keeps the DROP_PART entry in its queue without executing it.
    node1.query(f"SYSTEM STOP REPLICATION QUEUES {table}")
    node2.query(f"ALTER TABLE {table} DROP PART 'all_1_1_0'")
    assert_eq_with_retry(
        node1,
        f"SELECT count() FROM system.replication_queue WHERE database = 'default' AND table = '{table}' AND type = 'DROP_PART'",
        "1",
    )

    with PartitionManager() as pm:
        pm.drop_instance_zk_connections(node1, action="REJECT --reject-with tcp-reset")
        # The log grows past max_replicated_logs_to_keep, so node1 is marked as lost and cloned on reconnect.
        for i in range(3, 13):
            node2.query(f"INSERT INTO {table} VALUES ({i})")
        assert_eq_with_retry(
            node2,
            f"SELECT value FROM system.zookeeper WHERE path = '{zk_path}/replicas/node1' AND name = 'is_lost'",
            "1",
            retry_count=120,
        )
        node1.query(f"SYSTEM START REPLICATION QUEUES {table}")
        pm.heal_all()

    wait_for_readonly(node1, table, "0")
    assert_eq_with_retry(node1, f"SELECT count() FROM {table}", "12", retry_count=120)

    for node in [node1, node2]:
        node.query(f"SYSTEM START MERGES {table}")
    # The merged part covers the dropped block.
    node2.query_with_retry(
        f"OPTIMIZE TABLE {table} FINAL SETTINGS optimize_throw_if_noop = 1"
    )
    assert_eq_with_retry(
        node1,
        f"SELECT count() FROM system.parts WHERE database = 'default' AND table = '{table}' AND active",
        "1",
        retry_count=120,
    )
    assert_eq_with_retry(
        node1,
        f"SELECT count() FROM system.replication_queue WHERE database = 'default' AND table = '{table}'",
        "0",
    )

    for node in [node1, node2]:
        node.query(f"DROP TABLE {table} SYNC")
