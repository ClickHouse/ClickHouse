import pytest
import random
import time

from helpers.cluster import CLICKHOUSE_CI_MIN_TESTED_VERSION, ClickHouseCluster
from helpers.test_tools import TSV, assert_eq_with_retry

cluster = ClickHouseCluster(__file__)

node1 = cluster.add_instance(
    "node1",
    with_zookeeper=True,
    main_configs=["configs/remote_servers.xml"],
)

node2 = cluster.add_instance(
    "node2",
    with_zookeeper=True,
    main_configs=["configs/remote_servers.xml"],
)

node3 = cluster.add_instance(
    "node3",
    with_zookeeper=True,
    image="clickhouse/clickhouse-server",
    tag=CLICKHOUSE_CI_MIN_TESTED_VERSION,
    stay_alive=True,
    with_installed_binary=True,
)

node4 = cluster.add_instance(
    "node4",
    with_zookeeper=True,
    main_configs=["configs/block_columns.xml"],
)


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster.start()
        yield cluster

    finally:
        cluster.shutdown()


@pytest.mark.parametrize("db_engine", ["Replicated"])
@pytest.mark.parametrize("table_engine", ["ReplicatedMergeTree"])
def test_lwu_replicated_database(started_cluster, db_engine, table_engine):
    db_name = "lwu_db" + str(random.randint(0, 10000000))
    settings = {
        "enable_lightweight_update": 1,
        "lightweight_delete_mode": "lightweight_update_force",
    }

    node1.query(f"DROP DATABASE IF EXISTS {db_name}")
    node2.query(f"DROP DATABASE IF EXISTS {db_name}")

    if db_engine == "Replicated":
        node1.query(
            f"CREATE DATABASE {db_name} ENGINE = Replicated('/test/{db_name}', 'shard1', 'r1')"
        )
        node2.query(
            f"CREATE DATABASE {db_name} ENGINE = Replicated('/test/{db_name}', 'shard1', 'r2')"
        )
    else:
        node1.query(f"CREATE DATABASE {db_name} ENGINE = {db_engine}")

    node1.query(
        f"""
        CREATE TABLE {db_name}.lwu_table (x Int32, y String) ENGINE = {table_engine} ORDER BY x
        SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1"""
    )

    node1.query(f"INSERT INTO {db_name}.lwu_table VALUES (1, 'a'), (2, 'b') (3, 'c')")

    node1.query(f"DELETE FROM {db_name}.lwu_table WHERE x = 2", settings=settings)
    node1.query(
        f"UPDATE {db_name}.lwu_table SET y = 'updated' WHERE x = 1", settings=settings
    )

    if db_engine == "Replicated":
        node2.query(f"SYSTEM SYNC DATABASE REPLICA {db_name}")

    node2.query(f"SYSTEM SYNC REPLICA {db_name}.lwu_table")

    expected = "1\tupdated\n3\tc\n"

    assert TSV(node1.query(f"SELECT * FROM {db_name}.lwu_table")) == TSV(expected)
    assert TSV(node2.query(f"SELECT * FROM {db_name}.lwu_table")) == TSV(expected)

    node1.query("SYSTEM FLUSH LOGS")
    node2.query("SYSTEM FLUSH LOGS")

    # Check that queries were excecuted only on one replica.
    expected = f"DELETE FROM {db_name}.lwu_table WHERE x = 2\nUPDATE {db_name}.lwu_table SET y = \\'updated\\' WHERE x = 1\n"

    assert (
        node1.query(
            f"""
        SELECT query FROM system.query_log
        WHERE type = 'QueryFinish' AND query_kind IN ('Update', 'Delete') AND has(databases, '{db_name}')
        ORDER BY event_time_microseconds
    """
        )
        == expected
    )

    assert (
        node2.query(
            f"""
        SELECT query FROM system.query_log
        WHERE type = 'QueryFinish' AND query_kind IN ('Update', 'Delete') AND has(databases, '{db_name}')
        ORDER BY event_time_microseconds
    """
        )
        == ""
    )


@pytest.mark.parametrize("table_engine", ["ReplicatedMergeTree"])
def test_lwu_upgrade(started_cluster, table_engine):
    node3.query("DROP TABLE IF EXISTS lwu_table_upgrade SYNC")

    if CLICKHOUSE_CI_MIN_TESTED_VERSION not in node3.query("select version()").strip():
        node3.restart_with_original_version(clear_data_dir=True)

    node3.query(
        f"CREATE TABLE lwu_table_upgrade (x Int32, y String) ENGINE = {table_engine}('/test/clickhouse/default/lwu_table_upgrade', '1') ORDER BY x"
    )
    node3.query(
        "INSERT INTO lwu_table_upgrade SELECT number, 'v' || toString(number) FROM numbers(100000)"
    )
    node3.query(
        "INSERT INTO lwu_table_upgrade SELECT number, 'v' || toString(number) FROM numbers(100000, 100000)"
    )

    node3.query("OPTIMIZE TABLE lwu_table_upgrade FINAL")

    with pytest.raises(Exception) as e:
        node3.query(
            "UPDATE lwu_table_upgrade SET y = 'updated' WHERE x >= 50000 AND x < 150000"
        )
    assert "SYNTAX_ERROR" in str(e.value)

    node3.restart_with_latest_version()

    with pytest.raises(Exception) as e:
        node3.query(
            "UPDATE lwu_table_upgrade SET y = 'updated' WHERE x >= 50000 AND x < 150000",
            settings={
                "enable_lightweight_update": 1,
                "update_parallel_mode": "auto",
            },
        )
    assert "NOT_IMPLEMENTED" in str(e.value)

    # The block column settings can be set only when the table is created,
    # so a table created by the old version cannot get lightweight updates.
    with pytest.raises(Exception) as e:
        node3.query(
            "ALTER TABLE lwu_table_upgrade MODIFY SETTING enable_block_number_column = 1, enable_block_offset_column = 1"
        )
    assert "BAD_ARGUMENTS" in str(e.value)


def test_lwu_on_cluster(started_cluster):
    node1.query("DROP TABLE IF EXISTS t_lwu_on_cluster")
    node2.query("DROP TABLE IF EXISTS t_lwu_on_cluster")

    create_query = """
    CREATE TABLE t_lwu_on_cluster
    (
        `id` UInt32,
        `value` String,
    )
    ENGINE = MergeTree
    ORDER BY id
    SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1
"""

    node1.query(create_query)
    node2.query(create_query)

    node1.query(
        "INSERT INTO t_lwu_on_cluster SELECT number, '' FROM numbers(10000) WHERE number % 4 != 0"
    )
    node2.query(
        "INSERT INTO t_lwu_on_cluster SELECT number, '' FROM numbers(10000) WHERE number % 4 != 1"
    )

    assert (
        node1.query(
            "SELECT count() from remote(test_cluster, currentDatabase(), t_lwu_on_cluster)"
        )
        == "15000\n"
    )
    node1.query(
        "UPDATE t_lwu_on_cluster ON CLUSTER test_cluster SET value = 'updated' WHERE id >= 2000 AND id < 3000"
    )
    assert (
        node1.query(
            "SELECT count() from remote(test_cluster, currentDatabase(), t_lwu_on_cluster) WHERE value = 'updated'"
        )
        == "1500\n"
    )


def test_lwu_mutation_on_replica_with_settings_from_config(started_cluster):
    db_name = "lwu_db" + str(random.randint(0, 10000000))
    zk_path = f"/test/{db_name}/lwu_table"

    def table_definition(replica):
        return f"""{db_name}.{replica} (id UInt64, s String)
            ENGINE = ReplicatedMergeTree('{zk_path}', '{replica}') ORDER BY id"""

    # A detached table of an `Atomic` database cannot be attached with a full definition.
    node4.query(
        f"CREATE DATABASE {db_name} ENGINE = Ordinary",
        settings={"allow_deprecated_database_ordinary": 1},
    )
    node4.query(f"CREATE TABLE {table_definition('r1')}")
    node4.query(f"CREATE TABLE {table_definition('r2')}")

    # `CREATE` writes the block column settings of the server configuration to the definition, `ATTACH` does not.
    # So `r2` is like a table that was created by a version that did not write them.
    node4.query(f"DETACH TABLE {db_name}.r2")
    node4.query(f"ATTACH TABLE {table_definition('r2')}")

    assert (
        node4.query(
            f"""
        SELECT name, engine_full LIKE '%enable_block_number_column%' FROM system.tables
        WHERE database = '{db_name}' ORDER BY name
    """
        )
        == "r1\t1\nr2\t0\n"
    )

    node4.query(
        f"INSERT INTO {db_name}.r1 SELECT number, toString(number) FROM numbers(1000)",
        settings={"insert_keeper_fault_injection_probability": 0},
    )
    node4.query(f"SYSTEM SYNC REPLICA {db_name}.r2")

    # The replica that has the patch part must not execute the mutation first.
    node4.query(f"SYSTEM STOP MERGES {db_name}.r1")
    node4.query(
        "SYSTEM ENABLE FAILPOINT rmt_lightweight_update_sleep_after_block_allocation"
    )

    update = node4.get_query_request(
        f"UPDATE {db_name}.r1 SET s = 'foo' WHERE id >= 500",
        settings={"enable_lightweight_update": 1},
    )

    def wait_nonzero_during_update(query):
        while update.process.poll() is None and node4.query(query) == "0\n":
            time.sleep(0.1)

    wait_nonzero_during_update(
        f"SELECT count() FROM system.zookeeper WHERE path = '{zk_path}/block_numbers/all' AND name LIKE 'block-%'"
    )
    node4.query(
        f"ALTER TABLE {db_name}.r1 DELETE WHERE id < 10 SETTINGS mutations_sync = 0"
    )

    # If `r2` gets the mutation while the update is not committed, keep the patch part out of its queue.
    mutate_entries_query = f"""
        SELECT count() FROM system.replication_queue
        WHERE database = '{db_name}' AND table = 'r2' AND type = 'MUTATE_PART'"""

    wait_nonzero_during_update(mutate_entries_query)
    node4.query(f"SYSTEM STOP PULLING REPLICATION LOG {db_name}.r2")
    update.get_answer()
    assert_eq_with_retry(
        node4, mutate_entries_query, "0", retry_count=600, sleep_time=0.1
    )
    node4.query(f"SYSTEM START PULLING REPLICATION LOG {db_name}.r2")
    node4.query(f"SYSTEM START MERGES {db_name}.r1")

    assert_eq_with_retry(
        node4,
        f"SELECT countIf(is_done) FROM system.mutations WHERE database = '{db_name}'",
        "2",
        retry_count=1200,
        sleep_time=0.1,
    )

    for replica in ["r1", "r2"]:
        node4.query(f"SYSTEM SYNC REPLICA {db_name}.{replica}")
        assert (
            node4.query(f"SELECT countIf(s = 'foo'), count() FROM {db_name}.{replica}")
            == "500\t990\n"
        )

    node4.query(f"DROP DATABASE {db_name} SYNC")
