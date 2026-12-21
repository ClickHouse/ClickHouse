import pytest

from helpers.cluster import ClickHouseCluster
from helpers.test_tools import assert_eq_with_retry
from helpers.database_disk import get_database_disk_name
from helpers.network import PartitionManager

cluster = ClickHouseCluster(__file__)

main_node = cluster.add_instance(
    "main_node",
    main_configs=["configs/config.xml"],
    user_configs=["configs/settings.xml"],
    with_zookeeper=True,
    stay_alive=True,
    with_remote_database_disk=False,
    macros={"shard": 1, "replica": 1},
)
dummy_node = cluster.add_instance(
    "dummy_node",
    main_configs=["configs/config.xml"],
    user_configs=["configs/settings2.xml"],
    with_zookeeper=True,
    stay_alive=True,
    with_remote_database_disk=False,
    macros={"shard": 1, "replica": 2},
)


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster.start()
        yield cluster

    finally:
        cluster.shutdown()


def create_some_tables(db):
    settings = {
        "distributed_ddl_task_timeout": 0,
        "allow_suspicious_codecs": 1,
    }
    main_node.query(f"CREATE TABLE {db}.t1 (n int) ENGINE=Memory", settings=settings)
    dummy_node.query(
        f"CREATE TABLE {db}.t2 (s String) ENGINE=Memory", settings=settings
    )
    main_node.query(
        f"CREATE TABLE {db}.mt1 (n int) ENGINE=MergeTree order by n",
        settings=settings,
    )
    dummy_node.query(
        f"CREATE TABLE {db}.mt2 (n int) ENGINE=MergeTree order by n",
        settings=settings,
    )
    main_node.query(
        f"CREATE TABLE {db}.rmt1 (n int) ENGINE=ReplicatedMergeTree order by n",
        settings=settings,
    )
    dummy_node.query(
        f"CREATE TABLE {db}.rmt2 (n int CODEC(ZSTD, ZSTD, ZSTD(12), LZ4HC(12))) ENGINE=ReplicatedMergeTree order by n",
        settings=settings,
    )
    main_node.query(
        f"CREATE TABLE {db}.rmt3 (n int, json JSON materialized '{{}}') ENGINE=ReplicatedMergeTree order by n",
        settings=settings,
    )
    dummy_node.query(
        f"CREATE TABLE {db}.rmt5 (n int) ENGINE=ReplicatedMergeTree order by n",
        settings=settings,
    )
    main_node.query(
        f"CREATE MATERIALIZED VIEW {db}.mv1 (n int) ENGINE=ReplicatedMergeTree order by n AS SELECT n FROM {db}.rmt1",
        settings=settings,
    )
    dummy_node.query(
        f"CREATE MATERIALIZED VIEW {db}.mv2 (n int) ENGINE=ReplicatedMergeTree order by n  AS SELECT n FROM {db}.rmt2",
        settings=settings,
    )
    main_node.query(
        f"CREATE DICTIONARY {db}.d1 (n int DEFAULT 0, m int DEFAULT 1) PRIMARY KEY n "
        "SOURCE(CLICKHOUSE(HOST 'localhost' PORT 9000 USER 'default' TABLE 'rmt1' PASSWORD '' DB 'recover')) "
        "LIFETIME(MIN 1 MAX 10) LAYOUT(FLAT())"
    )
    dummy_node.query(
        f"CREATE DICTIONARY {db}.d2 (n int DEFAULT 0, m int DEFAULT 1) PRIMARY KEY n "
        "SOURCE(CLICKHOUSE(HOST 'localhost' PORT 9000 USER 'default' TABLE 'rmt2' PASSWORD '' DB 'recover')) "
        "LIFETIME(MIN 1 MAX 10) LAYOUT(FLAT())"
    )


def test_recover_table_detached_by_failed_restart_replica(started_cluster):
    db = "recover_detached_table"
    main_node.query(f"DROP DATABASE IF EXISTS {db} SYNC")
    main_node.query(
        f"CREATE DATABASE {db} ENGINE = Replicated('/clickhouse/databases/{db}', 'shard1', 'replica1')"
    )
    try:
        main_node.query(
            f"CREATE TABLE {db}.t (k UInt64) ENGINE = ReplicatedMergeTree ORDER BY k"
        )
        main_node.query(f"INSERT INTO {db}.t VALUES (1), (2)")

        main_node.query("SYSTEM ENABLE FAILPOINT restart_replica_fail_after_detach")
        try:
            assert "FAULT_INJECTED" in main_node.query_and_get_error(
                f"SYSTEM RESTART REPLICA {db}.t"
            )
        finally:
            main_node.query(
                "SYSTEM DISABLE FAILPOINT restart_replica_fail_after_detach"
            )
        assert (
            main_node.query(
                f"SELECT count() FROM system.detached_tables WHERE database = '{db}' AND table = 't'"
            )
            == "1\n"
        )

        # The digest in Keeper still counts `t`, so the replica recovers when its DDL worker reconnects.
        main_node.query("SYSTEM RECONNECT ZOOKEEPER")
        assert_eq_with_retry(
            main_node,
            f"SELECT count() FROM system.tables WHERE database = '{db}' AND name = 't'",
            "1",
            retry_count=60,
            sleep_time=1,
        )
        assert main_node.query(f"SELECT count() FROM {db}.t") == "2\n"
        assert (
            main_node.query(
                f"SELECT count() FROM system.detached_tables WHERE database = '{db}'"
            )
            == "0\n"
        )
        main_node.query(
            f"CREATE TABLE {db}.t2 (k UInt64) ENGINE = ReplicatedMergeTree ORDER BY k"
        )
    finally:
        main_node.query(f"DROP DATABASE IF EXISTS {db} SYNC")


def test_recover_twice_after_moving_table_to_broken_tables(started_cluster):
    db = "recover_twice"
    for node in [main_node, dummy_node]:
        for name in [db, f"{db}_broken_tables", f"{db}_broken_replicated_tables"]:
            node.query(f"DROP DATABASE IF EXISTS {name} SYNC")
    main_node.query(
        f"CREATE DATABASE {db} ENGINE = Replicated('/clickhouse/databases/{db}', 'shard1', 'replica1')"
    )
    started_cluster.get_kazoo_client("zoo1").set(
        f"/clickhouse/databases/{db}/logs_to_keep", b"10"
    )
    dummy_node.query(
        f"CREATE DATABASE {db} ENGINE = Replicated('/clickhouse/databases/{db}', 'shard1', 'replica2')"
    )
    settings = {"distributed_ddl_task_timeout": 0}

    def lose_replica_and_wait(first_query, new_table):
        with PartitionManager() as pm:
            pm.drop_instance_zk_connections(dummy_node)
            if first_query:
                main_node.query_with_retry(first_query, settings=settings)
            for _ in range(12):
                main_node.query_with_retry(
                    f"CREATE TABLE {db}.tmp (n int) ENGINE = Memory", settings=settings
                )
                main_node.query_with_retry(f"DROP TABLE {db}.tmp", settings=settings)
            main_node.query_with_retry(
                f"CREATE TABLE {db}.{new_table} (n int) ENGINE = Memory",
                settings=settings,
            )
            # The DDL worker sees that the replica is lost only when it re-initializes with a new Keeper session.
            dummy_node.query("SYSTEM RECONNECT ZOOKEEPER")
        assert_eq_with_retry(
            dummy_node,
            f"SELECT count() FROM system.tables WHERE database = '{db}' AND name = '{new_table}'",
            "1",
            retry_count=60,
            sleep_time=1,
        )

    try:
        main_node.query(
            f"CREATE TABLE {db}.old (n int) ENGINE = MergeTree ORDER BY n",
            settings=settings,
        )
        dummy_node.query(f"SYSTEM SYNC DATABASE REPLICA {db}")
        dummy_node.query(f"INSERT INTO {db}.old VALUES (42)")

        # The first recovery moves `old`, dropped while the replica was away, to the broken tables database.
        lose_replica_and_wait(f"DROP TABLE {db}.old SYNC", "new1")
        assert (
            dummy_node.query(
                f"SELECT groupArray(n) FROM merge('{db}_broken_tables', '^old_')"
            )
            == "[42]\n"
        )

        # A second recovery without a server restart in between must converge too.
        lose_replica_and_wait(None, "new2")
    finally:
        for node in [main_node, dummy_node]:
            for name in [db, f"{db}_broken_tables", f"{db}_broken_replicated_tables"]:
                node.query(f"DROP DATABASE IF EXISTS {name} SYNC")


def test_recover_digest_mismatch(started_cluster):
    main_node.query("DROP DATABASE IF EXISTS recover_digest_mismatch SYNC")
    dummy_node.query("DROP DATABASE IF EXISTS recover_digest_mismatch SYNC")

    main_node.query(
        "CREATE DATABASE recover_digest_mismatch ENGINE = Replicated('/clickhouse/databases/recover_digest_mismatch', 'shard1', 'replica1');"
    )
    dummy_node.query(
        "CREATE DATABASE recover_digest_mismatch ENGINE = Replicated('/clickhouse/databases/recover_digest_mismatch', 'shard1', 'replica2');"
    )

    create_some_tables("recover_digest_mismatch")

    main_node.query("SYSTEM SYNC DATABASE REPLICA recover_digest_mismatch")
    dummy_node.query("SYSTEM SYNC DATABASE REPLICA recover_digest_mismatch")

    db_disk_name = get_database_disk_name(dummy_node)
    db_data_path = dummy_node.query(
        "SELECT metadata_path FROM system.databases WHERE database='recover_digest_mismatch'"
    ).strip()

    disk_cmd_prefix = f"/usr/bin/clickhouse disks -C /etc/clickhouse-server/config.xml --disk {db_disk_name} --save-logs --query "
    db_disk_path = dummy_node.query(
        f"SELECT path FROM system.disks WHERE name='{db_disk_name}'"
    ).strip()

    print(f"db_data_path {db_data_path}")

    mv1_metadata = dummy_node.exec_in_container(
        ["bash", "-c", f"{disk_cmd_prefix} 'read --path-from {db_data_path}mv1.sql' "]
    )
    corrupted_mv1_metadata = (
        mv1_metadata.replace("Int32", "String").replace("`", r"\`").replace('"', r"\"")
    )
    ways_to_corrupt_metadata = [
        f"{disk_cmd_prefix} 'move --path-from {db_data_path}t1.sql --path-to {db_data_path}m1.sql'",
        f"""printf "%s" "{corrupted_mv1_metadata}" | {disk_cmd_prefix} 'write --path-to {db_data_path}mv1.sql'""",
        f"{disk_cmd_prefix} 'remove {db_data_path}d1.sql'",
        "rm -rf /var/lib/clickhouse/metadata/recover_digest_mismatch/",  # Will trigger "Directory already exists"
        f"{disk_cmd_prefix} 'remove -r {db_disk_path}store/' || true && rm -rf /var/lib/clickhouse/store"
    ]

    for command in ways_to_corrupt_metadata:
        print(f"Corrupting data using `{command}`")
        need_remove_is_active_node = "rm -rf" in command
        dummy_node.stop_clickhouse(kill=not need_remove_is_active_node)
        dummy_node.exec_in_container(["bash", "-c", command])

        query = (
            "SELECT name, uuid, create_table_query FROM system.tables WHERE database='recover_digest_mismatch' AND name NOT LIKE '.inner_id.%' "
            "ORDER BY name SETTINGS show_table_uuid_in_table_create_query_if_not_nil=1"
        )
        expected = main_node.query(query)

        if need_remove_is_active_node:
            # NOTE Otherwise it fails to recreate ReplicatedMergeTree table due to "Replica already exists"
            main_node.query(
                "SYSTEM DROP REPLICA '2' FROM DATABASE recover_digest_mismatch"
            )

        # There is a race condition between deleting active node and creating it on server startup
        # So we start a server only after we deleted all table replicas from the Keeper
        dummy_node.start_clickhouse()
        assert_eq_with_retry(dummy_node, query, expected)

    main_node.query("DROP DATABASE IF EXISTS recover_digest_mismatch SYNC")
    dummy_node.query("DROP DATABASE IF EXISTS recover_digest_mismatch SYNC")

    print("Everything Okay")


def test_recover_mysql_table_keeps_stored_definition(started_cluster):
    db = "recover_mysql_table"
    main_node.query(f"DROP DATABASE IF EXISTS {db} SYNC")
    dummy_node.query(f"DROP DATABASE IF EXISTS {db} SYNC")

    engine = "MySQL('127.0.0.1:3306', 'db', 't', 'u', 'p')"
    main_node.query(
        f"CREATE DATABASE {db} ENGINE = Replicated('/clickhouse/databases/{db}', 'shard1', 'replica1')"
    )
    main_node.query(f"CREATE TABLE {db}.t1 (id Int32) ENGINE = {engine}")

    def definition(node, table):
        return node.query(
            f"SELECT create_table_query FROM system.tables WHERE database = '{db}' AND name = '{table}'"
        )

    expected = definition(main_node, "t1")
    assert "mysql_datatypes_support_level" not in expected

    # `dummy_node` sets `mysql_datatypes_support_level` in its default profile. As a new replica it creates
    # `t1` from the definition in Keeper, which must stay as it is.
    dummy_node.query(
        f"CREATE DATABASE {db} ENGINE = Replicated('/clickhouse/databases/{db}', 'shard1', 'replica2')"
    )
    assert_eq_with_retry(
        dummy_node,
        f"SELECT create_table_query FROM system.tables WHERE database = '{db}' AND name = 't1'",
        expected,
    )

    # A new table still stores the value from the session of the replica that creates it, on every replica.
    dummy_node.query(f"CREATE TABLE {db}.t2 (id Int32) ENGINE = {engine}")
    main_node.query(f"SYSTEM SYNC DATABASE REPLICA {db}")
    assert "mysql_datatypes_support_level" in definition(main_node, "t2")
    assert definition(main_node, "t2") == definition(dummy_node, "t2")

    dummy_node.query(f"DROP DATABASE {db} SYNC")
    main_node.query(f"DROP DATABASE {db} SYNC")
