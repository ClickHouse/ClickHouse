import logging
import os
import random
import re
import shutil
import string
import threading
import time

import pytest

from helpers.cluster import ClickHouseCluster
from helpers.network import PartitionManager
from helpers.test_tools import TSV, assert_eq_with_retry, assert_logs_contain
from helpers.database_disk import get_database_disk_name, replace_text_in_metadata

test_recover_staled_replica_run = 1

cluster = ClickHouseCluster(__file__)

# `bad_settings_node` runs with implicit_transaction=1, so every query on it starts a
# transaction, and TransactionManager refuses to start unless Keeper advertises these
# flags. The harness randomizes flags that a test does not pin.
KEEPER_FEATURE_FLAGS = [
    "multi_read",
    "create_if_not_exists",
    "list_with_stat_and_data",
    "check_stat",
    "filtered_list",
    "try_remove",
]

main_node = cluster.add_instance(
    "main_node",
    main_configs=["configs/config.xml"],
    user_configs=["configs/settings.xml"],
    with_zookeeper=True,
    stay_alive=True,
    macros={"shard": 1, "replica": 1},
    # Disable `with_remote_database_disk` as in `test_startup_without_zk`, Keeper rejects `main_node` connections before restarting
    with_remote_database_disk=False,
    keeper_required_feature_flags=KEEPER_FEATURE_FLAGS,
)
dummy_node = cluster.add_instance(
    "dummy_node",
    main_configs=["configs/config.xml"],
    user_configs=["configs/settings2.xml"],
    with_zookeeper=True,
    stay_alive=True,
    macros={"shard": 1, "replica": 2},
    keeper_required_feature_flags=KEEPER_FEATURE_FLAGS,
)
competing_node = cluster.add_instance(
    "competing_node",
    main_configs=["configs/config.xml"],
    user_configs=["configs/settings.xml"],
    with_zookeeper=True,
    stay_alive=True,
    macros={"shard": 1, "replica": 3},
    keeper_required_feature_flags=KEEPER_FEATURE_FLAGS,
)
snapshotting_node = cluster.add_instance(
    "snapshotting_node",
    main_configs=["configs/config.xml"],
    user_configs=["configs/settings.xml"],
    with_zookeeper=True,
    macros={"shard": 2, "replica": 1},
    keeper_required_feature_flags=KEEPER_FEATURE_FLAGS,
)
snapshot_recovering_node = cluster.add_instance(
    "snapshot_recovering_node",
    main_configs=["configs/config.xml"],
    user_configs=["configs/settings.xml"],
    with_zookeeper=True,
    keeper_required_feature_flags=KEEPER_FEATURE_FLAGS,
)

all_nodes = [
    main_node,
    dummy_node,
    competing_node,
    snapshotting_node,
    snapshot_recovering_node,
]

bad_settings_node = cluster.add_instance(
    "bad_settings_node",
    main_configs=["configs/config2.xml"],
    user_configs=["configs/inconsistent_settings.xml"],
    with_zookeeper=True,
    macros={"shard": 1, "replica": 4},
    keeper_required_feature_flags=KEEPER_FEATURE_FLAGS,
)

uuid_regex = re.compile("[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")


def assert_create_query(nodes, table_name, expected, retry_count=20):
    replace_uuid = lambda x: re.sub(uuid_regex, "uuid", x)
    query = "show create table {}".format(table_name)
    for node in nodes:
        assert_eq_with_retry(
            node, query, expected, retry_count=retry_count, get_result=replace_uuid
        )


def zk_rmr_with_retries(zk, path):
    for i in range(1, 10):
        try:
            zk.delete(path, recursive=True)
            return
        except Exception as ex:
            print(ex)
            time.sleep(0.5)
    assert False


def generate_random_string(length=6):
    return "".join(random.choice(string.ascii_lowercase) for i in range(length))


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster.start()
        yield cluster

    finally:
        cluster.shutdown()


def test_flatten_nested(started_cluster):
    main_node.query(
        "CREATE DATABASE flatten_nested ENGINE = Replicated('/test/flatten_nested', 'shard1', 'replica' || '1');"
    )
    dummy_node.query(
        "CREATE DATABASE flatten_nested ENGINE = Replicated('/test/flatten_nested', 'shard1', 'replica2');"
    )

    main_node.query(
        "CREATE TABLE flatten_nested.replicated_table (d Date, k UInt64, i32 Int32) ENGINE=ReplicatedMergeTree ORDER BY k PARTITION BY toYYYYMM(d);"
    )

    main_node.query(
        "CREATE MATERIALIZED VIEW flatten_nested.mv ENGINE=ReplicatedMergeTree ORDER BY tuple() AS select d, cast([(k, toString(i32))] as Nested(a UInt64, b String)) from flatten_nested.replicated_table"
    )

    main_node.query(
        "CREATE TABLE flatten_nested.no_flatten (n Nested(a UInt64, b String)) ENGINE=ReplicatedMergeTree ORDER BY tuple();",
        settings={"flatten_nested": 0},
    )

    snapshot_recovering_node.query(
        "CREATE DATABASE flatten_nested ENGINE = Replicated('/test/flatten_nested', 'shard1', 'replica3');"
    )
    snapshot_recovering_node.query("SYSTEM SYNC DATABASE REPLICA flatten_nested")

    for node in [dummy_node, snapshot_recovering_node]:
        for table in ["replicated_table", "mv", "no_flatten"]:
            assert main_node.query(f"show create flatten_nested.{table}") == node.query(
                f"show create flatten_nested.{table}"
            )

    main_node.query("DROP DATABASE flatten_nested SYNC")
    dummy_node.query("DROP DATABASE flatten_nested SYNC")
    snapshot_recovering_node.query("DROP DATABASE flatten_nested SYNC")


def test_create_replicated_table(started_cluster):
    main_node.query(
        "CREATE DATABASE create_replicated_table ENGINE = Replicated('/test/create_replicated_table', 'shard1', 'replica' || '1');"
    )
    dummy_node.query(
        "CREATE DATABASE create_replicated_table ENGINE = Replicated('/test/create_replicated_table', 'shard1', 'replica2');"
    )
    assert (
        "Explicit zookeeper_path and replica_name are specified"
        in main_node.query_and_get_error(
            "CREATE TABLE create_replicated_table.replicated_table (d Date, k UInt64, i32 Int32) "
            "ENGINE=ReplicatedMergeTree('/test/tmp', 'r') ORDER BY k PARTITION BY toYYYYMM(d);"
        )
    )

    assert (
        "Explicit zookeeper_path and replica_name are specified"
        in main_node.query_and_get_error(
            "CREATE TABLE create_replicated_table.replicated_table (d Date, k UInt64, i32 Int32) "
            "ENGINE=ReplicatedMergeTree('/test/tmp', 'r') ORDER BY k PARTITION BY toYYYYMM(d);"
        )
    )

    assert (
        "This syntax for *MergeTree engine is deprecated"
        in main_node.query_and_get_error(
            "CREATE TABLE create_replicated_table.replicated_table (d Date, k UInt64, i32 Int32) "
            "ENGINE=ReplicatedMergeTree('/test/tmp/{shard}', '{replica}', d, k, 8192);"
        )
    )

    main_node.query(
        "CREATE TABLE create_replicated_table.replicated_table (d Date, k UInt64, i32 Int32) ENGINE=ReplicatedMergeTree ORDER BY k PARTITION BY toYYYYMM(d);"
    )

    expected = (
        "CREATE TABLE create_replicated_table.replicated_table\\n(\\n    `d` Date,\\n    `k` UInt64,\\n    `i32` Int32\\n)\\n"
        "ENGINE = ReplicatedMergeTree(\\'/clickhouse/tables/{uuid}/{shard}\\', \\'{replica}\\')\\n"
        "PARTITION BY toYYYYMM(d)\\nORDER BY k\\nSETTINGS index_granularity = 8192"
    )
    assert_create_query(
        [main_node, dummy_node], "create_replicated_table.replicated_table", expected
    )
    # assert without replacing uuid
    assert main_node.query(
        "show create create_replicated_table.replicated_table"
    ) == dummy_node.query("show create create_replicated_table.replicated_table")
    main_node.query("DROP DATABASE create_replicated_table SYNC")
    dummy_node.query("DROP DATABASE create_replicated_table SYNC")


@pytest.mark.parametrize("engine", ["MergeTree", "ReplicatedMergeTree"])
def test_simple_alter_table(started_cluster, engine):
    database = f"test_simple_alter_table_{engine}"
    main_node.query(
        f"CREATE DATABASE {database} ENGINE = Replicated('/test/{database}', 'shard1', 'replica1');"
    )
    dummy_node.query(
        f"CREATE DATABASE {database} ENGINE = Replicated('/test/{database}', 'shard1', 'replica2');"
    )
    # test_simple_alter_table
    name = f"{database}.alter_test"
    main_node.query(
        "CREATE TABLE {} "
        "(CounterID UInt32, StartDate Date, UserID UInt32, VisitID UInt32, NestedColumn Nested(A UInt8, S String), ToDrop UInt32) "
        "ENGINE = {} PARTITION BY StartDate ORDER BY (CounterID, StartDate, intHash32(UserID), VisitID);".format(
            name, engine
        )
    )
    main_node.query("ALTER TABLE {} ADD COLUMN Added0 UInt32;".format(name))
    main_node.query("ALTER TABLE {} ADD COLUMN Added2 UInt32;".format(name))
    main_node.query(
        "ALTER TABLE {} ADD COLUMN Added1 UInt32 AFTER Added0;".format(name)
    )
    main_node.query(
        "ALTER TABLE {} ADD COLUMN AddedNested1 Nested(A UInt32, B UInt64) AFTER Added2;".format(
            name
        )
    )
    main_node.query(
        "ALTER TABLE {} ADD COLUMN AddedNested1.C Array(String) AFTER AddedNested1.B;".format(
            name
        )
    )
    main_node.query(
        "ALTER TABLE {} ADD COLUMN AddedNested2 Nested(A UInt32, B UInt64) AFTER AddedNested1;".format(
            name
        )
    )

    full_engine = (
        engine
        if not "Replicated" in engine
        else engine + "(\\'/clickhouse/tables/{uuid}/{shard}\\', \\'{replica}\\')"
    )
    expected = (
        "CREATE TABLE {}\\n(\\n    `CounterID` UInt32,\\n    `StartDate` Date,\\n    `UserID` UInt32,\\n"
        "    `VisitID` UInt32,\\n    `NestedColumn.A` Array(UInt8),\\n    `NestedColumn.S` Array(String),\\n"
        "    `ToDrop` UInt32,\\n    `Added0` UInt32,\\n    `Added1` UInt32,\\n    `Added2` UInt32,\\n"
        "    `AddedNested1.A` Array(UInt32),\\n    `AddedNested1.B` Array(UInt64),\\n    `AddedNested1.C` Array(String),\\n"
        "    `AddedNested2.A` Array(UInt32),\\n    `AddedNested2.B` Array(UInt64)\\n)\\n"
        "ENGINE = {}\\nPARTITION BY StartDate\\nORDER BY (CounterID, StartDate, intHash32(UserID), VisitID)\\n"
        "SETTINGS index_granularity = 8192".format(name, full_engine)
    )

    assert_create_query([main_node, dummy_node], name, expected)

    # test_create_replica_after_delay
    competing_node.query(f"DROP DATABASE IF EXISTS {database}")
    competing_node.query(
        f"CREATE DATABASE {database} ENGINE = Replicated('/test/{database}', 'shard1', 'replica3');"
    )

    main_node.query("ALTER TABLE {} ADD COLUMN Added3 UInt32;".format(name))
    main_node.query("ALTER TABLE {} DROP COLUMN AddedNested1;".format(name))
    main_node.query("ALTER TABLE {} RENAME COLUMN Added1 TO AddedNested1;".format(name))

    full_engine = (
        engine
        if not "Replicated" in engine
        else engine + "(\\'/clickhouse/tables/{uuid}/{shard}\\', \\'{replica}\\')"
    )
    expected = (
        "CREATE TABLE {}\\n(\\n    `CounterID` UInt32,\\n    `StartDate` Date,\\n    `UserID` UInt32,\\n"
        "    `VisitID` UInt32,\\n    `NestedColumn.A` Array(UInt8),\\n    `NestedColumn.S` Array(String),\\n"
        "    `ToDrop` UInt32,\\n    `Added0` UInt32,\\n    `AddedNested1` UInt32,\\n    `Added2` UInt32,\\n"
        "    `AddedNested2.A` Array(UInt32),\\n    `AddedNested2.B` Array(UInt64),\\n    `Added3` UInt32\\n)\\n"
        "ENGINE = {}\\nPARTITION BY StartDate\\nORDER BY (CounterID, StartDate, intHash32(UserID), VisitID)\\n"
        "SETTINGS index_granularity = 8192".format(name, full_engine)
    )

    # Ensure all replicas are synchronized before asserting schema equality.
    # Waiting for the database DDL log is cheap and cannot block on table data.
    # For the table itself only pull the log entries into the replication queue: a
    # plain `SYSTEM SYNC REPLICA` waits for the whole queue to drain and, when the
    # replica is slow to catch up, spends the full `receive_timeout` (300s by
    # default) before failing the test with `TIMEOUT_EXCEEDED`. `LIGHTWEIGHT` is not
    # an option here, because it skips exactly the `ALTER_METADATA` entries this test
    # asserts on. Convergence is instead awaited by retrying the assertion below.
    dummy_node.query(f"SYSTEM SYNC DATABASE REPLICA {database}")
    competing_node.query(f"SYSTEM SYNC DATABASE REPLICA {database}")
    if "Replicated" in engine:
        dummy_node.query(f"SYSTEM SYNC REPLICA {name} PULL")
        competing_node.query(f"SYSTEM SYNC REPLICA {name} PULL")

    assert_create_query(
        [main_node, dummy_node, competing_node], name, expected, retry_count=120
    )
    main_node.query(f"DROP DATABASE {database} SYNC")
    dummy_node.query(f"DROP DATABASE {database} SYNC")
    competing_node.query(f"DROP DATABASE {database} SYNC")


@pytest.mark.parametrize("engine", ["MergeTree", "ReplicatedMergeTree"])
def test_delete_from_table(started_cluster, engine):
    database = f"delete_from_table_{engine}"

    main_node.query(
        f"CREATE DATABASE {database} ENGINE = Replicated('/test/{database}', 'shard1', 'replica1');"
    )
    dummy_node.query(
        f"CREATE DATABASE {database} ENGINE = Replicated('/test/{database}', 'shard2', 'replica1');"
    )

    name = f"{database}.delete_test"
    main_node.query(
        "CREATE TABLE {} "
        "(id UInt64, value String) "
        "ENGINE = {} PARTITION BY id%2 ORDER BY (id);".format(name, engine)
    )
    main_node.query("INSERT INTO TABLE {} VALUES(1, 'aaaa');".format(name))
    main_node.query("INSERT INTO TABLE {} VALUES(2, 'aaaa');".format(name))
    dummy_node.query("INSERT INTO TABLE {} VALUES(1, 'bbbb');".format(name))
    dummy_node.query("INSERT INTO TABLE {} VALUES(2, 'bbbb');".format(name))

    main_node.query("DELETE FROM {} WHERE id=2;".format(name))

    expected = "1\taaaa\n1\tbbbb"

    table_for_select = name
    if not "Replicated" in engine:
        table_for_select = f"cluster('{database}', {name})"
    for node in [main_node, dummy_node]:
        assert_eq_with_retry(
            node,
            "SELECT * FROM {} ORDER BY id, value;".format(table_for_select),
            expected,
        )

    main_node.query(f"DROP DATABASE {database} SYNC")
    dummy_node.query(f"DROP DATABASE {database} SYNC")


def get_table_uuid(database, name):
    return main_node.query(
        f"SELECT uuid FROM system.tables WHERE database = '{database}' and name = '{name}'"
    ).strip()


@pytest.fixture(scope="module", name="attachable_part")
def fixture_attachable_part(started_cluster):
    main_node.query("CREATE DATABASE testdb_attach_atomic ENGINE = Atomic")
    main_node.query(
        "CREATE TABLE testdb_attach_atomic.test (CounterID UInt32) ENGINE = MergeTree ORDER BY (CounterID)"
    )
    main_node.query("INSERT INTO testdb_attach_atomic.test VALUES (123)")
    main_node.query(
        "ALTER TABLE testdb_attach_atomic.test FREEZE WITH NAME 'test_attach'"
    )
    table_uuid = get_table_uuid("testdb_attach_atomic", "test")
    return os.path.join(
        main_node.path,
        f"database/shadow/test_attach/store/{table_uuid[:3]}/{table_uuid}/all_1_1_0",
    )


@pytest.mark.parametrize("engine", ["MergeTree", "ReplicatedMergeTree"])
def test_alter_attach(started_cluster, attachable_part, engine):
    database = f"alter_attach_{engine}"
    main_node.query(
        f"CREATE DATABASE {database} ENGINE = Replicated('/test/{database}', 'shard1', 'replica1');"
    )
    dummy_node.query(
        f"CREATE DATABASE {database} ENGINE = Replicated('/test/{database}', 'shard1', 'replica2');"
    )

    main_node.query(
        f"CREATE TABLE {database}.alter_attach_test (CounterID UInt32) ENGINE = {engine} ORDER BY (CounterID)"
    )
    table_uuid = get_table_uuid(database, "alter_attach_test")
    # Provide and attach a part to the main node
    shutil.copytree(
        attachable_part,
        os.path.join(
            main_node.path,
            f"database/store/{table_uuid[:3]}/{table_uuid}/detached/all_1_1_0",
        ),
    )
    main_node.query(f"ALTER TABLE {database}.alter_attach_test ATTACH PART 'all_1_1_0'")
    # On the main node, data is attached
    assert (
        main_node.query(f"SELECT CounterID FROM {database}.alter_attach_test")
        == "123\n"
    )

    # On the other node, data is replicated only if using a Replicated table engine
    if engine == "ReplicatedMergeTree":
        dummy_node.query(
            f"SYSTEM SYNC REPLICA {database}.alter_attach_test LIGHTWEIGHT"
        )
        assert (
            dummy_node.query(f"SELECT CounterID FROM {database}.alter_attach_test")
            == "123\n"
        )
    else:
        assert (
            dummy_node.query(f"SELECT CounterID FROM {database}.alter_attach_test")
            == ""
        )
    main_node.query(f"DROP DATABASE {database} SYNC")
    dummy_node.query(f"DROP DATABASE {database} SYNC")


@pytest.mark.parametrize("engine", ["MergeTree", "ReplicatedMergeTree"])
def test_alter_drop_part(started_cluster, engine):
    database = f"alter_drop_part_{engine}"
    main_node.query(
        f"CREATE DATABASE {database} ENGINE = Replicated('/test/{database}', 'shard1', 'replica1');"
    )
    dummy_node.query(
        f"CREATE DATABASE {database} ENGINE = Replicated('/test/{database}', 'shard1', 'replica2');"
    )

    part_name = "all_0_0_0" if engine == "ReplicatedMergeTree" else "all_1_1_0"
    main_node.query(
        f"CREATE TABLE {database}.alter_drop_part (CounterID UInt32) ENGINE = {engine} ORDER BY (CounterID)"
    )
    main_node.query(f"INSERT INTO {database}.alter_drop_part VALUES (123)")
    if engine == "MergeTree":
        dummy_node.query(f"INSERT INTO {database}.alter_drop_part VALUES (456)")
    else:
        main_node.query(f"SYSTEM SYNC REPLICA {database}.alter_drop_part PULL")
        # A part covered by a pending drop is never fetched, so sync before dropping.
        dummy_node.query(f"SYSTEM SYNC REPLICA {database}.alter_drop_part LIGHTWEIGHT")
        assert (
            dummy_node.query(f"SELECT CounterID FROM {database}.alter_drop_part")
            == "123\n"
        )
    main_node.query(f"ALTER TABLE {database}.alter_drop_part DROP PART '{part_name}'")
    assert main_node.query(f"SELECT CounterID FROM {database}.alter_drop_part") == ""
    if engine == "ReplicatedMergeTree":
        # The DROP operation is still replicated at the table engine level
        dummy_node.query(f"SYSTEM SYNC REPLICA {database}.alter_drop_part LIGHTWEIGHT")
        assert (
            dummy_node.query(f"SELECT CounterID FROM {database}.alter_drop_part") == ""
        )
    else:
        assert (
            dummy_node.query(f"SELECT CounterID FROM {database}.alter_drop_part")
            == "456\n"
        )
    main_node.query(f"DROP DATABASE {database} SYNC")
    dummy_node.query(f"DROP DATABASE {database} SYNC")


@pytest.mark.parametrize("engine", ["MergeTree", "ReplicatedMergeTree"])
def test_alter_detach_part(started_cluster, engine):
    database = f"alter_detach_part_{engine}"
    main_node.query(
        f"CREATE DATABASE {database} ENGINE = Replicated('/test/{database}', 'shard1', 'replica1');"
    )
    dummy_node.query(
        f"CREATE DATABASE {database} ENGINE = Replicated('/test/{database}', 'shard1', 'replica2');"
    )

    part_name = "all_0_0_0" if engine == "ReplicatedMergeTree" else "all_1_1_0"
    main_node.query(
        f"CREATE TABLE {database}.alter_detach (CounterID UInt32) ENGINE = {engine} ORDER BY (CounterID)"
    )
    main_node.query(f"INSERT INTO {database}.alter_detach VALUES (123)")
    if engine == "MergeTree":
        dummy_node.query(f"INSERT INTO {database}.alter_detach VALUES (456)")
    else:
        main_node.query(f"SYSTEM SYNC REPLICA {database}.alter_detach PULL")
        # A part covered by a pending detach is never fetched, so sync before detaching.
        dummy_node.query(f"SYSTEM SYNC REPLICA {database}.alter_detach LIGHTWEIGHT")
    main_node.query(f"ALTER TABLE {database}.alter_detach DETACH PART '{part_name}'")
    detached_parts_query = f"SELECT name FROM system.detached_parts WHERE database='{database}' AND table='alter_detach'"
    assert main_node.query(detached_parts_query) == f"{part_name}\n"
    if engine == "ReplicatedMergeTree":
        # The detach operation is still replicated at the table engine level
        dummy_node.query(f"SYSTEM SYNC REPLICA {database}.alter_detach LIGHTWEIGHT")
        assert dummy_node.query(detached_parts_query) == f"{part_name}\n"
    else:
        assert dummy_node.query(detached_parts_query) == ""
    main_node.query(f"DROP DATABASE {database} SYNC")
    dummy_node.query(f"DROP DATABASE {database} SYNC")


@pytest.mark.parametrize("engine", ["MergeTree", "ReplicatedMergeTree"])
def test_alter_drop_detached_part(started_cluster, engine):
    database = f"alter_drop_detached_part_{engine}"
    main_node.query(
        f"CREATE DATABASE {database} ENGINE = Replicated('/test/{database}', 'shard1', 'replica1');"
    )
    dummy_node.query(
        f"CREATE DATABASE {database} ENGINE = Replicated('/test/{database}', 'shard1', 'replica2');"
    )

    part_name = "all_0_0_0" if engine == "ReplicatedMergeTree" else "all_1_1_0"
    main_node.query(
        f"CREATE TABLE {database}.alter_drop_detached (CounterID UInt32) ENGINE = {engine} ORDER BY (CounterID)"
    )
    main_node.query(f"INSERT INTO {database}.alter_drop_detached VALUES (123)")
    if engine == "ReplicatedMergeTree":
        # A part covered by a pending detach is never fetched, so sync before detaching.
        dummy_node.query(
            f"SYSTEM SYNC REPLICA {database}.alter_drop_detached LIGHTWEIGHT"
        )
    main_node.query(
        f"ALTER TABLE {database}.alter_drop_detached DETACH PART '{part_name}'"
    )
    if engine == "MergeTree":
        dummy_node.query(f"INSERT INTO {database}.alter_drop_detached VALUES (456)")
        dummy_node.query(
            f"ALTER TABLE {database}.alter_drop_detached DETACH PART '{part_name}'"
        )
    main_node.query(
        f"ALTER TABLE {database}.alter_drop_detached DROP DETACHED PART '{part_name}'"
    )
    detached_parts_query = f"SELECT name FROM system.detached_parts WHERE database='{database}' AND table='alter_drop_detached'"
    assert main_node.query(detached_parts_query) == ""
    if engine == "ReplicatedMergeTree":
        dummy_node.query(
            f"SYSTEM SYNC REPLICA {database}.alter_drop_detached LIGHTWEIGHT"
        )
    assert dummy_node.query(detached_parts_query) == f"{part_name}\n"

    main_node.query(f"DROP DATABASE {database} SYNC")
    dummy_node.query(f"DROP DATABASE {database} SYNC")


@pytest.mark.parametrize("engine", ["MergeTree", "ReplicatedMergeTree"])
def test_alter_drop_partition(started_cluster, engine):
    database = f"alter_drop_partition_{engine}"
    main_node.query(
        f"CREATE DATABASE {database} ENGINE = Replicated('/test/{database}', 'shard1', 'replica1');"
    )
    dummy_node.query(
        f"CREATE DATABASE {database} ENGINE = Replicated('/test/{database}', 'shard1', 'replica2');"
    )
    snapshotting_node.query(
        f"CREATE DATABASE {database} ENGINE = Replicated('/test/{database}', 'shard2', 'replica1');"
    )

    main_node.query(
        f"CREATE TABLE {database}.alter_drop (CounterID UInt32) ENGINE = {engine} ORDER BY (CounterID)"
    )
    main_node.query(f"INSERT INTO {database}.alter_drop VALUES (123)")
    if engine == "MergeTree":
        dummy_node.query(f"INSERT INTO {database}.alter_drop VALUES (456)")
    snapshotting_node.query(f"INSERT INTO {database}.alter_drop VALUES (789)")
    main_node.query(
        f"ALTER TABLE {database}.alter_drop ON CLUSTER {database} DROP PARTITION ID 'all'",
        settings={"replication_alter_partitions_sync": 2},
    )
    assert (
        main_node.query(
            f"SELECT CounterID FROM clusterAllReplicas('{database}', {database}.alter_drop)"
        )
        == ""
    )
    assert dummy_node.query(f"SELECT CounterID FROM {database}.alter_drop") == ""
    main_node.query(f"DROP DATABASE {database}")
    dummy_node.query(f"DROP DATABASE {database}")
    snapshotting_node.query(f"DROP DATABASE {database}")


def test_alter_fetch(started_cluster):
    main_node.query(
        "CREATE DATABASE alter_fetch ENGINE = Replicated('/test/alter_fetch', 'shard1', 'replica1');"
    )
    dummy_node.query(
        "CREATE DATABASE alter_fetch ENGINE = Replicated('/test/alter_fetch', 'shard1', 'replica2');"
    )

    main_node.query(
        "CREATE TABLE alter_fetch.fetch_source (CounterID UInt32) ENGINE = ReplicatedMergeTree ORDER BY (CounterID)"
    )
    main_node.query(
        "CREATE TABLE alter_fetch.fetch_target (CounterID UInt32) ENGINE = ReplicatedMergeTree ORDER BY (CounterID)"
    )
    main_node.query("INSERT INTO alter_fetch.fetch_source VALUES (123)")
    table_uuid = get_table_uuid("alter_fetch", "fetch_source")
    main_node.query(
        f"ALTER TABLE alter_fetch.fetch_target FETCH PART 'all_0_0_0' FROM '/clickhouse/tables/{table_uuid}/{{shard}}' "
    )
    detached_parts_query = "SELECT name FROM system.detached_parts WHERE database='alter_fetch' AND table='fetch_target'"
    assert main_node.query(detached_parts_query) == "all_0_0_0\n"
    assert dummy_node.query(detached_parts_query) == ""

    main_node.query("DROP DATABASE alter_fetch SYNC")
    dummy_node.query("DROP DATABASE alter_fetch SYNC")


def test_alters_from_different_replicas(started_cluster):
    main_node.query(
        "CREATE DATABASE alters_from_different_replicas ENGINE = Replicated('/test/alters_from_different_replicas', 'shard1', 'replica1');"
    )
    dummy_node.query(
        "CREATE DATABASE alters_from_different_replicas ENGINE = Replicated('/test/alters_from_different_replicas', 'shard1', 'replica2');"
    )

    # test_alters_from_different_replicas
    competing_node.query(
        "CREATE DATABASE alters_from_different_replicas ENGINE = Replicated('/test/alters_from_different_replicas', 'shard1', 'replica3');"
    )

    main_node.query(
        "CREATE TABLE alters_from_different_replicas.concurrent_test "
        "(CounterID UInt32, StartDate Date, UserID UInt32, VisitID UInt32, NestedColumn Nested(A UInt8, S String), ToDrop UInt32) "
        "ENGINE = MergeTree PARTITION BY toYYYYMM(StartDate) ORDER BY (CounterID, StartDate, intHash32(UserID), VisitID);"
    )

    main_node.query(
        "CREATE TABLE alters_from_different_replicas.dist AS alters_from_different_replicas.concurrent_test ENGINE = Distributed(alters_from_different_replicas, alters_from_different_replicas, concurrent_test, CounterID)"
    )

    dummy_node.stop_clickhouse(kill=True)

    settings = {"distributed_ddl_task_timeout": 5}
    assert "is not finished on 1 of 3 hosts" in competing_node.query_and_get_error(
        "ALTER TABLE alters_from_different_replicas.concurrent_test ADD COLUMN Added0 UInt32;",
        settings=settings,
    )
    settings = {
        "distributed_ddl_task_timeout": 5,
        "distributed_ddl_output_mode": "null_status_on_timeout",
    }
    assert "shard1\treplica2\tQUEUED\t" in main_node.query(
        "ALTER TABLE alters_from_different_replicas.concurrent_test ADD COLUMN Added2 UInt32;",
        settings=settings,
    )
    settings = {
        "distributed_ddl_task_timeout": 5,
        "distributed_ddl_output_mode": "never_throw",
    }
    assert "shard1\treplica2\tQUEUED\t" in competing_node.query(
        "ALTER TABLE alters_from_different_replicas.concurrent_test ADD COLUMN Added1 UInt32 AFTER Added0;",
        settings=settings,
    )
    dummy_node.start_clickhouse()
    main_node.query(
        "ALTER TABLE alters_from_different_replicas.concurrent_test ADD COLUMN AddedNested1 Nested(A UInt32, B UInt64) AFTER Added2;"
    )
    competing_node.query(
        "ALTER TABLE alters_from_different_replicas.concurrent_test ADD COLUMN AddedNested1.C Array(String) AFTER AddedNested1.B;"
    )
    main_node.query(
        "ALTER TABLE alters_from_different_replicas.concurrent_test ADD COLUMN AddedNested2 Nested(A UInt32, B UInt64) AFTER AddedNested1;"
    )

    expected = (
        "CREATE TABLE alters_from_different_replicas.concurrent_test\\n(\\n    `CounterID` UInt32,\\n    `StartDate` Date,\\n    `UserID` UInt32,\\n"
        "    `VisitID` UInt32,\\n    `NestedColumn.A` Array(UInt8),\\n    `NestedColumn.S` Array(String),\\n    `ToDrop` UInt32,\\n"
        "    `Added0` UInt32,\\n    `Added1` UInt32,\\n    `Added2` UInt32,\\n    `AddedNested1.A` Array(UInt32),\\n"
        "    `AddedNested1.B` Array(UInt64),\\n    `AddedNested1.C` Array(String),\\n    `AddedNested2.A` Array(UInt32),\\n"
        "    `AddedNested2.B` Array(UInt64)\\n)\\n"
        "ENGINE = MergeTree\\nPARTITION BY toYYYYMM(StartDate)\\nORDER BY (CounterID, StartDate, intHash32(UserID), VisitID)\\nSETTINGS index_granularity = 8192"
    )

    assert_create_query(
        [main_node, competing_node],
        "alters_from_different_replicas.concurrent_test",
        expected,
    )

    # test_create_replica_after_delay
    main_node.query("DROP TABLE alters_from_different_replicas.concurrent_test SYNC")
    main_node.query(
        "CREATE TABLE alters_from_different_replicas.concurrent_test "
        "(CounterID UInt32, StartDate Date, UserID UInt32, VisitID UInt32, NestedColumn Nested(A UInt8, S String), ToDrop UInt32) "
        "ENGINE = ReplicatedMergeTree ORDER BY CounterID;"
    )

    expected = (
        "CREATE TABLE alters_from_different_replicas.concurrent_test\\n(\\n    `CounterID` UInt32,\\n    `StartDate` Date,\\n    `UserID` UInt32,\\n"
        "    `VisitID` UInt32,\\n    `NestedColumn.A` Array(UInt8),\\n    `NestedColumn.S` Array(String),\\n    `ToDrop` UInt32\\n)\\n"
        "ENGINE = ReplicatedMergeTree(\\'/clickhouse/tables/{uuid}/{shard}\\', \\'{replica}\\')\\nORDER BY CounterID\\nSETTINGS index_granularity = 8192"
    )

    assert_create_query(
        [main_node, competing_node],
        "alters_from_different_replicas.concurrent_test",
        expected,
    )

    main_node.query(
        "INSERT INTO alters_from_different_replicas.dist (CounterID, StartDate, UserID) SELECT number, addDays(toDate('2020-02-02'), number), intHash32(number) FROM numbers(10) ORDER BY ALL"
    )

    # test_replica_restart
    main_node.restart_clickhouse()

    expected = (
        "CREATE TABLE alters_from_different_replicas.concurrent_test\\n(\\n    `CounterID` UInt32,\\n    `StartDate` Date,\\n    `UserID` UInt32,\\n"
        "    `VisitID` UInt32,\\n    `NestedColumn.A` Array(UInt8),\\n    `NestedColumn.S` Array(String),\\n    `ToDrop` UInt32\\n)\\n"
        "ENGINE = ReplicatedMergeTree(\\'/clickhouse/tables/{uuid}/{shard}\\', \\'{replica}\\')\\nORDER BY CounterID\\nSETTINGS index_granularity = 8192"
    )

    # test_snapshot_and_snapshot_recover
    snapshotting_node.query(
        "CREATE DATABASE alters_from_different_replicas ENGINE = Replicated('/test/alters_from_different_replicas', 'shard2', 'replica1');"
    )
    snapshot_recovering_node.query(
        "CREATE DATABASE alters_from_different_replicas ENGINE = Replicated('/test/alters_from_different_replicas', 'shard2', 'replica2');"
    )
    assert_create_query(
        all_nodes, "alters_from_different_replicas.concurrent_test", expected
    )

    main_node.query("SYSTEM FLUSH DISTRIBUTED alters_from_different_replicas.dist")
    main_node.query(
        "ALTER TABLE alters_from_different_replicas.concurrent_test UPDATE StartDate = addYears(StartDate, 1) WHERE 1"
    )
    res = main_node.query(
        "ALTER TABLE alters_from_different_replicas.concurrent_test DELETE WHERE UserID % 2"
    )
    assert (
        "shard1\treplica1\tOK" in res
        and "shard1\treplica2\tOK" in res
        and "shard1\treplica3\tOK" in res
    )
    assert "shard2\treplica1\tOK" in res and "shard2\treplica2\tOK" in res

    expected = (
        "1\t1\tmain_node\n"
        "1\t2\tdummy_node\n"
        "1\t3\tcompeting_node\n"
        "2\t1\tsnapshotting_node\n"
        "2\t2\tsnapshot_recovering_node\n"
    )
    assert (
        main_node.query(
            "SELECT shard_num, replica_num, host_name FROM system.clusters WHERE cluster='alters_from_different_replicas'"
        )
        == expected
    )

    # test_drop_and_create_replica
    main_node.query("DROP DATABASE alters_from_different_replicas SYNC")
    main_node.query(
        "CREATE DATABASE alters_from_different_replicas ENGINE = Replicated('/test/alters_from_different_replicas', 'shard1', 'replica1');"
    )

    expected = (
        "CREATE TABLE alters_from_different_replicas.concurrent_test\\n(\\n    `CounterID` UInt32,\\n    `StartDate` Date,\\n    `UserID` UInt32,\\n"
        "    `VisitID` UInt32,\\n    `NestedColumn.A` Array(UInt8),\\n    `NestedColumn.S` Array(String),\\n    `ToDrop` UInt32\\n)\\n"
        "ENGINE = ReplicatedMergeTree(\\'/clickhouse/tables/{uuid}/{shard}\\', \\'{replica}\\')\\nORDER BY CounterID\\nSETTINGS index_granularity = 8192"
    )

    assert_create_query(
        [main_node, competing_node],
        "alters_from_different_replicas.concurrent_test",
        expected,
    )
    assert_create_query(
        all_nodes, "alters_from_different_replicas.concurrent_test", expected
    )

    for node in all_nodes:
        node.query("SYSTEM SYNC REPLICA alters_from_different_replicas.concurrent_test")

    expected = (
        "0\t2021-02-02\t4249604106\n"
        "1\t2021-02-03\t1343103100\n"
        "4\t2021-02-06\t3902320246\n"
        "7\t2021-02-09\t3844986530\n"
        "9\t2021-02-11\t1241149650\n"
    )

    assert_eq_with_retry(
        dummy_node,
        "SELECT CounterID, StartDate, UserID FROM alters_from_different_replicas.dist ORDER BY CounterID",
        expected,
    )
    main_node.query("DROP DATABASE alters_from_different_replicas SYNC")
    dummy_node.query("DROP DATABASE alters_from_different_replicas SYNC")
    competing_node.query("DROP DATABASE alters_from_different_replicas SYNC")
    snapshotting_node.query("DROP DATABASE alters_from_different_replicas SYNC")
    snapshot_recovering_node.query("DROP DATABASE alters_from_different_replicas SYNC")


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


# These tables are used to check that DatabaseReplicated correctly renames all the tables in case when it restores from the lost state
def create_table_for_exchanges(db):
    settings = {"distributed_ddl_task_timeout": 0}
    for table in ["a1", "a2", "a3", "a4", "a5", "a6"]:
        main_node.query(
            f"CREATE TABLE {db}.{table} (s String) ENGINE=ReplicatedMergeTree order by s",
            settings=settings,
        )


def test_recover_staled_replica(started_cluster):
    main_node.query(
        "CREATE DATABASE recover ENGINE = Replicated('/clickhouse/databases/recover', 'shard1', 'replica1');"
    )
    started_cluster.get_kazoo_client("zoo1").set(
        "/clickhouse/databases/recover/logs_to_keep", b"10"
    )
    dummy_node.query(
        "CREATE DATABASE recover ENGINE = Replicated('/clickhouse/databases/recover', 'shard1', 'replica2');"
    )

    settings = {"distributed_ddl_task_timeout": 0}
    create_some_tables("recover")
    create_table_for_exchanges("recover")

    for table in ["t1", "t2", "mt1", "mt2", "rmt1", "rmt2", "rmt3", "rmt5"]:
        main_node.query(f"INSERT INTO recover.{table} VALUES (42)")
    for table in ["t1", "t2", "mt1", "mt2"]:
        dummy_node.query(f"INSERT INTO recover.{table} VALUES (42)")

    for i, table in enumerate(["a1", "a2", "a3", "a4", "a5", "a6"]):
        main_node.query(f"INSERT INTO recover.{table} VALUES ('{str(i + 1) * 10}')")

    for table in ["rmt1", "rmt2", "rmt3", "rmt5"]:
        main_node.query(f"SYSTEM SYNC REPLICA recover.{table}")
    for table in ["a1", "a2", "a3", "a4", "a5", "a6"]:
        main_node.query(f"SYSTEM SYNC REPLICA recover.{table}")

    with PartitionManager() as pm:
        pm.drop_instance_zk_connections(dummy_node)
        dummy_node.query_and_get_error("RENAME TABLE recover.t1 TO recover.m1")

        main_node.query_with_retry(
            "RENAME TABLE recover.t1 TO recover.m1", settings=settings
        )
        main_node.query_with_retry(
            "ALTER TABLE recover.mt1  ADD COLUMN m int", settings=settings
        )
        main_node.query_with_retry(
            "ALTER TABLE recover.rmt1 ADD COLUMN m int", settings=settings
        )
        main_node.query_with_retry(
            "RENAME TABLE recover.rmt3 TO recover.rmt4", settings=settings
        )
        main_node.query_with_retry("DROP TABLE recover.rmt5", settings=settings)
        main_node.query_with_retry("DROP DICTIONARY recover.d2", settings=settings)
        main_node.query_with_retry(
            "CREATE DICTIONARY recover.d2 (n int DEFAULT 0, m int DEFAULT 1) PRIMARY KEY n "
            "SOURCE(CLICKHOUSE(HOST 'localhost' PORT 9000 USER 'default' TABLE 'rmt1' PASSWORD '' DB 'recover')) "
            "LIFETIME(MIN 1 MAX 10) LAYOUT(FLAT());",
            settings=settings,
        )

        inner_table = (
            ".inner_id."
            + dummy_node.query_with_retry(
                "SELECT uuid FROM system.tables WHERE database='recover' AND name='mv1'"
            ).strip()
        )
        main_node.query_with_retry(
            f"ALTER TABLE recover.`{inner_table}` MODIFY COLUMN n int DEFAULT 42",
            settings=settings,
        )
        main_node.query_with_retry(
            "ALTER TABLE recover.mv1 MODIFY QUERY SELECT m as n FROM recover.rmt1",
            settings=settings,
        )
        main_node.query_with_retry(
            "RENAME TABLE recover.mv2 TO recover.mv3",
            settings=settings,
        )

        main_node.query_with_retry(
            "CREATE TABLE recover.tmp AS recover.m1", settings=settings
        )
        main_node.query_with_retry("DROP TABLE recover.tmp", settings=settings)
        main_node.query_with_retry(
            "CREATE TABLE recover.tmp AS recover.m1", settings=settings
        )
        main_node.query_with_retry("DROP TABLE recover.tmp", settings=settings)
        main_node.query_with_retry(
            "CREATE TABLE recover.tmp AS recover.m1", settings=settings
        )

        main_node.query("EXCHANGE TABLES recover.a1 AND recover.a2", settings=settings)
        main_node.query("EXCHANGE TABLES recover.a3 AND recover.a4", settings=settings)
        main_node.query("EXCHANGE TABLES recover.a5 AND recover.a4", settings=settings)
        main_node.query("EXCHANGE TABLES recover.a6 AND recover.a3", settings=settings)
        main_node.query("RENAME TABLE recover.a6 TO recover.a7", settings=settings)
        main_node.query("RENAME TABLE recover.a1 TO recover.a8", settings=settings)

    assert (
        main_node.query(
            "SELECT name FROM system.tables WHERE database='recover' AND name NOT LIKE '.inner_id.%' ORDER BY name"
        )
        == "a2\na3\na4\na5\na7\na8\nd1\nd2\nm1\nmt1\nmt2\nmv1\nmv3\nrmt1\nrmt2\nrmt4\nt2\ntmp\n"
    )
    query = (
        "SELECT name, uuid, create_table_query FROM system.tables WHERE database='recover' AND name NOT LIKE '.inner_id.%' "
        "ORDER BY name SETTINGS show_table_uuid_in_table_create_query_if_not_nil=1"
    )
    expected = main_node.query(query)
    assert_eq_with_retry(dummy_node, query, expected)
    assert (
        main_node.query(
            "SELECT count() FROM system.tables WHERE database='recover' AND name LIKE '.inner_id.%'"
        )
        == "2\n"
    )
    assert (
        dummy_node.query(
            "SELECT count() FROM system.tables WHERE database='recover' AND name LIKE '.inner_id.%'"
        )
        == "2\n"
    )

    # Check that Database Replicated renamed all the tables correctly
    for i, table in enumerate(["a2", "a8", "a5", "a7", "a4", "a3"]):
        assert (
            dummy_node.query(f"SELECT * FROM recover.{table}") == f"{str(i + 1) * 10}\n"
        )

    for table in [
        "m1",
        "t2",
        "mt1",
        "mt2",
        "rmt1",
        "rmt2",
        "rmt4",
        "d1",
        "d2",
        "mv1",
        "mv3",
    ]:
        assert main_node.query(f"SELECT (*,).1 FROM recover.{table}") == "42\n"
    for table in ["t2", "rmt1", "rmt2", "rmt4", "d1", "d2", "mt2", "mv1", "mv3"]:
        assert (
            dummy_node.query(f"SELECT '{table}', (*,).1 FROM recover.{table}")
            == f"{table}\t42\n"
        )
    for table in ["m1", "mt1"]:
        assert dummy_node.query(f"SELECT count() FROM recover.{table}") == "0\n"

    logging.debug("Result: %s", dummy_node.query("SHOW DATABASES"))
    logging.debug(
        "Result: %s", dummy_node.query("SHOW TABLES FROM recover_broken_tables")
    )
    logging.debug(
        "Result: %s",
        dummy_node.query("SHOW TABLES FROM recover_broken_replicated_tables"),
    )

    global test_recover_staled_replica_run
    assert (
        dummy_node.query(
            "SELECT count() FROM system.tables WHERE database='recover_broken_tables'"
        )
        == f"{test_recover_staled_replica_run}\n"
    )
    assert (
        dummy_node.query(
            "SELECT count() FROM system.tables WHERE database='recover_broken_replicated_tables'"
        )
        == f"{test_recover_staled_replica_run}\n"
    )
    test_recover_staled_replica_run += 1

    table = dummy_node.query(
        "SHOW TABLES FROM recover_broken_tables LIKE 'mt1_41_%' LIMIT 1"
    ).strip()
    assert (
        dummy_node.query(f"SELECT (*,).1 FROM recover_broken_tables.{table}") == "42\n"
    )
    table = dummy_node.query(
        "SHOW TABLES FROM recover_broken_replicated_tables LIKE 'rmt5_41_%' LIMIT 1"
    ).strip()
    assert (
        dummy_node.query(f"SELECT (*,).1 FROM recover_broken_replicated_tables.{table}")
        == "42\n"
    )

    expected = "Cleaned 6 outdated objects: dropped 1 dictionaries and 3 tables, moved 2 tables"
    assert_logs_contain(dummy_node, expected)

    dummy_node.query("DROP TABLE recover.tmp")
    assert_eq_with_retry(
        main_node,
        "SELECT count() FROM system.tables WHERE database='recover' AND name='tmp'",
        "0\n",
    )
    main_node.query("DROP DATABASE recover SYNC")
    dummy_node.query("DROP DATABASE recover SYNC")


def test_recover_staled_replica_many_mvs(started_cluster):
    main_node.query("DROP DATABASE IF EXISTS recover_mvs SYNC")
    dummy_node.query("DROP DATABASE IF EXISTS recover_mvs SYNC")

    main_node.query_with_retry(
        "CREATE DATABASE recover_mvs ENGINE = Replicated('/clickhouse/databases/recover_mvs', 'shard1', 'replica1');"
    )
    started_cluster.get_kazoo_client("zoo1").set(
        "/clickhouse/databases/recover_mvs/logs_to_keep", b"10"
    )
    dummy_node.query_with_retry(
        "CREATE DATABASE recover_mvs ENGINE = Replicated('/clickhouse/databases/recover_mvs', 'shard1', 'replica2');"
    )

    settings = {"distributed_ddl_task_timeout": 0}

    with PartitionManager() as pm:
        pm.drop_instance_zk_connections(dummy_node)
        dummy_node.query_and_get_error("RENAME TABLE recover_mvs.t1 TO recover_mvs.m1")

        for identifier in ["1", "2", "3", "4"]:
            main_node.query(
                f"CREATE TABLE recover_mvs.rmt{identifier} (n int) ENGINE=ReplicatedMergeTree ORDER BY n",
                settings=settings,
            )

        print("Created tables")

        for identifier in ["1", "2", "3", "4"]:
            main_node.query(
                f"CREATE TABLE recover_mvs.mv_inner{identifier} (n int) ENGINE=ReplicatedMergeTree ORDER BY n",
                settings=settings,
            )

        for identifier in ["1", "2", "3", "4"]:
            main_node.query_with_retry(
                f"""CREATE MATERIALIZED VIEW recover_mvs.mv{identifier}
                    TO recover_mvs.mv_inner{identifier}
                    AS SELECT * FROM recover_mvs.rmt{identifier}""",
                settings=settings,
            )

        print("Created MVs")

        for identifier in ["1", "2", "3", "4"]:
            main_node.query_with_retry(
                f"""CREATE VIEW recover_mvs.view_from_mv{identifier}
                    AS SELECT * FROM recover_mvs.mv{identifier}""",
                settings=settings,
            )

        print("Created Views on top of MVs")

        for identifier in ["1", "2", "3", "4"]:
            main_node.query_with_retry(
                f"""CREATE MATERIALIZED VIEW recover_mvs.cascade_mv{identifier}
                    ENGINE=MergeTree() ORDER BY tuple()
                    POPULATE AS SELECT * FROM recover_mvs.mv_inner{identifier};""",
                settings=settings,
            )

        print("Created cascade MVs")

        for identifier in ["1", "2", "3", "4"]:
            main_node.query_with_retry(
                f"""CREATE VIEW recover_mvs.view_from_cascade_mv{identifier}
                    AS SELECT * FROM recover_mvs.cascade_mv{identifier}""",
                settings=settings,
            )

        print("Created Views on top of cascade MVs")

        for identifier in ["1", "2", "3", "4"]:
            main_node.query_with_retry(
                f"""CREATE MATERIALIZED VIEW recover_mvs.double_cascade_mv{identifier}
                    ENGINE=MergeTree() ORDER BY tuple()
                    POPULATE AS SELECT * FROM recover_mvs.`.inner_id.{get_table_uuid("recover_mvs", f"cascade_mv{identifier}")}`""",
                settings=settings,
            )

        print("Created double cascade MVs")

        for identifier in ["1", "2", "3", "4"]:
            main_node.query_with_retry(
                f"""CREATE VIEW recover_mvs.view_from_double_cascade_mv{identifier}
                    AS SELECT * FROM recover_mvs.double_cascade_mv{identifier}""",
                settings=settings,
            )

        print("Created Views on top of double cascade MVs")

        # This weird table name is actually makes sence because it starts with letter `a` and may break some internal sorting
        main_node.query_with_retry(
            """
            CREATE VIEW recover_mvs.anime
            AS
            SELECT n
            FROM
            (
                SELECT *
                FROM
                (
                    SELECT *
                    FROM
                    (
                        SELECT *
                        FROM recover_mvs.mv_inner1 AS q1
                        INNER JOIN recover_mvs.mv_inner2 AS q2 ON q1.n = q2.n
                    ) AS new_table_1
                    INNER JOIN recover_mvs.mv_inner3 AS q3 ON new_table_1.n = q3.n
                ) AS new_table_2
                INNER JOIN recover_mvs.mv_inner4 AS q4 ON new_table_2.n = q4.n
            )
            """,
            settings=settings,
        )

        print("Created final boss")

        for identifier in ["1", "2", "3", "4"]:
            main_node.query_with_retry(
                f"""CREATE DICTIONARY recover_mvs.`11111d{identifier}` (n UInt64)
                PRIMARY KEY n
                SOURCE(CLICKHOUSE(HOST 'localhost' PORT tcpPort() TABLE 'double_cascade_mv{identifier}' DB 'recover_mvs'))
                LAYOUT(FLAT()) LIFETIME(1)""",
                settings=settings,
            )

        print("Created dictionaries")

        for identifier in ["1", "2", "3", "4"]:
            main_node.query_with_retry(
                f"""CREATE VIEW recover_mvs.`00000vd{identifier}`
                AS SELECT * FROM recover_mvs.`11111d{identifier}`""",
                settings=settings,
            )

        print("Created Views on top of dictionaries")

    dummy_node.query("SYSTEM SYNC DATABASE REPLICA recover_mvs")
    query = "SELECT name FROM system.tables WHERE database='recover_mvs' ORDER BY name"
    assert main_node.query(query) == dummy_node.query(query)

    main_node.query("DROP DATABASE IF EXISTS recover_mvs SYNC")
    dummy_node.query("DROP DATABASE IF EXISTS recover_mvs SYNC")


def test_startup_without_zk(started_cluster):
    with PartitionManager() as pm:
        pm.drop_instance_zk_connections(main_node)
        err = main_node.query_and_get_error(
            "CREATE DATABASE startup ENGINE = Replicated('/clickhouse/databases/startup', 'shard1', 'replica1');"
        )
        assert "ZooKeeper" in err or "Coordination::Exception" in err
    main_node.query(
        "CREATE DATABASE startup ENGINE = Replicated('/clickhouse/databases/startup', 'shard1', 'replica1');"
    )
    main_node.query(
        "CREATE TABLE startup.rmt (n int) ENGINE=ReplicatedMergeTree order by n"
    )

    main_node.query("INSERT INTO startup.rmt VALUES (42)")
    with PartitionManager() as pm:
        pm.drop_instance_zk_connections(
            main_node, action="REJECT --reject-with tcp-reset"
        )
        main_node.restart_clickhouse(stop_start_wait_sec=120)
        assert main_node.query("SELECT (*,).1 FROM startup.rmt") == "42\n"

    # we need to wait until the table is not readonly
    main_node.query_with_retry("INSERT INTO startup.rmt VALUES(42)")

    main_node.query_with_retry("CREATE TABLE startup.m (n int) ENGINE=Memory")

    main_node.query("EXCHANGE TABLES startup.rmt AND startup.m")
    assert main_node.query("SELECT (*,).1 FROM startup.m") == "42\n"

    main_node.query("DROP DATABASE startup SYNC")


def test_server_uuid(started_cluster):
    uuid1 = main_node.query("select serverUUID()")
    uuid2 = dummy_node.query("select serverUUID()")
    assert uuid1 != uuid2
    main_node.restart_clickhouse()
    uuid1_after_restart = main_node.query("select serverUUID()")
    assert uuid1 == uuid1_after_restart


def test_sync_replica(started_cluster):
    main_node.query(
        "CREATE DATABASE test_sync_database ENGINE = Replicated('/test/sync_replica', 'shard1', 'replica1');"
    )
    dummy_node.query(
        "CREATE DATABASE test_sync_database ENGINE = Replicated('/test/sync_replica', 'shard1', 'replica2');"
    )

    number_of_tables = 1000

    settings = {"distributed_ddl_task_timeout": 0}

    with PartitionManager() as pm:
        pm.drop_instance_zk_connections(dummy_node)

        # Single client invocation: one process spawn instead of N.
        create_queries = "\n".join(
            "CREATE TABLE test_sync_database.table_{} (n int) ENGINE=MergeTree order by n;".format(
                i
            )
            for i in range(number_of_tables)
        )
        main_node.query(create_queries, settings=settings)

    # wait for host to reconnect
    dummy_node.query_with_retry("SELECT * FROM system.zookeeper WHERE path='/'")

    dummy_node.query("SYSTEM SYNC DATABASE REPLICA test_sync_database")

    assert "2\n" == main_node.query(
        "SELECT sum(is_active) FROM system.clusters WHERE cluster='test_sync_database'"
    )

    assert dummy_node.query(
        "SELECT count() FROM system.tables where database='test_sync_database'"
    ).strip() == str(number_of_tables)

    assert main_node.query(
        "SELECT count() FROM system.tables where database='test_sync_database'"
    ).strip() == str(number_of_tables)

    engine_settings = {"default_table_engine": "ReplicatedMergeTree"}
    dummy_node.query(
        "CREATE TABLE test_sync_database.table (n int, primary key n) partition by n",
        settings=engine_settings,
    )
    main_node.query("INSERT INTO test_sync_database.table SELECT * FROM numbers(10)")
    dummy_node.query("TRUNCATE TABLE test_sync_database.table", settings=settings)
    dummy_node.query(
        "ALTER TABLE test_sync_database.table ADD COLUMN m int", settings=settings
    )

    main_node.query(
        "SYSTEM SYNC DATABASE REPLICA ON CLUSTER test_sync_database test_sync_database"
    )

    lp1 = main_node.query(
        "select value from system.zookeeper where path='/test/sync_replica/replicas/shard1|replica1' and name='log_ptr'"
    )
    lp2 = main_node.query(
        "select value from system.zookeeper where path='/test/sync_replica/replicas/shard1|replica2' and name='log_ptr'"
    )
    max_lp = main_node.query(
        "select value from system.zookeeper where path='/test/sync_replica/' and name='max_log_ptr'"
    )
    assert lp1 == max_lp
    assert lp2 == max_lp

    main_node.query("DROP DATABASE test_sync_database SYNC")
    dummy_node.query("DROP DATABASE test_sync_database SYNC")


def test_force_synchronous_settings(started_cluster):
    main_node.query("DROP DATABASE IF EXISTS test_force_synchronous_settings SYNC")
    dummy_node.query("DROP DATABASE IF EXISTS test_force_synchronous_settings SYNC")
    snapshotting_node.query(
        "DROP DATABASE IF EXISTS test_force_synchronous_settings SYNC"
    )
    main_node.query(
        "CREATE DATABASE test_force_synchronous_settings ENGINE = Replicated('/clickhouse/databases/test2', 'shard1', 'replica1');"
    )
    dummy_node.query(
        "CREATE DATABASE test_force_synchronous_settings ENGINE = Replicated('/clickhouse/databases/test2', 'shard1', 'replica2');"
    )
    snapshotting_node.query(
        "CREATE DATABASE test_force_synchronous_settings ENGINE = Replicated('/clickhouse/databases/test2', 'shard2', 'replica1');"
    )
    main_node.query(
        "CREATE TABLE test_force_synchronous_settings.t (n int) ENGINE=ReplicatedMergeTree('/test/same/path/{shard}', '{replica}') ORDER BY tuple()"
    )
    main_node.query(
        "INSERT INTO test_force_synchronous_settings.t SELECT * FROM numbers(10)"
    )
    snapshotting_node.query(
        "INSERT INTO test_force_synchronous_settings.t SELECT * FROM numbers(10)"
    )
    snapshotting_node.query(
        "SYSTEM SYNC DATABASE REPLICA test_force_synchronous_settings"
    )
    dummy_node.query("SYSTEM SYNC DATABASE REPLICA test_force_synchronous_settings")

    snapshotting_node.query("SYSTEM STOP MERGES test_force_synchronous_settings.t")

    def start_merges_func():
        time.sleep(5)
        snapshotting_node.query("SYSTEM START MERGES test_force_synchronous_settings.t")

    start_merges_thread = threading.Thread(target=start_merges_func)
    start_merges_thread.start()

    try:
        settings = {
            "mutations_sync": 2,
            "database_replicated_enforce_synchronous_settings": 1,
        }
        main_node.query(
            "ALTER TABLE test_force_synchronous_settings.t UPDATE n = n * 10 WHERE 1",
            settings=settings,
        )
        assert "10\t450\n" == snapshotting_node.query(
            "SELECT count(), sum(n) FROM test_force_synchronous_settings.t"
        )
    finally:
        # Ensure thread is killed even if assert fails
        start_merges_thread.join()

    def select_func():
        dummy_node.query(
            "SELECT sleepEachRow(1) FROM test_force_synchronous_settings.t SETTINGS function_sleep_max_microseconds_per_block = 0"
        )

    select_thread = threading.Thread(target=select_func)
    select_thread.start()

    try:
        settings = {"database_replicated_enforce_synchronous_settings": 1}
        snapshotting_node.query(
            "DROP TABLE test_force_synchronous_settings.t SYNC", settings=settings
        )
        main_node.query(
            "CREATE TABLE test_force_synchronous_settings.t (n String) ENGINE=ReplicatedMergeTree('/test/same/path/{shard}', '{replica}') ORDER BY tuple()"
        )
    finally:
        select_thread.join()

    main_node.query("DROP DATABASE test_force_synchronous_settings SYNC")
    dummy_node.query("DROP DATABASE test_force_synchronous_settings SYNC")
    snapshotting_node.query("DROP DATABASE test_force_synchronous_settings SYNC")


def test_replicated_table_structure_alter(started_cluster):
    main_node.query("DROP DATABASE IF EXISTS table_structure SYNC")
    dummy_node.query("DROP DATABASE IF EXISTS table_structure SYNC")
    competing_node.query("DROP DATABASE IF EXISTS table_structure SYNC")

    main_node.query(
        "CREATE DATABASE table_structure ENGINE = Replicated('/clickhouse/databases/table_structure', 'shard1', 'replica1');"
    )
    dummy_node.query(
        "CREATE DATABASE table_structure ENGINE = Replicated('/clickhouse/databases/table_structure', 'shard1', 'replica2');"
    )
    competing_node.query(
        "CREATE DATABASE table_structure ENGINE = Replicated('/clickhouse/databases/table_structure', 'shard1', 'replica3');"
    )

    competing_node.query("CREATE TABLE table_structure.mem (n int) ENGINE=Memory")
    dummy_node.query("DETACH DATABASE table_structure SYNC")

    settings = {"distributed_ddl_task_timeout": 0}
    main_node.query(
        "CREATE TABLE table_structure.rmt (n int, v UInt64) ENGINE=ReplicatedReplacingMergeTree(v) ORDER BY n",
        settings=settings,
    )

    competing_node.query("SYSTEM SYNC DATABASE REPLICA table_structure")
    competing_node.query("DETACH DATABASE table_structure SYNC")

    main_node.query(
        "ALTER TABLE table_structure.rmt ADD COLUMN m int", settings=settings
    )
    main_node.query(
        "ALTER TABLE table_structure.rmt COMMENT COLUMN v 'version'", settings=settings
    )
    main_node.query("INSERT INTO table_structure.rmt VALUES (1, 2, 3)")

    metadata_path = competing_node.query(
        "SELECT metadata_path FROM system.tables WHERE database='table_structure' AND name='mem'"
    ).strip()
    db_disk_name = get_database_disk_name(competing_node)
    competing_node.exec_in_container(
        [
            "/usr/bin/clickhouse",
            "disks",
            "-C",
            "/etc/clickhouse-server/config.xml",
            "--disk",
            f"{db_disk_name}",
            "--save-logs",
            "--query",
            f"remove {metadata_path}",
        ],
        user="root",
    )
    competing_node.restart_clickhouse(kill=True)

    dummy_node.query("ATTACH DATABASE table_structure")
    dummy_node.query("SYSTEM SYNC DATABASE REPLICA table_structure")
    dummy_node.query("SYSTEM SYNC REPLICA table_structure.rmt")
    assert "1\t2\t3\n" == dummy_node.query("SELECT * FROM table_structure.rmt")

    competing_node.query("SYSTEM SYNC DATABASE REPLICA table_structure")
    competing_node.query("SYSTEM SYNC REPLICA table_structure.rmt")
    assert "mem" in competing_node.query("SHOW TABLES FROM table_structure")
    assert "1\t2\t3\n" == competing_node.query("SELECT * FROM table_structure.rmt")

    main_node.query("ALTER TABLE table_structure.rmt ADD COLUMN k int")
    main_node.query("INSERT INTO table_structure.rmt VALUES (1, 2, 3, 4)")
    dummy_node.query("SYSTEM SYNC DATABASE REPLICA table_structure")
    dummy_node.query("SYSTEM SYNC REPLICA table_structure.rmt")
    assert "1\t2\t3\t0\n1\t2\t3\t4\n" == dummy_node.query(
        "SELECT * FROM table_structure.rmt ORDER BY k"
    )


def test_modify_comment(started_cluster):
    main_node.query(
        "CREATE DATABASE modify_comment_db ENGINE = Replicated('/test/modify_comment', 'shard1', 'replica' || '1');"
    )

    dummy_node.query(
        "CREATE DATABASE modify_comment_db ENGINE = Replicated('/test/modify_comment', 'shard1', 'replica' || '2');"
    )

    main_node.query(
        "CREATE TABLE modify_comment_db.modify_comment_table (d Date, k UInt64, i32 Int32) ENGINE=ReplicatedMergeTree ORDER BY k PARTITION BY toYYYYMM(d);"
    )

    def restart_verify_not_readonly():
        main_node.restart_clickhouse()
        assert (
            main_node.query(
                "SELECT is_readonly FROM system.replicas WHERE table = 'modify_comment_table'"
            )
            == "0\n"
        )
        dummy_node.restart_clickhouse()
        assert (
            dummy_node.query(
                "SELECT is_readonly FROM system.replicas WHERE table = 'modify_comment_table'"
            )
            == "0\n"
        )

    main_node.query(
        "ALTER TABLE modify_comment_db.modify_comment_table COMMENT COLUMN d 'Some comment'"
    )

    restart_verify_not_readonly()

    main_node.query(
        "ALTER TABLE modify_comment_db.modify_comment_table MODIFY COMMENT 'Some error comment'"
    )

    restart_verify_not_readonly()

    main_node.query("DROP DATABASE modify_comment_db SYNC")
    dummy_node.query("DROP DATABASE modify_comment_db SYNC")


def test_table_metadata_corruption(started_cluster):
    main_node.query("DROP DATABASE IF EXISTS table_metadata_corruption SYNC")
    dummy_node.query("DROP DATABASE IF EXISTS table_metadata_corruption SYNC")

    main_node.query(
        "CREATE DATABASE table_metadata_corruption ENGINE = Replicated('/clickhouse/databases/table_metadata_corruption', 'shard1', 'replica1');"
    )
    dummy_node.query(
        "CREATE DATABASE table_metadata_corruption ENGINE = Replicated('/clickhouse/databases/table_metadata_corruption', 'shard1', 'replica2');"
    )

    create_some_tables("table_metadata_corruption")

    main_node.query("SYSTEM SYNC DATABASE REPLICA table_metadata_corruption")
    dummy_node.query("SYSTEM SYNC DATABASE REPLICA table_metadata_corruption")

    metadata_path = dummy_node.query(
        "SELECT metadata_path FROM system.tables WHERE database='table_metadata_corruption' AND name='rmt1'"
    ).strip()
    # Server should handle this by throwing an exception during table loading, which should lead to server shutdown

    print(f"Corrupting metadata {metadata_path}")
    dummy_node.stop_clickhouse(kill=True)
    replace_text_in_metadata(
        dummy_node, metadata_path, "ReplicatedMergeTree", "CorruptedMergeTree"
    )
    query = (
        "SELECT name, uuid, create_table_query FROM system.tables WHERE database='table_metadata_corruption' AND name NOT LIKE '.inner_id.%' "
        "ORDER BY name SETTINGS show_table_uuid_in_table_create_query_if_not_nil=1"
    )
    expected = main_node.query(query)

    # We expect clickhouse server to shutdown without LOGICAL_ERRORs or deadlocks.
    # Use try/finally to ensure dummy_node is always recovered for subsequent tests.
    start_failed_as_expected = False
    try:
        dummy_node.start_clickhouse(expected_to_fail=True)
        start_failed_as_expected = True

        assert not dummy_node.contains_in_log("LOGICAL_ERROR")
    finally:
        # Always fix the corrupted metadata and ensure dummy_node is running,
        # regardless of whether the assertion above passed or failed.
        if not start_failed_as_expected:
            # Server did not shut down as expected, kill it so we can fix metadata
            dummy_node.stop_clickhouse(kill=True)

        print("Fix corrupted metadata")
        replace_text_in_metadata(
            dummy_node, metadata_path, "CorruptedMergeTree", "ReplicatedMergeTree"
        )

        dummy_node.start_clickhouse()

    assert_eq_with_retry(dummy_node, query, expected)

    main_node.query("DROP DATABASE IF EXISTS table_metadata_corruption SYNC")
    dummy_node.query("DROP DATABASE IF EXISTS table_metadata_corruption SYNC")


def test_auto_recovery(started_cluster):
    dummy_node.query("DROP DATABASE IF EXISTS auto_recovery SYNC")
    bad_settings_node.query(
        "DROP DATABASE IF EXISTS auto_recovery",
        settings={
            "implicit_transaction": 0,
        },
    )

    dummy_node.query(
        "CREATE DATABASE auto_recovery ENGINE = Replicated('/clickhouse/databases/auto_recovery', 'shard1', 'replica1');"
    )
    bad_settings_node.query(
        "CREATE DATABASE auto_recovery ENGINE = Replicated('/clickhouse/databases/auto_recovery', 'shard1', 'replica2') SETTINGS max_retries_before_automatic_recovery=3;"
    )

    dummy_node.query(
        "CREATE TABLE auto_recovery.t1 (n int) ENGINE=ReplicatedMergeTree ORDER BY n"
    )
    dummy_node.query("INSERT INTO auto_recovery.t1 SELECT 42")
    # dummy_node has <throw_on_unsupported_query_inside_transaction>0</throw_on_unsupported_query_inside_transaction> (default is 1),
    # so it will consider that the setting is changed, and will write it to the DDL entry
    # bad_settings_node has implicit_transaction=1, so it will fail and recover from snapshot
    dummy_node.query(
        "CREATE TABLE auto_recovery.t2 (n int) ENGINE=ReplicatedMergeTree ORDER BY tuple()",
        settings={
            "throw_on_unsupported_query_inside_transaction": 1,
            "distributed_ddl_task_timeout": 0,
        },
    )
    dummy_node.query("INSERT INTO auto_recovery.t2 SELECT 137")
    dummy_node.query(
        "EXCHANGE TABLES auto_recovery.t1 AND auto_recovery.t2",
        settings={"distributed_ddl_task_timeout": 0},
    )

    bad_settings_node.query(
        "SYSTEM SYNC DATABASE REPLICA auto_recovery", settings={"receive_timeout": 60}
    )
    assert bad_settings_node.contains_in_log(
        "Unexpected error (3 times in a row), will try to restart main thread"
    )
    assert bad_settings_node.contains_in_log("Cannot begin an implicit transaction")
    bad_settings_node.query("SYSTEM SYNC REPLICA auto_recovery.t1")
    bad_settings_node.query("SYSTEM SYNC REPLICA auto_recovery.t2")

    assert "42\n" == dummy_node.query("SELECT * FROM auto_recovery.t2")
    assert "137\n" == dummy_node.query("SELECT * FROM auto_recovery.t1")

    assert "42\n" == bad_settings_node.query("SELECT * FROM auto_recovery.t2")
    assert "137\n" == bad_settings_node.query("SELECT * FROM auto_recovery.t1")


def test_all_groups_cluster(started_cluster):
    dummy_node.query("DROP DATABASE IF EXISTS db_cluster SYNC")
    bad_settings_node.query("DROP DATABASE IF EXISTS db_cluster SYNC")
    dummy_node.query(
        "CREATE DATABASE db_cluster ENGINE = Replicated('/clickhouse/databases/all_groups_cluster', 'shard1', 'replica1');"
    )
    bad_settings_node.query(
        "CREATE DATABASE db_cluster ENGINE = Replicated('/clickhouse/databases/all_groups_cluster', 'shard1', 'replica2');"
    )

    assert "dummy_node\n" == dummy_node.query(
        "select host_name from system.clusters where name='db_cluster' order by host_name"
    )
    assert "bad_settings_node\n" == bad_settings_node.query(
        "select host_name from system.clusters where name='db_cluster' order by host_name"
    )
    assert "bad_settings_node\ndummy_node\n" == bad_settings_node.query(
        "select host_name from system.clusters where name='all_groups.db_cluster' order by host_name"
    )


def test_detach_attach_table(started_cluster):
    main_node.query("DROP DATABASE IF EXISTS detach_attach_db SYNC")
    main_node.query(
        "CREATE DATABASE detach_attach_db ENGINE = Replicated('/clickhouse/databases/detach_attach_db');"
    )
    main_node.query(
        "CREATE TABLE detach_attach_db.detach_attach_table (k UInt64) ENGINE=ReplicatedMergeTree ORDER BY k;"
    )
    main_node.query("INSERT INTO detach_attach_db.detach_attach_table VALUES (1);")
    main_node.query("DETACH TABLE detach_attach_db.detach_attach_table PERMANENTLY SYNC;")
    main_node.query("ATTACH TABLE detach_attach_db.detach_attach_table;")
    assert (
        main_node.query("SELECT * FROM detach_attach_db.detach_attach_table;") == "1\n"
    )


def test_alter_rename(started_cluster):
    settings = {
        "distributed_ddl_output_mode": "none",
        "alter_sync": 0,
    }
    res = main_node.query(
        """
        DROP DATABASE IF EXISTS bug SYNC;
        CREATE DATABASE bug ENGINE = Replicated('/clickhouse/databases/bug');
        CREATE TABLE bug.table (`date` DateTime, `id` String) ENGINE = ReplicatedReplacingMergeTree(date) ORDER BY id SETTINGS deduplicate_merge_projection_mode = 'drop';
        ALTER TABLE bug.table ADD PROJECTION max_date (SELECT max(date));
        RENAME TABLE bug.table TO bug.table2;
        SELECT value from system.zookeeper WHERE path = '/clickhouse/databases/bug/metadata';
        """,
        settings=settings,
    )
    assert "PROJECTION" in res


@pytest.mark.parametrize("engine", ["ReplicatedMergeTree"])
def test_create_alter_sleeping(started_cluster, engine):
    competing_node.query("DROP DATABASE IF EXISTS create_alter_sleeping")
    dummy_node.query("DROP DATABASE IF EXISTS create_alter_sleeping")

    competing_node.query(
        "CREATE DATABASE create_alter_sleeping ENGINE = Replicated('/clickhouse/databases/create_alter_sleeping', 'shard1', 'replica1');"
    )
    dummy_node.query(
        "CREATE DATABASE create_alter_sleeping ENGINE = Replicated('/clickhouse/databases/create_alter_sleeping', 'shard1', 'replica2');"
    )

    dummy_node.stop_clickhouse()
    competing_node.query(
        f"""
        CREATE TABLE create_alter_sleeping.t (n int) ENGINE={engine} ORDER BY n;
        ALTER TABLE create_alter_sleeping.t ADD INDEX n_idx n TYPE minmax GRANULARITY 10;
        """,
        settings={"distributed_ddl_task_timeout": 0},
    )

    dummy_node.start_clickhouse()
    assert "n_idx" in dummy_node.query(
        """
        SYSTEM SYNC DATABASE REPLICA create_alter_sleeping;
        -- In case DDL task has been executed on another replica we need to sync the table
        SYSTEM SYNC REPLICA create_alter_sleeping.t;
        SHOW CREATE TABLE create_alter_sleeping.t;
        """,
        timeout=10,
    )


def test_lag_after_recovery(started_cluster):
    main_node.query("drop database if exists lag_after_recovery")
    dummy_node.query("drop database if exists lag_after_recovery")

    main_node.query(
        "create database lag_after_recovery engine=Replicated('/clickhouse/databases/lag_after_recovery', 'shard1', 'replica1')"
    )
    main_node.query(
        "create table lag_after_recovery.t (n int) engine=ReplicatedMergeTree order by n"
    )

    # Delay recovery so t1..t9 below are enqueued while replica2 is still
    # recovering -> it ends up unsynced-after-recovery (REPLICA_UNSYNCED_MARKER).
    dummy_node.query("system enable failpoint database_replicated_delay_recovery")
    # Freeze replica2's worker before the check that clears the marker, so the
    # marker stays set for the whole window deterministically (the old random
    # delay failpoint raced it and cleared the marker before t10 ~1 run in N).
    # Same pauseable idiom as test_sync_database_replica_strict.
    dummy_node.query(
        "system enable failpoint database_replicated_stop_entry_execution"
    )
    try:
        dummy_node.query(
            "create database lag_after_recovery engine=Replicated('/clickhouse/databases/lag_after_recovery', 'shard1', 'replica2') settings max_replication_lag_to_enqueue=1"
        )

        settings = {"distributed_ddl_task_timeout": 0}
        for i in range(1, 10):
            main_node.query(
                f"create table lag_after_recovery.t{i} (n int) engine=Memory",
                settings=settings,
            )

        assert_eq_with_retry(
            dummy_node,
            "select is_active from system.clusters where name='lag_after_recovery' and database_replica_name='replica2'",
            "1\n",
        )

        settings = {
            "distributed_ddl_task_timeout": 1,
            "distributed_ddl_output_mode": "none_only_active",
        }
        # unsynced replica2 is treated as offline, so the coordinator does not
        # wait for it and the create returns quickly instead of timing out.
        main_node.query(
            "create table lag_after_recovery.t10 (n int) engine=Memory",
            settings=settings,
        )
        # replication_lag is still nonzero (replica2 is frozen and behind).
        assert (
            dummy_node.query(
                "select replication_lag=0 from system.clusters where name='lag_after_recovery' and database_replica_name='replica2'"
            )
            == "0\n"
        )
    finally:
        dummy_node.query(
            "system disable failpoint database_replicated_stop_entry_execution"
        )
        dummy_node.query(
            "system disable failpoint database_replicated_delay_recovery"
        )

    # With the worker unfrozen, replica2 catches up and clears the unsynced marker.
    dummy_node.query("system sync database replica lag_after_recovery strict")
    assert (
        dummy_node.query(
            "select unsynced_after_recovery from system.clusters where name='lag_after_recovery' and database_replica_name='replica2'"
        )
        == "0\n"
    )


def test_sync_database_replica_strict(started_cluster):
    # Differential test for SYSTEM SYNC DATABASE REPLICA ... STRICT.
    #
    # It pins down two things that a plain (DEFAULT) sync cannot:
    #
    #   1. STRICT actually takes effect (the interpreter forwards
    #      query.sync_replica_mode). We freeze replica2's DDL worker mid-queue
    #      with the pauseable failpoint and keep the lag *below*
    #      max_replication_lag_to_enqueue. DEFAULT sync needs the exact snapshot
    #      processed -> it times out (TIMEOUT_EXCEEDED). STRICT sync only needs
    #      our_log_ptr + max_replication_lag_to_enqueue >= max_log_ptr -> it
    #      succeeds. The opposite outcomes under identical conditions can only
    #      happen if STRICT is honored; if STRICT were ignored it would time out
    #      exactly like DEFAULT.
    #
    #   2. The Keeper-component guard in
    #      DatabaseReplicated::waitForReplicaToProcessAllEntries. The STRICT path
    #      reads .../max_log_ptr directly via getZooKeeper()->get on the query
    #      thread (the DEFAULT path goes through the DDL worker, which sets its
    #      own component). Integration nodes run with
    #      enforce_keeper_component_tracking=true, so without the guard that read
    #      throws LOGICAL_ERROR "Current component is empty" (release) or aborts
    #      the server (debug). Here STRICT instead succeeds, which only holds
    #      with the guard in place.
    main_node.query("drop database if exists strict_sync sync")
    dummy_node.query("drop database if exists strict_sync sync")

    main_node.query(
        "create database strict_sync engine=Replicated('/clickhouse/databases/strict_sync', 'shard1', 'replica1')"
    )
    # Generous threshold so a small lag stays well within it (became_synced).
    dummy_node.query(
        "create database strict_sync engine=Replicated('/clickhouse/databases/strict_sync', 'shard1', 'replica2') settings max_replication_lag_to_enqueue=100"
    )

    # Make sure replica2 is fully caught up before we freeze it.
    assert_eq_with_retry(
        dummy_node,
        "select replication_lag from system.clusters where name='strict_sync' and database_replica_name='replica2'",
        "0\n",
    )

    # Freeze replica2's worker on the next entry it tries to execute, so it
    # stays a few entries behind max_log_ptr (but within the threshold).
    dummy_node.query(
        "system enable failpoint database_replicated_stop_entry_execution"
    )
    try:
        settings = {"distributed_ddl_task_timeout": 0}
        for i in range(3):
            main_node.query(
                f"create table strict_sync.t{i} (n int) engine=Memory",
                settings=settings,
            )

        # `receive_timeout` (set server-side via HTTP `params`) is the sync's wait
        # budget. STRICT checks became_synced before waiting on the worker, so it
        # returns almost immediately here (lag 3 <= threshold 100); DEFAULT needs
        # the frozen snapshot fully processed, so it waits out the whole budget and
        # times out. We drive both over HTTP so the python read timeout (`timeout=`)
        # is independent of the server-side `receive_timeout`: that lets us assert
        # the DEFAULT *server-side* TIMEOUT_EXCEEDED with a generous read window
        # instead of coupling it to the native client's socket timeout, which fires
        # at the same `receive_timeout` and would make the timeout's origin a flaky
        # client/server race.
        sync_params = {"receive_timeout": 3}

        # DEFAULT: needs the frozen snapshot fully processed -> times out.
        default_error = dummy_node.http_query_and_get_error(
            "system sync database replica strict_sync",
            method="POST",
            params=sync_params,
            timeout=60,
        )
        assert "TIMEOUT_EXCEEDED" in default_error, default_error

        # STRICT: lag is within max_replication_lag_to_enqueue, so the guarded
        # getZooKeeper()->get(max_log_ptr) runs and became_synced is true ->
        # the query succeeds (it would time out like DEFAULT if STRICT were
        # ignored, and would raise "Current component is empty" / crash without
        # the guard).
        dummy_node.http_query(
            "system sync database replica strict_sync strict",
            method="POST",
            params=sync_params,
            timeout=60,
        )
    finally:
        dummy_node.query(
            "system disable failpoint database_replicated_stop_entry_execution"
        )

    assert dummy_node.query("select 1") == "1\n"

    main_node.query("drop database if exists strict_sync sync")
    dummy_node.query("drop database if exists strict_sync sync")


def replica2_lag_query(db):
    return f"select replication_lag from system.clusters where name='{db}' and database_replica_name='replica2'"


def create_database_and_stop_replica2(db):
    # Returns with replica2's DDL worker paused on `t1`, the last committed entry: its
    # current task is `t1`, its log pointer is still at `t0`.
    for node in [main_node, dummy_node]:
        node.query(f"drop database if exists {db} sync")
    main_node.query(
        f"create database {db} engine=Replicated('/clickhouse/databases/{db}', 'shard1', 'replica1')"
    )
    dummy_node.query(
        f"create database {db} engine=Replicated('/clickhouse/databases/{db}', 'shard1', 'replica2')"
    )

    # The log is processed in order, so once `t0` is applied the empty entries written
    # at database creation are processed too, and `t1` is the next entry replica2 runs.
    settings = {"distributed_ddl_task_timeout": 0}
    main_node.query(f"create table {db}.t0 (n int) engine=Memory", settings=settings)
    assert_eq_with_retry(dummy_node, replica2_lag_query(db), "0\n")

    dummy_node.query("system enable failpoint database_replicated_stop_entry_execution")
    main_node.query(f"create table {db}.t1 (n int) engine=Memory", settings=settings)
    t1_entry = "query-{:010d}".format(
        int(
            main_node.query(
                f"select max_log_ptr from system.database_replicas where database='{db}'"
            )
        )
    )
    dummy_node.query(
        "system wait failpoint database_replicated_stop_entry_execution pause"
    )

    # With assertions enabled, `DDLWorker::scheduleTasks` first checks the queue in a dry
    # run, which pauses on `t1` before it becomes the current task.
    checking_t1 = f"DDLWorker({db}): Checking task {t1_entry}"
    if not dummy_node.contains_in_log(checking_t1):
        dummy_node.query(
            "system notify failpoint database_replicated_stop_entry_execution"
        )
        dummy_node.query(
            "system wait failpoint database_replicated_stop_entry_execution pause"
        )
    assert dummy_node.contains_in_log(checking_t1)


def start_sync_database_replica(node, db, receive_timeout):
    # Over HTTP, so the server-side `receive_timeout` (the sync's wait budget) is
    # independent of the client read timeout.
    result = []

    def run():
        try:
            node.http_query(
                f"system sync database replica {db}",
                method="POST",
                params={"receive_timeout": receive_timeout},
                timeout=receive_timeout + 60,
            )
            result.append("OK")
        except Exception as e:
            result.append(str(e))

    thread = threading.Thread(target=run)
    thread.start()
    return thread, result


def test_sync_database_replica_keeper_session_loss(started_cluster):
    # A Keeper session loss triggers every watch of the session, including the one the
    # sync waits on. The sync must not report success while replica2 is still behind.
    db = "sync_keeper_session_loss_" + generate_random_string()
    t1_count_query = (
        f"select count() from system.tables where database='{db}' and name='t1'"
    )
    try:
        create_database_and_stop_replica2(db)

        thread, result = start_sync_database_replica(dummy_node, db, 120)
        # Nothing else watches the replica's log pointer.
        assert_eq_with_retry(
            dummy_node,
            f"select count() from system.zookeeper_watches where path like '%/{db}/replicas/shard1|replica2/log_ptr'",
            "1\n",
        )

        with PartitionManager() as pm:
            pm.drop_instance_zk_connections(
                dummy_node, action="REJECT --reject-with tcp-reset"
            )
            thread.join(150)

        assert not thread.is_alive()
        assert len(result) == 1 and "TIMEOUT_EXCEEDED" in result[0], result
        assert dummy_node.query(t1_count_query) == "0\n"
    finally:
        dummy_node.query(
            "system disable failpoint database_replicated_stop_entry_execution"
        )

    dummy_node.query_with_retry(f"system sync database replica {db}")
    assert dummy_node.query(t1_count_query) == "1\n"

    for node in [main_node, dummy_node]:
        node.query(f"drop database if exists {db} sync")


def test_drop_database_while_worker_drops_table_sync(started_cluster):
    # `DROP DATABASE` checks every table before it stops the replication worker. It must release them before
    # `stopReplication`: the worker may be executing a `DROP TABLE ... SYNC` from another replica, which waits until
    # nothing else holds the table, while `stopReplication` waits for the worker.
    db = "drop_db_while_drop_table_sync"
    failpoint = "database_replicated_stop_entry_execution"
    main_node.query(f"DROP DATABASE IF EXISTS {db} SYNC")
    dummy_node.query(f"DROP DATABASE IF EXISTS {db} SYNC")
    main_node.query(
        f"CREATE DATABASE {db} ENGINE = Replicated('/clickhouse/databases/{db}', 'shard1', 'replica1')"
    )
    dummy_node.query(
        f"CREATE DATABASE {db} ENGINE = Replicated('/clickhouse/databases/{db}', 'shard1', 'replica2')"
    )
    main_node.query(f"CREATE TABLE {db}.t (x UInt64) ENGINE = MergeTree ORDER BY x")
    dummy_node.query(f"SYSTEM SYNC DATABASE REPLICA {db}")

    def logged_checking_task(entry):
        for _ in range(10):
            if dummy_node.contains_in_log(f"DDLWorker({db}): Checking task {entry}"):
                return True
            time.sleep(0.5)
        return False

    dummy_node.query(f"SYSTEM ENABLE FAILPOINT {failpoint}")
    try:
        main_node.query(
            f"DROP TABLE {db}.t SYNC", settings={"distributed_ddl_task_timeout": 0}
        )
        entry = main_node.query(
            f"SELECT max(name) FROM system.zookeeper WHERE path = '/clickhouse/databases/{db}/log'"
        ).strip()
        # Builds with `chassert` first pause in its dry run in `DDLWorker::scheduleTasks`, which does not execute
        # the entry. Only the pass that executes it logs "Checking task".
        for _ in range(3):
            dummy_node.query(f"SYSTEM WAIT FAILPOINT {failpoint} PAUSE", timeout=60)
            if logged_checking_task(entry):
                break
            dummy_node.query(f"SYSTEM NOTIFY FAILPOINT {failpoint}")
        else:
            pytest.fail(
                f"The worker of replica2 did not pause before executing {entry}"
            )

        query_id = f"{db}_{generate_random_string()}"
        drop = dummy_node.get_query_request(
            f"DROP DATABASE {db} SYNC", query_id=query_id, timeout=120
        )
        assert_eq_with_retry(
            dummy_node,
            f"SELECT count() FROM system.processes WHERE query_id = '{query_id}'",
            "1\n",
        )
        # Let it reach `stopReplication`.
        time.sleep(3)
    finally:
        dummy_node.query(f"SYSTEM DISABLE FAILPOINT {failpoint}")

    # Times out if `DROP DATABASE` still holds the table.
    drop.get_answer()
    assert (
        dummy_node.query(f"SELECT count() FROM system.databases WHERE name = '{db}'")
        == "0\n"
    )
    main_node.query(f"DROP DATABASE IF EXISTS {db} SYNC")


def test_system_database_replicas_with_ro(started_cluster):
    prefix = generate_random_string()
    database_1 = f"{prefix}_test_system_database_replicas_1"

    main_node.query(
        f"CREATE DATABASE {database_1} ENGINE = Replicated('/test/{database_1}', 'shard1', 'replica1');"
    )

    zk = cluster.get_kazoo_client("zoo1")
    zk_rmr_with_retries(zk, f"/test/{database_1}")

    main_node.query(f"DETACH DATABASE {database_1}")
    main_node.query(f"ATTACH DATABASE {database_1}", ignore_error=True)

    # When attaching database, if the db keeper path is remove, it does not recreate DB nodes on Keeper
    # So max_log_ptr is zero because it is never updated.
    expected = TSV(
        [
            [database_1, 1, 0],
        ]
    )
    assert (
        main_node.query(
            f"SELECT database, is_readonly, max_log_ptr FROM system.database_replicas WHERE database LIKE '{prefix}_%'") == expected
    )

    zookeeper_exception = main_node.query(
        f"SELECT zookeeper_exception FROM system.database_replicas WHERE database = '{database_1}'"
    )
    assert zookeeper_exception.strip()

    database_2 = f"{prefix}_test_system_database_replicas_2"
    main_node.query(
        f"CREATE DATABASE {database_2} ENGINE = Replicated('/test/{database_2}', 'shard1', 'replica1');"
    )

    expected = TSV(
        [
            [database_1, 1, 0],
            [database_2, 0, 1],
        ]
    )
    assert (
        main_node.query(
            f"SELECT database, is_readonly, max_log_ptr FROM system.database_replicas WHERE database LIKE '{prefix}_%' ORDER BY database"
        ) == expected
    )


def test_block_system_database_replicas(started_cluster):
    prefix = generate_random_string()
    for i in range(1, 7):
        main_node.query(
            f"CREATE DATABASE {prefix}_db_{i} ENGINE = Replicated('/test/{prefix}_db_{i}', 'shard1', 'replica1');"
        )

    expected = TSV([
        [f"{prefix}_db_1", 0, 1],
        [f"{prefix}_db_2", 0, 1],
        [f"{prefix}_db_3", 0, 1],
        [f"{prefix}_db_4", 0, 1],
        [f"{prefix}_db_5", 0, 1],
        [f"{prefix}_db_6", 0, 1],
    ])

    for i in [2,4,7]:
        assert (
            main_node.query(
                f"SET max_block_size={i}; SELECT database, is_readonly, max_log_ptr FROM system.database_replicas WHERE database LIKE '{prefix}_%' ORDER BY database"
            ) == expected
        )

    assert (
        main_node.query(
            f"SET max_block_size=2; SELECT database, is_readonly, max_log_ptr FROM system.database_replicas WHERE database LIKE '{prefix}_%' AND is_readonly=0 ORDER BY database"
        ) == expected
    )

    assert (
        main_node.query(
            f"SET max_block_size=2; SELECT database, is_readonly, max_log_ptr FROM system.database_replicas WHERE database LIKE '{prefix}_%' AND is_readonly=1 ORDER BY database"
        ) == ""
    )

    expected = TSV([[f"{prefix}_db_1", 0, 1]])
    assert (
        main_node.query(
            f"SET max_block_size=2; SELECT database, is_readonly, max_log_ptr FROM system.database_replicas WHERE database LIKE '{prefix}_%' ORDER BY database LIMIT 1"
        ) == expected
    )

    expected = TSV([
        [f"{prefix}_db_1", 0, 1],
        [f"{prefix}_db_2", 0, 1],
    ])
    assert (
        main_node.query(
            f"SET max_block_size=2; SELECT database, is_readonly, max_log_ptr FROM system.database_replicas WHERE database LIKE '{prefix}_%' ORDER BY database LIMIT 2"
        ) == expected
    )

    zk = cluster.get_kazoo_client("zoo1")
    zk_rmr_with_retries(zk, f"/test/{prefix}_db_1")
    zk_rmr_with_retries(zk, f"/test/{prefix}_db_2")
    zk_rmr_with_retries(zk, f"/test/{prefix}_db_3")

    for i in range(1, 7):
        main_node.query(
            f"DETACH DATABASE {prefix}_db_{i}"
        )
        main_node.query(
            f"ATTACH DATABASE {prefix}_db_{i}"
        )

    # When attaching database, if the db keeper path is remove, it does not recreate DB nodes on Keeper
    # So max_log_ptr is zero because it is never updated.
    expected = TSV(
        [
            [f"{prefix}_db_1", 1, 0],
            [f"{prefix}_db_2", 1, 0],
            [f"{prefix}_db_3", 1, 0],
            [f"{prefix}_db_4", 0, 1],
            [f"{prefix}_db_5", 0, 1],
            [f"{prefix}_db_6", 0, 1],
        ]
    )

    assert (
        main_node.query(
            f"SET max_block_size=2; SELECT database, is_readonly, max_log_ptr FROM system.database_replicas WHERE database LIKE '{prefix}_%' ORDER BY database"
        ) == expected
    )

    assert (
        main_node.query(
            f"SET max_block_size=2; SELECT is_readonly FROM system.database_replicas WHERE database='{prefix}_db_1'"
        ) == "1\n"
    )

    assert (
        main_node.query(
            f"SELECT is_readonly FROM system.database_replicas WHERE database='{prefix}_db_11'"
        ) == ""
    )


def test_correct_skip_indexes(started_cluster):
    competing_node.query("DROP DATABASE IF EXISTS correct_skip_indexes")
    dummy_node.query("DROP DATABASE IF EXISTS correct_skip_indexes")

    competing_node.query(
        "CREATE DATABASE correct_skip_indexes ENGINE = Replicated('/clickhouse/databases/correct_skip_indexes', 'shard1', 'replica1');"
        "CREATE TABLE correct_skip_indexes.test (`id` UInt64, `a` String, `b` String ALIAS a, INDEX bf_a assumeNotNull(b) TYPE bloom_filter(0.01) GRANULARITY 1) ENGINE = ReplicatedMergeTree ORDER BY (id);"
    )
    dummy_node.query(
        "CREATE DATABASE correct_skip_indexes ENGINE = Replicated('/clickhouse/databases/correct_skip_indexes', 'shard1', 'replica2');"
        "SYSTEM SYNC DATABASE REPLICA correct_skip_indexes;"
    )


def test_implicit_index(started_cluster):
    competing_node.query("DROP DATABASE IF EXISTS implicit_index")
    dummy_node.query("DROP DATABASE IF EXISTS implicit_index")

    competing_node.query(
        "CREATE DATABASE implicit_index ENGINE = Replicated('/clickhouse/databases/implicit_index', 'shard1', 'replica1');"
        "CREATE TABLE implicit_index.t0 (c0 Int) ENGINE = ReplicatedMergeTree() ORDER BY tuple() SETTINGS add_minmax_index_for_numeric_columns = 1;"
        "ALTER TABLE implicit_index.t0 MODIFY SETTING replicated_can_become_leader = 0;"
    )
    dummy_node.query(
        "CREATE DATABASE implicit_index ENGINE = Replicated('/clickhouse/databases/implicit_index', 'shard1', 'replica2');"
        "SYSTEM SYNC DATABASE REPLICA implicit_index;"
    )


def test_timeseries(started_cluster):
    for node in [competing_node, main_node, dummy_node]:
        node.query("DROP DATABASE IF EXISTS ts_db SYNC")

    competing_node.query(
        "CREATE DATABASE ts_db ENGINE = Replicated('/clickhouse/databases/ts_db', '1', '3');"  # any fixed values, macros not defined here
    )

    main_node.query(
        """
        CREATE DATABASE ts_db ENGINE = Replicated('/clickhouse/databases/ts_db', '{shard}', '{replica}');
        CREATE TABLE ts_db.table ENGINE = TimeSeries
        SAMPLES ENGINE = ReplicatedAggregatingMergeTree ORDER BY (id, bucket)
        RECENT SAMPLES ENGINE = ReplicatedAggregatingMergeTree ORDER BY (id, bucket)
        TAGS ENGINE = ReplicatedReplacingMergeTree PRIMARY KEY (bucket, metric_name) ORDER BY (bucket, metric_name, id)
        METRICS ENGINE = ReplicatedReplacingMergeTree ORDER BY metric_family;
        """,
        settings={"allow_experimental_time_series_table": 1}
    )

    dummy_node.query(
        "CREATE DATABASE ts_db ENGINE = Replicated('/clickhouse/databases/ts_db', '{shard}', '{replica}');"
    )

    # The outer table + 4 inner tables (samples, recent samples, tags and metrics).
    for node in [competing_node, main_node, dummy_node]:
        assert node.query(
            """
            SYSTEM SYNC DATABASE REPLICA ts_db;
            SELECT count() FROM system.tables WHERE database='ts_db';
            """, timeout=10
        ) == "5\n", f"Node {node.name} failed"


def test_mv_false_cyclic_dependency(started_cluster):
    # Use a specific test database name, NOT 'default'
    db_name = "test_cyclic_db"

    main_node.query(f"DROP DATABASE IF EXISTS {db_name} SYNC")
    dummy_node.query(f"DROP DATABASE IF EXISTS {db_name} SYNC")

    main_node.query(
        f"""
        CREATE DATABASE {db_name} ENGINE = Replicated('/clickhouse/databases/{db_name}', '{{shard}}', '{{replica}}');
        CREATE TABLE {db_name}.table_1 (id Int32) ENGINE = MergeTree ORDER BY id;
        CREATE MATERIALIZED VIEW {db_name}.table_2 (id Int32) ENGINE = MergeTree ORDER BY id AS WITH table_3 AS (SELECT id AS id FROM {db_name}.table_1) SELECT * FROM table_3;
        CREATE MATERIALIZED VIEW {db_name}.table_3 (id Int32) ENGINE = MergeTree ORDER BY id AS SELECT id AS id FROM {db_name}.table_2;
        """
    )
    dummy_node.query(
        f"""
        DROP DATABASE IF EXISTS {db_name};
        CREATE DATABASE {db_name} ENGINE = Replicated('/clickhouse/databases/{db_name}', '{{shard}}', '{{replica}}');
        SYSTEM SYNC DATABASE REPLICA {db_name};
        DROP DATABASE {db_name} SYNC;
        CREATE DATABASE {db_name};
        """
    )
    main_node.query(
        f"""
        DROP DATABASE {db_name} SYNC;
        CREATE DATABASE {db_name};
        """
    )
    # Cleanup
    main_node.query(f"DROP DATABASE IF EXISTS {db_name} SYNC")


def test_ignore_cluster_name_setting(started_cluster):
    db_name = "test_cluster_name"

    for node in [main_node, dummy_node]:
        node.query(f"DROP DATABASE IF EXISTS {db_name} SYNC")

    for node in [main_node, dummy_node]:
        node.query(f"CREATE DATABASE {db_name} ENGINE = Replicated('/clickhouse/databases/{db_name}', '{{shard}}', '{{replica}}')")

    create_query = f"""
        CREATE TABLE {db_name}.replicated_table ON CLUSTER 'some_cluster' (d Date, k UInt64, i32 Int32)
        ENGINE=ReplicatedMergeTree('/clickhouse/{db_name}/{{table}}/{{shard}}', '{{replica}}') ORDER BY k PARTITION BY toYYYYMM(d);
        """

    assert (
        "Requested cluster 'some_cluster' not found"
        in main_node.query_and_get_error(create_query)
    )

    node.query(create_query, settings={"ignore_on_cluster_for_replicated_database": 1})

    # Cleanup
    for node in [main_node, dummy_node]:
        node.query(f"DROP DATABASE IF EXISTS {db_name} SYNC")


def test_attach_from(started_cluster):
    db_name_replicated = "test_attach_from_replicated"
    db_name_atomic = "test_attach_from_atomic"
    for node in [main_node, dummy_node]:
        node.query(f"DROP DATABASE IF EXISTS {db_name_replicated} SYNC")
        node.query(f"DROP DATABASE IF EXISTS {db_name_atomic} SYNC")

        node.query(
            f"CREATE DATABASE {db_name_replicated} ENGINE = Replicated('/clickhouse/databases/{db_name_replicated}', '{{shard}}', '{{replica}}')"
        )
        node.query(f"CREATE DATABASE {db_name_atomic} ENGINE = Atomic")
        node.query(
            f"CREATE TABLE {db_name_atomic}.src (a UInt32) ENGINE=MergeTree() ORDER BY a"
        )
        node.query(f"INSERT INTO {db_name_atomic}.src SELECT 1")

    main_node.query(
        f"CREATE TABLE {db_name_replicated}.dst (a UInt32) ENGINE=MergeTree() ORDER BY a"
    )
    main_node.query(
        f"ALTER TABLE {db_name_replicated}.dst ATTACH PARTITION tuple() FROM {db_name_atomic}.src"
    )

    dummy_node.query(f"SYSTEM SYNC DATABASE REPLICA {db_name_replicated}")

    assert main_node.query(f"SELECT count(*) FROM {db_name_replicated}.dst") == "1\n"
    assert dummy_node.query(f"SELECT count(*) FROM {db_name_replicated}.dst") == "0\n"

    for node in [main_node, dummy_node]:
        node.query(f"DROP DATABASE IF EXISTS {db_name_replicated} SYNC")
        node.query(f"DROP DATABASE IF EXISTS {db_name_atomic} SYNC")

def test_alias_with_dropped_target(started_cluster):
    db_name = "test_alias_dropped"

    main_node.query(f"DROP DATABASE IF EXISTS {db_name} SYNC")
    dummy_node.query(f"DROP DATABASE IF EXISTS {db_name} SYNC")

    main_node.query(
        f"""
        CREATE DATABASE {db_name} ENGINE = Replicated('/clickhouse/databases/{db_name}', '{{shard}}', '{{replica}}');
        CREATE TABLE {db_name}.base_table (id UInt32, value String) ENGINE = MergeTree ORDER BY id;
        CREATE TABLE {db_name}.alias_table ENGINE = Alias('{db_name}', 'base_table');
        DROP TABLE {db_name}.base_table;
        """
    )

    dummy_node.query(
        f"""
        DROP DATABASE IF EXISTS {db_name} SYNC;
        CREATE DATABASE {db_name} ENGINE = Replicated('/clickhouse/databases/{db_name}', '{{shard}}', '{{replica}}');
        SYSTEM SYNC DATABASE REPLICA {db_name};
        """
    )

    # Cleanup
    for node in [main_node, dummy_node]:
        node.query(f"DROP DATABASE IF EXISTS {db_name} SYNC")


def test_remote_engine_over_table_function_with_dropped_target(started_cluster):
    db_name = "test_remote_dropped_target"

    main_node.query(f"DROP DATABASE IF EXISTS {db_name} SYNC")
    dummy_node.query(f"DROP DATABASE IF EXISTS {db_name} SYNC")

    main_node.query(
        f"""
        CREATE DATABASE {db_name} ENGINE = Replicated('/clickhouse/databases/{db_name}', '{{shard}}', '{{replica}}');
        CREATE TABLE {db_name}.src (x UInt64) ENGINE = MergeTree ORDER BY x;
        CREATE TABLE {db_name}.remote_over_merge (x UInt64)
            ENGINE = Remote('127.0.0.1', merge('{db_name}', '^src$'));
        DROP TABLE {db_name}.src;
        """
    )

    errors_before = int(
        dummy_node.count_in_log(f"Error on initialization of {db_name}")
    )

    # A second replica holds no local metadata, so it instantiates every table of the ZooKeeper
    # snapshot, including the `Remote` one whose `merge('...', '^src$')` target now matches
    # nothing. The stored definition carries its own columns and must be accepted as it is.
    dummy_node.query(
        f"CREATE DATABASE {db_name} ENGINE = Replicated('/clickhouse/databases/{db_name}', '{{shard}}', '{{replica}}')"
    )

    assert_eq_with_retry(
        dummy_node,
        f"SELECT name FROM system.tables WHERE database = '{db_name}' ORDER BY name",
        "remote_over_merge\n",
        retry_count=60,
        sleep_time=1,
    )
    assert (
        dummy_node.query(
            f"SELECT name, type FROM system.columns "
            f"WHERE database = '{db_name}' AND table = 'remote_over_merge'"
        )
        == "x\tUInt64\n"
    )
    errors_after = int(dummy_node.count_in_log(f"Error on initialization of {db_name}"))
    assert errors_after == errors_before, (
        f"replica recovery logged {errors_after - errors_before} initialization error(s) "
        f"for {db_name}"
    )

    # DDL accepted and replicated from the recovered replica: its DDLWorker is running.
    dummy_node.query(
        f"CREATE TABLE {db_name}.after_recovery (y UInt64) ENGINE = MergeTree ORDER BY y"
    )
    main_node.query(f"SYSTEM SYNC DATABASE REPLICA {db_name}")
    assert main_node.query(f"EXISTS TABLE {db_name}.after_recovery") == "1\n"

    for node in [main_node, dummy_node]:
        node.query(f"DROP DATABASE IF EXISTS {db_name} SYNC")


def _drive_comment_alter_race(db, cycles=14, wide_columns=1500, extra_url_settings=""):
    """Reproduce the issue #110036 race: a comment-only ALTER (executed locally on
    every replica of a Replicated database) pins its metadata snapshot at
    access-check time (query-scoped metadata cache), while a concurrent table-level
    ALTER_METADATA applies ADD COLUMN. If the comment ALTER acquires the alter lock
    after executeMetadataAlter commits, it overwrites the in-memory metadata and the
    local .sql with the stale pre-ADD-COLUMN structure - silently dropping the new
    column while the persisted replica metadata_version stays equal to the ZooKeeper
    /metadata version.

    Returns the name of the lost column, or None if every synchronized cycle
    preserved it. Raises if a synchronized cycle's comment ALTER returned an error
    (the fix promises it succeeds under overlap), or if no cycle ever synchronized
    (SYNC_FOUND stayed 0), so a run where the race window never opened cannot
    silently false-pass.
    """
    main_node.query(f"DROP DATABASE IF EXISTS {db} SYNC")
    competing_node.query(f"DROP DATABASE IF EXISTS {db} SYNC")

    main_node.query(
        f"CREATE DATABASE {db} ENGINE = Replicated('/clickhouse/databases/{db}', 'shard1', 'replica1');"
    )
    competing_node.query(
        f"CREATE DATABASE {db} ENGINE = Replicated('/clickhouse/databases/{db}', 'shard1', 'replica2');"
    )

    # A wide table makes executeMetadataAlter slow (metadata parse/format cost),
    # widening the race window between the comment ALTER's access check and its
    # alter-lock acquisition.
    wide = ", ".join(f"c{j} String" for j in range(wide_columns))
    main_node.query(
        f"CREATE TABLE {db}.rmt (n int, v UInt64, {wide}) ENGINE=ReplicatedMergeTree ORDER BY n"
    )
    competing_node.query(f"SYSTEM SYNC DATABASE REPLICA {db}")

    synced_cycles = 0
    for i in range(cycles):
        # Hold back the table-level queue on competing so the ALTER_METADATA of the
        # next ADD COLUMN executes at a controlled moment.
        competing_node.query(f"SYSTEM STOP REPLICATION QUEUES {db}.rmt")
        main_node.query(f"ALTER TABLE {db}.rmt ADD COLUMN m{i} Int32")
        # Give the (still running) pull task a moment to copy the entry into the queue.
        for _ in range(30):
            if (
                competing_node.query(
                    f"SELECT count() FROM system.replication_queue "
                    f"WHERE database='{db}' AND table='rmt' AND type='ALTER_METADATA'"
                ).strip()
                != "0"
            ):
                break
            time.sleep(0.1)

        # Release the queue and, the instant the ALTER_METADATA starts applying
        # locally ("Applying changes locally", logged by setTableStructure right
        # after executeMetadataAlter takes the alter lock), fire the comment-only
        # ALTER over HTTP so its access-check metadata pin lands inside the window.
        # SYNC_FOUND=1 is the positive overlap signal; a cycle without it never
        # opened the race window and must not count as a pass.
        script = f"""
LOG=/var/log/clickhouse-server/clickhouse-server.log
PAT='{db}\\.rmt.*Applying changes locally'
BASE=$(grep -cE "$PAT" $LOG || true)
curl -sS 'http://127.0.0.1:8123/' --data-binary 'SYSTEM START REPLICATION QUEUES {db}.rmt' > /dev/null
FOUND=0
for k in $(seq 1 3000); do
  CUR=$(grep -cE "$PAT" $LOG || true)
  if [ "$CUR" -gt "$BASE" ]; then FOUND=1; break; fi
done
echo "SYNC_FOUND=$FOUND"
curl -sS --max-time 600 'http://127.0.0.1:8123/?{extra_url_settings}' \\
  --data-binary "ALTER TABLE {db}.rmt COMMENT COLUMN v 'c{i}'"
echo "ALTER_DONE"
"""
        race_out = competing_node.exec_in_container(["bash", "-c", script])
        logging.info("comment-alter race cycle %s output: %s", i, race_out)

        competing_node.query(f"SYSTEM START REPLICATION QUEUES {db}.rmt")
        competing_node.query(f"SYSTEM SYNC REPLICA {db}.rmt")

        # If the ADD COLUMN never started applying locally while the comment ALTER
        # ran, this cycle did not set up the race - retry rather than let a
        # non-overlapping run silently false-pass.
        if "SYNC_FOUND=1" not in race_out:
            logging.info("comment-alter race cycle %s did not synchronize; retrying", i)
            continue
        synced_cycles += 1

        present = competing_node.query(
            f"SELECT count() FROM system.columns "
            f"WHERE database='{db}' AND table='rmt' AND name='m{i}'"
        ).strip()
        if present != "1":
            # The replica lost the column: the stale comment commit won. Stop here -
            # any further metadata ALTER would repair the structure and hide the bug.
            return f"m{i}"

        # A synchronized cycle must complete without a user-visible error: the fix
        # promises the comment ALTER succeeds even when it overlaps the applied
        # ALTER_METADATA. Failing here closes the false-pass mode where the race
        # regresses from "silent clobber" to "always throw under overlap".
        if "DB::Exception" in race_out or "Code:" in race_out:
            raise Exception(
                f"comment-alter race cycle {i} synchronized but the comment-only "
                f"ALTER returned an error instead of succeeding: {race_out}"
            )

    if synced_cycles == 0:
        raise Exception(
            f"comment-alter race never synchronized in {cycles} cycles "
            f"(SYNC_FOUND stayed 0): the test could not set up the race window, "
            f"so a pass here would be meaningless"
        )
    return None


def test_alter_comment_races_replicated_alter_metadata(started_cluster):
    # Regression test for the actual mechanism of issue #110036 (no database
    # recovery involved): the comment-only ALTER must never clobber a concurrently
    # applied ALTER_METADATA.
    lost = _drive_comment_alter_race("comment_race")
    assert lost is None, (
        f"replica competing lost column {lost} of comment_race.rmt: a comment-only "
        f"ALTER committed a stale metadata snapshot over a concurrently applied "
        f"ALTER_METADATA"
    )
    main_node.query("DROP DATABASE IF EXISTS comment_race SYNC")
    competing_node.query("DROP DATABASE IF EXISTS comment_race SYNC")



def _drive_mixed_alter_race(db, cycles=8, wide_columns=6000, extra_url_settings=""):
    """Probe the second occurrence of the stale query-scoped metadata-cache read in
    StorageReplicatedMergeTree::alter (the `current_metadata` read inside the ZK
    retry loop, src/Storages/StorageReplicatedMergeTree.cpp:6927): a MIXED
    structural+comment ALTER (which routes to the full replicated-ALTER path and
    still executes the local comment/settings commit from `*current_metadata`)
    races a concurrently applied ALTER_METADATA on the same replica.

    Plain ReplicatedMergeTree tables in an Atomic database are used, because
    Replicated databases reject mixed replicated/non-replicated ALTERs
    (validateReplicatedDatabaseSegments).

    Interleaving needed for the stale-commit outcome: the mixed ALTER's access
    check (which pins the query-scoped metadata cache) must run while
    executeMetadataAlter is already inside its alter-lock critical section, so
    that the pin reads the pre-ADD-COLUMN structure and lockForAlter is acquired
    only after the commit. To hit it, an in-container script busy-greps the
    server log for "Applying changes locally" (logged right after
    executeMetadataAlter takes the alter lock) and immediately fires the mixed
    ALTER over HTTP; the wide table keeps executeMetadataAlter under the lock
    long enough for the pin to land inside the window.

    Returns (lost_column, alter_error, forensics) for the first cycle where the
    replica lost the concurrently added column, or (None, last_error, None).
    Raises if a synchronized cycle's mixed ALTER returned an error (the fix
    promises it succeeds under overlap), or if no cycle ever synchronized.
    """
    for node in [main_node, competing_node]:
        node.query(f"DROP DATABASE IF EXISTS {db} SYNC")
        node.query(f"CREATE DATABASE {db}")

    wide = ", ".join(f"c{j} String" for j in range(wide_columns))
    for node, r in [(main_node, "r1"), (competing_node, "r2")]:
        node.query(
            f"CREATE TABLE {db}.rmt (n int, v UInt64, {wide}) "
            f"ENGINE=ReplicatedMergeTree('/clickhouse/tables/{db}/rmt', '{r}') "
            f"ORDER BY n"
        )

    last_error = None
    synced_cycles = 0
    for i in range(cycles):
        # Hold back the table queue on competing so the ALTER_METADATA of the next
        # ADD COLUMN executes at a controlled moment.
        competing_node.query(f"SYSTEM STOP REPLICATION QUEUES {db}.rmt")
        main_node.query(f"ALTER TABLE {db}.rmt ADD COLUMN m{i} Int32")
        for _ in range(60):
            if (
                competing_node.query(
                    f"SELECT count() FROM system.replication_queue "
                    f"WHERE database='{db}' AND table='rmt' AND type='ALTER_METADATA'"
                ).strip()
                != "0"
            ):
                break
            time.sleep(0.1)

        script = f"""
LOG=/var/log/clickhouse-server/clickhouse-server.log
PAT='{db}\\.rmt.*Applying changes locally'
BASE=$(grep -cE "$PAT" $LOG || true)
curl -sS 'http://127.0.0.1:8123/' --data-binary 'SYSTEM START REPLICATION QUEUES {db}.rmt' > /dev/null
FOUND=0
for k in $(seq 1 3000); do
  CUR=$(grep -cE "$PAT" $LOG || true)
  if [ "$CUR" -gt "$BASE" ]; then FOUND=1; break; fi
done
echo "SYNC_FOUND=$FOUND"
curl -sS --max-time 600 'http://127.0.0.1:8123/?{extra_url_settings}' \
  --data-binary "ALTER TABLE {db}.rmt ADD COLUMN x{i} Int32, MODIFY COMMENT 'mix{i}'"
echo "ALTER_DONE"
"""
        race_out = competing_node.exec_in_container(["bash", "-c", script])
        alter_error = None
        if "DB::Exception" in race_out or "Code:" in race_out:
            alter_error = race_out
            last_error = alter_error
        logging.info("mixed-alter race cycle %s output: %s", i, race_out)

        competing_node.query(f"SYSTEM START REPLICATION QUEUES {db}.rmt")
        competing_node.query(f"SYSTEM SYNC REPLICA {db}.rmt")

        # The mixed ALTER must overlap the concurrent ADD COLUMN to exercise the
        # stale current_metadata window. "Applying changes locally" (SYNC_FOUND=1)
        # confirms the ADD COLUMN was applied locally while the mixed ALTER ran. If
        # the poll missed it, this cycle did not set up the race - retry rather than
        # let a non-overlapping run silently false-pass.
        if "SYNC_FOUND=1" not in race_out:
            logging.info("mixed-alter race cycle %s did not synchronize; retrying", i)
            continue
        synced_cycles += 1

        present = competing_node.query(
            f"SELECT count() FROM system.columns "
            f"WHERE database='{db}' AND table='rmt' AND name='m{i}'"
        ).strip()
        if present != "1":
            # Forensics: persistence of the loss and metadata-version divergence.
            time.sleep(5)
            competing_node.query(f"SYSTEM SYNC REPLICA {db}.rmt")
            still_lost = competing_node.query(
                f"SELECT count() FROM system.columns "
                f"WHERE database='{db}' AND table='rmt' AND name='m{i}'"
            ).strip()
            on_main = main_node.query(
                f"SELECT count() FROM system.columns "
                f"WHERE database='{db}' AND table='rmt' AND name='m{i}'"
            ).strip()
            zk_path, replica_path = (
                competing_node.query(
                    f"SELECT zookeeper_path, replica_path FROM system.replicas "
                    f"WHERE database='{db}' AND table='rmt' FORMAT TSV"
                )
                .strip()
                .split("\t")
            )
            zk_metadata_version = competing_node.query(
                f"SELECT version FROM system.zookeeper "
                f"WHERE path='{zk_path}' AND name='metadata'"
            ).strip()
            replica_metadata_version = competing_node.query(
                f"SELECT value FROM system.zookeeper "
                f"WHERE path='{replica_path}' AND name='metadata_version'"
            ).strip()
            comment_now = competing_node.query(
                f"SELECT comment FROM system.tables "
                f"WHERE database='{db}' AND name='rmt'"
            ).strip()
            create_q = competing_node.query(f"SHOW CREATE TABLE {db}.rmt")
            forensics = {
                "cycle": i,
                "alter_error": alter_error,
                "still_lost_after_5s_and_sync": still_lost != "1",
                "column_present_on_main": on_main == "1",
                "zk_shared_metadata_stat_version": zk_metadata_version,
                "replica_persisted_metadata_version": replica_metadata_version,
                "table_comment_on_competing": comment_now,
                "create_has_lost_column": f"m{i} " in create_q
                or f"`m{i}`" in create_q,
            }
            logging.info("mixed-alter race fired: %s", forensics)
            return (f"m{i}", alter_error, forensics)

        # A synchronized cycle must complete without a user-visible error: with the
        # fix, the mixed ALTER re-reads fresh metadata inside the ZK retry loop and
        # succeeds even when it overlaps the applied ALTER_METADATA. Failing here
        # closes the false-pass mode where the race regresses from "silent clobber"
        # to "always throw under overlap".
        if alter_error is not None:
            raise Exception(
                f"mixed-alter race cycle {i} synchronized but the mixed ALTER "
                f"returned an error instead of succeeding: {alter_error}"
            )

    if synced_cycles == 0:
        raise Exception(
            f"mixed-alter race never synchronized in {cycles} cycles "
            f"(SYNC_FOUND stayed 0): the test could not set up the race window, "
            f"so a pass here would be meaningless"
        )
    return (None, last_error, None)



def test_mixed_alter_races_replicated_alter_metadata(started_cluster):
    # Probe for the still-unfixed stale `current_metadata` read at
    # StorageReplicatedMergeTree.cpp:6927 (see _drive_mixed_alter_race). A failure
    # of this assertion means the bug REPRODUCED: the mixed ALTER committed the
    # stale cached snapshot locally (dropping the concurrently added column) before
    # failing the versioned ZooKeeper write.
    lost, alter_error, forensics = _drive_mixed_alter_race("mixed_race")
    assert lost is None, (
        f"replica competing lost column {lost} of mixed_race.rmt via the "
        f"structural-ALTER path (:6927 stale cache). ALTER error: {alter_error!r}. "
        f"Forensics: {forensics}"
    )
    main_node.query("DROP DATABASE IF EXISTS mixed_race SYNC")
    competing_node.query("DROP DATABASE IF EXISTS mixed_race SYNC")


def test_rename_with_different_local_database_names(started_cluster):
    zk_path = "/clickhouse/databases/rename_local_names"
    mounts = [(main_node, "rename_local_a"), (dummy_node, "rename_local_b")]
    for node, db in mounts:
        node.query(f"DROP DATABASE IF EXISTS {db} SYNC")
    main_node.query(
        f"CREATE DATABASE rename_local_a ENGINE = Replicated('{zk_path}', 'shard1', 'replica1')"
    )
    dummy_node.query(
        f"CREATE DATABASE rename_local_b ENGINE = Replicated('{zk_path}', 'shard1', 'replica2')"
    )

    main_node.query(
        "CREATE TABLE rename_local_a.t (x UInt8) ENGINE = MergeTree ORDER BY ()"
    )
    main_node.query(
        "CREATE TABLE rename_local_a.a (a UInt8) ENGINE = MergeTree ORDER BY ()"
    )
    main_node.query(
        "CREATE TABLE rename_local_a.b (b UInt8) ENGINE = MergeTree ORDER BY ()"
    )
    main_node.query(
        "CREATE DICTIONARY rename_local_a.d (k UInt64, v String) PRIMARY KEY k "
        "SOURCE(NULL()) LAYOUT(FLAT()) LIFETIME(0)"
    )
    dummy_node.query("SYSTEM SYNC DATABASE REPLICA rename_local_b")
    # Not replicated: it is kept only if the replica applies the rename itself.
    dummy_node.query("INSERT INTO rename_local_b.t VALUES (42)")

    # The session database is `default`, so every name below is qualified with the initiator's mount.
    query_id = f"rename_local_names_{generate_random_string(10)}"
    main_node.query(
        "RENAME TABLE rename_local_a.t TO rename_local_a.u", query_id=query_id
    )
    main_node.query("EXCHANGE TABLES rename_local_a.a AND rename_local_a.b")
    main_node.query("RENAME DICTIONARY rename_local_a.d TO rename_local_a.d2")
    dummy_node.query("SYSTEM SYNC DATABASE REPLICA rename_local_b")

    for node, db in mounts:
        assert (
            node.query(
                f"SELECT name FROM system.tables WHERE database = '{db}' ORDER BY name"
            )
            == "a\nb\nd2\nu\n"
        )
        assert (
            node.query(
                f"SELECT table, name FROM system.columns WHERE database = '{db}' "
                "AND table IN ('a', 'b', 'u') ORDER BY table"
            )
            == "a\tb\nb\ta\nu\tx\n"
        )
    assert dummy_node.query("SELECT x FROM rename_local_b.u") == "42\n"

    assert (
        main_node.query(
            "SELECT extract(value, 'query: ([^\\n]*)') FROM system.zookeeper "
            f"WHERE path = '{zk_path}/log' AND (value LIKE '%RENAME %' OR value LIKE '%EXCHANGE %') "
            "ORDER BY name"
        )
        == "RENAME TABLE t TO u\nEXCHANGE TABLES a AND b\nRENAME DICTIONARY d TO d2\n"
    )

    main_node.query("SYSTEM FLUSH LOGS query_log")
    assert (
        main_node.query(
            f"SELECT tables FROM system.query_log WHERE query_id = '{query_id}' AND type = 'QueryFinish'"
        )
        == "['rename_local_a.t','rename_local_a.u']\n"
    )

    # An unqualified target means the session database, so both are moves out of the database.
    for target in ["default.u2", "u3"]:
        assert (
            "Moving tables between databases is not supported for Replicated engine"
            in main_node.query_and_get_error(
                f"RENAME TABLE rename_local_a.u TO {target}"
            )
        )
    assert (
        main_node.query(
            "SELECT database, name FROM system.tables WHERE name IN ('u', 'u2', 'u3') "
            "AND database IN ('default', 'rename_local_a')"
        )
        == "rename_local_a\tu\n"
    )

    # A refresh's EXCHANGE is stored without a database too.
    main_node.query(
        "CREATE MATERIALIZED VIEW rename_local_a.mv REFRESH EVERY 1 YEAR (x UInt8) "
        "ENGINE = ReplicatedMergeTree ORDER BY () EMPTY AS SELECT 1 AS x"
    )
    main_node.query("SYSTEM REFRESH VIEW rename_local_a.mv")
    main_node.query("SYSTEM WAIT VIEW rename_local_a.mv")
    for node, db in mounts:
        node.query(f"SYSTEM SYNC DATABASE REPLICA {db}")
    exchange = main_node.query(
        "SELECT extract(value, 'query: ([^\\n]*)') FROM system.zookeeper "
        f"WHERE path = '{zk_path}/log' AND value LIKE '%EXCHANGE TABLES%inner_id%'"
    )
    assert exchange.startswith("EXCHANGE TABLES `.tmp.inner_id.") and (
        "rename_local" not in exchange
    ), exchange
    inner_uuid = "SELECT uuid FROM system.tables WHERE database = '{}' AND name LIKE '.inner_id.%'"
    assert main_node.query(inner_uuid.format("rename_local_a")) == dummy_node.query(
        inner_uuid.format("rename_local_b")
    )
    for node, db in mounts:
        assert not node.contains_in_log(f"DDLWorker({db}): Unexpected error")

    for node, db in mounts:
        node.query(f"DROP DATABASE {db} SYNC")


def test_row_policy_on_replica_does_not_block_replay(started_cluster):
    # row policies are local to a server: a replica refuses its own ALTER of a column its policy reads,
    # but applies the ALTER that another replica committed, and the DDL after it
    db_name = "row_policy_replay"
    for node in [main_node, dummy_node]:
        node.query(f"DROP DATABASE IF EXISTS {db_name} SYNC")
    main_node.query(
        f"CREATE DATABASE {db_name} ENGINE = Replicated('/clickhouse/databases/{db_name}', 'shard1', 'replica1')"
    )
    # no automatic recovery: it would copy the metadata and hide a refused replay
    dummy_node.query(
        f"CREATE DATABASE {db_name} ENGINE = Replicated('/clickhouse/databases/{db_name}', 'shard1', 'replica2') "
        "SETTINGS max_retries_before_automatic_recovery = 0"
    )
    main_node.query(
        f"CREATE TABLE {db_name}.t (id UInt32, tenant UInt32, note String) ENGINE = MergeTree ORDER BY id"
    )
    dummy_node.query(f"SYSTEM SYNC DATABASE REPLICA {db_name}")
    dummy_node.query(
        f"CREATE ROW POLICY p ON {db_name}.t FOR SELECT USING tenant = 1 AND note != '' TO ALL"
    )

    assert "ALTER_OF_COLUMN_IS_FORBIDDEN" in dummy_node.query_and_get_error(
        f"ALTER TABLE {db_name}.t DROP COLUMN tenant"
    )
    assert f"row policy p ON {db_name}.t mentions it" in dummy_node.query_and_get_error(
        f"ALTER TABLE {db_name}.t RENAME COLUMN note TO comment"
    )

    main_node.query(f"ALTER TABLE {db_name}.t DROP COLUMN tenant")
    main_node.query(f"ALTER TABLE {db_name}.t RENAME COLUMN note TO comment")
    main_node.query(f"ALTER TABLE {db_name}.t ADD COLUMN extra UInt8")
    dummy_node.query(f"SYSTEM SYNC DATABASE REPLICA {db_name}")
    columns = f"SELECT groupArray(name) FROM (SELECT name FROM system.columns WHERE database = '{db_name}' AND table = 't' ORDER BY position)"
    assert dummy_node.query(columns) == "['id','comment','extra']\n"

    dummy_node.query(f"DROP ROW POLICY p ON {db_name}.t")
    for node in [main_node, dummy_node]:
        node.query(f"DROP DATABASE {db_name} SYNC")


def test_attach_mv_replays_on_replica_without_source(started_cluster):
    # The initiator validates a full-definition ATTACH MATERIALIZED VIEW, a follower replays it as is.
    main_node.query("CREATE DATABASE attach_mv_src")
    main_node.query("CREATE TABLE attach_mv_src.src (n Int32) ENGINE = MergeTree ORDER BY n")
    for i, node in enumerate([main_node, dummy_node]):
        node.query(
            f"CREATE DATABASE attach_mv_db ENGINE = Replicated('/test/attach_mv_db', 'shard1', 'replica{i + 1}')"
        )
    main_node.query(
        "CREATE TABLE attach_mv_db.dst (n Int32) ENGINE = ReplicatedMergeTree ORDER BY n"
    )
    main_node.query(
        "ATTACH MATERIALIZED VIEW attach_mv_db.mv UUID '5a2b6c61-7e43-4d6f-9b4b-1ad7b9b33d71' "
        "TO attach_mv_db.dst (n Int32) AS SELECT n FROM attach_mv_src.src",
        settings={"database_replicated_allow_explicit_uuid": 1},
    )
    dummy_node.query("SYSTEM SYNC DATABASE REPLICA attach_mv_db", timeout=60)
    assert (
        dummy_node.query(
            "SELECT count() FROM system.tables WHERE database = 'attach_mv_db' AND name = 'mv'"
        )
        == "1\n"
    )

    for node in [main_node, dummy_node]:
        node.query("DROP DATABASE attach_mv_db SYNC")
    main_node.query("DROP DATABASE attach_mv_src SYNC")


def test_exchange_databases_and_replication_log(started_cluster):
    # A replica applies the entries of the replication log by the name of the database, so `EXCHANGE DATABASES`
    # is refused while it applies one, and the entries that follow are applied to the same database.
    main_node.query("DROP DATABASE IF EXISTS exchange_db SYNC")
    dummy_node.query("DROP DATABASE IF EXISTS exchange_db SYNC")
    dummy_node.query("DROP DATABASE IF EXISTS exchange_other SYNC")
    for i, node in enumerate([main_node, dummy_node]):
        node.query(
            f"CREATE DATABASE exchange_db ENGINE = Replicated('/test/exchange_db', 'shard1', 'replica{i + 1}')"
        )
    dummy_node.query(
        "CREATE DATABASE exchange_other ENGINE = Replicated('/test/exchange_other', 'shard1', 'replica2')"
    )
    main_node.query(
        "CREATE TABLE exchange_db.t (k UInt64, x UInt64) ENGINE = MergeTree ORDER BY k"
    )
    dummy_node.query("SYSTEM SYNC DATABASE REPLICA exchange_db")
    # Not replicated, so only this replica has something to mutate, and it cannot start.
    dummy_node.query("INSERT INTO exchange_db.t VALUES (1, 0)")
    dummy_node.query("SYSTEM STOP MERGES exchange_db.t")

    main_node.query(
        "ALTER TABLE exchange_db.t UPDATE x = x + 1 WHERE 1",
        settings={"mutations_sync": 1, "distributed_ddl_task_timeout": 0},
    )
    assert_eq_with_retry(
        dummy_node,
        "SELECT count() FROM system.mutations WHERE database = 'exchange_db' AND NOT is_done",
        "1",
    )
    assert "UNFINISHED" in dummy_node.query_and_get_error(
        "EXCHANGE DATABASES exchange_db AND exchange_other"
    )

    dummy_node.query("SYSTEM START MERGES exchange_db.t")
    dummy_node.query("SYSTEM SYNC DATABASE REPLICA exchange_db")
    dummy_node.query_with_retry("EXCHANGE DATABASES exchange_db AND exchange_other")
    assert dummy_node.query("SELECT * FROM exchange_other.t") == "1\t1\n"

    main_node.query("ALTER TABLE exchange_db.t ADD COLUMN y UInt8")
    dummy_node.query("SYSTEM SYNC DATABASE REPLICA exchange_other")
    assert dummy_node.query("SELECT * FROM exchange_other.t") == "1\t1\t0\n"
    assert (
        dummy_node.query(
            "SELECT count() FROM system.tables WHERE database = 'exchange_db'"
        )
        == "0\n"
    )

    main_node.query("DROP DATABASE exchange_db SYNC")
    dummy_node.query("DROP DATABASE exchange_db SYNC")
    dummy_node.query("DROP DATABASE exchange_other SYNC")
