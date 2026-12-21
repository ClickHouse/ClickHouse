import time
from random import randint

import pytest

from helpers.cluster import ClickHouseCluster, QueryRuntimeException
from helpers.test_tools import assert_eq_with_retry, exec_query_with_retry

cluster = ClickHouseCluster(__file__)

node1 = cluster.add_instance(
    "node1",
    main_configs=["configs/config.xml"],
    user_configs=["configs/users.xml"],
    with_zookeeper=True,
    with_minio=True,
    keeper_required_feature_flags=["multi_read", "create_if_not_exists"],
    macros={"shard": "shard1", "replica": "1"},
    stay_alive=True,
)
node2 = cluster.add_instance(
    "node2",
    main_configs=["configs/config.xml"],
    user_configs=["configs/users.xml"],
    with_zookeeper=True,
    keeper_required_feature_flags=["multi_read", "create_if_not_exists"],
    macros={"shard": "shard1", "replica": "2"},
)

reading_node = cluster.add_instance(
    "reading_node",
    main_configs=["configs/read_only.xml"],
    user_configs=["configs/users.xml"],
    with_zookeeper=True,
    keeper_required_feature_flags=["multi_read", "create_if_not_exists"],
    macros={"shard": "shard1", "replica": "3"},
)
name_based_node = cluster.add_instance(
    "name_based_node",
    main_configs=["configs/name_based_replica_path.xml"],
    user_configs=["configs/users.xml"],
    with_zookeeper=True,
    keeper_required_feature_flags=["multi_read", "create_if_not_exists"],
    macros={"shard": "s1", "replica": "r1"},
    stay_alive=True,
)
nodes = [node1, node2]

test_idx = 0


def wait_until_view_registered(node, name):
    # `system sync database replica` doesn't wait for the replicated view's startup() to
    # register its refresh task, so the SYSTEM *VIEW commands below can race with it.
    assert_eq_with_retry(
        node,
        f"select count() from system.view_refreshes where database = 're' and view = '{name}'",
        "1\n",
        retry_count=60,
    )


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster.start()
        yield cluster

    finally:
        cluster.shutdown()


@pytest.fixture
def cleanup():
    yield

    for node in nodes + [reading_node]:
        node.query("drop database if exists re sync;" "drop table if exists system.a;")

    global test_idx
    test_idx += 1


def test_refreshable_mv_in_replicated_db(started_cluster, cleanup):
    for node in nodes:
        # (Use different znode path for each test because even `drop database ... sync` doesn't seem
        # to guarantee that a new database can be immediately created with the same znode path:
        # https://github.com/ClickHouse/ClickHouse/issues/76418 )
        node.query(
            f"create database re engine = Replicated('/test/re_{test_idx}', 'shard1', '{{replica}}');"
        )

    # Table engine check.
    assert "BAD_ARGUMENTS" in node1.query_and_get_error(
        "create materialized view re.a refresh every 1 second (x Int64) engine Memory as select 1 as x"
    )

    # Basic refreshing.
    node1.query(
        "create materialized view re.a refresh every 1 second (x Int64) engine ReplicatedMergeTree order by x as select number*10 as x from numbers(2)"
    )
    node1.query("system sync database replica re")
    for node in nodes:
        wait_until_view_registered(node, "a")
        node.query("system wait view re.a")
        assert node.query("select * from re.a order by all") == "0\n10\n"
        assert (
            node.query(
                "select database, view, last_success_time != 0, last_refresh_time != 0, last_refresh_replica in ('1','2'), exception from system.view_refreshes"
            )
            == "re\ta\t1\t1\t1\t\n"
        )

    # Append mode, with and without coordination.
    for coordinated in [True, False]:
        name = "append" if coordinated else "append_uncoordinated"
        refresh_settings = "" if coordinated else " settings all_replicas = 1"
        node2.query(
            f"create materialized view re.{name} refresh every 1 year{refresh_settings} append (x Int64) engine ReplicatedMergeTree order by x as select rand64() as x"
        )
        # Stop the clocks.
        for node in nodes:
            node.query("system sync database replica re")
            wait_until_view_registered(node, name)
            node.query(
                f"system test view re.{name} set fake time '2040-01-01 00:00:01'"
            )
        # Wait for quiescence.
        for node in nodes:
            # Wait twice to make sure we wait for a refresh that started after we adjusted the clock.
            # Otherwise another refresh may start right after (because clock moved far forward).
            node.query(f"system wait view re.{name};\
                system refresh view re.{name};\
                system wait view re.{name};")
        for node in nodes:
            node.query(f"system sync replica re.{name};")
        rows_before = int(nodes[randint(0, 1)].query(f"select count() from re.{name}"))
        # Advance the clocks.
        for node in nodes:
            node.query(
                f"system test view re.{name} set fake time '2041-01-01 00:00:01'"
            )
        # Wait for refresh.
        for node in nodes:
            assert_eq_with_retry(
                node,
                f"select status, last_success_time from system.view_refreshes where view = '{name}'",
                "Scheduled\t2041-01-01 00:00:01",
            )
            node.query(f"system wait view re.{name}")
        # Check results.
        node = nodes[randint(0, 1)]
        node.query(f"system sync replica re.{name}")
        rows_after = int(node.query(f"select count() from re.{name}"))
        expected = 1 if coordinated else 2
        assert rows_after - rows_before == expected

    # Uncoordinated append to unreplicated table.
    node1.query(
        "create materialized view re.unreplicated_uncoordinated refresh every 1 second settings all_replicas = 1 append (x String) engine Memory as select 1 as x"
    )
    node2.query("system sync database replica re")
    for node in nodes:
        wait_until_view_registered(node, "unreplicated_uncoordinated")
        node.query("system wait view re.unreplicated_uncoordinated")
        assert (
            node.query("select distinct x from re.unreplicated_uncoordinated") == "1\n"
        )

    # Rename.
    node2.query(
        "create materialized view re.c refresh every 1 year (x Int64) engine ReplicatedMergeTree order by x empty as select rand() as x"
    )
    node1.query("system sync database replica re")
    node1.query("rename table re.c to re.d")
    node1.query(
        "alter table re.d modify query select number + sleepEachRow(1) as x from numbers(5) settings max_block_size = 1"
    )
    # Rename while refreshing.
    node1.query("system refresh view re.d")
    assert_eq_with_retry(
        node2,
        "select status from system.view_refreshes where view = 'd'",
        "RunningOnAnotherReplica",
    )
    node2.query("rename table re.d to re.e")
    node1.query("system wait view re.e")
    assert node1.query("select * from re.e order by x") == "0\n1\n2\n3\n4\n"

    # A view that will be stuck refreshing until dropped.
    node1.query(
        "create materialized view re.f refresh every 1 second (x Int64) engine ReplicatedMergeTree order by x as select sleepEachRow(1) as x from numbers(1000000) settings max_block_size = 1"
    )
    assert_eq_with_retry(
        node2,
        "select status in ('Running', 'RunningOnAnotherReplica') from system.view_refreshes where view = 'f'",
        "1",
    )

    # Locate coordination znodes.
    znode_exists_query = (
        lambda uuid: f"select count() from system.zookeeper where path = '/clickhouse/tables/{uuid}' and name = 'shard1'"
    )
    tables = []
    for row in node1.query(
        "select table, uuid from system.tables where database = 're'"
    ).split("\n")[:-1]:
        name, uuid = row.split("\t")
        print(f"found table {name} {uuid}")
        if name.startswith(".") or name.startswith("_tmp_replace_"):
            continue
        coordinated = not name.endswith("uncoordinated")
        tables.append((name, uuid, coordinated))
        znode_exists = nodes[randint(0, 1)].query(znode_exists_query(uuid)) == "1\n"
        assert coordinated == znode_exists
    assert sorted([name for (name, _, _) in tables]) == [
        "a",
        "append",
        "append_uncoordinated",
        "e",
        "f",
        "unreplicated_uncoordinated",
    ]

    # Drop all tables and check that coordination znodes were deleted.
    for name, uuid, coordinated in tables:
        sync = randint(0, 1) == 0
        nodes[randint(0, 1)].query(f"drop table re.{name}{' sync' if sync else ''}")
        # TODO: After https://github.com/ClickHouse/ClickHouse/issues/61065 is done (for MVs, not ReplicatedMergeTree), check the parent znode instead.
        if sync:
            assert_eq_with_retry(nodes[randint(0, 1)], znode_exists_query(uuid), "0\n")

    # A little stress test dropping MV while it's refreshing, hoping to hit various cases where the
    # drop happens while creating/exchanging/dropping the inner table.
    for i in range(20):
        maybe_empty = " empty" if randint(0, 2) == 0 else ""
        nodes[randint(0, 1)].query(
            f"create materialized view if not exists re.g refresh every 1 second (x Int64) engine ReplicatedMergeTree order by x{maybe_empty} as select 1 as x"
        )
        r = randint(0, 5)
        if r == 0:
            pass
        elif r == 1:
            time.sleep(randint(0, 100) / 1000)
        else:
            time.sleep(randint(900, 1100) / 1000)
        nodes[randint(0, 1)].query("drop table if exists re.g")

    # Check that inner and temp tables were dropped.
    for node in nodes:
        node.query("drop table if exists re.g")
        assert node.query("show tables from re") == ""


def test_refreshable_mv_in_system_db(started_cluster, cleanup):
    node1.query(
        "create materialized view system.a refresh every 1 second (x Int64) engine Memory as select number+1 as x from numbers(2);"
        "system refresh view system.a;"
    )

    node1.restart_clickhouse()
    node1.query("system refresh view system.a")
    node1.query("system wait view system.a")
    assert node1.query("select count(), sum(x) from system.a") == "2\t3\n"


def test_refreshable_mv_in_read_only_node(started_cluster, cleanup):
    # writable node
    node1.query(
        f"create database re engine = Replicated('/test/re_{test_idx}', 'shard1', '{{replica}}');"
    )

    # read_only node
    reading_node.query(
        f"create database re engine = Replicated('/test/re_{test_idx}', 'shard1', '{{replica}}');"
    )

    # disable view sync on writable node, see if there's RefreshTask on read_only node
    node1.query("system stop view sync")

    # clear text_log ensure all logs are related to this test
    reading_node.query("system flush logs;" "truncate table system.text_log;")

    # this MV will be replicated to read_only node
    node1.query(
        "create materialized view re.a refresh every 1 second (x Int64) engine ReplicatedMergeTree order by x as select number*10 as x from numbers(2)"
    )

    # refresh the view manually
    reading_node.query("system sync database replica re")
    reading_node.query("system wait view re.a", ignore_error=True)
    reading_node.query("system refresh view re.a")
    reading_node.query("system wait view re.a", ignore_error=True)

    # check if there's RefreshTask on read_only node
    reading_node.query("system flush logs")
    assert (
        reading_node.query(
            "select count() from system.text_log where message like '%QUERY_IS_PROHIBITED%'"
        )
        == "0\n"
    )
    assert (
        reading_node.query(
            "select count() from system.view_refreshes where exception != ''"
        )
        == "0\n"
    )

    # start sync and chek refresh task works well on node1
    node1.query("system start view sync")
    node1.query("system refresh view re.a")
    assert_eq_with_retry(
        node1,
        "select * from re.a order by x",
        "0\n10\n",
    )
    assert_eq_with_retry(
        node1,
        "select count() from system.view_refreshes where exception = '' and last_refresh_replica = '1'",
        "1\n",
    )


def test_refresh_requested_on_read_only_node_runs_elsewhere(started_cluster, cleanup):
    for node in [node1, reading_node]:
        node.query(
            f"create database re engine = Replicated('/test/re_{test_idx}', 'shard1', '{{replica}}');"
        )
    node1.query(
        "create materialized view re.a refresh every 1 year (x Int64) engine ReplicatedMergeTree order by x empty as select number*10 as x from numbers(2)"
    )
    reading_node.query("system sync database replica re")
    wait_until_view_registered(reading_node, "a")

    # A read-only replica cannot refresh, so a writable one runs its request after a Keeper session timeout,
    # and the wait covers that.
    reading_node.query("system refresh view re.a")
    reading_node.query("system wait view re.a", timeout=180)
    assert node1.query("select count() from re.a") == "2\n"
    assert (
        reading_node.query(
            "select last_refresh_replica from system.view_refreshes where view = 'a'"
        )
        == "1\n"
    )


def test_refreshable_mv_in_read_only_node_no_ddl(started_cluster, cleanup):
    node1.query(
        f"create database re engine = Replicated('/test/re_{test_idx}', 'shard1', '{{replica}}');"
    )

    reading_node.query(
        f"create database re engine = Replicated('/test/re_{test_idx}', 'shard1', '{{replica}}');"
    )

    reading_node.replace_in_config(
        "/etc/clickhouse-server/users.d/users.xml", "<allow_ddl>1", "<allow_ddl>0"
    )
    try:
        reading_node.query("SYSTEM RELOAD CONFIG")

        assert "DDL queries are prohibited" in reading_node.query_and_get_error(
            "create table foo (x Int64) engine = Null;"
        )

        node1.query(
            "create table re.foo (x Int64) engine = ReplicatedMergeTree order by x;"
        )

        node1.query("system stop view sync")

        # this MV will be replicated to read_only node
        node1.query(
            "create materialized view re.a refresh every 1 second (x Int64) engine ReplicatedMergeTree order by x as select number*10 as x from numbers(2)",
        )

        reading_node.query("system sync database replica re")
        reading_node.query("system wait view re.a", ignore_error=True)
        reading_node.query("system refresh view re.a")
        reading_node.query("system wait view re.a", ignore_error=True)

        # check if there's RefreshTask on read_only node
        assert (
            reading_node.query(
                "select count() from system.view_refreshes where exception != ''"
            )
            == "0\n"
        )

        assert_eq_with_retry(
            reading_node,
            "select * from re.a order by x",
            "0\n10\n",
        )
    finally:
        # for cleanup
        reading_node.replace_in_config(
            "/etc/clickhouse-server/users.d/users.xml", "<allow_ddl>0", "<allow_ddl>1"
        )
        reading_node.query("SYSTEM RELOAD CONFIG")


def test_refresh_vs_shutdown_smoke(started_cluster, cleanup):
    for node in nodes:
        node.query(
            f"create database re engine = Replicated('/test/re_{test_idx}', 'shard1', '{{replica}}');"
        )

    node1.stop_clickhouse()

    num_tables = 2

    for i in range(10):
        exec_id = node1.start_clickhouse()
        assert exec_id is not None

        if i == 0:
            node1.query("select '===test_refresh_vs_shutdown_smoke start==='")
            for j in range(num_tables):
                node1.query(
                    f"create materialized view re.a{j} refresh every 1 second (x Int64) engine ReplicatedMergeTree order by x as select number*10 as x from numbers(2)"
                )

        if randint(0, 1):
            for j in range(num_tables):
                if randint(0, 1):
                    node1.query(f"system refresh view re.a{j}")
        r = randint(0, 2)
        if r == 1:
            time.sleep(randint(0, 10) / 1000)
        elif r == 2:
            time.sleep(randint(0, 100) / 1000)

        node1.stop_clickhouse(stop_wait_sec=300)
        while True:
            exit_code = cluster.docker_client.api.exec_inspect(exec_id)["ExitCode"]
            if exit_code is not None:
                assert exit_code == 0
                break
            time.sleep(1)

    assert not node1.contains_in_log("view refreshes failed to stop", from_host=True)
    assert not node1.contains_in_log("Closed connections. But", from_host=True)
    assert not node1.contains_in_log("Will shutdown forcefully.", from_host=True)
    assert not node1.contains_in_log("##########", from_host=True)
    assert node1.contains_in_log(
        "===test_refresh_vs_shutdown_smoke start===", from_host=True
    )

    node1.start_clickhouse()


def test_pause(started_cluster, cleanup):
    for node in nodes:
        node.query(
            "create database re engine = Replicated('/test/re', 'shard1', '{replica}');"
        )
    node1.query(
        "create table re.src (x Int64) engine ReplicatedMergeTree order by x;"
        "insert into re.src values (1);"
    )
    node2.query("system sync database replica re")
    node2.query_with_retry("system sync replica re.src")
    node2.query(
        "create materialized view re.a refresh every 1 second (x Int64) engine ReplicatedMergeTree order by x as select x from re.src;"
        "system wait view re.a;"
    )
    assert node2.query("select * from re.a") == "1\n"
    node2.query("system stop replicated view re.a")
    node1.restart_clickhouse()  # just to guarantee that it notices the new znode
    try:
        node2.query("system wait view re.a")
    except QueryRuntimeException as ex:
        # If the node1.restart_clickhouse() interrupted a refresh, the error message (with substring
        # "cancelled") is written to keeper, then thrown by "system wait view". That's normal.
        assert "cancelled" in str(ex)
    node2.query("truncate table re.src;" "insert into re.src values (2);")
    time.sleep(3)
    assert node1.query("select * from re.a") == "1\n"
    node1.query("system start replicated view re.a")
    assert_eq_with_retry(
        node1,
        "select * from re.a",
        "2\n",
    )
    # Drop while paused.
    node1.query("system stop replicated view re.a")
    for node in nodes:
        node.query("drop database re sync")


backup_id_counter = 0


def new_backup_destination():
    global backup_id_counter
    backup_id_counter += 1
    backup_name = f"backup{backup_id_counter}"

    return f"S3('http://minio1:9001/root/data/backups/{backup_name}', 'minio', 'ClickHouse_Minio_P@ssw0rd')"


def do_test_backup(to_table):
    for node in nodes:
        node.query(
            "create database re engine = Replicated('/test/re', 'shard1', '{replica}');"
        )

    target = "rmv"
    if to_table:
        node1.query(
            "create table re.tgt (x Int64) engine ReplicatedMergeTree order by x"
        )
        target = "tgt"

    node1.query(
        "create table re.src (x Int64) engine ReplicatedMergeTree order by x;"
        "insert into re.src values (1);"
    )
    node2.query("system sync database replica re")
    # Retry because this sometimes fails with "Table is in readonly mode" because the table wasn't
    # fully initialized yet. Apparently `system sync database replica` doesn't prevent that.
    node2.query_with_retry("system sync replica re.src")
    node2.query(
        f"create materialized view re.rmv refresh every 1 second {'TO re.tgt' if to_table else '(x Int64) engine ReplicatedMergeTree order by x'} as select x from re.src;"
        "system wait view re.rmv;"
    )
    assert node2.query(f"select * from re.{target}") == "1\n"

    backup_destination = new_backup_destination()
    tables_exist_query = "SELECT count() FROM system.tables where database='re' AND name in ('src', 'rmv')"

    node1.query(
        f"BACKUP ALL EXCEPT DATABASE system ON CLUSTER 'default' TO {backup_destination};"
    )
    for node in nodes:
        node.query(
            "drop database re sync;"
            "drop database if exists re_broken_replicated_tables sync;"
        )
    assert node1.query(tables_exist_query) == "0\n"

    node1.query(f"RESTORE ALL ON CLUSTER 'default' FROM {backup_destination};")

    assert node1.query(tables_exist_query) == "2\n"
    assert node2.query(tables_exist_query) == "2\n"
    if not to_table:
        # Inner tables are not backed up, wait for first refresh.
        node1.query(f"SYSTEM WAIT VIEW re.{target}")
        node2.query(f"SYSTEM WAIT VIEW re.{target}")
    else:
        # After restore, target table data is not included in backup
        # (backup_data_from_refreshable_materialized_view_targets is off by default).
        # A refresh must complete to populate it. Wait for the first refresh to
        # finish *before* stopping the view — otherwise STOP VIEW can cancel the
        # only in-flight refresh, leaving the target empty.
        node1.query("SYSTEM WAIT VIEW re.rmv")
        for node in nodes:
            node.query("SYSTEM STOP VIEW re.rmv")
        # Ensure the EXCHANGE DDL has propagated, then sync replica data.
        for node in nodes:
            node.query("SYSTEM SYNC DATABASE REPLICA re")
        node1.query_with_retry(f"SYSTEM SYNC REPLICA re.{target}")
        node2.query_with_retry(f"SYSTEM SYNC REPLICA re.{target}")
    assert node1.query(f"SELECT * FROM re.{target}") == "1\n"
    assert node2.query(f"SELECT * FROM re.{target}") == "1\n"

    if to_table:
        for node in nodes:
            node.query("SYSTEM START VIEW re.rmv")

    node1.query("insert into re.src values (2)")
    assert_eq_with_retry(
        node2,
        f"select * from re.{target} order by x",
        "1\n2\n",
    )


def test_backup_outer_table(started_cluster, cleanup):
    do_test_backup(True)


def test_backup_inner_table(started_cluster, cleanup):
    do_test_backup(False)


def test_backup_skips_rmv_target_when_view_storage_unresolved(started_cluster, cleanup):
    # A refreshable MV's REPLACE target must be skipped during backup even when the MV resolves to a
    # null storage on the backup-initiating replica. node1 (the only `with_minio` instance) backs up;
    # pausing its DDL queue while node2 creates the MV leaves node1 seeing the MV only in ZooKeeper.
    znode = f"/test/re_repro_null_storage_{test_idx}"
    for node in nodes:
        node.query(
            f"create database re engine = Replicated('{znode}', 'shard1', '{{replica}}');"
        )

    # Base tables on node2; let node1 catch up.
    node2.query(
        "create table re.src (x Int64) engine ReplicatedMergeTree order by x;"
        "create table re.repro_tgt_view (x Int64) engine ReplicatedMergeTree order by x;"
        "insert into re.repro_tgt_view values (1);"
    )
    node1.query("system sync database replica re")
    node1.query_with_retry("system sync replica re.repro_tgt_view")

    # Stall node1's DDL queue so it won't apply the CREATE below.
    node1.query("system enable failpoint database_replicated_stop_entry_execution")

    try:
        # Create the MV on node2 without waiting for node1. `EMPTY`+`EVERY 1 YEAR` avoid any refresh,
        # so re.repro_tgt_view is never EXCHANGEd and stays resolvable on node1 while the MV does not.
        node2.query(
            "create materialized view re.repro_mv refresh every 1 year to re.repro_tgt_view empty as select x from re.src",
            settings={"distributed_ddl_task_timeout": 0},
        )
        # The MV's metadata must be in ZooKeeper before backing up.
        assert_eq_with_retry(
            node2,
            "select count() from system.tables where database = 're' and name = 'repro_mv'",
            "1",
        )

        backup_destination = new_backup_destination()
        node1.query(f"BACKUP DATABASE re TO {backup_destination}")
    finally:
        # Re-enable the queue before asserting, so a failure doesn't hang teardown's `drop ... sync`.
        node1.query("system disable failpoint database_replicated_stop_entry_execution")

    # The target's data must be skipped even though the MV's storage was unresolved.
    assert node1.contains_in_log(
        "Skipping table data for re.repro_tgt_view (a target of a refreshable materialized view)"
    )

    for node in nodes:
        node.query("drop database re sync")


def test_adding_replica(started_cluster, cleanup):
    node1.query(
        "create database re engine = Replicated('/test/re', 'shard1', 'r1');"
        "create materialized view re.a refresh every 1 second (x Int64) engine ReplicatedMergeTree order by x as select number*10 as x from numbers(2);"
        "system wait view re.a"
    )
    assert node1.query("select * from re.a order by all") == "0\n10\n"
    assert (
        node1.query("select last_refresh_replica from system.view_refreshes") == "1\n"
    )

    node2.query(
        "create database re engine = Replicated('/test/re', 'shard1', 'r2');"
        "system sync database replica re"
    )
    assert node2.query("select * from re.a order by all") == "0\n10\n"

    node1.query("system stop view re.a")
    node2.query_with_retry(
        "select last_refresh_replica from system.view_refreshes",
        check_callback=lambda x: x == "2\n",
        sleep_time=1,
        retry_count=20,
    )


def test_backup_skips_rmv_target_when_target_storage_unresolved(
    started_cluster, cleanup
):
    # Like the previous test, but the target itself resolves to a null storage on node1: the MV's
    # initial refresh EXCHANGEs re.repro_tgt to a new UUID that paused node1 never applies. It must
    # still be skipped, else a null storage delegates the data to another replica, racing the EXCHANGE.
    znode = f"/test/re_repro_target_null_{test_idx}"
    for node in nodes:
        node.query(
            f"create database re engine = Replicated('{znode}', 'shard1', '{{replica}}');"
        )

    # Base tables on node2; let node1 catch up.
    node2.query(
        "create table re.src (x Int64) engine ReplicatedMergeTree order by x;"
        "create table re.repro_tgt_storage (x Int64) engine ReplicatedMergeTree order by x;"
        "insert into re.repro_tgt_storage values (1);"
    )
    node1.query("system sync database replica re")
    node1.query_with_retry("system sync replica re.repro_tgt_storage")

    tgt_uuid = node2.query(
        "select uuid from system.tables where database = 're' and name = 'repro_tgt_storage'"
    ).strip()

    # Stall node1's DDL queue so it won't apply the CREATE/EXCHANGE below.
    node1.query("system enable failpoint database_replicated_stop_entry_execution")

    try:
        # Create the MV on node2 without waiting for node1; its initial refresh EXCHANGEs re.repro_tgt_storage.
        node2.query(
            "create materialized view re.repro_mv refresh every 1 year to re.repro_tgt_storage as select x from re.src",
            settings={"distributed_ddl_task_timeout": 0},
        )
        # Wait until the EXCHANGE landed (re.repro_tgt_storage's UUID changes on node2).
        assert_eq_with_retry(
            node2,
            f"select toString(uuid) != '{tgt_uuid}' from system.tables where database = 're' and name = 'repro_tgt_storage'",
            "1",
            retry_count=60,
            sleep_time=1,
        )

        backup_destination = new_backup_destination()
        node1.query(f"BACKUP DATABASE re TO {backup_destination}")
    finally:
        # Re-enable the queue before asserting, so a failure doesn't hang teardown's `drop ... sync`.
        node1.query("system disable failpoint database_replicated_stop_entry_execution")

    # The target's data must be skipped even though its storage was unresolved on the backup replica.
    assert node1.contains_in_log(
        "Skipping table data for re.repro_tgt_storage (a target of a refreshable materialized view)"
    )

    for node in nodes:
        node.query("drop database re sync")


def test_replicated_db_startup_race(started_cluster, cleanup):
    for node in nodes:
        node.query(
            f"create database re engine = Replicated('/test/re_{test_idx}', 'shard1', '{{replica}}');"
        )
    node1.query(
        "create materialized view re.a refresh every 1 second (x Int64) engine ReplicatedMergeTree order by x as select number*10 as x from numbers(2);\
            system wait view re.a"
    )

    # Drop a database before it's loaded.
    # We stall DatabaseReplicated::startupDatabaseAsync task and expect the server to become responsive without waiting for it.
    node1.replace_in_config(
        "/etc/clickhouse-server/config.d/config.xml",
        "<database_replicated_startup_pause>false</database_replicated_startup_pause>",
        "<database_replicated_startup_pause>true</database_replicated_startup_pause>",
    )
    try:
        node1.restart_clickhouse()
        drop_query_handle = node1.get_query_request(
            "drop database re sync"
        )  # this will get stuck until we unpause loading
        time.sleep(2)
        node1.query("system disable failpoint database_replicated_startup_pause")
        _, err = drop_query_handle.get_answer_and_error()
        assert err == ""
    finally:
        node1.replace_in_config(
            "/etc/clickhouse-server/config.d/config.xml",
            "<database_replicated_startup_pause>true</database_replicated_startup_pause>",
            "<database_replicated_startup_pause>false</database_replicated_startup_pause>",
        )
        node1.query("system disable failpoint database_replicated_startup_pause")


def test_system_view_refreshes_on_not_running_replica(started_cluster):
    # Use a unique znode path / database name per invocation so that residual state
    # from previous test runs (orphaned RefreshTasks, stale Keeper znodes — see
    # https://github.com/ClickHouse/ClickHouse/issues/76418 ) cannot leak in.
    global test_idx
    test_idx += 1
    db_name = f"test_nrr_{test_idx}"
    db_path = f"/db/test_nrr_{test_idx}"

    try:
        for node in nodes:
            node.query(f"DROP DATABASE IF EXISTS {db_name} SYNC")
            node.query(
                f"CREATE DATABASE {db_name} ENGINE = Replicated('{db_path}', '{{shard}}', '{{replica}}')"
            )

        node1.query(
            f"CREATE MATERIALIZED VIEW {db_name}.rmv REFRESH EVERY 1 HOUR (x Int64) "
            "ENGINE ReplicatedMergeTree ORDER BY x AS SELECT number*10 AS x FROM numbers(2)"
        )
        # Make sure node2 is aware of the MV (so SYSTEM STOP VIEW below has a target).
        for node in nodes:
            node.query(f"SYSTEM SYNC DATABASE REPLICA {db_name}")

        # The refresh-runner replica is chosen via Keeper coordination, so calling
        # SYSTEM REFRESH VIEW on node1 is not enough to guarantee node1 actually
        # runs the refresh. Pause refreshes on node2 so node1 wins the election.
        node2.query(f"SYSTEM STOP VIEW {db_name}.rmv")
        # Trigger an immediate refresh on node1 and wait for it to complete.
        node1.query(f"SYSTEM REFRESH VIEW {db_name}.rmv")
        node1.query(f"SYSTEM WAIT VIEW {db_name}.rmv")
        # Wait for node2 to observe (via its znode cache) that node1 was the
        # last-attempt replica. Otherwise StorageSystemViewRefreshes::fillData
        # falls into the `last_attempt_replica.empty()` branch on node2 and
        # returns local progress (often 0) instead of NULL.
        assert_eq_with_retry(
            node2,
            f"SELECT last_refresh_replica FROM system.view_refreshes WHERE database='{db_name}' AND view='rmv'",
            "1\n",
            sleep_time=0.5,
            retry_count=60,
        )

        def get_view_refresh_value(node, column_name: str):
            return node.query(
                f"SELECT {column_name} FROM system.view_refreshes "
                f"WHERE database='{db_name}' AND view='rmv' "
                "SETTINGS format_tsv_null_representation='NULL'"
            ).strip()

        assert get_view_refresh_value(node1, "read_rows") != "NULL"
        assert get_view_refresh_value(node1, "read_bytes") != "NULL"
        assert get_view_refresh_value(node1, "total_rows") != "NULL"
        assert get_view_refresh_value(node1, "written_rows") != "NULL"
        assert get_view_refresh_value(node1, "written_bytes") != "NULL"

        assert get_view_refresh_value(node2, "read_rows") == "NULL"
        assert get_view_refresh_value(node2, "read_bytes") == "NULL"
        assert get_view_refresh_value(node2, "total_rows") == "NULL"
        assert get_view_refresh_value(node2, "written_rows") == "NULL"
        assert get_view_refresh_value(node2, "written_bytes") == "NULL"
    finally:
        # Re-enable refreshes on node2 in case other tests reuse the cluster.
        try:
            node2.query(f"SYSTEM START VIEW {db_name}.rmv")
        except Exception:
            pass
        for node in nodes:
            node.query(f"DROP DATABASE IF EXISTS {db_name} SYNC")


def test_attach_while_keeper_is_unreachable(started_cluster, cleanup):
    node1.query(
        f"create database re engine = Replicated('/test/re_{test_idx}', 'shard1', '{{replica}}')"
    )
    for i in [1, 2]:
        node1.query(
            f"create table re.t{i} (x UInt64) engine ReplicatedMergeTree order by x;"
            f"create materialized view re.mv{i} refresh every 1 year append to re.t{i} as select number as x from numbers(10);"
            f"system wait view re.mv{i}"
        )
        assert node1.query(f"select count() from re.t{i}") == "10\n"

    # mv2 loses its coordination znodes, so they must be created once Keeper is reachable.
    uuid = node1.query(
        "select uuid from system.tables where database = 're' and name = 'mv2'"
    ).strip()
    node1.stop_clickhouse()
    zk = cluster.get_kazoo_client("zoo1")
    children = zk.get_children(f"/clickhouse/tables/{uuid}")
    assert len(children) == 1
    path = f"/clickhouse/tables/{uuid}/{children[0]}"
    assert "replicas" in zk.get_children(path)
    zk.delete(path, recursive=True)
    zk.stop()
    zk.close()

    zk_nodes = ["zoo1", "zoo2", "zoo3"]
    cluster.stop_zookeeper_nodes(zk_nodes)
    try:
        node1.start_clickhouse()
        assert_eq_with_retry(
            node1,
            "select count() from system.view_refreshes where database = 're'",
            "2\n",
            retry_count=120,
        )
        assert (
            node1.query(
                "select job, status, exception from system.asynchronous_loader "
                "where status in ('FAILED', 'CANCELED') and job like '% re.%'"
            )
            == ""
        )
    finally:
        cluster.start_zookeeper_nodes(zk_nodes)
        cluster.wait_zookeeper_nodes_to_start(zk_nodes)

    # A refresh fails while its target table is still initializing.
    assert_eq_with_retry(
        node1,
        "select count() from system.replicas where database = 're' and not is_readonly",
        "2\n",
        retry_count=240,
    )
    for i in [1, 2]:
        exec_query_with_retry(
            node1, f"system refresh view re.mv{i}", retry_count=120, sleep_time=1
        )
        node1.query(f"system wait view re.mv{i}")
    assert node1.query("select count() from re.t1") == "20\n"
    assert int(node1.query("select count() from re.t2")) >= 20

    exec_query_with_retry(
        node1, "system sync database replica re", retry_count=120, sleep_time=1
    )
    node1.query(
        "create table re.after_keeper (x UInt64) engine ReplicatedMergeTree order by x",
        settings={"database_replicated_initial_query_timeout_sec": 60},
    )

    zk = cluster.get_kazoo_client("zoo1")
    assert zk.exists(f"{path}/replicas/1")
    zk.stop()
    zk.close()


def test_name_based_replica_path_survives_rename(started_cluster):
    # With {database} and {table} in default_replica_path, CREATE stores the expanded path in the view
    # definition: RENAME does not move the view, not even after a restart, and a new view with the old
    # name does not join the renamed one's znode.
    node = name_based_node
    definition = (
        "refresh every 1 year settings refresh_coordination_jitter_ms = 0 "
        "append to rn.tgt empty as select now() as t, 1 as i"
    )
    children = "select name from system.zookeeper where path = '/clickhouse/tables/s1/rn' order by name"
    node.query(
        "create database rn engine = Replicated('/clickhouse/databases/rn', '{shard}', '{replica}')"
    )
    try:
        node.query(
            "create table rn.tgt (t DateTime, i UInt64) engine ReplicatedMergeTree order by tuple()"
        )
        node.query(f"create materialized view rn.v1 {definition}")
        create = node.query("show create table rn.v1")
        assert "keeper_path = \\'/clickhouse/tables/{shard}/rn/v1\\'" in create
        assert "replica_name" not in create

        node.query("rename table rn.v1 to rn.v1_old")
        assert "REPLICA_ALREADY_EXISTS" in node.query_and_get_error(
            f"create materialized view rn.v1 {definition}"
        )
        node.query(f"create or replace materialized view rn.v2 {definition}")
        before_restart = node.query(children)

        node.restart_clickhouse()

        assert_eq_with_retry(
            node,
            "select count() from system.view_refreshes where database = 'rn' and status = 'Scheduled'",
            "2\n",
            retry_count=60,
        )
        assert node.query(children) == before_restart
        assert (
            node.query(
                "select view, last_success_time from system.view_refreshes where database = 'rn' order by view"
            )
            == "v1_old\t\\N\nv2\t\\N\n"
        )
        assert node.query("select count() from rn.tgt") == "0\n"
    finally:
        node.query("drop database if exists rn sync")
