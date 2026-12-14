#!/usr/bin/env python3

import threading
import time
import uuid
from multiprocessing.dummy import Pool

import pytest

from helpers.client import QueryRuntimeException
from helpers.cluster import ClickHouseCluster
from helpers.network import PartitionManager

cluster = ClickHouseCluster(__file__)
node1 = cluster.add_instance(
    "node1",
    main_configs=["configs/storage_conf.xml", "configs/backups_disk.xml"],
    external_dirs=["/backups/"],
    with_zookeeper=True,
    with_minio=True,
    with_remote_database_disk=False,  # The tests stop Keeper connections, some queries will not work with the remote disk.
    # A retried `INSERT SELECT ... ORDER BY ALL` is not deduplicated: https://github.com/ClickHouse/ClickHouse/issues/139460
    use_make_distributed_plan=False,
)


@pytest.fixture(scope="module")
def started_cluster():
    global cluster
    try:
        cluster.start()
        yield cluster

    finally:
        cluster.shutdown()


def assert_inserted_synchronously(query_id):
    # An INSERT routed to the async insert queue counts `AsyncInsertQuery` on its own query.
    node1.query("SYSTEM FLUSH LOGS query_log")
    assert (
        node1.query(
            "SELECT count(), sum(ProfileEvents['AsyncInsertQuery']) FROM system.query_log "
            f"WHERE query_id = '{query_id}' AND type = 'ExceptionWhileProcessing'"
        )
        == "1\t0\n"
    )


@pytest.mark.parametrize(
    "engine,storage_policy",
    [
        ("ReplicatedMergeTree", "default"),
    ],
)
def test_replica_inserts_with_keeper_restart(started_cluster, engine, storage_policy):
    try:
        node1.query(
            f"CREATE TABLE r (a UInt64, b String) ENGINE={engine}('/test/r', '0') ORDER BY tuple() SETTINGS storage_policy='{storage_policy}'"
        )

        p = Pool(1)
        zk_stopped_event = threading.Event()

        def zoo_restart(zk_stopped_event):
            cluster.stop_zookeeper_nodes(["zoo1", "zoo2", "zoo3"])
            zk_stopped_event.set()
            cluster.start_zookeeper_nodes(["zoo1", "zoo2", "zoo3"])

        job = p.apply_async(zoo_restart, (zk_stopped_event,))

        zk_stopped_event.wait(90)

        node1.query(
            "INSERT INTO r SELECT number, toString(number) FROM numbers(10) SETTINGS insert_keeper_max_retries=20"
        )
        node1.query(
            "INSERT INTO r SELECT number, toString(number) FROM numbers(10, 10) SETTINGS insert_keeper_max_retries=20"
        )

        job.wait()
        p.close()
        p.join()

        assert node1.query("SELECT COUNT() FROM r") == "20\n"

    finally:
        node1.query("DROP TABLE IF EXISTS r SYNC")


@pytest.mark.parametrize(
    "engine,storage_policy",
    [
        ("ReplicatedMergeTree", "default"),
    ],
)
def test_replica_inserts_with_keeper_disconnect(
    started_cluster, engine, storage_policy
):
    try:
        node1.query(
            f"CREATE TABLE r2 (a UInt64, b String) ENGINE={engine}('/test/r2', '0') ORDER BY tuple() SETTINGS storage_policy='{storage_policy}'"
        )

        p = Pool(1)
        disconnect_event = threading.Event()

        def keeper_disconnect(node, event):
            with PartitionManager() as pm:
                pm.drop_instance_zk_connections(node)
                event.set()

        job = p.apply_async(
            keeper_disconnect,
            (
                node1,
                disconnect_event,
            ),
        )
        disconnect_event.wait(90)

        node1.query(
            "INSERT INTO r2 SELECT number, toString(number) FROM numbers(10) SETTINGS insert_keeper_max_retries=20"
        )
        node1.query(
            "INSERT INTO r2 SELECT number, toString(number) FROM numbers(10, 10) SETTINGS insert_keeper_max_retries=20"
        )

        job.wait()
        p.close()
        p.join()

        assert node1.query("SELECT COUNT() FROM r2") == "20\n"

    finally:
        node1.query("DROP TABLE IF EXISTS r2 SYNC")


@pytest.mark.parametrize(
    "engine,storage_policy",
    [
        ("ReplicatedMergeTree", "default"),
    ],
)
def test_query_timeout_with_zk_down(started_cluster, engine, storage_policy):
    try:
        node1.query(
            f"CREATE TABLE zk_down (a UInt64, b String) ENGINE={engine}('/test/zk_down', '0') ORDER BY tuple() SETTINGS storage_policy='{storage_policy}'"
        )

        cluster.stop_zookeeper_nodes(["zoo1", "zoo2", "zoo3"])

        query_id = str(uuid.uuid4())
        start_time = time.time()
        with pytest.raises(QueryRuntimeException, match="TIMEOUT_EXCEEDED"):
            # async_insert=0: max_execution_time must stop this query's own Keeper retries.
            node1.query(
                "INSERT INTO zk_down SELECT number, toString(number) FROM numbers(10) SETTINGS insert_keeper_max_retries=10000, insert_keeper_retry_max_backoff_ms=1000, max_execution_time=1, async_insert=0",
                query_id=query_id,
            )
        finish_time = time.time()
        assert finish_time - start_time < 10
        assert_inserted_synchronously(query_id)
    finally:
        cluster.start_zookeeper_nodes(["zoo1", "zoo2", "zoo3"])
        node1.query("DROP TABLE IF EXISTS zk_down SYNC")


@pytest.mark.parametrize(
    "engine,storage_policy",
    [
        ("ReplicatedMergeTree", "default"),
    ],
)
def test_retries_should_not_wait_for_global_connection(
    started_cluster, engine, storage_policy
):
    pm = PartitionManager()
    try:
        node1.query(
            f"CREATE TABLE zk_down_retries (a UInt64, b String) ENGINE={engine}('/test/zk_down', '0') ORDER BY tuple() SETTINGS storage_policy='{storage_policy}'"
        )

        cluster.stop_zookeeper_nodes(["zoo1", "zoo2", "zoo3"])
        # Apart from stopping keepers, we introduce a network delay to make connection retries slower
        # We want to check that retries are not blocked during that time
        pm.add_network_delay(node1, 1000)

        query_id = uuid.uuid4()

        with pytest.raises(QueryRuntimeException):
            node1.query(
                "INSERT INTO zk_down_retries SELECT number, toString(number) FROM numbers(10) SETTINGS insert_keeper_max_retries=10, insert_keeper_retry_max_backoff_ms=100",
                query_id=str(query_id),
            )
        pm.heal_all()
        # Use query_log for execution time since we want to ignore the network delay introduced (also in client)
        node1.query("SYSTEM FLUSH LOGS")
        res = node1.query(
            f"SELECT query_duration_ms FROM system.query_log WHERE type != 'QueryStart' AND query_id = '{query_id}'"
        )
        query_duration = int(res)
        # It should be around 1 second. 5 seconds is being generous (debug and so on). Used to take 35 seconds without the fix
        assert query_duration < 5000
    finally:
        pm.heal_all()
        cluster.start_zookeeper_nodes(["zoo1", "zoo2", "zoo3"])
        node1.query("DROP TABLE IF EXISTS zk_down_retries SYNC")


def test_ambiguous_zk_commit_query_timeout_preserves_data(started_cluster):
    query_id = str(uuid.uuid4())
    pool = Pool(1)
    job = None

    try:
        node1.query(
            "CREATE TABLE amb_timeout (a UInt64, b String) ENGINE=ReplicatedMergeTree('/test/amb_timeout', '0') ORDER BY tuple()"
        )
        node1.query(
            "SYSTEM ENABLE FAILPOINT replicated_merge_tree_commit_zk_fail_after_op"
        )
        node1.query(
            "SYSTEM ENABLE FAILPOINT replicated_merge_tree_commit_zk_fail_when_recovering_from_hw_fault"
        )
        node1.query(
            "SYSTEM ENABLE FAILPOINT replicated_merge_tree_insert_retry_pause"
        )

        # async_insert=0: the timeout must interrupt this query's own commit recovery.
        job = pool.apply_async(
            node1.query_and_get_error,
            (
                "INSERT INTO amb_timeout SELECT number, toString(number) FROM numbers(10) ORDER BY ALL "
                "SETTINGS insert_keeper_max_retries=10000, insert_keeper_retry_initial_backoff_ms=50, "
                "insert_keeper_retry_max_backoff_ms=100, max_execution_time=2, async_insert=0",
            ),
            {"query_id": query_id},
        )

        # Ensure that the Keeper `multi` was committed and its response was lost before
        # allowing `max_execution_time` to expire, so a slow CI host cannot time out the
        # query before it enters ambiguous-commit recovery.
        node1.query(
            "SYSTEM WAIT FAILPOINT replicated_merge_tree_insert_retry_pause PAUSE",
            timeout=60,
        )
        time.sleep(2.1)
        node1.query(
            "SYSTEM DISABLE FAILPOINT replicated_merge_tree_insert_retry_pause"
        )

        error = job.get(timeout=60)
        assert "TIMEOUT_EXCEEDED" in error
        assert_inserted_synchronously(query_id)

        node1.query(
            "SYSTEM DISABLE FAILPOINT replicated_merge_tree_commit_zk_fail_when_recovering_from_hw_fault"
        )
        node1.query(
            "SYSTEM DISABLE FAILPOINT replicated_merge_tree_commit_zk_fail_after_op"
        )

        # The `multi` was committed in Keeper before its response was lost. The local
        # part must remain readable and retrying the insert must be deduplicated.
        assert node1.query("SELECT count() FROM amb_timeout") == "10\n"
        node1.query(
            "INSERT INTO amb_timeout SELECT number, toString(number) FROM numbers(10) ORDER BY ALL"
        )
        assert node1.query("SELECT count() FROM amb_timeout") == "10\n"
        assert (
            node1.query(
                "SELECT lost_part_count FROM system.replicas WHERE table = 'amb_timeout'"
            )
            == "0\n"
        )
    finally:
        if job is not None and not job.ready():
            node1.query(
                f"KILL QUERY WHERE query_id = '{query_id}' ASYNC "
                "SETTINGS kill_throw_if_noop = false"
            )
        node1.query(
            "SYSTEM DISABLE FAILPOINT replicated_merge_tree_insert_retry_pause"
        )
        node1.query(
            "SYSTEM DISABLE FAILPOINT replicated_merge_tree_commit_zk_fail_when_recovering_from_hw_fault"
        )
        node1.query(
            "SYSTEM DISABLE FAILPOINT replicated_merge_tree_commit_zk_fail_after_op"
        )
        pool.close()
        pool.join()
        node1.query("DROP TABLE IF EXISTS amb_timeout SYNC")


def test_ambiguous_zk_commit_kill_preserves_data(started_cluster):
    query_id = str(uuid.uuid4())
    pool = Pool(1)
    job = None

    try:
        node1.query(
            "CREATE TABLE amb_kill (a UInt64, b String) ENGINE=ReplicatedMergeTree('/test/amb_kill', '0') ORDER BY tuple()"
        )
        node1.query(
            "SYSTEM ENABLE FAILPOINT replicated_merge_tree_commit_zk_fail_after_op"
        )
        node1.query(
            "SYSTEM ENABLE FAILPOINT replicated_merge_tree_commit_zk_fail_when_recovering_from_hw_fault"
        )
        node1.query(
            "SYSTEM ENABLE FAILPOINT replicated_merge_tree_insert_retry_pause"
        )

        # async_insert=0: KILL QUERY must interrupt this query's own commit recovery.
        job = pool.apply_async(
            node1.query_and_get_error,
            (
                "INSERT INTO amb_kill SELECT number, toString(number) FROM numbers(10) ORDER BY ALL "
                "SETTINGS insert_keeper_max_retries=10000, insert_keeper_retry_initial_backoff_ms=100, "
                "insert_keeper_retry_max_backoff_ms=200, async_insert=0",
            ),
            {"query_id": query_id},
        )

        # Pause inside the recovery iteration, after the Keeper commit response was
        # lost, so `KILL QUERY` cannot race with the initial `multi`.
        node1.query(
            "SYSTEM WAIT FAILPOINT replicated_merge_tree_insert_retry_pause PAUSE",
            timeout=60,
        )
        node1.query(f"KILL QUERY WHERE query_id = '{query_id}' ASYNC")
        node1.query(
            "SYSTEM DISABLE FAILPOINT replicated_merge_tree_insert_retry_pause"
        )

        error = job.get(timeout=60)
        assert "QUERY_WAS_CANCELLED" in error
        assert_inserted_synchronously(query_id)

        node1.query(
            "SYSTEM DISABLE FAILPOINT replicated_merge_tree_commit_zk_fail_when_recovering_from_hw_fault"
        )
        node1.query(
            "SYSTEM DISABLE FAILPOINT replicated_merge_tree_commit_zk_fail_after_op"
        )

        assert node1.query("SELECT count() FROM amb_kill") == "10\n"
        node1.query(
            "INSERT INTO amb_kill SELECT number, toString(number) FROM numbers(10) ORDER BY ALL"
        )
        assert node1.query("SELECT count() FROM amb_kill") == "10\n"
        assert (
            node1.query(
                "SELECT lost_part_count FROM system.replicas WHERE table = 'amb_kill'"
            )
            == "0\n"
        )
    finally:
        if job is not None and not job.ready():
            node1.query(
                f"KILL QUERY WHERE query_id = '{query_id}' ASYNC "
                "SETTINGS kill_throw_if_noop = false"
            )
        node1.query(
            "SYSTEM DISABLE FAILPOINT replicated_merge_tree_insert_retry_pause"
        )
        node1.query(
            "SYSTEM DISABLE FAILPOINT replicated_merge_tree_commit_zk_fail_when_recovering_from_hw_fault"
        )
        node1.query(
            "SYSTEM DISABLE FAILPOINT replicated_merge_tree_commit_zk_fail_after_op"
        )
        pool.close()
        pool.join()
        node1.query("DROP TABLE IF EXISTS amb_kill SYNC")


def test_ambiguous_zk_commit_attach_keeps_part_in_table_path(started_cluster):
    try:
        node1.query(
            "CREATE TABLE amb_attach (a UInt64, b String) ENGINE=ReplicatedMergeTree('/test/amb_attach', '0') ORDER BY tuple()"
        )
        node1.query("INSERT INTO amb_attach VALUES (1, '1'), (2, '2'), (3, '3')")
        part_name = node1.query(
            "SELECT name FROM system.parts WHERE table = 'amb_attach' AND active"
        ).strip()
        node1.query(f"ALTER TABLE amb_attach DETACH PART '{part_name}'")

        node1.query(
            "SYSTEM ENABLE FAILPOINT replicated_merge_tree_commit_zk_fail_after_op"
        )
        node1.query(
            "SYSTEM ENABLE FAILPOINT replicated_merge_tree_commit_zk_fail_when_recovering_from_hw_fault"
        )

        error = node1.query_and_get_error(
            f"ALTER TABLE amb_attach ATTACH PART '{part_name}'",
            settings={"insert_keeper_max_retries": 0},
        )
        assert "UNKNOWN_STATUS_OF_INSERT" in error

        node1.query(
            "SYSTEM DISABLE FAILPOINT replicated_merge_tree_commit_zk_fail_when_recovering_from_hw_fault"
        )
        node1.query(
            "SYSTEM DISABLE FAILPOINT replicated_merge_tree_commit_zk_fail_after_op"
        )

        assert node1.query("SELECT count() FROM amb_attach") == "3\n"
        active_part_path = node1.query(
            "SELECT path FROM system.parts WHERE table = 'amb_attach' AND active"
        )
        assert "/detached/" not in active_part_path
        assert (
            node1.query(
                "SELECT count() FROM system.detached_parts WHERE table = 'amb_attach'"
            )
            == "0\n"
        )
        assert (
            node1.query(
                "SELECT lost_part_count FROM system.replicas WHERE table = 'amb_attach'"
            )
            == "0\n"
        )
    finally:
        node1.query(
            "SYSTEM DISABLE FAILPOINT replicated_merge_tree_commit_zk_fail_when_recovering_from_hw_fault"
        )
        node1.query(
            "SYSTEM DISABLE FAILPOINT replicated_merge_tree_commit_zk_fail_after_op"
        )
        node1.query("DROP TABLE IF EXISTS amb_attach SYNC")


def test_ambiguous_zk_commit_restore_keeps_part_in_table_path(started_cluster):
    backup_name = f"Disk('backups', 'amb_restore_{uuid.uuid4().hex}')"

    try:
        node1.query(
            "CREATE TABLE amb_restore (a UInt64, b String) ENGINE=ReplicatedMergeTree('/test/amb_restore', '0') ORDER BY tuple()"
        )
        node1.query("INSERT INTO amb_restore VALUES (1, '1'), (2, '2'), (3, '3')")
        node1.query(f"BACKUP TABLE amb_restore TO {backup_name}")
        node1.query("TRUNCATE TABLE amb_restore")

        node1.query(
            "SYSTEM ENABLE FAILPOINT replicated_merge_tree_commit_zk_fail_after_op"
        )
        node1.query(
            "SYSTEM ENABLE FAILPOINT replicated_merge_tree_commit_zk_fail_when_recovering_from_hw_fault"
        )

        error = node1.query_and_get_error(
            f"RESTORE TABLE amb_restore FROM {backup_name}",
            settings={"backup_restore_keeper_max_retries": 0},
        )
        assert "UNKNOWN_STATUS_OF_INSERT" in error

        node1.query(
            "SYSTEM DISABLE FAILPOINT replicated_merge_tree_commit_zk_fail_when_recovering_from_hw_fault"
        )
        node1.query(
            "SYSTEM DISABLE FAILPOINT replicated_merge_tree_commit_zk_fail_after_op"
        )

        assert node1.query("SELECT count() FROM amb_restore") == "3\n"
        active_part_path = node1.query(
            "SELECT path FROM system.parts WHERE table = 'amb_restore' AND active"
        )
        assert "tmp_restore_" not in active_part_path
        assert (
            node1.query(
                "SELECT lost_part_count FROM system.replicas WHERE table = 'amb_restore'"
            )
            == "0\n"
        )
    finally:
        node1.query(
            "SYSTEM DISABLE FAILPOINT replicated_merge_tree_commit_zk_fail_when_recovering_from_hw_fault"
        )
        node1.query(
            "SYSTEM DISABLE FAILPOINT replicated_merge_tree_commit_zk_fail_after_op"
        )
        node1.query("DROP TABLE IF EXISTS amb_restore SYNC")
