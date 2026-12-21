import time

import pytest
from kazoo.exceptions import NoNodeError

from helpers.cluster import ClickHouseCluster

cluster = ClickHouseCluster(__file__)

node1 = cluster.add_instance(
    "node1",
    main_configs=["configs/remote_servers.xml"],
    with_zookeeper=True,
    stay_alive=True,
)
node2 = cluster.add_instance(
    "node2", main_configs=["configs/remote_servers.xml"], with_zookeeper=True
)
node3 = cluster.add_instance(
    "node3", main_configs=["configs/remote_servers.xml"], with_zookeeper=True
)
node4 = cluster.add_instance(
    "node4",
    main_configs=["configs/remote_servers.xml"],
    with_zookeeper=True,
    stay_alive=True,
)


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster.start()
        yield cluster

    finally:
        cluster.shutdown()


def wait_for_log_count(substring, previous):
    deadline = time.monotonic() + 60
    while int(node4.count_in_log(substring)) <= previous:
        assert time.monotonic() < deadline, f"'{substring}' is not logged"
        time.sleep(0.5)


def test_ddl_worker_replicas(started_cluster):
    for replica in ["node1:9000", "node2:9000", "node3:9000", "node4:9000"]:
        # wait until the replicas path is created
        node1.query_with_retry(
            sql=f"SELECT count() FROM system.zookeeper WHERE path='/clickhouse/task_queue/replicas/{replica}'",
            check_callback=lambda result: result == 1,
        )

        result = node1.query(
            f"SELECT name, value, ephemeralOwner FROM system.zookeeper WHERE path='/clickhouse/task_queue/replicas/{replica}'"
        ).strip()
        print(f"result: {replica} {result}")

        lines = list(result.split("\n"))
        assert len(lines) == 1
        parts = list(lines[0].split("\t"))
        assert len(parts) == 3
        assert parts[0] == "active"
        assert len(parts[1]) != 0
        assert len(parts[2]) != 0

    try:
        node4.stop_clickhouse()

        # wait for node4 active path is removed
        node1.query_with_retry(
            sql="SELECT count() FROM system.zookeeper WHERE path='/clickhouse/task_queue/replicas/node4:9000'",
            check_callback=lambda result: result == 0,
        )

        result = node1.query_with_retry(
            "SELECT name, value, ephemeralOwner FROM system.zookeeper WHERE path='/clickhouse/task_queue/replicas/node4:9000'"
        ).strip()

        print(f"result: {replica} {result}")

        lines = list(result.split("\n"))
        assert len(lines) == 1
        assert len(lines[0]) == 0
    finally:
        node4.start_clickhouse()


def test_failed_claim_does_not_remove_foreign_active_node(started_cluster):
    replica_path = "/clickhouse/task_queue/replicas/node4:9000"
    active_path = f"{replica_path}/active"
    wait_msg = "replicas/node4:9000/active') already exists but it isn"
    claim_msg = f"Cannot mark a replica active: active_path={active_path}"

    zk = started_cluster.get_kazoo_client("zoo1")
    try:
        node4.stop_clickhouse()
        node1.query_with_retry(
            sql=f"SELECT count() FROM system.zookeeper WHERE path='{replica_path}'",
            check_callback=lambda result: result.strip() == "0",
        )

        # Another session owns the node, so node4 waits for it to disappear.
        zk.create(active_path, b"foreign-1", ephemeral=True)
        waits = int(node4.count_in_log(wait_msg))
        claims = int(node4.count_in_log(claim_msg))
        node4.start_clickhouse()
        wait_for_log_count(wait_msg, waits)

        # Re-create it in one step: node4 wakes up and fails to claim it.
        transaction = zk.transaction()
        transaction.delete(active_path)
        transaction.create(active_path, b"foreign-2", ephemeral=True)
        assert transaction.commit() == [True, active_path]
        wait_for_log_count(claim_msg, claims)

        # A forced kill would skip DDLWorker::shutdown, where the node is removed.
        assert node4.stop_clickhouse(stop_wait_sec=90) is True
        data, stat = zk.get(active_path)
        assert data == b"foreign-2"
        assert stat.ephemeralOwner == zk.client_id[0]
    finally:
        try:
            zk.delete(active_path)
        except NoNodeError:
            pass
        node4.start_clickhouse()
        node1.query_with_retry(
            sql=f"SELECT count() FROM system.zookeeper WHERE path='{replica_path}'",
            check_callback=lambda result: result.strip() == "1",
        )
        zk.stop()
        zk.close()


def test_failed_claim_recreates_removed_replica_dir(started_cluster):
    replica_path = "/clickhouse/task_queue/replicas/node4:9000"
    active_path = f"{replica_path}/active"
    wait_msg = "replicas/node4:9000/active') already exists but it isn"

    zk = started_cluster.get_kazoo_client("zoo1")
    try:
        node4.stop_clickhouse()
        node1.query_with_retry(
            sql=f"SELECT count() FROM system.zookeeper WHERE path='{replica_path}'",
            check_callback=lambda result: result.strip() == "0",
        )

        # Another session owns the node, so node4 waits for it to disappear.
        zk.create(active_path, b"foreign", ephemeral=True)
        waits = int(node4.count_in_log(wait_msg))
        node4.start_clickhouse()
        wait_for_log_count(wait_msg, waits)

        # Remove the dir with the node, as the stale replica cleanup of another server
        # does: node4 wakes up and its claim fails with ZNONODE.
        transaction = zk.transaction()
        transaction.delete(active_path)
        transaction.delete(replica_path)
        assert transaction.commit() == [True, True]

        server_uuid = node4.query("SELECT serverUUID()").strip().encode()
        deadline = time.monotonic() + 60
        while zk.exists(active_path) is None:
            assert time.monotonic() < deadline, "node4 did not claim its replica again"
            time.sleep(0.5)
        data, _ = zk.get(active_path)
        assert data == server_uuid
    finally:
        stat = zk.exists(active_path)
        if stat is not None and stat.ephemeralOwner == zk.client_id[0]:
            zk.delete(active_path)
        # Restart even after a pass: a test counts wait messages in node4's log before it starts node4.
        node4.restart_clickhouse()
        node1.query_with_retry(
            sql=f"SELECT count() FROM system.zookeeper WHERE path='{replica_path}'",
            check_callback=lambda result: result.strip() == "1",
        )
        zk.stop()
        zk.close()
