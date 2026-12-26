import threading

import pytest

from helpers.cluster import ClickHouseCluster

cluster = ClickHouseCluster(__file__)

node1 = cluster.add_instance(
    "node1",
    main_configs=["configs/remote_servers.xml"],
    with_zookeeper=True,
    stay_alive=True,
    macros={"shard": "s1", "replica": "r1"},
    keeper_required_feature_flags=["check_stat"],
)

node2 = cluster.add_instance(
    "node2",
    main_configs=["configs/remote_servers.xml"],
    with_zookeeper=True,
    macros={"shard": "s1", "replica": "r2"},
    keeper_required_feature_flags=["check_stat"],
)


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster.start()
        yield cluster

    finally:
        cluster.shutdown()


@pytest.mark.parametrize(
    "before_removing_keeper_path",
    [False, True],
)
def test_drop_database_failed_on_secondary_node_before_removing_keeper_path(
    started_cluster,
    before_removing_keeper_path: bool,
):
    node1.query("DROP DATABASE IF EXISTS test SYNC")
    node2.query("DROP DATABASE IF EXISTS test SYNC")

    failpoint_name = (
        "database_replicated_drop_before_removing_keeper_failed"
        if before_removing_keeper_path
        else "database_replicated_drop_after_removing_keeper_failed"
    )
    node2.query(f"SYSTEM ENABLE FAILPOINT {failpoint_name}")

    node1.query(
        r"CREATE DATABASE test ON CLUSTER 'test_cluster' ENGINE=Replicated('/clickhouse/db/test','{shard}','{replica}')"
    )

    node1.query("CREATE TABLE test.t (x INT, y String) ENGINE=MergeTree ORDER BY x")
    assert (
        node2.query(
            "SELECT count() FROM system.tables WHERE database='test' AND name='t'"
        ).strip()
        == "1"
    )

    node2.query(f"SYSTEM DISABLE FAILPOINT {failpoint_name}")

    node1.query("DROP DATABASE test ON CLUSTER 'test_cluster' SYNC")
    node2.query(f"SYSTEM DISABLE FAILPOINT {failpoint_name}")


@pytest.mark.parametrize("second_replica", [False, True])
def test_drop_database_again_after_failure_after_removing_keeper_path(
    started_cluster, second_replica: bool
):
    db = "test_drop_again_2" if second_replica else "test_drop_again"
    failpoint_name = "database_replicated_drop_after_removing_keeper_failed"
    count_query = f"SELECT count() FROM system.databases WHERE name = '{db}'"

    node1.query(f"DROP DATABASE IF EXISTS {db} SYNC")
    node2.query(f"DROP DATABASE IF EXISTS {db} SYNC")
    node1.query(
        f"CREATE DATABASE {db} ENGINE=Replicated('/clickhouse/db/{db}', 's1', 'r1')"
    )
    if second_replica:
        node2.query(
            f"CREATE DATABASE {db} ENGINE=Replicated('/clickhouse/db/{db}', 's1', 'r2')"
        )
    node1.query(f"CREATE TABLE {db}.t (x INT) ENGINE=MergeTree ORDER BY x")

    node1.query(f"SYSTEM ENABLE FAILPOINT {failpoint_name}")
    try:
        error = node1.query_and_get_error(f"DROP DATABASE {db} SYNC")
    finally:
        node1.query(f"SYSTEM DISABLE FAILPOINT {failpoint_name}")
    assert "Injecting fault when after removing keeper path" in error

    # The failed drop removed the replica from Keeper and left the database attached.
    assert node1.query(count_query).strip() == "1"

    node1.query(f"DROP DATABASE {db} SYNC")
    assert node1.query(count_query).strip() == "0"

    if second_replica:
        # The repeated drop on node1 left the Keeper state of the other replica intact.
        assert (
            node2.query(
                f"SELECT name FROM system.zookeeper WHERE path = '/clickhouse/db/{db}/replicas' ORDER BY name"
            ).strip()
            == "s1|r2"
        )
        node2.query(f"CREATE TABLE {db}.t2 (x INT) ENGINE=MergeTree ORDER BY x")
        assert (
            node2.query(
                f"SELECT count() FROM system.tables WHERE database = '{db}' AND name = 't2'"
            ).strip()
            == "1"
        )

    node1.restart_clickhouse()
    assert node1.query(count_query).strip() == "0"

    if second_replica:
        node2.query(f"DROP DATABASE {db} SYNC")


def database_uuid(node, db):
    return node.query(f"SELECT uuid FROM system.databases WHERE name = '{db}'").strip()


def database_count(node, db):
    return node.query(f"SELECT count() FROM system.databases WHERE name = '{db}'").strip()


def keeper_path_count(node, db):
    return node.query(
        f"SELECT count() FROM system.zookeeper WHERE path = '/clickhouse/db' AND name = '{db}'"
    ).strip()


def test_drop_database_again_keeps_replacement_on_same_replica_path(started_cluster):
    zk_path = "/clickhouse/db/test_reuse"
    replicas_query = f"SELECT name, value FROM system.zookeeper WHERE path = '{zk_path}/replicas'"
    failpoint_name = "database_replicated_drop_after_removing_keeper_failed"

    node1.query("DROP DATABASE IF EXISTS test_old SYNC")
    node1.query("DROP DATABASE IF EXISTS test_new SYNC")
    node1.query(f"CREATE DATABASE test_old ENGINE=Replicated('{zk_path}', 's1', 'r1')")

    node1.query(f"SYSTEM ENABLE FAILPOINT {failpoint_name}")
    try:
        error = node1.query_and_get_error("DROP DATABASE test_old SYNC")
    finally:
        node1.query(f"SYSTEM DISABLE FAILPOINT {failpoint_name}")
    assert "Injecting fault when after removing keeper path" in error
    assert database_count(node1, "test_old") == "1"

    # Another database takes the same path, shard and replica.
    node1.query(f"CREATE DATABASE test_new ENGINE=Replicated('{zk_path}', 's1', 'r1')")
    node1.query("CREATE TABLE test_new.t (x INT) ENGINE=MergeTree ORDER BY x")
    replicas = node1.query(replicas_query)
    assert replicas.startswith("s1|r1\t")
    assert replicas.strip().endswith(database_uuid(node1, "test_new"))

    node1.query("DROP DATABASE test_old SYNC")
    assert database_count(node1, "test_old") == "0"

    # The repeated drop left the replica and the table metadata of the new database intact.
    assert node1.query(replicas_query) == replicas
    assert node1.query(f"SELECT name FROM system.zookeeper WHERE path = '{zk_path}/metadata'").strip() == "t"
    node1.query("CREATE TABLE test_new.t2 (x INT) ENGINE=MergeTree ORDER BY x")
    assert node1.query("SELECT count() FROM system.tables WHERE database = 'test_new' AND name = 't2'").strip() == "1"

    node1.query("DROP DATABASE test_new SYNC")
    assert keeper_path_count(node1, "test_reuse") == "0"


def test_drop_database_again_after_failure_before_removing_keeper_path(started_cluster):
    db = "test_dropped_mark"
    zk_path = f"/clickhouse/db/{db}"
    failpoint_name = "database_replicated_drop_before_removing_keeper_failed"

    node1.query(f"DROP DATABASE IF EXISTS {db} SYNC")
    node1.query(f"CREATE DATABASE {db} ENGINE=Replicated('{zk_path}', 's1', 'r1')")

    node1.query(f"SYSTEM ENABLE FAILPOINT {failpoint_name}")
    try:
        error = node1.query_and_get_error(f"DROP DATABASE {db} SYNC")
    finally:
        node1.query(f"SYSTEM DISABLE FAILPOINT {failpoint_name}")
    assert "Injecting fault when before removing keeper path" in error
    assert (
        node1.query(f"SELECT value FROM system.zookeeper WHERE path = '{zk_path}/replicas' AND name = 's1|r1'").strip()
        == "DROPPED"
    )

    # The replica marked by the failed attempt is still ours, so the repeated drop removes it.
    node1.query(f"DROP DATABASE {db} SYNC")
    assert database_count(node1, db) == "0"
    assert keeper_path_count(node1, db) == "0"


def test_drop_database_keeps_replacement_created_during_drop(started_cluster):
    zk_path = "/clickhouse/db/test_race"
    replica_query = (
        f"SELECT value, czxid, version FROM system.zookeeper WHERE path = '{zk_path}/replicas' AND name = 's1|r1'"
    )
    failpoint_name = "database_replicated_drop_pause_before_marking_replica"

    # Only ClickHouse Keeper with `CHECK_STAT` can tell a node created again from the node that was read.
    assert (
        node1.query(
            "SELECT has(enabled_feature_flags, 'CHECK_STAT') FROM system.zookeeper_connection WHERE name = 'default'"
        ).strip()
        == "1"
    )

    for node in [node1, node2]:
        node.query("DROP DATABASE IF EXISTS test_race SYNC")
        node.query("DROP DATABASE IF EXISTS test_race_new SYNC")
    node1.query(f"CREATE DATABASE test_race ENGINE=Replicated('{zk_path}', 's1', 'r1')")

    results = {}
    drop_thread = threading.Thread(
        target=lambda: results.update(drop=node1.query_and_get_answer_with_error("DROP DATABASE test_race SYNC"))
    )
    node1.query(f"SYSTEM ENABLE FAILPOINT {failpoint_name}")
    try:
        drop_thread.start()
        # The drop has read its replica node and waits before marking it.
        node1.query(f"SYSTEM WAIT FAILPOINT {failpoint_name} PAUSE", timeout=60)

        # The replica is removed and another database is created on the same path, shard and replica.
        node2.query(f"SYSTEM DROP DATABASE REPLICA 'r1' FROM SHARD 's1' FROM ZKPATH '{zk_path}'")
        node1.query(f"CREATE DATABASE test_race_new ENGINE=Replicated('{zk_path}', 's1', 'r1')")
        node1.query("CREATE TABLE test_race_new.t (x INT) ENGINE=MergeTree ORDER BY x")
        replica = node1.query(replica_query)
        assert replica.split("\t")[0].endswith(database_uuid(node1, "test_race_new"))
    finally:
        node1.query(f"SYSTEM DISABLE FAILPOINT {failpoint_name}")
        drop_thread.join(timeout=120)
    assert not drop_thread.is_alive()
    assert results["drop"] == ("", "")
    assert database_count(node1, "test_race") == "0"

    # The drop left the replica node and the table metadata of the new database intact.
    assert node1.query(replica_query) == replica
    assert node1.query(f"SELECT name FROM system.zookeeper WHERE path = '{zk_path}/metadata'").strip() == "t"
    node1.query("CREATE TABLE test_race_new.t2 (x INT) ENGINE=MergeTree ORDER BY x")
    assert node1.query("SELECT count() FROM system.tables WHERE database = 'test_race_new' AND name = 't2'").strip() == "1"

    node1.query("DROP DATABASE test_race_new SYNC")
    assert keeper_path_count(node1, "test_race") == "0"


def test_drop_database_keeps_replacement_created_before_removal(started_cluster):
    zk_path = "/clickhouse/db/test_race2"
    replica_path = f"{zk_path}/replicas/s1|r1"
    replica_query = (
        f"SELECT value, czxid, version FROM system.zookeeper WHERE path = '{zk_path}/replicas' AND name = 's1|r1'"
    )
    failpoint_name = "database_replicated_drop_pause_before_removing_replica"

    # Only ClickHouse Keeper with `CHECK_STAT` can tell a node created again from the node that was read.
    assert (
        node1.query(
            "SELECT has(enabled_feature_flags, 'CHECK_STAT') FROM system.zookeeper_connection WHERE name = 'default'"
        ).strip()
        == "1"
    )

    for node in [node1, node2]:
        node.query("DROP DATABASE IF EXISTS test_race2 SYNC")
        node.query("DROP DATABASE IF EXISTS test_race2_new SYNC")
    node1.query(f"CREATE DATABASE test_race2 ENGINE=Replicated('{zk_path}', 's1', 'r1')")

    results = {}
    drop_thread = threading.Thread(
        target=lambda: results.update(drop=node1.query_and_get_answer_with_error("DROP DATABASE test_race2 SYNC"))
    )
    zk = started_cluster.get_kazoo_client("zoo1")
    node1.query(f"SYSTEM ENABLE FAILPOINT {failpoint_name}")
    try:
        drop_thread.start()
        # The drop has marked its replica node dropped and listed its children.
        node1.query(f"SYSTEM WAIT FAILPOINT {failpoint_name} PAUSE", timeout=60)

        # The replica is removed and another database is created on the same path, shard and replica.
        node2.query(f"SYSTEM DROP DATABASE REPLICA 'r1' FROM SHARD 's1' FROM ZKPATH '{zk_path}'")
        node1.query(f"CREATE DATABASE test_race2_new ENGINE=Replicated('{zk_path}', 's1', 'r1')")
        node1.query("CREATE TABLE test_race2_new.t (x INT) ENGINE=MergeTree ORDER BY x")
        # Its shutdown removes its `active` node, so its replica node has the children that the drop listed.
        node1.query("DETACH DATABASE test_race2_new")

        # The replacement gets the version that the drop expects, as a host ID update of `initDatabaseReplica` gives it.
        value, _ = zk.get(replica_path)
        zk.set(replica_path, value)
        assert zk.exists(replica_path).version == 1
        replica = node1.query(replica_query)
    finally:
        node1.query(f"SYSTEM DISABLE FAILPOINT {failpoint_name}")
        drop_thread.join(timeout=120)
        zk.stop()
        zk.close()
    assert not drop_thread.is_alive()
    assert results["drop"] == ("", "")
    assert database_count(node1, "test_race2") == "0"

    # The drop left the replica node and the table metadata of the new database intact.
    assert node1.query(replica_query) == replica
    assert node1.query(f"SELECT name FROM system.zookeeper WHERE path = '{zk_path}/metadata'").strip() == "t"
    node1.query("ATTACH DATABASE test_race2_new")
    node1.query("CREATE TABLE test_race2_new.t2 (x INT) ENGINE=MergeTree ORDER BY x")
    assert node1.query("SELECT count() FROM system.tables WHERE database = 'test_race2_new' AND name = 't2'").strip() == "1"

    node1.query("DROP DATABASE test_race2_new SYNC")
    assert keeper_path_count(node1, "test_race2") == "0"


def test_drop_database_removes_replica_when_child_vanishes(started_cluster):
    zk_path = "/clickhouse/db/test_vanish"
    failpoint_name = "database_replicated_drop_pause_before_removing_replica"

    node1.query("DROP DATABASE IF EXISTS test_vanish SYNC")
    node1.query(f"CREATE DATABASE test_vanish ENGINE=Replicated('{zk_path}', 's1', 'r1')")

    results = {}
    drop_thread = threading.Thread(
        target=lambda: results.update(drop=node1.query_and_get_answer_with_error("DROP DATABASE test_vanish SYNC"))
    )
    zk = started_cluster.get_kazoo_client("zoo1")
    node1.query(f"SYSTEM ENABLE FAILPOINT {failpoint_name}")
    try:
        drop_thread.start()
        # The drop has marked its replica node dropped and listed its children.
        node1.query(f"SYSTEM WAIT FAILPOINT {failpoint_name} PAUSE", timeout=60)

        # Stands in for the ephemeral `active` node of an expired session, which Keeper removes on its own.
        zk.delete(f"{zk_path}/replicas/s1|r1/digest")
    finally:
        node1.query(f"SYSTEM DISABLE FAILPOINT {failpoint_name}")
        drop_thread.join(timeout=120)
        zk.stop()
        zk.close()
    assert not drop_thread.is_alive()
    assert results["drop"] == ("", "")
    assert database_count(node1, "test_vanish") == "0"

    # The drop removed the replica and, as the last replica, the database path.
    assert keeper_path_count(node1, "test_vanish") == "0"
