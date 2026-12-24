import pytest

from helpers.cluster import ClickHouseCluster

cluster = ClickHouseCluster(__file__)

node1 = cluster.add_instance(
    "node1",
    main_configs=["configs/remote_servers.xml"],
    with_zookeeper=True,
    stay_alive=True,
    macros={"shard": "s1", "replica": "r1"},
)

node2 = cluster.add_instance(
    "node2",
    main_configs=["configs/remote_servers.xml"],
    with_zookeeper=True,
    macros={"shard": "s1", "replica": "r2"},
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
