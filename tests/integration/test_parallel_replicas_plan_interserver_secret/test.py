# With `process_query_plan_packet` off, a server accepts a query plan only over an interserver connection
# authenticated with the cluster `secret`, i.e. from another server of the cluster, and refuses one from a client.

import uuid

import pytest

from helpers.cluster import ClickHouseCluster

cluster = ClickHouseCluster(__file__)

node1 = cluster.add_instance(
    "node1", main_configs=["configs/remote_servers.xml", "configs/process_query_plan_packet.xml"], with_zookeeper=True
)
node2 = cluster.add_instance(
    "node2", main_configs=["configs/remote_servers.xml", "configs/process_query_plan_packet.xml"], with_zookeeper=True
)

PLAN_BASED_SETTINGS = {
    "enable_parallel_replicas": 2,
    "parallel_replicas_plan_based": 1,
    "max_parallel_replicas": 2,
    "automatic_parallel_replicas_mode": 0,
}


@pytest.fixture(scope="module", autouse=True)
def start_cluster():
    try:
        cluster.start()
        for replica, node in enumerate((node1, node2)):
            node.query(f"CREATE TABLE t (key UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/t', 'r{replica}') ORDER BY key")
        node1.query("INSERT INTO t SELECT number FROM numbers(100000)")
        node2.query("SYSTEM SYNC REPLICA t")
        yield cluster
    finally:
        cluster.shutdown()


def test_plan_fragment_over_cluster_with_secret():
    query_id = str(uuid.uuid4())
    assert (
        node1.query(
            "SELECT sum(key) FROM t",
            settings={**PLAN_BASED_SETTINGS, "cluster_for_parallel_replicas": "with_secret"},
            query_id=query_id,
        )
        == "4999950000\n"
    )

    # The other server ran a plan fragment, received over an interserver connection.
    node2.query("SYSTEM FLUSH LOGS query_log")
    assert (
        node2.query(
            f"SELECT interface FROM system.query_log WHERE initial_query_id = '{query_id}' "
            "AND NOT is_initial_query AND type = 'QueryFinish'"
        ).split()
        == ["TCP_Interserver"]
    )


def test_plan_fragment_over_cluster_without_secret():
    # Without a `secret`, the initiator connects to the other server as a client.
    error = node1.query_and_get_error(
        "SELECT sum(key) FROM t",
        settings={**PLAN_BASED_SETTINGS, "cluster_for_parallel_replicas": "without_secret"},
    )
    assert "SUPPORT_IS_DISABLED" in error
    # The replica names what a plan fragment of parallel replicas needs, and for which cluster.
    assert "A plan fragment of parallel replicas is accepted only from a server of a cluster with a `secret`" in error
    assert "for the cluster `without_secret`" in error


def test_plan_fragment_of_distributed_table():
    # A `Distributed` table reads with the replicas of its own cluster, so it is that cluster that needs the `secret`.
    node1.query("CREATE TABLE IF NOT EXISTS t_dist_without_secret AS t ENGINE = Distributed(without_secret, default, t)")
    node1.query("CREATE TABLE IF NOT EXISTS t_dist_with_secret AS t ENGINE = Distributed(with_secret, default, t)")

    error = node1.query_and_get_error(
        "SELECT sum(key) FROM t_dist_without_secret",
        settings={**PLAN_BASED_SETTINGS, "cluster_for_parallel_replicas": "with_secret"},
    )
    assert "SUPPORT_IS_DISABLED" in error
    assert "for the cluster `without_secret`" in error

    assert (
        node1.query(
            "SELECT sum(key) FROM t_dist_with_secret",
            settings={**PLAN_BASED_SETTINGS, "cluster_for_parallel_replicas": "without_secret"},
        ).strip()
        == str(sum(range(100000)))
    )


def test_plan_from_client():
    error = node1.query_and_get_error(
        "SELECT sum(key) FROM remote('node2', default.t)",
        settings={"serialize_query_plan": 1},
    )
    assert "SUPPORT_IS_DISABLED" in error
    assert "Reading of QueryPlan packet from a client is disabled" in error
