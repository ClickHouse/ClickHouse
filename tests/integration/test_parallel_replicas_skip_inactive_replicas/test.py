import uuid

import pytest

from helpers.cluster import ClickHouseCluster
from helpers.test_tools import assert_eq_with_retry

cluster = ClickHouseCluster(__file__)

nodes = [
    cluster.add_instance(
        f"node{i}",
        main_configs=["configs/config.xml"],
        macros={"shard": 1, "replica": i},
        with_zookeeper=True,
        stay_alive=True,
    )
    for i in (1, 2, 3)
]
node1, node2, node3 = nodes


@pytest.fixture(scope="module")
def start_cluster():
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown()


def test_inactive_replica_excluded_from_parallel_replicas(start_cluster):
    # A `Replicated` database exposes a cluster (named after the database) whose membership is the set of
    # *registered* replicas, while `is_active` (see `system.clusters`) reflects which of them are currently
    # online. This is precisely the situation the bug needs: a registered-but-inactive replica.
    #
    # The reading coordinator distributes mark segments by hashing over the number of replicas. If an inactive
    # replica is counted, its hash buckets become "phantom" segments that only the source replica can pick up,
    # producing a severe work-distribution skew. The coordinator must therefore be sized by the number of
    # *active* replicas, not the number of registered ones.
    db = "pr_db"
    for i, node in enumerate(nodes, start=1):
        node.query(
            f"CREATE DATABASE {db} ENGINE = Replicated('/test/databases/{db}', 'shard1', 'replica{i}')"
        )

    node1.query(
        f"CREATE TABLE {db}.tt (key Int64, value String) ENGINE = ReplicatedMergeTree ORDER BY key"
    )
    node1.query(
        f"INSERT INTO {db}.tt SELECT number, toString(number) FROM numbers(100000)"
    )
    # Make sure the surviving replica holds a full local copy of the data.
    node2.query(f"SYSTEM SYNC REPLICA {db}.tt")
    node3.query(f"SYSTEM SYNC REPLICA {db}.tt")

    # All three replicas are registered and active.
    assert_eq_with_retry(
        node1,
        f"SELECT count() FROM system.clusters WHERE cluster = '{db}' AND is_active = 1",
        "3\n",
    )

    # Stop one replica gracefully: it stays registered in the cluster definition but becomes inactive.
    node3.stop_clickhouse()
    try:
        assert_eq_with_retry(
            node1,
            f"SELECT count() FROM system.clusters WHERE cluster = '{db}' AND is_active = 1",
            "2\n",
            retry_count=60,
            sleep_time=1,
        )
        # The inactive replica is still part of the cluster definition.
        assert node1.query(f"SELECT count() FROM system.clusters WHERE cluster = '{db}'") == "3\n"

        # Run a query with parallel replicas over the database cluster, requesting more replicas than are
        # online so that the coordinator is sized by what is actually available. Use a data-reading query
        # (not a trivial `count()`, which `optimize_trivial_count_query` answers from metadata and thus never
        # engages parallel replicas, so the coordinator would not be created at all).
        query_id = f"inactive_{uuid.uuid4().hex}"
        result = node1.query(
            f"SELECT sum(key) FROM {db}.tt",
            query_id=query_id,
            settings={
                "enable_parallel_replicas": 1,
                # The test checks how parallel replicas are used, so the automatic mode must not decide against them.
                "automatic_parallel_replicas_mode": 0,
                "max_parallel_replicas": 3,
                "cluster_for_parallel_replicas": db,
                # Read the data: do not answer `sum` from the per-part statistics.
                "use_statistics_for_sum_avg_aggregation": 0,
            },
        )
        assert result == "4999950000\n"

        # The coordinator must be created for the 2 active replicas, not the 3 registered ones.
        assert node1.contains_in_log(
            "Creating parallel replicas coordinator with replicas_count=2"
        )
        assert not node1.contains_in_log(
            "Creating parallel replicas coordinator with replicas_count=3"
        )
        # The mark segment size heuristic must count the same 2 replicas.
        assert node1.contains_in_log(f"{{{query_id}}}.*number_of_replicas=2,")
    finally:
        node3.start_clickhouse()

    # With all 3 replicas active, `max_parallel_replicas` caps the coordinator, and the heuristic, at 2.
    assert_eq_with_retry(
        node1,
        f"SELECT count() FROM system.clusters WHERE cluster = '{db}' AND is_active = 1",
        "3\n",
        retry_count=60,
        sleep_time=1,
    )
    query_id = f"capped_{uuid.uuid4().hex}"
    result = node1.query(
        f"SELECT sum(key) FROM {db}.tt",
        query_id=query_id,
        settings={
            "enable_parallel_replicas": 1,
            "automatic_parallel_replicas_mode": 0,
            "max_parallel_replicas": 2,
            "cluster_for_parallel_replicas": db,
            "use_statistics_for_sum_avg_aggregation": 0,
        },
    )
    assert result == "4999950000\n"
    assert node1.contains_in_log(f"{{{query_id}}}.*number_of_replicas=2,")


def test_automatic_parallel_replicas_statistics_reach_replicas(start_cluster):
    # Automatic parallel replicas decide from statistics that each server measures by running a query on its own
    # once. A server that adopts parallel replicas for a query sends those statistics to the replicas, so the query
    # runs with parallel replicas the first time it comes to one of them, instead of once more on its own.
    db = "autopr_stats_db"
    for i, node in enumerate((node1, node2), start=1):
        node.query(
            f"CREATE DATABASE {db} ENGINE = Replicated('/test/databases/{db}', 'shard1', 'replica{i}')"
        )
    node1.query(
        f"CREATE TABLE {db}.t (key UInt64, value String) ENGINE = ReplicatedMergeTree ORDER BY key "
        "SETTINGS index_granularity = 8192"
    )
    node1.query(
        f"INSERT INTO {db}.t SELECT number, toString(number) FROM numbers(1000000)"
    )
    node2.query(f"SYSTEM SYNC REPLICA {db}.t")

    settings = {
        "enable_parallel_replicas": 1,
        "automatic_parallel_replicas_mode": 1,
        "max_parallel_replicas": 2,
        "cluster_for_parallel_replicas": db,
        "parallel_replicas_local_plan": 1,
        # Make the cost model favour parallel replicas on a table of this size.
        "max_threads": 1,
        "automatic_parallel_replicas_min_bytes_per_replica": 0,
    }
    query = f"SELECT key % 10 AS k, count(), sum(length(value)) FROM {db}.t GROUP BY k ORDER BY k"
    expected = node1.query(query, settings={"enable_parallel_replicas": 0})

    def run(node, name):
        query_id = f"{name}_{uuid.uuid4().hex}"
        assert node.query(query, query_id=query_id, settings=settings) == expected
        node.query("SYSTEM FLUSH LOGS query_log")
        return node.query(
            "SELECT ProfileEvents['AutoParallelReplicasApplied'], ProfileEvents['AutoParallelReplicasNoStatistics'] "
            f"FROM system.query_log WHERE query_id = '{query_id}' AND type = 'QueryFinish'"
        ).strip(), query_id

    # The first run on `node1` measures the statistics, the second decides on them.
    assert run(node1, "collect")[0] == "0\t1"
    # The local replica can read the whole table before `node2` asks for work, and then `node2` is cancelled
    # without a single response. Keep it waiting for its response instead, which carries the statistics.
    node1.query("SYSTEM ENABLE FAILPOINT parallel_replicas_wait_for_unused_replicas")
    applied, applied_query_id = run(node1, "apply")
    assert applied == "1\t0"

    # `node2` read its share of that query, and kept the statistics it was sent.
    node2.query("SYSTEM FLUSH LOGS query_log")
    assert (
        node2.query(
            "SELECT sum(ProfileEvents['AutoParallelReplicasStatisticsReceived']) FROM system.query_log "
            f"WHERE initial_query_id = '{applied_query_id}' AND type = 'QueryFinish' AND NOT is_initial_query"
        ).strip()
        == "1"
    )

    # So the first run on `node2` already decides, the same way.
    assert run(node2, "first_on_node2")[0] == "1\t0"

    for node in (node1, node2):
        node.query(f"DROP DATABASE {db} SYNC")
