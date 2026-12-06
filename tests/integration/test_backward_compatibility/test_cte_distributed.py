import uuid

import pytest

from helpers.cluster import CLICKHOUSE_CI_MIN_TESTED_VERSION, ClickHouseCluster

cluster = ClickHouseCluster(__file__)
node1 = cluster.add_instance("node1", with_zookeeper=False)
node2 = cluster.add_instance(
    "node2",
    with_zookeeper=False,
    image="clickhouse/clickhouse-server",
    tag=CLICKHOUSE_CI_MIN_TESTED_VERSION,
    stay_alive=True,
    with_installed_binary=True,
)


@pytest.fixture(scope="module")
def start_cluster():
    try:
        cluster.start()
        yield cluster

    finally:
        cluster.shutdown()


def test_cte_distributed(start_cluster):
    node2.query(
        """
WITH
    quantile(0.05)(cnt) as p05,
    quantile(0.95)(cnt) as p95,
    p95 - p05 as inter_percentile_range
SELECT
    sum(cnt) as total_requests,
    count() as data_points,
    inter_percentile_range
FROM (
    SELECT
        count() as cnt
    FROM remote('node{1,2}', numbers(10))
    GROUP BY number
)"""
    )

    node1.query(
        """
WITH
    quantile(0.05)(cnt) as p05,
    quantile(0.95)(cnt) as p95,
    p95 - p05 as inter_percentile_range
SELECT
    sum(cnt) as total_requests,
    count() as data_points,
    inter_percentile_range
FROM (
    SELECT
        count() as cnt
    FROM remote('node{1,2}', numbers(10))
    GROUP BY number
)"""
    )


def test_remote_stream_boundedness(start_cluster):
    # A shard sends whether its stream ends only to an initiator that knows the field.
    assert (
        node2.query(
            "SELECT count() FROM (SELECT DISTINCT number FROM remote('node{1,2}', system.numbers) LIMIT 100)",
            settings={"prefer_localhost_replica": 0},
        )
        == "100\n"
    )

    # The stream of an older shard counts as ending, so the initiator still spills.
    query_id = f"test_remote_stream_boundedness_{uuid.uuid4().hex}"
    assert (
        node1.query(
            "SELECT count() FROM (SELECT number, row_number() OVER () AS rn FROM remote('node{1,2}', numbers(1000)) LIMIT 1 BY rn % 10)",
            settings={
                "max_threads": 1,
                "max_untracked_memory": 0,
                "prefer_localhost_replica": 0,
                "max_bytes_before_external_limit_by": 1,
                "max_bytes_ratio_before_external_limit_by": 0,
            },
            query_id=query_id,
        )
        == "10\n"
    )
    node1.query("SYSTEM FLUSH LOGS query_log")
    assert (
        node1.query(
            f"SELECT ProfileEvents['ExternalLimitByWritePart'] > 0 FROM system.query_log WHERE query_id = '{query_id}' AND type = 'QueryFinish'"
        )
        == "1\n"
    )
