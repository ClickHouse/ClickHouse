import uuid

import pytest

from helpers.cluster import ClickHouseCluster

cluster = ClickHouseCluster(__file__)
node1 = cluster.add_instance("node1", with_zookeeper=False)
node2 = cluster.add_instance("node2", with_zookeeper=False)


@pytest.fixture(scope="module")
def start_cluster():
    try:
        cluster.start()
        yield cluster

    finally:
        cluster.shutdown()


def test_log_queries_probability_one(start_cluster):
    prefix = uuid.uuid4().hex
    for i in range(100):
        node1.query(
            "SELECT 12345",
            settings={"log_queries_probability": 0.5},
            query_id=f"{prefix}_{i}",
        )

    node1.query("SYSTEM FLUSH LOGS")

    count = int(
        node1.query(
            f"SELECT count() FROM system.query_log WHERE startsWith(query_id, '{prefix}_')"
        )
    )
    assert 0 < count < 2 * 100
    assert count % 2 == 0


def test_log_queries_probability_two(start_cluster):
    # Each iteration checks an invariant (both nodes log the same number of
    # entries for the same distributed query), not a probability fraction, so
    # the count only governs how many independent chances we get to catch a
    # discrepancy. 20 iterations is plenty; 100 just multiplies CPU cost under
    # instrumentation.
    prefix = uuid.uuid4().hex
    for i in range(20):
        query_id = f"{prefix}_{i}"
        node1.query(
            "SELECT 12345 FROM remote('node2', system, one)",
            settings={"log_queries_probability": 0.5},
            query_id=query_id,
        )

        node1.query("SYSTEM FLUSH LOGS")
        node2.query("SYSTEM FLUSH LOGS")

        # `remote()` also sends `DESC TABLE system.one` to node2 under the same initial query.
        count = (
            "SELECT count() FROM system.query_log "
            f"WHERE initial_query_id = '{query_id}' AND query LIKE '%12345%'"
        )
        assert node1.query(count) == node2.query(count)
