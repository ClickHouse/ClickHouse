"""
Distributed plans of a released server run on workers of the current build. An upgrade upgrades the workers first, so they
have to read the tasks, the plans and the exchanged data of the release before them, and the released server has to read
their status replies and results.
"""

import uuid

import pytest

from helpers.cluster import ClickHouseCluster

cluster = ClickHouseCluster(__file__)

initiator = cluster.add_instance(
    "initiator",
    image="clickhouse/clickhouse-server",
    # The tag without a suffix is an image without a shell, which the entrypoint of the tests needs.
    tag="26.12-ubuntu",
    with_installed_binary=True,
    main_configs=["configs/config.d/stateless_worker.xml"],
)
worker1 = cluster.add_instance(
    "worker1", main_configs=["configs/config.d/stateless_worker.xml"]
)
worker2 = cluster.add_instance(
    "worker2", main_configs=["configs/config.d/stateless_worker.xml"]
)

WORKERS = [worker1, worker2]

DISTRIBUTED_SETTINGS = ", ".join(
    [
        "make_distributed_plan = 1",
        "distributed_plan_fallback_to_local_execution = 0",
        "distributed_plan_default_reader_bucket_count = 2",
        "distributed_plan_default_shuffle_join_bucket_count = 2",
        "distributed_plan_max_rows_to_broadcast = 0",
        "distributed_plan_force_shuffle_aggregation = 1",
        "enable_join_runtime_filters = 1",
    ]
)


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster.start()
        # The workers read their own copy of the table, so every server holds the same part.
        for node in [initiator, *WORKERS]:
            node.query(
                "CREATE TABLE t (id UInt64, k UInt32, s String) ENGINE = MergeTree ORDER BY id"
            )
            node.query(
                "INSERT INTO t SELECT number, number % 1000, toString(number) FROM numbers(100000)"
            )
        yield cluster
    finally:
        cluster.shutdown()


@pytest.mark.parametrize(
    "query",
    [
        pytest.param("SELECT count(), sum(id) FROM t WHERE s LIKE '%7%'", id="read"),
        pytest.param(
            "SELECT k, uniqExact(s), avg(id) FROM t GROUP BY k ORDER BY k",
            id="shuffle_aggregation",
        ),
        pytest.param(
            "SELECT count(), sum(l.id), max(r.s) FROM t AS l JOIN t AS r ON l.id = r.k WHERE r.id < 50000",
            id="shuffle_join",
        ),
        pytest.param("SELECT s, id FROM t ORDER BY s DESC LIMIT 10", id="sort"),
    ],
)
def test_released_initiator(started_cluster, query):
    expected = initiator.query(f"{query} SETTINGS make_distributed_plan = 0")

    query_id = str(uuid.uuid4())
    result = initiator.query(
        f"{query} SETTINGS {DISTRIBUTED_SETTINGS}", query_id=query_id
    )
    assert result == expected

    # Both workers ran tasks of the query.
    for worker in WORKERS:
        worker.query("SYSTEM FLUSH LOGS query_log")
        finished_tasks = worker.query(
            f"SELECT count() FROM system.query_log WHERE type = 'QueryFinish' AND initial_query_id = '{query_id}'"
        )
        assert int(finished_tasks) > 0, worker.name
