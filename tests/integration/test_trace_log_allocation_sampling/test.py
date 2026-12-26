import pytest

from helpers.cluster import ClickHouseCluster

cluster = ClickHouseCluster(__file__)
node = cluster.add_instance("node", main_configs=["configs/memory_sampling.xml"])


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown()


def test_trace_processing_memory_samples(started_cluster):
    query_id = "allocation-sample-workload"
    # Keep the pipeline eligible for worker threads even under memory pressure.
    node.query(
        """
        SELECT sum(c) FROM (
            SELECT concat(toString(number), repeat('q', 48)) AS k, count() AS c
            FROM numbers_mt(180000) GROUP BY k
        ) SETTINGS max_threads = 2, max_threads_min_free_memory_per_thread = 0 FORMAT Null
        """,
        query_id=query_id,
    )
    node.query("SYSTEM FLUSH LOGS trace_log")
    node.query("SYSTEM FLUSH LOGS trace_log, text_log")

    writer = int(
        node.query(
            """
            SELECT if(uniqExact(thread_id) = 1, any(thread_id), 0)
            FROM system.text_log
            WHERE logger_name = 'SystemLog (system.trace_log)'
              AND startsWith(message, 'Flushing system log,')
            """
        )
    )
    collector = int(
        node.query(
            """
            SELECT if(count() = 1, any(thread_id), 0)
            FROM system.stack_trace WHERE thread_name = 'TraceCollector'
            """
        )
    )
    assert writer and collector and writer != collector

    # The query ID alone can match setup allocations. Require `QueryPipelineEx`
    # samples to check that the query still samples allocations and frees during execution.
    # The processing thread names exclude startup samples from before the guards.
    allocations, frees, writer_samples, collector_samples = map(
        int,
        node.query(
            f"""
            WITH query_id = '{query_id}' AND thread_name = 'QueryPipelineEx' AS workload
            SELECT
                countIf(workload AND size > 0),
                countIf(workload AND size < 0),
                countIf(thread_id = {writer} AND thread_name = 'SystemLogFlush'),
                countIf(thread_id = {collector} AND thread_name = 'TraceCollector')
            FROM system.trace_log WHERE trace_type = 'MemorySample'
            """
        ).split(),
    )
    assert allocations > 0 and frees > 0
    assert (writer_samples, collector_samples) == (0, 0)
