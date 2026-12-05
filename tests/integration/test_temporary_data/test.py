# pylint: disable=unused-argument
# pylint: disable=redefined-outer-name

import signal
import uuid

import pytest

from helpers.cluster import ClickHouseCluster
from helpers.test_tools import assert_eq_with_retry, wait_condition

cluster = ClickHouseCluster(__file__)

node = cluster.add_instance(
    "node",
    stay_alive=True,
)

node_distinct = cluster.add_instance(
    "node_distinct",
    main_configs=["configs/processors_profile_log.xml"],
    stay_alive=True,
)


@pytest.fixture(scope="module")
def start_cluster():
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown()


def test_tmp_data_no_leftovers(start_cluster):
    q = node.get_query_request

    settings = {
        "max_bytes_ratio_before_external_group_by": 0,
        "max_bytes_ratio_before_external_sort": 0,
        "max_bytes_ratio_before_external_distinct": 0,
        "max_bytes_ratio_before_external_set": 0,
        "max_bytes_before_external_group_by": "10K",
        "max_bytes_before_external_sort": "10K",
        "max_bytes_before_external_distinct": "10K",
        "max_bytes_before_external_set": "10K",
        "join_algorithm": "grace_hash",
        # Spilling is driven by the byte threshold; `max_bytes_in_join` is a hard cap.
        "max_bytes_before_external_join": "20K",
        "grace_hash_join_initial_buckets": "16",
    }

    # Run some queries in the background to generate temporary data
    q(
        "SELECT ignore(*) FROM numbers(10 * 1024 * 1024) ORDER BY sipHash64(number)",
        settings=settings,
    )
    # These never finish, so they still hold their temporary files at the kill. A `DISTINCT` over a source
    # that never ends stays in memory, so its input has an end, far beyond the point where the test kills it.
    unbounded = {
        "ExternalAggregationCompressedBytes": "SELECT * FROM system.numbers GROUP BY ALL",
        "ExternalDistinctCompressedBytes": "SELECT DISTINCT * FROM numbers(1000000000000000) SETTINGS max_rows_to_read = 0",
        "ExternalSetCompressedBytes": "SELECT count() FROM numbers(10) WHERE number IN (SELECT number FROM system.numbers)",
    }
    query_ids = {event: str(uuid.uuid4()) for event in unbounded}
    for event, query in unbounded.items():
        q(query, query_id=query_ids[event], settings=settings)
    # Spills, then fails with "Too many grace hash join buckets", so it is not waited on
    q(
        "SELECT * FROM system.numbers as t1 JOIN system.numbers as t2 USING (number)",
        settings=settings,
    )

    def temporary_files():
        return set(node.exec_in_container(["ls", "-1", "/var/lib/clickhouse/tmp/"]).split())

    try:
        # Wait until each never-ending query has written temporary data to disk
        for event, query_id in query_ids.items():
            assert_eq_with_retry(
                node,
                f"SELECT ProfileEvents['{event}'] > 0 FROM system.processes WHERE query_id = '{query_id}'",
                "1",
                retry_count=100,
                sleep_time=0.1,
            )
    finally:
        # Hard kill the node and record the temporary files it left behind
        node.stop_clickhouse(kill=True)
        leftovers = temporary_files()
        node.start_clickhouse()

    assert leftovers, "The killed server left no temporary files"
    # The restarted server can already have temporary files of its own (e.g. a vertical merge)
    survivors = temporary_files() & leftovers
    assert not survivors, f"Temporary files survived the restart: {sorted(survivors)}"


def test_set_cancellation_releases_temporary_data(start_cluster):
    metric_query = "SELECT value FROM system.metrics WHERE metric = 'TemporaryFilesForSet'"
    baseline_metric = node.query(metric_query)

    def temporary_files():
        return node.exec_in_container(["ls", "-1", "/var/lib/clickhouse/tmp/"])

    baseline_files = temporary_files()
    query_id = str(uuid.uuid4())
    # The subquery never ends, so the set on disk keeps receiving keys until the query is killed.
    request = node.get_query_request(
        "SELECT count() FROM numbers(10) WHERE number IN (SELECT number FROM system.numbers) FORMAT Null",
        query_id=query_id,
        settings={
            "max_threads": 1,
            "max_bytes_before_external_set": "1M",
            "max_bytes_ratio_before_external_set": 0,
            "max_untracked_memory": 0,
        },
    )
    try:
        # Wait until the set has written temporary data before cancelling the query.
        assert_eq_with_retry(
            node,
            "SELECT ProfileEvents['SetsSpilledToDisk'] = 1 AND ProfileEvents['ExternalSetWritePart'] > 0"
            " AND ProfileEvents['ExternalSetCompressedBytes'] > 0"
            f" FROM system.processes WHERE query_id = '{query_id}'",
            "1",
            retry_count=100,
            sleep_time=0.1,
        )
    finally:
        node.query(f"KILL QUERY WHERE query_id = '{query_id}' SYNC")

    error = request.get_error()
    assert "QUERY_WAS_CANCELLED" in error, error
    assert_eq_with_retry(
        node,
        f"SELECT count() FROM system.processes WHERE query_id = '{query_id}'",
        "0",
    )
    assert_eq_with_retry(node, metric_query, baseline_metric)
    wait_condition(
        temporary_files,
        lambda files: files == baseline_files,
        max_attempts=100,
        delay=0.1,
    )


@pytest.mark.parametrize("cancel_stage", ["writing", "extraction"])
def test_distinct_cancellation_releases_temporary_data(start_cluster, cancel_stage):
    metric_query = "SELECT value FROM system.metrics WHERE metric = 'TemporaryFilesForDistinct'"
    baseline_metric = node_distinct.query(metric_query)

    def temporary_files():
        return node_distinct.exec_in_container(["ls", "-1", "/var/lib/clickhouse/tmp/"])

    baseline_files = temporary_files()
    query_id = str(uuid.uuid4())
    # A `DISTINCT` over a source that never ends stays in memory, so the input has an end, far beyond the
    # point where the test cancels the query.
    query = "SELECT DISTINCT number FROM numbers(1000000000000000) FORMAT Null"
    settings = {
        "max_threads": 1,
        "max_rows_to_read": 0,
        "max_bytes_before_external_distinct": "1M",
        "max_bytes_ratio_before_external_distinct": 0,
        "max_untracked_memory": 0,
    }
    during_extraction = cancel_stage == "extraction"
    failpoint = "external_group_limit_seen_run_prepared_pause"
    if during_extraction:
        # Small input blocks populate the set before spilling. Its retained keys exceed the 16 MiB
        # run target, leaving the extractor and arena alive alongside the pending file run.
        query = (
            "SELECT DISTINCT concat(toString(number), repeat('x', 512)) AS k "
            "FROM numbers(131072) FORMAT Null"
        )
        settings.update(
            max_block_size=4096,
            max_bytes_before_external_distinct="128M",
            optimize_distinct_in_order=0,
        )
        node_distinct.query(f"SYSTEM ENABLE FAILPOINT {failpoint}")

    try:
        request = node_distinct.get_query_request(query, query_id=query_id, settings=settings)
        if during_extraction:
            # Bound the blocking wait so a failpoint that is never reached fails the test.
            node_distinct.query(f"SYSTEM WAIT FAILPOINT {failpoint} PAUSE", timeout=60)
        else:
            # Wait until temporary data is written before cancelling the query.
            assert_eq_with_retry(
                node_distinct,
                "SELECT ProfileEvents['ExternalDistinctWritePart'] > 0"
                " AND ProfileEvents['ExternalDistinctCompressedBytes'] > 0"
                f" FROM system.processes WHERE query_id = '{query_id}'",
                "1",
                retry_count=100,
                sleep_time=0.1,
            )
    finally:
        try:
            # A paused processor cannot finish until the failpoint is released, so cancel asynchronously.
            kill_mode = "ASYNC" if during_extraction else "SYNC"
            node_distinct.query(f"KILL QUERY WHERE query_id = '{query_id}' {kill_mode}")
        finally:
            if during_extraction:
                node_distinct.query(f"SYSTEM DISABLE FAILPOINT {failpoint}")

    error = request.get_error()
    assert "QUERY_WAS_CANCELLED" in error, error
    assert_eq_with_retry(
        node_distinct,
        f"SELECT count() FROM system.processes WHERE query_id = '{query_id}'",
        "0",
    )
    assert_eq_with_retry(node_distinct, metric_query, baseline_metric)
    wait_condition(
        temporary_files,
        lambda files: files == baseline_files,
        max_attempts=100,
        delay=0.1,
    )


def test_distinct_partial_cancellation_drains_seen_run(start_cluster):
    query_id = str(uuid.uuid4())
    failpoint = "external_group_limit_seen_run_prepared_pause"
    unique_keys = 131072
    branch = (
        "SELECT concat(toString(if(number % 2, intDiv(number, 2), 0)), repeat('x', 1024)) AS k "
        f"FROM numbers({2 * unique_keys})"
    )
    settings = {
        "max_threads": 1,
        "max_block_size": 1024,
        "max_bytes_before_external_distinct": "128M",
        "max_bytes_ratio_before_external_distinct": 0,
        "max_untracked_memory": 0,
        "optimize_distinct_in_order": 0,
        "partial_result_on_first_cancel": 1,
        "interactive_delay": 1000,
        "log_processors_profiles": 1,
    }

    # Single-threaded `UNION DISTINCT` sends both branches directly to the final distinct processor.
    # The threshold leaves room to populate the set before spilling, and the unique keys exceed that
    # budget. Its seen run spans multiple blocks, and every input block repeats key zero,
    # which hashing has already emitted before cancellation.
    node_distinct.query(f"SYSTEM ENABLE FAILPOINT {failpoint}")
    try:
        request = node_distinct.get_query_request(
            f"{branch} UNION DISTINCT {branch}", query_id=query_id, settings=settings, timeout=60
        )
        node_distinct.query(f"SYSTEM WAIT FAILPOINT {failpoint} PAUSE", timeout=30)
        request.process.send_signal(signal.SIGINT)
        node_distinct.wait_for_log_line(
            rf"\{{{query_id}\}}.*Received 'Cancel' packet from the client, returning partial result",
            timeout=20,
        )
        node_distinct.query(f"SYSTEM DISABLE FAILPOINT {failpoint}")
        rows = request.get_answer().splitlines()
    finally:
        node_distinct.query(f"SYSTEM DISABLE FAILPOINT {failpoint}")
        node_distinct.query(
            f"KILL QUERY WHERE query_id = '{query_id}' SYNC "
            "SETTINGS kill_throw_if_noop = false"
        )

    assert 0 < len(rows) < unique_keys
    assert len(rows) == len(set(rows))

    # Sources registered after the partial-result request must drain the complete seen run.
    node_distinct.query("SYSTEM FLUSH LOGS processors_profile_log")
    written, read, tail = map(
        int,
        node_distinct.query(
            "SELECT sumIf(input_rows, name = 'BufferingToFileSink'), "
            "sumIf(output_rows, name = 'BufferingFromFileSource'), "
            "sumIf(output_rows, name = 'MergeSorterSource') "
            f"FROM system.processors_profile_log WHERE query_id = '{query_id}'"
        ).split(),
    )
    assert written > settings["max_block_size"]
    assert read == written
    assert tail > 0


@pytest.mark.parametrize("operation", ["sort", "distinct"])
@pytest.mark.parametrize("fan_in", [0, 2])
def test_external_merge_removed_processor_profiles(start_cluster, operation, fan_in):
    query_id = str(uuid.uuid4())
    source = (
        "SELECT number AS k FROM numbers(8192) ORDER BY cityHash64(k)"
        if operation == "sort"
        else "SELECT DISTINCT number AS k FROM numbers(8192)"
    )
    settings = {
        "max_threads": 1,
        "max_block_size": 1024,
        "max_untracked_memory": 0,
        "max_bytes_before_external_sort": 1,
        "max_bytes_ratio_before_external_sort": 0,
        "max_bytes_before_external_distinct": 1,
        "max_bytes_ratio_before_external_distinct": 0,
        "max_external_merge_fan_in": fan_in,
        "allow_preliminary_distinct_abandoning": 0,
        "optimize_distinct_in_order": 0,
        "query_plan_remove_redundant_sorting": 0,
        "log_processors_profiles": 1,
    }
    assert (
        node_distinct.query(
            f"SELECT count(), sum(k) FROM ({source})", query_id=query_id, settings=settings
        )
        == "8192\t33550336\n"
    )
    node_distinct.query("SYSTEM FLUSH LOGS processors_profile_log")

    # Every file is read completely. Initial writers and intermediate merge processors are removed
    # during execution, but their final row counts must remain in `system.processors_profile_log`.
    written, read, profiles, unique_profiles = map(
        int,
        node_distinct.query(
            "SELECT sumIf(input_rows, name = 'BufferingToFileSink'), "
            "sumIf(output_rows, name = 'BufferingFromFileSource'), "
            "count(), uniqExact(processor_uniq_id) "
            f"FROM system.processors_profile_log WHERE query_id = '{query_id}'"
        ).split(),
    )
    assert written == read
    assert profiles == unique_profiles
    if fan_in:
        assert written > 8192
    else:
        assert written == 8192
