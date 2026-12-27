import time
import urllib.parse
import uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest
import requests

from helpers.cluster import ClickHouseCluster
from helpers.test_tools import assert_eq_with_retry

cluster = ClickHouseCluster(__file__)

node = cluster.add_instance(
    "node",
    main_configs=["configs/prometheus.xml", "configs/local_shard_cluster.xml", "configs/query_thread_log.xml"],
    user_configs=["configs/allow_experimental_time_series_table.xml"],
)

# A multiple of the split interval, so the chunk boundaries below are known.
H = 1699999200
INTERVAL = 3600


@pytest.fixture(scope="module", autouse=True)
def start_cluster():
    try:
        cluster.start()
        node.query("CREATE TABLE prometheus ENGINE = TimeSeries")
        # Nine hours of samples every 15 seconds; host2/idle resets, host3 has node_load1 only from H + 2h to H + 3h.
        node.query(
            "INSERT INTO prometheus (metric_name, tags, samples)"
            " SELECT 'node_cpu_seconds_total', map('instance', concat('host', toString(h)), 'mode', mode),"
            f" arrayMap(i -> (toDateTime64({H - 3600} + i * 15, 3),"
            " toFloat64(if(h = 2 AND mode = 'idle' AND i >= 1000, i - 1000, i) * (h + indexOf(['idle', 'user', 'system'], mode)) * 1.5)),"
            " range(2160))"
            " FROM (SELECT number + 1 AS h FROM numbers(3)) ARRAY JOIN ['idle', 'user', 'system'] AS mode"
        )
        node.query(
            "INSERT INTO prometheus (metric_name, tags, samples)"
            " SELECT 'node_load1', map('instance', concat('host', toString(h))),"
            f" arrayMap(i -> (toDateTime64({H - 3600} + i * 15, 3), ((i * 7 + h * 13) % 50) / 10),"
            " if(h = 3, range(720, 960), range(2160)))"
            " FROM (SELECT number + 1 AS h FROM numbers(3))"
        )
        yield cluster
    finally:
        cluster.shutdown()


def send_query_range(query, start, end, step, params=None, query_id=None):
    # One thread makes the order of floating-point sums, and so the response bytes, deterministic.
    url_params = {"query": query, "start": start, "end": end, "step": step, "max_threads": 1}
    url_params.update(params or {})
    url = f"http://{node.ip_address}:9093/api/v1/query_range?{urllib.parse.urlencode(url_params)}"
    return requests.get(url, headers={"X-ClickHouse-Query-Id": query_id} if query_id else {})


def query_range(query, start, end, step, params=None, query_id=None):
    response = send_query_range(query, start, end, step, params, query_id)
    assert response.status_code == 200, response.text
    return response.text


def assert_executed_queries(query_id, expected):
    # The unsplit query writes its query_log row after sending the response, so the row can come later.
    node.query("SYSTEM FLUSH LOGS query_log")
    assert_eq_with_retry(
        node,
        f"SELECT count() FROM system.query_log WHERE query_id = '{query_id}' AND type = 'QueryFinish'",
        f"{expected}\n",
        retry_count=30,
        sleep_time=1,
    )


def get_query_cache_hits():
    return int(node.query("SELECT sum(value) FROM system.events WHERE event = 'QueryCacheHits'"))


QUERIES = [
    "sum by (mode) (rate(node_cpu_seconds_total[5m]))",
    "rate(node_cpu_seconds_total[5m])",
    "avg_over_time(node_load1[10m])",
    "max_over_time(rate(node_cpu_seconds_total[5m])[30m:1m])",
    "node_load1 offset 30m",
    "scalar(sum(node_load1))",
]

# (start, end, step, number of chunks)
RANGES = [
    # Aligned to the interval: the last chunk holds only `end`.
    (H, H + 6 * 3600, 60, 7),
    # Not aligned: the chunks start at H + 3634, H + 7234, H + 10834, H + 14434, H + 18034.
    (H + 1234, H + 5 * 3600 + 777, 60, 6),
    # The step doesn't divide the interval: the chunks start at H + 3754, H + 7534, H + 10894, H + 14674, H + 18034.
    (H + 1234, H + 5 * 3600 + 777, 420, 6),
    # The step is longer than the interval: one step per chunk.
    (H, H + 6 * 3600, 5400, 5),
    # Shorter than the interval, so not split.
    (H, H + 3000, 60, 1),
]


@pytest.mark.parametrize("query", QUERIES)
@pytest.mark.parametrize("start, end, step, num_chunks", RANGES)
def test_split_query_matches_unsplit(query, start, end, step, num_chunks):
    expected = query_range(query, start, end, step)
    assert '"result":[]' not in expected

    query_id = f"range-split-{uuid.uuid4()}"
    params = {"promql_range_query_split_interval": INTERVAL}
    assert query_range(query, start, end, step, params, query_id) == expected
    assert_executed_queries(query_id, num_chunks)


# `@ start()` and `step()` depend on the whole evaluation range: a chunk would see its own.
@pytest.mark.parametrize("query", ["node_load1 @ start()", "step()"])
def test_whole_range_query_is_not_split(query):
    expected = query_range(query, H, H + 6 * 3600, 60)

    query_id = f"range-split-{uuid.uuid4()}"
    params = {"promql_range_query_split_interval": INTERVAL}
    assert query_range(query, H, H + 6 * 3600, 60, params, query_id) == expected
    assert_executed_queries(query_id, 1)


# The parameter of a step-invariant aggregation is read at the first step of the whole query, so a chunk would read it
# at its own first step: topk(time() / 3600, vector(1)) is empty at step 0 but non-empty at later steps.
def test_step_invariant_aggregation_with_time_varying_parameter_is_not_split():
    query = "topk(time() / 3600, vector(1))"
    expected = query_range(query, 0, 7200, 3600)
    assert '"result":[]' in expected

    query_id = f"range-split-{uuid.uuid4()}"
    params = {"promql_range_query_split_interval": INTERVAL}
    assert query_range(query, 0, 7200, 3600, params, query_id) == expected
    assert_executed_queries(query_id, 1)


# A constant parameter is read at the same value at every step, so such a query is still split.
def test_step_invariant_aggregation_with_constant_parameter_is_split():
    query = "topk(2, vector(1))"
    expected = query_range(query, H, H + 6 * 3600, 60)
    assert '"result":[]' not in expected

    query_id = f"range-split-{uuid.uuid4()}"
    params = {"promql_range_query_split_interval": INTERVAL}
    assert query_range(query, H, H + 6 * 3600, 60, params, query_id) == expected
    assert_executed_queries(query_id, 7)


@pytest.mark.parametrize(
    "start, end, step",
    [
        # The chunk boundaries must not overflow.
        (H, H + 6 * 3600, "106751991167d"),
        # Too many steps for one query.
        (0, 9000000000000, 60),
    ],
)
def test_split_query_fails_like_unsplit(start, end, step):
    expected = send_query_range("node_load1", start, end, step)
    params = {"promql_range_query_split_interval": INTERVAL}
    response = send_query_range("node_load1", start, end, step, params)
    assert response.status_code == expected.status_code == 400
    assert response.text == expected.text


def test_old_chunks_come_from_query_cache():
    node.query("SYSTEM DROP QUERY CACHE")
    query = "sum by (mode) (rate(node_cpu_seconds_total[5m]))"
    start, end, step = H + 1234, H + 5 * 3600 + 777, 60
    expected = query_range(query, start, end, step)

    # Six chunks; the first and the last ones don't cover a whole interval, and the fifth one ends later than now() - min_age.
    min_age = int(time.time()) - (H + 4 * 3600 + 1800)
    params = {
        "promql_range_query_split_interval": INTERVAL,
        "promql_range_query_cache_min_age": min_age,
        "query_cache_ttl": 3600,
    }
    assert query_range(query, start, end, step, params) == expected
    assert int(node.query("SELECT count() FROM system.query_cache")) == 3

    # The chunks are found in the query cache although min_age differs.
    params["promql_range_query_cache_min_age"] = min_age + 60
    hits = get_query_cache_hits()
    assert query_range(query, start, end, step, params) == expected
    assert get_query_cache_hits() == hits + 3
    assert int(node.query("SELECT count() FROM system.query_cache")) == 3


def test_negative_offset_is_not_cached():
    node.query("SYSTEM DROP QUERY CACHE")
    query = "node_load1 offset -10m"
    expected = query_range(query, H, H + 6 * 3600, 60)

    params = {
        "promql_range_query_split_interval": INTERVAL,
        "promql_range_query_cache_min_age": 600,
        "query_cache_ttl": 3600,
    }
    assert query_range(query, H, H + 6 * 3600, 60, params) == expected
    assert int(node.query("SELECT count() FROM system.query_cache")) == 0


@pytest.mark.parametrize(
    "query",
    ["sum by (mode) (rate(node_cpu_seconds_total[5m]))", "node_load1 offset -10m", f"node_load1 @ {H + 3600}"],
)
def test_use_query_cache_of_request_caches_no_chunk(query):
    node.query("SYSTEM DROP QUERY CACHE")
    expected = query_range(query, H, H + 6 * 3600, 60)

    # promql_range_query_cache_min_age is 0, so no chunk is cached.
    params = {
        "promql_range_query_split_interval": INTERVAL,
        "use_query_cache": 1,
        "query_cache_nondeterministic_function_handling": "save",
        "query_cache_ttl": 3600,
    }
    assert query_range(query, H, H + 6 * 3600, 60, params) == expected
    assert int(node.query("SELECT count() FROM system.query_cache")) == 0


@pytest.mark.parametrize(
    "user",
    [
        # The profile of the user turns use_query_cache on, so the request turning it off is a real change.
        "range_split_query_cache",
        # use_query_cache is already off, so the request turning it off doesn't change its value.
        "default",
    ],
)
def test_use_query_cache_0_of_request_caches_no_chunk(user):
    node.query("CREATE USER IF NOT EXISTS range_split_query_cache SETTINGS PROFILE 'default', use_query_cache = 1")
    node.query("GRANT SELECT, CREATE TEMPORARY TABLE ON *.* TO range_split_query_cache")
    node.query("SYSTEM DROP QUERY CACHE")
    query = "sum by (mode) (rate(node_cpu_seconds_total[5m]))"
    expected = query_range(query, H, H + 6 * 3600, 60)

    params = {
        "user": user,
        "promql_range_query_split_interval": INTERVAL,
        "promql_range_query_cache_min_age": 600,
        "query_cache_ttl": 3600,
    }
    assert query_range(query, H, H + 6 * 3600, 60, {**params, "use_query_cache": 0}) == expected
    assert int(node.query("SELECT count() FROM system.query_cache")) == 0

    # Without it, the six chunks that cover a whole interval are cached.
    assert query_range(query, H, H + 6 * 3600, 60, params) == expected
    assert int(node.query("SELECT count() FROM system.query_cache")) == 6


# Every hour has its own series, so each chunk has one series and the whole range seven.
HOURLY = 'count_values("hour", floor(vector(time() / 3600)))'


@pytest.mark.parametrize(
    "query, params",
    [
        (HOURLY, {"max_result_rows": 3}),
        (HOURLY, {"max_result_rows": 3, "result_overflow_mode": "break", "max_block_size": 2}),
        (HOURLY, {"offset": 1}),
        # The `limit` parameter belongs to the API, so the setting `limit` comes from the user.
        (HOURLY, {"user": "range_split_limit"}),
        ("rate(node_cpu_seconds_total[5m])", {"max_result_bytes": 20000}),
        # host3 is only in the chunk from H + 2h, so merging chunks in this order would repeat series.
        ("node_load1", {"order": "tags DESC"}),
        ("node_load1", {"sort": "-1"}),
        ("sum by (mode) (rate(node_cpu_seconds_total[5m]))", {"select": "tags, arraySlice(samples, 1, 2) AS samples"}),
        ("sum by (mode) (rate(node_cpu_seconds_total[5m]))", {"filter": "length(samples) > 100"}),
        # Each chunk has at most 60 samples per series, so the filter would drop every chunk.
        ("vector(1)", {"additional_result_filter": "length(samples) > 100"}),
    ],
)
def test_whole_result_settings_disable_splitting(query, params):
    node.query("CREATE USER IF NOT EXISTS range_split_limit SETTINGS PROFILE 'default', limit = 3")
    node.query("GRANT SELECT ON *.* TO range_split_limit")
    expected = send_query_range(query, H, H + 6 * 3600, 60, params)

    split_params = {**params, "promql_range_query_split_interval": INTERVAL}
    response = send_query_range(query, H, H + 6 * 3600, 60, split_params)
    assert (response.status_code, response.text) == (expected.status_code, expected.text)


# Every step has its own series, so each chunk has 60 series and the whole range 361.
PER_STEP = 'count_values("v", vector(time()))'


@pytest.mark.parametrize(
    "query, params",
    [
        (PER_STEP, {"max_rows_to_group_by": 100}),
        (PER_STEP, {"max_rows_to_group_by": 30, "group_by_overflow_mode": "any", "max_block_size": 10}),
        (PER_STEP, {"max_rows_to_sort": 100}),
        (PER_STEP, {"max_rows_to_sort": 30, "sort_overflow_mode": "break", "max_block_size": 10}),
        (PER_STEP, {"max_bytes_to_sort": 20000}),
        (f"{PER_STEP} + {PER_STEP}", {"max_rows_in_join": 100}),
        (f"{PER_STEP} + {PER_STEP}", {"max_bytes_in_join": 20000}),
    ],
)
def test_group_by_sort_and_join_limits_disable_splitting(query, params):
    expected = send_query_range(query, H, H + 6 * 3600, 60, params)

    split_params = {**params, "promql_range_query_split_interval": INTERVAL}
    response = send_query_range(query, H, H + 6 * 3600, 60, split_params)
    assert (response.status_code, response.text) == (expected.status_code, expected.text)


# The set, read, network, bandwidth, transfer, speed and leaf time limits are loose enough for the whole query, but each chunk would start them again, so the query is executed at once.
@pytest.mark.parametrize(
    "params",
    [
        {"max_rows_to_read": 1000000000},
        {"max_bytes_to_read": 1000000000000},
        {"max_rows_to_read_leaf": 1000000000},
        {"max_bytes_to_read_leaf": 1000000000000},
        {"max_execution_time_leaf": 1000},
        {"max_rows_in_set": 1000000000},
        {"max_bytes_in_set": 1000000000000},
        {"max_network_bytes": 1000000000000},
        {"max_rows_to_transfer": 1000000000},
        {"max_bytes_to_transfer": 1000000000000},
        {"max_estimated_execution_time": 1000000},
        {"min_execution_speed": 1},
        {"min_execution_speed_bytes": 1},
        {"max_execution_speed": 1000000000},
        {"max_execution_speed_bytes": 1000000000000},
        {"max_network_bandwidth": 1000000000000},
        {"max_remote_read_network_bandwidth": 1000000000000},
        {"max_local_read_bandwidth": 1000000000000},
        {"max_estimated_execution_time": 1000000, "max_execution_speed": 1000000000, "timeout_before_checking_execution_speed": 0},
        # Each chunk would count the partitions it reads anew.
        {"max_partitions_to_read": 1000},
    ],
)
def test_read_limits_disable_splitting(params):
    query = "rate(node_cpu_seconds_total[5m])"
    expected = query_range(query, H, H + 6 * 3600, 60, params)

    query_id = f"range-split-{uuid.uuid4()}"
    split_params = {**params, "promql_range_query_split_interval": INTERVAL}
    assert query_range(query, H, H + 6 * 3600, 60, split_params, query_id) == expected
    assert_executed_queries(query_id, 1)


# The time limit is checked over the whole request, but with `break` a split query would stop at another point than the whole query.
@pytest.mark.parametrize("timeout_overflow_mode, num_chunks", [("throw", 7), ("break", 1)])
def test_time_limit_with_break_disables_splitting(timeout_overflow_mode, num_chunks):
    query = "rate(node_cpu_seconds_total[5m])"
    params = {"max_execution_time": 1000, "timeout_overflow_mode": timeout_overflow_mode}
    expected = query_range(query, H, H + 6 * 3600, 60, params)

    query_id = f"range-split-{uuid.uuid4()}"
    split_params = {**params, "promql_range_query_split_interval": INTERVAL}
    assert query_range(query, H, H + 6 * 3600, 60, split_params, query_id) == expected
    assert_executed_queries(query_id, num_chunks)


def test_kill_query_during_merge():
    # The request stays in system.processes while its chunks are merged, and KILL QUERY stops the merge.
    failpoint = "prometheus_range_query_pause_before_merge"
    query_id = f"range-split-{uuid.uuid4()}"
    params = {"promql_range_query_split_interval": INTERVAL}
    node.query(f"SYSTEM ENABLE FAILPOINT {failpoint}")
    with ThreadPoolExecutor(max_workers=1) as executor:
        future = executor.submit(send_query_range, "rate(node_cpu_seconds_total[5m])", H, H + 6 * 3600, 60, params, query_id)
        try:
            node.query(f"SYSTEM WAIT FAILPOINT {failpoint} PAUSE")
            assert node.query(f"SELECT count() FROM system.processes WHERE query_id = '{query_id}'") == "1\n"
            node.query(f"KILL QUERY WHERE query_id = '{query_id}' ASYNC")
        finally:
            node.query(f"SYSTEM DISABLE FAILPOINT {failpoint}")
        response = future.result(timeout=60)
    assert response.status_code == 400, response.text
    assert "Query was cancelled" in response.text, response.text


@pytest.mark.parametrize(
    "overflow_mode",
    [
        "read_overflow_mode",
        "read_overflow_mode_leaf",
        "group_by_overflow_mode",
        "sort_overflow_mode",
        "result_overflow_mode",
        "timeout_overflow_mode",
        "set_overflow_mode",
        "join_overflow_mode",
        "transfer_overflow_mode",
        "distinct_overflow_mode",
    ],
)
def test_chunk_with_non_throw_overflow_mode_is_not_cached(overflow_mode):
    node.query("SYSTEM DROP QUERY CACHE")
    expected = query_range("node_load1", H, H + 6 * 3600, 60, {overflow_mode: "break"})

    params = {
        overflow_mode: "break",
        "promql_range_query_split_interval": INTERVAL,
        "promql_range_query_cache_min_age": 600,
        "query_cache_ttl": 3600,
    }
    assert query_range("node_load1", H, H + 6 * 3600, 60, params) == expected
    assert int(node.query("SELECT count() FROM system.query_cache")) == 0


@pytest.mark.parametrize("params", [{"query_cache_for_subqueries": 1}, {"user": "range_split_subqueries"}])
def test_subqueries_of_cached_chunk_are_not_cached(params):
    node.query("CREATE USER IF NOT EXISTS range_split_subqueries SETTINGS PROFILE 'default', query_cache_for_subqueries = 1")
    node.query("GRANT SELECT, CREATE TEMPORARY TABLE ON *.* TO range_split_subqueries")
    node.query("SYSTEM DROP QUERY CACHE")
    query = "node_cpu_seconds_total or node_load1"
    expected = query_range(query, H, H + 6 * 3600, 60)

    # A subquery of the generated SQL fills or reads the tags of its own query, so it must not come from another query.
    params = {
        **params,
        "promql_range_query_split_interval": INTERVAL,
        "promql_range_query_cache_min_age": 600,
        "query_cache_ttl": 3600,
    }
    query_range("node_load1", H, H + 6 * 3600, 60, params)
    assert query_range(query, H, H + 6 * 3600, 60, params) == expected
    assert node.query("SELECT is_subquery, count() FROM system.query_cache GROUP BY is_subquery") == "0\t12\n"


def test_quota_charges_events_of_each_chunk_once():
    # The chunks share the thread group of the request, so a chunk must not be charged again with the events of the previous ones.
    user, quota = "range_split_quota", "range_split_quota"
    node.query(f"CREATE USER IF NOT EXISTS {user}")
    node.query(f"GRANT SELECT, CREATE TEMPORARY TABLE ON *.* TO {user}")
    node.query("SYSTEM DROP QUERY CACHE")

    def create_quota(max_cache_hits):
        # The limits on SelectedRows and RealTimeMicroseconds only make system.quotas_usage track them.
        node.query(f"DROP QUOTA IF EXISTS {quota}")
        node.query(
            f"CREATE QUOTA {quota} FOR INTERVAL 100 year"
            f" MAX SelectedRows = 1000000000000, RealTimeMicroseconds = 1000000000000, QueryCacheHits = {max_cache_hits} TO {user}"
        )

    def assert_quota_usage(query_id, errors, hits):
        # Each chunk has its own row in query_log with the rows it read, from the tables or from the query cache.
        chunks = f"SELECT sum(read_rows), countIf(query_cache_usage = 'Read') FROM system.query_log WHERE query_id = '{query_id}' AND type != 'QueryStart'"
        rows, chunk_hits = node.query(chunks).split()
        assert int(rows) > 0 and int(chunk_hits) == hits
        # The last chunk is charged after the response is sent.
        usage = f"SELECT errors, profile_events['SelectedRows'], profile_events['QueryCacheHits'] FROM system.quotas_usage WHERE quota_name = '{quota}'"
        assert_eq_with_retry(node, usage, f"{errors}\t{rows}\t{hits}\n")

    # Three chunks; the first two cover a whole interval and are cached, the last one is cut by the end and isn't.
    start, end, step = H + 3600, H + 3 * 3600 + 1800, 60
    params = {
        "user": user,
        "promql_range_query_split_interval": INTERVAL,
        "promql_range_query_cache_min_age": 600,
        "query_cache_ttl": 3600,
    }
    try:
        create_quota(1000)
        query_id = f"range-split-{uuid.uuid4()}"
        expected = query_range("node_load1", start, end, step, params, query_id)
        assert_executed_queries(query_id, 3)
        assert int(node.query("SELECT count() FROM system.query_cache")) == 2
        assert_quota_usage(query_id, errors=0, hits=0)

        # Two chunks come from the query cache: two hits, not 1 + 2 + 2, so the limit of two hits lets the last chunk run.
        create_quota(2)
        query_id = f"range-split-{uuid.uuid4()}"
        # The request thread waits a second before the merge. Its real time is sampled with its CPU time, so the last chunk
        # must be charged with that second, although the first chunk has already finalized the counters of the thread.
        failpoint = "prometheus_range_query_pause_before_merge"
        node.query(f"SYSTEM ENABLE FAILPOINT {failpoint}")
        with ThreadPoolExecutor(max_workers=1) as executor:
            future = executor.submit(query_range, "node_load1", start, end, step, params, query_id)
            try:
                node.query(f"SYSTEM WAIT FAILPOINT {failpoint} PAUSE")
                time.sleep(1)
            finally:
                node.query(f"SYSTEM DISABLE FAILPOINT {failpoint}")
            assert future.result(timeout=60) == expected
        assert_executed_queries(query_id, 3)
        assert_quota_usage(query_id, errors=0, hits=2)
        last_chunk = f"SELECT ProfileEvents['RealTimeMicroseconds'] FROM system.query_log WHERE query_id = '{query_id}' AND type = 'QueryFinish' ORDER BY event_time_microseconds DESC LIMIT 1"
        assert int(node.query(last_chunk)) >= 1000000
        usage = f"SELECT profile_events['RealTimeMicroseconds'] FROM system.quotas_usage WHERE quota_name = '{quota}'"
        assert int(node.query(usage)) >= 1000000

        # After two hits over the limit of one, the last chunk is rejected and is charged only with its own events.
        create_quota(1)
        query_id = f"range-split-{uuid.uuid4()}"
        response = send_query_range("node_load1", start, end, step, params, query_id)
        assert response.status_code == 400 and "has been exceeded" in response.text, response.text
        assert_executed_queries(query_id, 2)
        assert_quota_usage(query_id, errors=1, hits=2)
    finally:
        node.query(f"DROP QUOTA IF EXISTS {quota}")


def test_perf_events_of_request_thread_in_each_chunk():
    # The first chunk disables the perf events of the request thread when it finishes, so the next chunks must enable them again.
    query_id = f"range-split-{uuid.uuid4()}"
    params = {
        "promql_range_query_split_interval": INTERVAL,
        "metrics_perf_events_enabled": 1,
        # A software event, so it doesn't need a hardware PMU.
        "metrics_perf_events_list": "PerfTaskClock",
        "log_query_threads": 1,
    }
    query_range("node_load1", H + 3600, H + 3 * 3600 + 1800, 60, params, query_id)
    assert_executed_queries(query_id, 3)
    node.query("SYSTEM FLUSH LOGS query_thread_log")
    # The request thread logs a row for each chunk; it plans every chunk and merges them in the last one.
    task_clock = node.query(
        "SELECT ProfileEvents['PerfTaskClock'] FROM system.query_thread_log"
        f" WHERE query_id = '{query_id}' AND thread_id = master_thread_id ORDER BY event_time_microseconds"
    ).split()
    assert len(task_clock) == 3, task_clock
    if task_clock[0] == "0":
        pytest.skip("Perf events can't be opened in this environment")
    assert "0" not in task_clock, task_clock


def test_split_disabled_by_distributed_target_partition_limit():
    # A `Distributed` samples target whose shard MergeTree tables set `max_partitions_to_read`: each chunk
    # would count its partitions anew, so the query must run whole and fail like without splitting.
    node.query("DROP TABLE IF EXISTS ts_limited")
    node.query("DROP TABLE IF EXISTS dist_limited")
    node.query("DROP TABLE IF EXISTS shard_limited")
    node.query(
        "CREATE TABLE shard_limited (id UUID, timestamp DateTime64(3), value Float64) "
        "ENGINE = MergeTree PARTITION BY toStartOfHour(timestamp) ORDER BY (id, timestamp) "
        "SETTINGS max_partitions_to_read = 2"
    )
    node.query("CREATE TABLE dist_limited AS shard_limited ENGINE = Distributed(local_shard, default, shard_limited, rand())")
    node.query("CREATE TABLE ts_limited ENGINE = TimeSeries SETTINGS version = 9 DATA dist_limited")
    node.query(f"INSERT INTO ts_limited (metric_name, tags, samples) SELECT 'm', map(), arrayMap(i -> (toDateTime64({H} + i * 300, 3), toFloat64(i)), range(49))")
    node.copy_file_to_container(
        Path(__file__).parent / "configs" / "query_range_limited_handler.xml",
        "/etc/clickhouse-server/config.d/query_range_limited_handler.xml",
    )
    node.query("SYSTEM RELOAD CONFIG")

    def send_limited(params=None, query_id=None):
        url_params = {
            "query": "m",
            "start": H,
            "end": H + 4 * 3600,
            "step": 300,
            "enable_time_series_aggregate_functions": 1,
            "enable_time_series_table": 1,
        }
        url_params.update(params or {})
        url = f"http://{node.ip_address}:9093/api/v1/ts_limited/query_range?{urllib.parse.urlencode(url_params)}"
        return requests.get(url, headers={"X-ClickHouse-Query-Id": query_id} if query_id else {})

    expected = send_limited()
    assert expected.status_code == 400 and "Too many partitions to read" in expected.text, expected.text

    query_id = f"range-split-{uuid.uuid4()}"
    response = send_limited({"promql_range_query_split_interval": INTERVAL}, query_id)
    assert (response.status_code, response.text) == (expected.status_code, expected.text)
    assert_executed_queries(query_id, 1)

    node.query("DROP TABLE ts_limited")
    node.query("DROP TABLE dist_limited")
    node.query("DROP TABLE shard_limited")
