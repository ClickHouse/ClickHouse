import uuid

import pytest

from helpers.cluster import ClickHouseCluster
from helpers.test_tools import assert_eq_with_retry
from .prometheus_test_utils import (
    convert_metrics_metadata_to_protobuf,
    convert_time_series_to_protobuf,
    execute_query_via_http_api,
    get_response_to_remote_write,
    send_protobuf_to_remote_write,
    types_pb2,
)


cluster = ClickHouseCluster(__file__)

node = cluster.add_instance(
    "node",
    main_configs=["configs/prometheus.xml"],
    user_configs=["configs/allow_experimental_time_series_table.xml"],
)


@pytest.fixture(scope="module", autouse=True)
def start_cluster():
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown()


@pytest.fixture(autouse=True)
def cleanup_after_test():
    try:
        yield
    finally:
        node.query("DROP TABLE IF EXISTS prometheus SYNC")


def get_async_insert_query_count():
    return int(
        node.query(
            "SELECT sum(value) FROM system.events WHERE event = 'AsyncInsertQuery'"
        )
    )


def get_profile_event(event):
    return int(
        node.query(
            f"SELECT sum(value) FROM system.events WHERE event = '{event}'"
        )
    )


def write_request_with_exemplar(metric_name, samples=None):
    timestamp = 1724112000
    write_request = convert_time_series_to_protobuf(
        [({"__name__": metric_name}, samples or {timestamp: 1.5})]
    )
    write_request.timeseries[0].exemplars.append(
        types_pb2.Exemplar(
            labels=[types_pb2.Label(name="trace_id", value="abc")],
            value=1.5,
            timestamp=timestamp * 1000,
        )
    )
    return write_request


# Every bucket of samples goes to its own partition, so with `max_partitions_per_insert_block=1`
# a write of samples in two buckets fails.
TWO_BUCKETS = {1724112000: 1.5, 1724115601: 2.5}


def create_table_with_partition_per_bucket():
    node.query(
        "CREATE TABLE prometheus ENGINE=TimeSeries "
        "SAMPLES INNER ENGINE=AggregatingMergeTree PARTITION BY bucket ORDER BY (id, bucket)"
    )


def test_async_insert_metric_families_deduplication_cache():
    node.query("CREATE TABLE prometheus ENGINE=TimeSeries")

    metadata = [("cached_metric", "GAUGE", "Test metric", "seconds")]
    protobuf = convert_metrics_metadata_to_protobuf(metadata)
    hits_before = get_profile_event(
        "TimeSeriesMetricFamiliesDeduplicationCacheHits"
    )

    # Every remote write is acknowledged after its data is flushed,
    # so the second one finds the metric family in the deduplication cache.
    for _ in range(2):
        send_protobuf_to_remote_write(
            node.ip_address, 9093, "/write?async_insert=1", protobuf
        )

    assert (
        node.query("SELECT count() FROM timeSeriesMetricFamilies(prometheus)")
        == "1\n"
    )
    assert (
        get_profile_event("TimeSeriesMetricFamiliesDeduplicationCacheHits")
        == hits_before + 1
    )


def test_async_insert_acknowledged_after_flush():
    node.query("CREATE TABLE prometheus ENGINE=TimeSeries")

    async_insert_queries_before = get_async_insert_query_count()

    time_series = [
        (
            {"__name__": "async_metric", "job": "test"},
            {1724112015: 1.5, 1724112030: 2.5},
        )
    ]
    send_protobuf_to_remote_write(
        node.ip_address,
        9093,
        "/write?async_insert=1",
        convert_time_series_to_protobuf(time_series),
    )

    metrics_metadata = [("async_metric", "GAUGE", "Test metric", "seconds")]
    send_protobuf_to_remote_write(
        node.ip_address,
        9093,
        "/write?async_insert=1",
        convert_metrics_metadata_to_protobuf(metrics_metadata),
    )

    assert node.query("SELECT sum(length(samples)) FROM timeSeriesData(prometheus)") == "2\n"
    assert (
        node.query(
            "SELECT tags['job'] FROM timeSeriesTags(prometheus) "
            "WHERE metric_name = 'async_metric'"
        )
        == "test\n"
    )
    assert (
        node.query(
            "SELECT type, help, unit FROM timeSeriesMetricFamilies(prometheus) "
            "WHERE metric_family = 'async_metric'"
        )
        == "gauge\tTest metric\tseconds\n"
    )

    assert get_async_insert_query_count() == async_insert_queries_before + 2


def test_async_insert_no_acknowledgement_on_failure():
    # Every bucket of samples goes to its own partition of the samples table, and the request limits
    # an insert block to one partition, so a request with two samples in different buckets fails.
    node.query(
        "CREATE TABLE prometheus ENGINE=TimeSeries "
        "SAMPLES INNER ENGINE=AggregatingMergeTree PARTITION BY bucket ORDER BY (id, bucket)"
    )

    time_series = [({"__name__": "async_metric"}, {1724112000: 1.5, 1724115601: 2.5})]
    response = get_response_to_remote_write(
        node.ip_address,
        9093,
        "/write?async_insert=1&max_partitions_per_insert_block=1",
        convert_time_series_to_protobuf(time_series),
    )

    assert not response.ok
    assert "TOO_MANY_PARTS" in response.text
    assert node.query("SELECT count() FROM timeSeriesSamples(prometheus)") == "0\n"


def test_async_insert_counts_dropped_exemplars():
    node.query("CREATE TABLE prometheus ENGINE=TimeSeries")

    before = get_profile_event("PrometheusRemoteWriteDroppedExemplars")
    query_id = f"remote-write-{uuid.uuid4()}"
    send_protobuf_to_remote_write(
        node.ip_address,
        9093,
        f"/write?async_insert=1&query_id={query_id}",
        write_request_with_exemplar("exemplar_async_metric"),
    )

    # The flush counts the exemplar before the write is acknowledged.
    assert get_profile_event("PrometheusRemoteWriteDroppedExemplars") - before == 1

    # The event is attributed to the flush query of this request in the query log.
    node.query("SYSTEM FLUSH LOGS")
    flush_query_id = node.query(
        f"SELECT flush_query_id FROM system.asynchronous_insert_log WHERE query_id = '{query_id}'"
    ).strip()
    assert flush_query_id
    assert (
        node.query(
            "SELECT ProfileEvents['PrometheusRemoteWriteDroppedExemplars'] FROM system.query_log "
            f"WHERE type = 'QueryFinish' AND query_id = '{flush_query_id}'"
        )
        == "1\n"
    )


@pytest.mark.parametrize("async_insert", [0, 1])
def test_async_insert_failure_counts_no_dropped_exemplars(async_insert):
    create_table_with_partition_per_bucket()

    write_request = write_request_with_exemplar("exemplar_rejected_metric", TWO_BUCKETS)
    before = get_profile_event("PrometheusRemoteWriteDroppedExemplars")
    response = get_response_to_remote_write(
        node.ip_address,
        9093,
        f"/write?async_insert={async_insert}&max_partitions_per_insert_block=1",
        write_request,
    )

    # The write is rejected, so its exemplar is not counted as dropped.
    assert "TOO_MANY_PARTS" in response.text
    assert get_profile_event("PrometheusRemoteWriteDroppedExemplars") - before == 0


def test_async_insert_flush_timeout_returns_503():
    node.query("CREATE TABLE prometheus ENGINE=TimeSeries")

    # With a zero wait timeout and a 3-second flush deadline the wait always times out
    # before the flush happens.
    time_series = [({"__name__": "timeout_metric"}, {1724112000: 1.5})]
    response = get_response_to_remote_write(
        node.ip_address,
        9093,
        "/write?async_insert=1&wait_for_async_insert_timeout=0"
        "&async_insert_use_adaptive_busy_timeout=0&async_insert_busy_timeout_max_ms=3000",
        convert_time_series_to_protobuf(time_series),
    )

    # The remote-write spec makes senders drop data on 4xx statuses (other than 429),
    # so the wait timeout must map to a retryable 503, not 408.
    assert response.status_code == 503
    assert "Wait for asynchronous insert timeout" in response.text

    # The data stays in the server's asynchronous insert queue and is flushed later.
    assert_eq_with_retry(
        node, "SELECT count() FROM timeSeriesSamples(prometheus)", "1", retry_count=60
    )

    # A PromQL instant query at the sample's timestamp returns the flushed data.
    assert execute_query_via_http_api(
        node.ip_address, 9093, "/api/v1/query", "timeout_metric", timestamp=1724112000
    ) == (
        '{"resultType": "vector", "result": '
        '[{"metric": {"__name__": "timeout_metric"}, "value": [1724112000, "1.5"]}]}'
    )


def test_async_insert_flush_timeout_counts_dropped_exemplars():
    node.query("CREATE TABLE prometheus ENGINE=TimeSeries")

    write_request = write_request_with_exemplar("exemplar_timeout_metric")
    before = get_profile_event("PrometheusRemoteWriteDroppedExemplars")
    response = get_response_to_remote_write(
        node.ip_address,
        9093,
        "/write?async_insert=1&wait_for_async_insert_timeout=0"
        "&async_insert_use_adaptive_busy_timeout=0&async_insert_busy_timeout_max_ms=3000",
        write_request,
    )
    assert response.status_code == 503

    # The sample is flushed later, so its exemplar is counted as dropped too.
    assert_eq_with_retry(
        node, "SELECT count() FROM timeSeriesSamples(prometheus)", "1", retry_count=60
    )
    assert_eq_with_retry(
        node,
        "SELECT sum(value) FROM system.events WHERE event = 'PrometheusRemoteWriteDroppedExemplars'",
        str(before + 1),
        retry_count=60,
    )


def test_async_insert_failed_late_flush_counts_no_dropped_exemplars():
    create_table_with_partition_per_bucket()

    write_request = write_request_with_exemplar("exemplar_late_rejected_metric", TWO_BUCKETS)
    before = get_profile_event("PrometheusRemoteWriteDroppedExemplars")
    failed_before = get_profile_event("FailedAsyncInsertQuery")
    response = get_response_to_remote_write(
        node.ip_address,
        9093,
        "/write?async_insert=1&max_partitions_per_insert_block=1&wait_for_async_insert_timeout=0"
        "&async_insert_use_adaptive_busy_timeout=0&async_insert_busy_timeout_max_ms=3000",
        write_request,
    )
    assert response.status_code == 503

    # The flush after the timeout is rejected, so the exemplar is not counted as dropped.
    assert_eq_with_retry(
        node,
        f"SELECT sum(value) > {failed_before} FROM system.events WHERE event = 'FailedAsyncInsertQuery'",
        "1",
        retry_count=60,
    )
    assert get_profile_event("PrometheusRemoteWriteDroppedExemplars") - before == 0


def test_sync_insert_timeout_returns_503():
    # The default sleeps 2 seconds per row, so the insert exceeds a 1-second `max_execution_time`.
    node.query(
        "CREATE TABLE prometheus ENGINE=TimeSeries "
        "SAMPLES INNER COLUMNS (slow SimpleAggregateFunction(any, UInt8) DEFAULT sleepEachRow(2))"
    )

    time_series = [({"__name__": "slow_metric"}, {1724112000: 1.5})]
    response = get_response_to_remote_write(
        node.ip_address,
        9093,
        "/write?max_execution_time=1",
        convert_time_series_to_protobuf(time_series),
    )

    # A timed-out insert must be retryable too, so it maps to 503, not 408.
    assert response.status_code == 503
    assert "Timeout exceeded" in response.text


def test_async_insert_flush_timeout_is_clamped():
    node.query("CREATE TABLE prometheus ENGINE=TimeSeries")

    def remote_write(metric_name, wait_for_async_insert_timeout):
        # A 3-second flush deadline: a wait shorter than that times out, a longer one does not.
        return get_response_to_remote_write(
            node.ip_address,
            9093,
            f"/write?async_insert=1&wait_for_async_insert_timeout={wait_for_async_insert_timeout}"
            "&async_insert_use_adaptive_busy_timeout=0&async_insert_busy_timeout_max_ms=3000",
            convert_time_series_to_protobuf(
                [({"__name__": metric_name}, {1724112000: 1.5})]
            ),
        )

    # 1e10 seconds is accepted by the setting but overflows the millisecond-to-nanosecond
    # conversion that `wait_for` performs; capped at one year it outlasts the flush.
    response = remote_write("clamped_pos_metric", 10000000000)
    assert response.status_code == 204
    # No retry here: the acknowledgement means the wait outlasted the flush.
    assert node.query("SELECT count() FROM timeSeriesSamples(prometheus)") == "1\n"

    # An in-range timeout is used as given, so the reported number is the one that applied.
    response = remote_write("in_range_metric", 0.001)
    assert response.status_code == 503
    assert "Wait for asynchronous insert timeout (1 ms) exceeded" in response.text

    # A timed-out wait keeps the data in the queue, so every sample arrives after the flush.
    assert_eq_with_retry(
        node, "SELECT count() FROM timeSeriesSamples(prometheus)", "2", retry_count=60
    )


def test_async_insert_no_wait_acknowledged_when_queued():
    node.query("CREATE TABLE prometheus ENGINE=TimeSeries")

    exemplars_before = get_profile_event("PrometheusRemoteWriteDroppedExemplars")
    qid1 = f"remote-write-no-wait-1-{uuid.uuid4()}"
    qid2 = f"remote-write-no-wait-2-{uuid.uuid4()}"

    req1 = write_request_with_exemplar("no_wait_metric_a", {1724112015: 1.5})
    req1.metadata.append(
        types_pb2.MetricMetadata(
            metric_family_name="no_wait_metric_a",
            type=types_pb2.MetricMetadata.MetricType.Value("GAUGE"),
            help="Metric A",
            unit="seconds",
        )
    )

    req2 = convert_time_series_to_protobuf(
        [({"__name__": "no_wait_metric_b", "job": "test"}, {1724112030: 2.5})]
    )
    req2.metadata.append(
        types_pb2.MetricMetadata(
            metric_family_name="no_wait_metric_b",
            type=types_pb2.MetricMetadata.MetricType.Value("COUNTER"),
            help="Metric B",
            unit="count",
        )
    )

    base_params = (
        "/write?async_insert=1&wait_for_async_insert=0&wait_for_async_insert_timeout=0"
        "&async_insert_use_adaptive_busy_timeout=0&async_insert_busy_timeout_max_ms=600000"
    )
    resp1 = get_response_to_remote_write(
        node.ip_address, 9093, f"{base_params}&query_id={qid1}", req1
    )
    resp2 = get_response_to_remote_write(
        node.ip_address, 9093, f"{base_params}&query_id={qid2}", req2
    )
    assert resp1.status_code == 204
    assert resp2.status_code == 204

    node.query("SYSTEM FLUSH ASYNC INSERT QUEUE prometheus")
    node.query("SYSTEM FLUSH LOGS")

    flush_ids = (
        node.query(
            "SELECT flush_query_id FROM system.asynchronous_insert_log "
            f"WHERE query_id IN ('{qid1}', '{qid2}') AND status = 'Ok'"
        )
        .strip()
        .splitlines()
    )
    assert len(flush_ids) == 2
    assert len(set(flush_ids)) == 1
    flush_query_id = flush_ids[0]
    assert flush_query_id

    assert (
        node.query("SELECT sum(length(samples)) FROM timeSeriesData(prometheus)")
        == "2\n"
    )
    assert (
        node.query(
            "SELECT tags['job'] FROM timeSeriesTags(prometheus) "
            "WHERE metric_name = 'no_wait_metric_b'"
        )
        == "test\n"
    )
    assert (
        node.query(
            "SELECT metric_family, type, help, unit FROM timeSeriesMetricFamilies(prometheus) "
            "ORDER BY metric_family"
        )
        == "no_wait_metric_a\tgauge\tMetric A\tseconds\n"
        "no_wait_metric_b\tcounter\tMetric B\tcount\n"
    )

    assert (
        node.query(
            "SELECT count(), sum(written_rows) FROM system.query_log "
            f"WHERE type = 'QueryFinish' AND query_id IN ('{qid1}', '{qid2}')"
        )
        == "2\t0\n"
    )
    assert (
        node.query(
            "SELECT written_rows > 0, ProfileEvents['PrometheusRemoteWriteDroppedExemplars'] "
            "FROM system.query_log "
            f"WHERE type = 'QueryFinish' AND query_id = '{flush_query_id}'"
        )
        == "1\t1\n"
    )
    assert (
        get_profile_event("PrometheusRemoteWriteDroppedExemplars") - exemplars_before
        == 1
    )


def test_async_insert_no_wait_late_flush_failure():
    create_table_with_partition_per_bucket()

    write_request = write_request_with_exemplar(
        "exemplar_no_wait_rejected_metric", TWO_BUCKETS
    )
    before = get_profile_event("PrometheusRemoteWriteDroppedExemplars")
    failed_before = get_profile_event("FailedAsyncInsertQuery")
    response = get_response_to_remote_write(
        node.ip_address,
        9093,
        "/write?async_insert=1&wait_for_async_insert=0&max_partitions_per_insert_block=1"
        "&async_insert_use_adaptive_busy_timeout=0&async_insert_busy_timeout_max_ms=600000",
        write_request,
    )
    assert response.status_code == 204

    node.query("SYSTEM FLUSH ASYNC INSERT QUEUE prometheus")
    assert_eq_with_retry(
        node,
        f"SELECT sum(value) > {failed_before} FROM system.events WHERE event = 'FailedAsyncInsertQuery'",
        "1",
        retry_count=60,
    )
    assert node.query("SELECT count() FROM timeSeriesSamples(prometheus)") == "0\n"
    assert get_profile_event("PrometheusRemoteWriteDroppedExemplars") - before == 0
