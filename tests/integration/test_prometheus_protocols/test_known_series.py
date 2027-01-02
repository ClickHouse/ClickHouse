import threading
import time

import pytest
import requests

from helpers.cluster import ClickHouseCluster
from helpers.test_tools import assert_eq_with_retry
from .prometheus_test_utils import (
    WriteV2RequestBuilder,
    execute_query_via_http_api,
    get_response_to_remote_write,
    get_response_to_remote_write_v2,
    remote_pb2,
    types_pb2,
    write_v2_pb2,
)


# An asynchronous remote write leaves out the labels of the "known" time series, i.e. of those which are in the deduplication cache
# of the "tags" table. That must not change what is stored.

cluster = ClickHouseCluster(__file__)

node = cluster.add_instance(
    "node",
    main_configs=["configs/prometheus.xml"],
    user_configs=["configs/allow_experimental_time_series_table.xml"],
)

DAY = 86400  # The default step of the time buckets of the "tags" table.
TIMESTAMP = 1724115600  # 2024-08-20 01:00:00 UTC

KNOWN = [("__name__", "known"), ("instance", "host:1"), ("job", "api")]
KNOWN_2 = [("__name__", "known"), ("instance", "host:2"), ("job", "api")]
KNOWN_HISTOGRAM = [("__name__", "histogram"), ("job", "api")]
NEW = [("__name__", "new"), ("job", "api")]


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
        # A failed test can leave requests in the queue.
        node.query(
            """
            SYSTEM FLUSH ASYNC INSERT QUEUE;
            DROP TABLE IF EXISTS view SYNC;
            DROP TABLE IF EXISTS prometheus SYNC;
            DROP TABLE IF EXISTS prometheus_v2 SYNC;
            DROP USER IF EXISTS writer;
            """
        )


# `series` is a list of (labels, timestamps in seconds). The value of a sample is the number of seconds since TIMESTAMP.
def post(protocol, series, path, metadata=False):
    builder = WriteV2RequestBuilder()
    request = remote_pb2.WriteRequest() if protocol == "v1" else builder.request
    for labels, timestamps in series:
        time_series = request.timeseries.add()
        for name, value in labels:
            if protocol == "v1":
                time_series.labels.add(name=name, value=value)
            else:
                time_series.labels_refs.extend([builder.ref(name), builder.ref(value)])
        for timestamp in timestamps:
            if labels == KNOWN_HISTOGRAM:
                time_series.histograms.add(count_int=1, zero_count_int=1, sum=0, timestamp=timestamp * 1000)
            else:
                time_series.samples.add(value=timestamp - TIMESTAMP, timestamp=timestamp * 1000)
        if protocol == "v2" and metadata:
            time_series.metadata.type = write_v2_pb2.Metadata.METRIC_TYPE_GAUGE
            time_series.metadata.help_ref = builder.ref("Help")
    if protocol == "v1" and metadata:
        request.metadata.add(type=types_pb2.MetricMetadata.GAUGE, metric_family_name="known", help="Help")

    send = get_response_to_remote_write if protocol == "v1" else get_response_to_remote_write_v2
    return send(node.ip_address, 9093, path, request)


def sum_events(*events):
    names = ", ".join(f"'{event}'" for event in events)
    return int(node.http_query(f"SELECT sum(value) FROM system.events WHERE event IN ({names})"))


# Returns the number of the time series queued without their labels.
def write(protocol, series, path="/write?async_insert=1", metadata=False):
    before = sum_events("PrometheusRemoteWriteKnownTimeSeries")
    response = post(protocol, series, path, metadata)
    assert response.status_code == requests.codes.no_content, response.text
    return sum_events("PrometheusRemoteWriteKnownTimeSeries") - before


def check_last_value(query, timestamp):
    data = execute_query_via_http_api(node.ip_address, 9093, "/api/v1/query", query, timestamp=timestamp)
    assert f'"value": [{timestamp}, "{timestamp - TIMESTAMP}"]' in data, data


# The table `prometheus_v2` gets the same requests with all the labels.
@pytest.mark.parametrize("version", [12, 16])
@pytest.mark.parametrize("protocol", ["v1", "v2"])
def test_known_series_are_stored_the_same(protocol, version):
    for table in ("prometheus", "prometheus_v2"):
        node.query(f"CREATE TABLE {table} ENGINE=TimeSeries SETTINGS version = {version}")

    def read_stored(table):
        stored = [
            node.http_query(f"SELECT * FROM timeSeriesTags({table}) ORDER BY ALL"),
            node.http_query(f"SELECT * FROM {table} ORDER BY ALL"),
        ]
        if version == 12:
            stored.append(
                node.http_query(f"SELECT id, min(min_time), max(max_time) FROM timeSeriesTimeRanges({table}) GROUP BY id ORDER BY id")
            )
        return stored

    def check(series, num_known, metadata=False):
        assert write(protocol, series, metadata=metadata) == num_known
        assert write(protocol, series, path="/write_v2?async_insert=0", metadata=metadata) == 0
        assert read_stored("prometheus") == read_stored("prometheus_v2")

    check([(KNOWN, [TIMESTAMP]), (KNOWN_2, [TIMESTAMP]), (KNOWN_HISTOGRAM, [TIMESTAMP])], 0)
    check(
        [
            (KNOWN, [TIMESTAMP + 15]),
            (NEW, [TIMESTAMP + 15]),
            (KNOWN_HISTOGRAM, [TIMESTAMP + 15]),
            (KNOWN_2, [TIMESTAMP + 15, TIMESTAMP + 16]),
        ],
        3,
        metadata=True,
    )
    check_last_value("known{instance='host:2'}", TIMESTAMP + 16)

    # Tables of version 13 or later have a row of the "tags" table for each day, and a known time series has all of them.
    check([(KNOWN, [TIMESTAMP + 30, TIMESTAMP + DAY])], 1 if version == 12 else 0)
    check([(KNOWN, [TIMESTAMP + 45, TIMESTAMP + DAY + 15])], 1)

    # The order of the labels, repeated and empty labels don't matter.
    check([(KNOWN[::-1] + KNOWN[1:2] + [("empty", "")], [TIMESTAMP + DAY + 30])], 1)
    check_last_value("known{instance='host:1'}", TIMESTAMP + DAY + 30)
    assert node.query("SELECT uniqExact(id) FROM timeSeriesTags(prometheus)") == "4\n"


@pytest.mark.parametrize("protocol", ["v1", "v2"])
def test_labels_of_known_series_are_not_queued(protocol):
    node.query("CREATE TABLE prometheus ENGINE=TimeSeries")
    all_labels = [[("__name__", "known"), ("instance", str(i)), ("label", "x" * 1000)] for i in range(100)]

    def get_queued_bytes(timestamp, num_known):
        before = sum_events("AsyncInsertBytes")
        assert write(protocol, [(labels, [timestamp]) for labels in all_labels]) == num_known
        return sum_events("AsyncInsertBytes") - before

    assert get_queued_bytes(TIMESTAMP, 0) > 100 * 1000
    assert get_queued_bytes(TIMESTAMP + 15, 100) < 100 * 1000 / 2
    check_last_value("known{instance='7'}", TIMESTAMP + 15)


# The deduplication cache tells which time series are stored.
def test_series_are_looked_up_only_with_the_grant():
    node.query("CREATE TABLE prometheus ENGINE=TimeSeries")
    assert write("v1", [(KNOWN, [TIMESTAMP])]) == 0
    node.query("CREATE USER writer IDENTIFIED WITH no_password")

    path = "/write?async_insert=1&user=writer"
    events = ("PrometheusRemoteWriteKnownTimeSeries", "TimeSeriesTagsDeduplicationCacheHits")
    before = sum_events(*events)
    response = post("v1", [(KNOWN, [TIMESTAMP + 15])], path)
    assert response.status_code == requests.codes.forbidden, response.text
    assert "ACCESS_DENIED" in response.text, response.text
    assert sum_events(*events) == before

    node.query("GRANT INSERT ON default.* TO writer")
    assert write("v1", [(KNOWN, [TIMESTAMP + 15])], path) == 1


@pytest.mark.parametrize("protocol", ["v1", "v2"])
def test_invalid_labels_are_rejected(protocol):
    node.query("CREATE TABLE prometheus ENGINE=TimeSeries")
    for labels, expected_error in [
        (KNOWN[1:], "Metric name is missing"),
        (KNOWN + [("job", "other")], "Found two tags with the same name job but different values api and other"),
        (KNOWN + [("", "value")], "Tag name must not be empty"),
    ]:
        response = post(protocol, [(KNOWN, [TIMESTAMP]), (labels, [TIMESTAMP])], "/write?async_insert=1")
        assert response.status_code == requests.codes.bad_request, response.text
        assert expected_error in response.text, response.text
    assert node.query("SELECT count() FROM timeSeriesTags(prometheus)") == "0\n"

    # Only a remote write can leave out labels.
    assert "INCORRECT_DATA" in node.query_and_get_error("INSERT INTO prometheus (samples) VALUES ([(now64(3), 1)])")


@pytest.mark.parametrize(
    "definition, async_insert",
    [
        ("TAGS INNER COLUMNS (id UUID DEFAULT reinterpretAsUUID(sipHash128(tags, 1)))", 1),
        ("TAGS INNER COLUMNS (id UInt64)", 1),
        ("SETTINGS tags_deduplication_cache_size_bytes = 0", 1),
        ("", 0),
    ],
)
def test_labels_are_sent_if_series_cannot_be_looked_up(definition, async_insert):
    node.query(f"CREATE TABLE prometheus ENGINE=TimeSeries {definition}")
    for timestamp in (TIMESTAMP, TIMESTAMP + 15):
        assert write("v1", [(KNOWN, [timestamp])], path=f"/write?async_insert={async_insert}") == 0
        check_last_value("known", timestamp)


def test_labels_are_sent_if_most_series_are_new_or_there_is_a_view():
    node.query("CREATE TABLE prometheus ENGINE=TimeSeries")
    known = [([("__name__", "known"), ("instance", str(i))], [TIMESTAMP]) for i in range(300)]
    assert write("v1", known) == 0
    assert write("v1", known) == 300
    new = [([("__name__", "new"), ("instance", str(i))], [TIMESTAMP]) for i in range(500)]
    assert write("v1", known + new) == 0

    node.query("CREATE MATERIALIZED VIEW view ENGINE=MergeTree ORDER BY () AS SELECT metric_name, tags FROM prometheus")
    assert write("v1", known) == 0
    assert node.query("SELECT metric_name, uniqExact(tags) FROM view GROUP BY metric_name") == "known\t300\n"


NEW_ID = "tuple(sipHash64(metric_name), reinterpretAsUUID(sipHash128(tags, 1)))"


# The rows of the known time series can be lost, or labels can become necessary, while a request waits in the queue.
@pytest.mark.parametrize(
    "statement, settings",
    [
        pytest.param("TRUNCATE TABLE prometheus", "", id="truncate"),
        pytest.param("SYSTEM DROP TIME SERIES CACHES prometheus", "", id="drop_caches"),
        pytest.param("ALTER TABLE prometheus MODIFY SETTING tags_deduplication_cache_size_bytes = 1000000", "", id="alter_cache"),
        pytest.param(f"ALTER TABLE prometheus MODIFY SETTING id_generator = '{NEW_ID}'", "SETTINGS version = 9", id="alter_id_generator"),
        pytest.param(
            "CREATE MATERIALIZED VIEW view ENGINE=MergeTree ORDER BY () AS SELECT metric_name FROM prometheus", "", id="create_view"
        ),
    ],
)
def test_change_while_requests_wait(statement, settings):
    node.query(f"CREATE TABLE prometheus ENGINE=TimeSeries {settings}")
    assert write("v1", [(KNOWN, [TIMESTAMP]), (KNOWN_2, [TIMESTAMP])]) == 0

    path = "/write?async_insert=1&async_insert_use_adaptive_busy_timeout=0&async_insert_busy_timeout_max_ms=600000"
    known_before = int(node.query("SELECT sum(value) FROM system.events WHERE event = 'PrometheusRemoteWriteKnownTimeSeries'"))
    responses = []
    threads = [
        threading.Thread(
            target=lambda *args: responses.append(post(*args)), args=(protocol, [(labels, [TIMESTAMP + 15])], path), daemon=True
        )
        for protocol, labels in (("v1", KNOWN), ("v2", KNOWN_2), ("v1", NEW))
    ]
    for thread in threads:
        thread.start()
    assert_eq_with_retry(node, "SELECT sum(length(entries.query_id)) FROM system.asynchronous_inserts", "3", retry_count=120)
    assert_eq_with_retry(
        node,
        f"SELECT sum(value) - {known_before} FROM system.events WHERE event = 'PrometheusRemoteWriteKnownTimeSeries'",
        "2",
    )

    node.query(statement)

    # The requests of the known time series are flushed twice.
    while any(thread.is_alive() for thread in threads):
        node.query("SYSTEM FLUSH ASYNC INSERT QUEUE")
        time.sleep(0.1)
    assert [response.status_code for response in responses] == [requests.codes.no_content] * 3

    assert node.query("SELECT count() FROM timeSeriesSamples(prometheus) WHERE id NOT IN (SELECT id FROM timeSeriesTags(prometheus))") == "0\n"
    if "id_generator" in statement:
        assert node.query(f"SELECT count() FROM timeSeriesTags(prometheus) WHERE id = {NEW_ID}") == "3\n"
        assert node.query(
            f"SELECT uniqExact(id) FROM timeSeriesSamples(prometheus) WHERE id IN (SELECT id FROM timeSeriesTags(prometheus) WHERE id = {NEW_ID})"
        ) == "3\n"
    else:
        for selector in ("known{instance='host:1'}", "known{instance='host:2'}", "new"):
            check_last_value(selector, TIMESTAMP + 15)
    if "VIEW" in statement:
        assert node.query("SELECT metric_name FROM view ORDER BY ALL") == "known\nknown\nnew\n"
