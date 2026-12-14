import pytest

from helpers.cluster import ClickHouseCluster
from helpers.test_tools import assert_eq_with_retry, wait_condition
from .prometheus_test_utils import (
    WRITE_V1_CONTENT_TYPE,
    WRITE_V2_CONTENT_TYPE,
    assert_remote_write_v2_written_headers,
    compress_remote_write_request,
    convert_read_request_to_protobuf,
    convert_time_series_to_protobuf,
    convert_time_series_to_write_v2_protobuf,
    execute_query_via_http_api,
    extract_protobuf_from_remote_read_response,
    get_response_to_remote_read,
    get_response_to_remote_write,
    receive_protobuf_from_remote_read,
    remote_pb2,
    send_protobuf_to_remote_write,
    types_pb2,
    write_v2_pb2,
)
import hashlib
import json
import re
import requests
import struct
import time
import uuid
from pathlib import Path


# The "writer" Prometheus scrapes itself with native histograms enabled and sends them to ClickHouse over remote-write together with
# the float samples. Prometheus exposes a native histogram about itself (`prometheus_http_request_duration_seconds`). Native histograms
# with custom buckets never arrive this way: Prometheus 3.7 and later don't send them over remote-write 1.0 (see test_native_histograms.py
# for hand-crafted ones).

cluster = ClickHouseCluster(__file__)

# The handlers (configs/prometheus.xml) are added after the table exists, see `start_cluster`.
node = cluster.add_instance(
    "node",
    user_configs=["configs/allow_experimental_time_series_table.xml"],
    with_prometheus_writer=True,
    prometheus_writer_native_histograms=True,
    with_prometheus_reader=True,
    handle_prometheus_remote_write=(9093, "/write"),
    handle_prometheus_remote_read=(9093, "/read"),
)


# Waits until Prometheus scrapes some data and sends it to ClickHouse via the RemoteWrite protocol.
def wait_for_scraped_data():
    start_time = time.monotonic()
    assert_eq_with_retry(
        node, "SELECT count() > 0 FROM timeSeriesData(prometheus)", "1"
    )
    elapsed = time.monotonic() - start_time
    data_num_rows = int(node.query("SELECT count() FROM timeSeriesData(prometheus)"))
    tags_num_rows = int(node.query("SELECT count() FROM timeSeriesTags(prometheus)"))
    metrics_num_rows = int(
        node.query("SELECT count() FROM timeSeriesMetricFamilies(prometheus)")
    )
    print(f"After waiting {elapsed} seconds got numbers of rows:")
    print(
        f"data: {data_num_rows} rows, tags: {tags_num_rows} rows, metrics: {metrics_num_rows} rows"
    )


# Waits until Prometheus sends the first native histograms: they arrive later than the first float samples.
def wait_for_histograms():
    assert_eq_with_retry(node, "SELECT sum(length(histograms)) > 0 FROM timeSeriesSamples(prometheus)", "1", retry_count=120)


# Sends lots of data to ClickHouse via the RemoteWrite protocol.
def send_big_data(metric_name="big_data", start_time=1724112000, end_time=1724115600, count=75000):
    time_series = []
    step = (end_time - start_time) / count
    for i in range(0, count):
        timestamp = start_time + i * step
        value = i
        time_series.append(({"__name__": metric_name}, {timestamp: value}))
    protobuf = convert_time_series_to_protobuf(time_series)
    send_protobuf_to_remote_write(node.ip_address, 9093, "/write", protobuf)


# Executes a query in the "prometheus_reader" service. This service uses the RemoteRead protocol to get data from ClickHouse.
def execute_query_in_prometheus_reader(query, timestamp):
    return execute_query_via_http_api(
        cluster.prometheus_ip["reader"],
        cluster.prometheus_port["reader"],
        "/api/v1/query",
        query,
        timestamp,
    )


# Executes a query in the "prometheus_writer" service. This service sends data to ClickHouse via the RemoteWrite protocol.
def execute_query_in_prometheus_writer(query, timestamp):
    return execute_query_via_http_api(
        cluster.prometheus_ip["writer"],
        cluster.prometheus_port["writer"],
        "/api/v1/query",
        query,
        timestamp,
    )


# Executes a query in both prometheus services - the results should be the same regardless of
# whether the data comes through ClickHouse or now.
def execute_query_in_prometheus(query, timestamp):
    r1 = execute_query_in_prometheus_reader(query, timestamp)
    r2 = execute_query_in_prometheus_writer(query, timestamp)
    assert r1 == r2
    return r1


# Executes a prometheus query in ClickHouse
def execute_query_in_clickhouse(query, timestamp):
    return node.query(
        f"SELECT * EXCEPT (histogram, histograms) FROM prometheusQuery(prometheus, '{query}', {timestamp})"
    )


@pytest.fixture(scope="module", autouse=True)
def start_cluster():
    try:
        cluster.start()
        node.query("CREATE TABLE prometheus ENGINE=TimeSeries")
        # Open the remote-write listener after its destination exists. Earlier connection failures are retryable;
        # an `UNKNOWN_TABLE` response (HTTP 404) makes Prometheus drop the request and permanently increment its
        # failed-sample and failed-histogram counters, which `test_nothing_is_lost` checks.
        node.copy_file_to_container(
            Path(__file__).parent / "configs" / "prometheus.xml",
            "/etc/clickhouse-server/config.d/prometheus.xml",
        )
        node.query("SYSTEM RELOAD CONFIG")
        wait_for_scraped_data()
        wait_for_histograms()
        send_big_data()
        yield cluster
    finally:
        cluster.shutdown()


def test_handle_normal_scrape():
    query = "up"
    evaluation_time = time.time()
    result = execute_query_in_prometheus(query, evaluation_time)
    print(f"result={result}")
    pattern = '\\{"resultType": "vector", "result": \\[\\{"metric": \\{"__name__": "up", "instance": "localhost:9090", "job": "prometheus"}, "value": \\[[0-9]+(\\.[0-9]*)?, "1"]}]}'
    assert re.match(pattern, result)
    chresult = execute_query_in_clickhouse(query, evaluation_time)
    print(f"chresult={chresult}")
    chpattern = "\\{'__name__':'up','instance':'localhost:9090','job':'prometheus'}\t[^\t]*\t1\n"
    assert re.match(chpattern, chresult)


def test_remote_read_auth():
    read_request = convert_read_request_to_protobuf(
        "^up$", time.time() - 300, time.time()
    )
    print(f"read_request={read_request}")

    read_response = receive_protobuf_from_remote_read(
        node.ip_address,
        9093,
        "read_auth_ok",
        read_request,
    )
    print(f"read_response = {read_response}")
    assert len(read_response.results) > 0
    assert len(read_response.results[0].timeseries) > 0
    assert len(read_response.results[0].timeseries[0].samples) > 0

    auth_fail_response = get_response_to_remote_read(
        node.ip_address,
        9093,
        "read_auth_fail",
        read_request,
    )
    assert auth_fail_response.status_code == requests.codes.forbidden


def test_remote_read_big_data():
    read_request = convert_read_request_to_protobuf(
        "^big_data$", 1724112000, 1724115600
    )

    read_response = receive_protobuf_from_remote_read(
        node.ip_address,
        9093,
        "read_auth_ok",
        read_request)

    assert len(read_response.results) == 1
    assert len(read_response.results[0].timeseries) == 1
    assert len(read_response.results[0].timeseries[0].samples) == 75000


def test_remote_write_zstd():
    start_time = 1724116000
    count = 100
    time_series = []
    for i in range(0, count):
        time_series.append(({"__name__": "zstd_data"}, {start_time + i: float(i)}))
    protobuf = convert_time_series_to_protobuf(time_series)

    send_protobuf_to_remote_write(
        node.ip_address, 9093, "/write", protobuf, content_encoding="zstd"
    )

    read_request = convert_read_request_to_protobuf(
        "^zstd_data$", start_time, start_time + count
    )
    read_response = receive_protobuf_from_remote_read(
        node.ip_address, 9093, "read_auth_ok", read_request
    )
    assert len(read_response.results) == 1
    assert len(read_response.results[0].timeseries) == 1
    assert len(read_response.results[0].timeseries[0].samples) == count


def get_dropped_exemplars():
    return int(
        node.query(
            "SELECT sum(value) FROM system.events WHERE event = 'PrometheusRemoteWriteDroppedExemplars'"
        )
    )


def test_remote_write_counts_dropped_exemplars():
    timestamp = 1724118000
    # A unique metric name keeps repeated runs from seeing each other's samples.
    metric_name = f"exemplar_data_{uuid.uuid4().hex}"
    write_request = convert_time_series_to_protobuf(
        [
            ({"__name__": metric_name, "series": "a"}, {timestamp: 1.0}),
            ({"__name__": metric_name, "series": "a"}, {}),
            ({"__name__": metric_name, "series": "b"}, {timestamp: 2.0}),
        ]
    )
    exemplar = types_pb2.Exemplar(
        labels=[types_pb2.Label(name="trace_id", value="abc")],
        value=1.0,
        timestamp=timestamp * 1000,
    )
    # Prometheus sends each exemplar in its own series without samples.
    write_request.timeseries[1].exemplars.append(exemplar)
    # Exemplars next to a sample are dropped too.
    write_request.timeseries[2].exemplars.extend([exemplar, exemplar])

    before = get_dropped_exemplars()
    send_protobuf_to_remote_write(node.ip_address, 9093, "/write", write_request)
    assert get_dropped_exemplars() - before == 3

    # The samples are stored even though the exemplars are dropped.
    assert (
        node.query(
            "SELECT count() FROM timeSeriesData(prometheus) WHERE id IN "
            f"(SELECT id FROM timeSeriesTags(prometheus) WHERE metric_name = '{metric_name}')"
        )
        == "2\n"
    )


def test_remote_write_unsupported_content_encoding():
    time_series = [({"__name__": "gzip_data"}, {1724117000: 1.0})]
    protobuf = convert_time_series_to_protobuf(time_series)

    response = get_response_to_remote_write(
        node.ip_address, 9093, "/write", protobuf, content_encoding="gzip"
    )
    assert response.status_code == requests.codes.unsupported_media_type
    assert "Content-Encoding" in response.text


def test_remote_write_unsupported_content_type():
    time_series = [({"__name__": "text_data"}, {1724117000: 1.0})]
    protobuf = convert_time_series_to_protobuf(time_series)

    response = get_response_to_remote_write(
        node.ip_address, 9093, "/write", protobuf, content_type="text/plain"
    )
    assert response.status_code == requests.codes.unsupported_media_type
    assert "Content-Type" in response.text


def post_undecodable_body(path, content_encoding):
    """A body the client encoded wrongly, sent verbatim so nothing compresses it on the way out."""
    return requests.post(
        f"http://{node.ip_address}:9093/{path.strip('/')}",
        data=b"this is not a compressed protobuf",
        headers={
            "Content-Encoding": content_encoding,
            "Content-Type": "application/x-protobuf",
            "User-Agent": requests.utils.default_user_agent(),
            "X-Prometheus-Remote-Write-Version": "0.1.0",
        },
    )


@pytest.mark.parametrize("content_encoding", ["snappy", "zstd"])
def test_remote_write_undecodable_body(content_encoding):
    """A body that cannot be decompressed is the sender's permanent fault. It must not be answered
    with a 5xx, which Prometheus retries for as long as it keeps the batch."""
    response = post_undecodable_body("/write", content_encoding)
    assert response.status_code == requests.codes.bad_request, response.text
    assert "Cannot decode the request body" in response.text


@pytest.mark.parametrize("content_encoding", ["snappy", "zstd"])
def test_remote_write_truncated_request(content_encoding):
    """A body that ends in the middle of its second series gets 400, and no series of it is written."""
    time_series = [
        ({"__name__": "truncated_data", "job": "first"}, {1724117000: 1.0}),
        ({"__name__": "truncated_data", "job": "second" * 10}, {1724117000: 2.0}),
    ]
    serialized = convert_time_series_to_protobuf(time_series).SerializeToString()
    response = requests.post(
        f"http://{node.ip_address}:9093/write",
        data=compress_remote_write_request(serialized[: len(serialized) - 30], content_encoding),
        headers={
            "Content-Encoding": content_encoding,
            "Content-Type": "application/x-protobuf",
            "User-Agent": requests.utils.default_user_agent(),
            "X-Prometheus-Remote-Write-Version": "0.1.0",
        },
    )
    assert response.status_code == requests.codes.bad_request, response.text
    assert "Cannot parse WriteRequest" in response.text
    assert node.query("SELECT count() FROM timeSeriesTags(prometheus) WHERE metric_name = 'truncated_data'") == "0\n"


@pytest.mark.parametrize("end", [2, -1], ids=["header", "final_byte"])
def test_remote_write_truncated_zstd_frame(end):
    time_series = [
        ({"__name__": "truncated_zstd_frame"}, {1724117000: 1.0}),
    ]
    serialized = convert_time_series_to_protobuf(time_series).SerializeToString()
    compressed = compress_remote_write_request(serialized, "zstd")
    response = requests.post(
        f"http://{node.ip_address}:9093/write",
        data=compressed[:end],
        headers={
            "Content-Encoding": "zstd",
            "Content-Type": "application/x-protobuf",
            "User-Agent": requests.utils.default_user_agent(),
            "X-Prometheus-Remote-Write-Version": "0.1.0",
        },
    )
    assert response.status_code == requests.codes.bad_request, response.text
    assert "Cannot decode the request body" in response.text
    assert node.query(
        "SELECT count() FROM timeSeriesTags(prometheus) WHERE metric_name = 'truncated_zstd_frame'"
    ) == "0\n"


def test_remote_read_undecodable_body():
    response = requests.get(
        f"http://{node.ip_address}:9093/read_auth_ok",
        data=b"this is not a compressed protobuf",
        headers={
            "Content-Encoding": "snappy",
            "Accept-Encoding": "snappy",
            "Content-Type": "application/x-protobuf",
            "User-Agent": requests.utils.default_user_agent(),
            "X-Prometheus-Remote-Read-Version": "0.1.0",
        },
    )
    assert response.status_code == requests.codes.bad_request, response.text
    assert "Cannot decode the request body" in response.text


def _send_write_v2(time_series, content_encoding="snappy", metadata=None):
    protobuf = convert_time_series_to_write_v2_protobuf(time_series)
    if metadata:
        metric_type, help_text, unit = metadata
        series_metadata = protobuf.timeseries[0].metadata
        series_metadata.type = series_metadata.MetricType.Value(metric_type)
        series_metadata.help_ref = len(protobuf.symbols)
        protobuf.symbols.append(help_text)
        series_metadata.unit_ref = len(protobuf.symbols)
        protobuf.symbols.append(unit)
    send_protobuf_to_remote_write(
        node.ip_address,
        9093,
        "/write",
        protobuf,
        content_encoding=content_encoding,
        headers={
            "Content-Type": WRITE_V2_CONTENT_TYPE,
            "X-Prometheus-Remote-Write-Version": "2.0.0",
        },
    )


def _read_samples(metric_name, start_time, end_time):
    read_request = convert_read_request_to_protobuf(
        f"^{metric_name}$", start_time, end_time
    )
    read_response = receive_protobuf_from_remote_read(
        node.ip_address, 9093, "read_auth_ok", read_request
    )
    assert len(read_response.results) == 1
    return read_response.results[0].timeseries


def test_remote_write_v2_single_metric():
    start_time = 1724118000
    time_series = [
        (
            {"__name__": "rw2_up", "job": "testjob", "instance": "localhost:9090"},
            {start_time: 1.0},
        )
    ]
    _send_write_v2(time_series)
    series = _read_samples("rw2_up", start_time, start_time + 1)
    assert len(series) == 1
    assert len(series[0].samples) == 1
    assert series[0].samples[0].value == 1.0


def test_remote_write_v2_multiple_metrics():
    start_time = 1724118100
    time_series = [
        (
            {"__name__": "rw2_up", "job": "testjob", "instance": "localhost:9091"},
            {start_time: 1.0},
        ),
        (
            {"__name__": "rw2_up", "job": "testjob", "instance": "localhost:9092"},
            {start_time: 1.0},
        ),
        (
            {"__name__": "rw2_http_requests_total", "job": "api"},
            {start_time: 100.0},
        ),
    ]
    _send_write_v2(time_series)
    series = _read_samples("rw2_http_requests_total", start_time, start_time + 1)
    assert len(series) == 1
    assert len(series[0].samples) == 1
    assert series[0].samples[0].value == 100.0


def test_remote_write_v2_multiple_samples():
    start_time = 1724118200
    count = 5
    samples = {start_time + i: float(i) for i in range(count)}
    time_series = [({"__name__": "rw2_multi_sample"}, samples)]
    _send_write_v2(time_series)
    series = _read_samples("rw2_multi_sample", start_time, start_time + count)
    assert len(series) == 1
    assert len(series[0].samples) == count
    assert [sample.value for sample in series[0].samples] == [float(i) for i in range(count)]


def test_remote_write_v2_metadata():
    start_time = 1724118250
    time_series = [({"__name__": "rw2_metadata"}, {start_time: 1.0})]
    _send_write_v2(
        time_series,
        metadata=(
            "METRIC_TYPE_COUNTER",
            "Total number of remote write v2 requests",
            "requests",
        ),
    )
    assert node.query(
        "SELECT metric_family, type, unit, help "
        "FROM timeSeriesMetrics(prometheus) "
        "WHERE metric_family = 'rw2_metadata'"
    ) == "rw2_metadata\tcounter\trequests\tTotal number of remote write v2 requests\n"


def test_remote_write_v2_rejects_metadata_only():
    metric_name = "rw2_metadata_only"
    protobuf = convert_time_series_to_write_v2_protobuf(
        [({"__name__": metric_name}, {})]
    )
    series_metadata = protobuf.timeseries[0].metadata
    series_metadata.type = series_metadata.MetricType.Value("METRIC_TYPE_COUNTER")
    response = get_response_to_remote_write(
        node.ip_address,
        9093,
        "/write",
        protobuf,
        content_type=WRITE_V2_CONTENT_TYPE,
        headers={"X-Prometheus-Remote-Write-Version": "2.0.0"},
    )
    assert response.status_code == requests.codes.bad_request
    assert_remote_write_v2_written_headers(response, 0)
    assert node.query(
        "SELECT count() FROM timeSeriesMetrics(prometheus) "
        f"WHERE metric_family = '{metric_name}'"
    ) == "0\n"


def test_remote_write_v2_zstd():
    start_time = 1724118300
    time_series = [({"__name__": "rw2_zstd_data"}, {start_time: 42.0})]
    _send_write_v2(time_series, content_encoding="zstd")
    series = _read_samples("rw2_zstd_data", start_time, start_time + 1)
    assert len(series) == 1
    assert series[0].samples[0].value == 42.0


@pytest.mark.parametrize(
    "case, include_float, same_labels",
    [
        ("histogram_only", False, False),
        ("separate_float_and_histogram_series", True, False),
        ("same_labels_separate_series", True, True),
    ],
)
def test_remote_write_v2_native_histograms(case, include_float, same_labels):
    start_time = 1724118350
    metric_name = f"rw2_{case}"
    protobuf = convert_time_series_to_write_v2_protobuf(
        [({"__name__": metric_name}, {start_time: 42.0} if include_float else {})]
    )
    histogram_metric_name = metric_name
    histogram_series = protobuf.timeseries[0]
    if include_float:
        if not same_labels:
            histogram_metric_name = f"{metric_name}_histogram"
            protobuf.symbols.append(histogram_metric_name)
        histogram_series = protobuf.timeseries.add(
            labels_refs=[
                list(protobuf.symbols).index("__name__"),
                list(protobuf.symbols).index(histogram_metric_name),
            ]
        )

    histogram_series.histograms.append(
        write_v2_pb2.Histogram(
            count_int=15,
            zero_count_int=2,
            sum=12.5,
            schema=3,
            zero_threshold=0.001,
            positive_spans=[
                write_v2_pb2.BucketSpan(offset=-2, length=2),
                write_v2_pb2.BucketSpan(offset=1, length=1),
            ],
            positive_deltas=[3, -1, 1],
            negative_spans=[write_v2_pb2.BucketSpan(offset=0, length=1)],
            negative_deltas=[5],
            timestamp=(start_time + 1) * 1000,
        )
    )
    histogram_series.histograms.append(
        write_v2_pb2.Histogram(
            count_float=5.75,
            zero_count_float=0.5,
            sum=3.25,
            schema=0,
            zero_threshold=0.002,
            positive_spans=[write_v2_pb2.BucketSpan(offset=0, length=2)],
            positive_counts=[2.5, 2.5],
            negative_spans=[write_v2_pb2.BucketSpan(offset=1, length=1)],
            negative_counts=[0.25],
            reset_hint=write_v2_pb2.Histogram.ResetHint.RESET_HINT_GAUGE,
            timestamp=(start_time + 2) * 1000,
        )
    )
    histogram_series.histograms.append(
        write_v2_pb2.Histogram(
            count_int=9,
            zero_count_int=0,
            sum=4.2,
            schema=-53,
            custom_values=[0.1, 0.5, 1.0],
            positive_spans=[write_v2_pb2.BucketSpan(offset=0, length=3)],
            positive_deltas=[2, 1, 1],
            timestamp=(start_time + 3) * 1000,
        )
    )
    if not include_float:
        series_metadata = histogram_series.metadata
        series_metadata.type = series_metadata.MetricType.Value("METRIC_TYPE_HISTOGRAM")
        series_metadata.help_ref = len(protobuf.symbols)
        protobuf.symbols.append("Latency histogram")
        series_metadata.unit_ref = len(protobuf.symbols)
        protobuf.symbols.append("seconds")

    response = get_response_to_remote_write(
        node.ip_address,
        9093,
        "/write",
        protobuf,
        content_type=WRITE_V2_CONTENT_TYPE,
        headers={"X-Prometheus-Remote-Write-Version": "2.0.0"},
    )
    assert response.status_code == requests.codes.no_content, response.text
    assert_remote_write_v2_written_headers(
        response, 1 if include_float else 0, histograms_written=3
    )

    if include_float:
        float_series = _read_samples(metric_name, start_time, start_time + 4)
        assert len(float_series) == 1
        assert [(s.timestamp, s.value) for s in float_series[0].samples] == [
            (start_time * 1000, 42.0)
        ]

    read_series = _read_samples(histogram_metric_name, start_time, start_time + 4)
    assert len(read_series) == 1
    assert len(read_series[0].histograms) == 3
    assert node.query(
        "SELECT h.is_float, h.counter_reset_hint, h.schema, h.positive_int, "
        "h.negative_int, h.positive_float, h.negative_float, h.custom_values "
        "FROM timeSeriesSamples(prometheus) AS s "
        "ARRAY JOIN s.histograms AS h "
        "JOIN timeSeriesTags(prometheus) AS t ON s.id = t.id "
        f"WHERE t.metric_name = '{histogram_metric_name}' "
        "ORDER BY h.timestamp"
    ) == (
        "false\tunknown\t3\t[(-2,3),(-1,2),(1,3)]\t[(0,5)]\t[]\t[]\t[]\n"
        "true\tgauge\t0\t[]\t[]\t[(0,2.5),(1,2.5)]\t[(1,0.25)]\t[]\n"
        "false\tunknown\t-53\t[(0,2),(1,3),(2,4)]\t[]\t[]\t[]\t[0.1,0.5,1]\n"
    )
    if not include_float:
        assert (
            node.query(
                "SELECT metric_family, type, unit, help "
                "FROM timeSeriesMetricFamilies(prometheus) "
                f"WHERE metric_family = '{histogram_metric_name}'"
            )
            == f"{histogram_metric_name}\thistogram\tseconds\tLatency histogram\n"
        )


@pytest.mark.parametrize("with_valid_series", [False, True])
def test_remote_write_v2_rejects_samples_and_histograms_in_same_series(
    with_valid_series,
):
    start_time = 1724118360
    suffix = "batch" if with_valid_series else "single"
    valid_metric = f"rw2_mixed_valid_{suffix}"
    mixed_metric = f"rw2_mixed_series_{suffix}"
    series = []
    if with_valid_series:
        series.append(({"__name__": valid_metric}, {start_time: 1.0}))
    series.append(({"__name__": mixed_metric}, {start_time: 2.0}))
    protobuf = convert_time_series_to_write_v2_protobuf(series)
    for item in protobuf.timeseries:
        item.metadata.type = item.metadata.MetricType.Value("METRIC_TYPE_GAUGE")
    protobuf.timeseries[-1].histograms.add(
        count_int=1,
        sum=1.0,
        positive_spans=[write_v2_pb2.BucketSpan(offset=0, length=1)],
        positive_deltas=[1],
        timestamp=(start_time + 1) * 1000,
    )

    response = get_response_to_remote_write(
        node.ip_address,
        9093,
        "/write",
        protobuf,
        content_type=WRITE_V2_CONTENT_TYPE,
        headers={"X-Prometheus-Remote-Write-Version": "2.0.0"},
    )
    assert response.status_code == requests.codes.bad_request
    assert "cannot contain both samples and histograms" in response.text
    assert_remote_write_v2_written_headers(response, 0, histograms_written=0)
    assert (
        node.query(
            f"SELECT count() FROM prometheus WHERE metric_name IN ('{valid_metric}', '{mixed_metric}')"
        )
        == "0\n"
    )
    assert (
        node.query(
            f"SELECT count() FROM timeSeriesTags(prometheus) WHERE metric_name IN ('{valid_metric}', '{mixed_metric}')"
        )
        == "0\n"
    )
    assert (
        node.query(
            f"SELECT count() FROM timeSeriesMetricFamilies(prometheus) WHERE metric_family IN ('{valid_metric}', '{mixed_metric}')"
        )
        == "0\n"
    )


def test_remote_write_v2_invalid_first_symbol():
    metric_name = "rw2_invalid_first_symbol"
    protobuf = convert_time_series_to_write_v2_protobuf(
        [({"__name__": metric_name}, {1724118375: 1.0})]
    )
    protobuf.symbols[0] = "not-empty"
    response = get_response_to_remote_write(
        node.ip_address,
        9093,
        "/write",
        protobuf,
        content_type=WRITE_V2_CONTENT_TYPE,
    )
    assert response.status_code == requests.codes.bad_request
    assert_remote_write_v2_written_headers(response, 0)
    assert node.query(
        "SELECT count() FROM timeSeriesMetrics(prometheus) "
        f"WHERE metric_family = '{metric_name}'"
    ) == "0\n"


def test_remote_write_wrong_schema():
    v1_request = convert_time_series_to_protobuf(
        [({"__name__": "rw1_as_rw2"}, {1724118380: 1.0})]
    )
    response = get_response_to_remote_write(
        node.ip_address,
        9093,
        "/write",
        v1_request,
        content_type=WRITE_V2_CONTENT_TYPE,
    )
    assert response.status_code == requests.codes.bad_request

    v2_request = convert_time_series_to_write_v2_protobuf(
        [({"__name__": "rw2_as_rw1"}, {1724118385: 1.0})]
    )
    response = get_response_to_remote_write(
        node.ip_address,
        9093,
        "/write",
        v2_request,
    )
    assert response.status_code == requests.codes.bad_request


def test_remote_write_v2_missing_metric_name():
    time_series = [({"job": "testjob", "instance": "localhost:9090"}, {1724118400: 1.0})]
    protobuf = convert_time_series_to_write_v2_protobuf(time_series)
    response = get_response_to_remote_write(
        node.ip_address,
        9093,
        "/write",
        protobuf,
        content_type=WRITE_V2_CONTENT_TYPE,
        headers={"X-Prometheus-Remote-Write-Version": "2.0.0"},
    )
    assert response.status_code == requests.codes.bad_request


@pytest.mark.parametrize(
    "proto",
    [
        "unknown.Request",
        "prometheus.WriteRequest2",
        "io.prometheus.write.v2.Request.bad",
    ],
)
def test_remote_write_v2_unsupported_proto_parameter(proto):
    time_series = [({"__name__": "rw2_bad_proto"}, {1724118500: 1.0})]
    protobuf = convert_time_series_to_write_v2_protobuf(time_series)
    response = get_response_to_remote_write(
        node.ip_address,
        9093,
        "/write",
        protobuf,
        content_type=f"application/x-protobuf;proto={proto}",
        headers={"X-Prometheus-Remote-Write-Version": "2.0.0"},
    )
    assert response.status_code == requests.codes.unsupported_media_type
    assert "Content-Type" in response.text
    assert "X-Prometheus-Remote-Write-Samples-Written" not in response.headers
    assert "X-Prometheus-Remote-Write-Histograms-Written" not in response.headers
    assert "X-Prometheus-Remote-Write-Exemplars-Written" not in response.headers


def test_remote_write_explicit_v1_content_type():
    start_time = 1724118700
    protobuf = convert_time_series_to_protobuf(
        [({"__name__": "rw1_explicit_proto"}, {start_time: 3.0})]
    )
    send_protobuf_to_remote_write(
        node.ip_address,
        9093,
        "/write",
        protobuf,
        headers={"Content-Type": WRITE_V1_CONTENT_TYPE},
    )
    series = _read_samples("rw1_explicit_proto", start_time, start_time + 1)
    assert len(series) == 1
    assert series[0].samples[0].value == 3.0


def test_remote_write_v2_written_sample_count():
    start_time = 1724118800
    samples = {start_time + i: float(i) for i in range(3)}
    protobuf = convert_time_series_to_write_v2_protobuf(
        [({"__name__": "rw2_written_count"}, samples)]
    )
    response = get_response_to_remote_write(
        node.ip_address,
        9093,
        "/write",
        protobuf,
        content_type=WRITE_V2_CONTENT_TYPE,
        headers={"X-Prometheus-Remote-Write-Version": "2.0.0"},
    )
    assert response.status_code == requests.codes.no_content
    assert_remote_write_v2_written_headers(response, 3)
    series = _read_samples("rw2_written_count", start_time, start_time + 3)
    assert len(series) == 1
    assert len(series[0].samples) == 3


def test_remote_write_v2_async_insert_timeout_omits_written_headers():
    start_time = 1724118850
    metric_name = "rw2_async_timeout"
    protobuf = convert_time_series_to_write_v2_protobuf(
        [({"__name__": metric_name}, {start_time: 1.0})]
    )
    response = get_response_to_remote_write(
        node.ip_address,
        9093,
        "/write?async_insert=1&wait_for_async_insert_timeout=0"
        "&async_insert_use_adaptive_busy_timeout=0&async_insert_busy_timeout_max_ms=3000",
        protobuf,
        content_type=WRITE_V2_CONTENT_TYPE,
        headers={"X-Prometheus-Remote-Write-Version": "2.0.0"},
    )
    assert response.status_code == requests.codes.service_unavailable
    assert "X-Prometheus-Remote-Write-Samples-Written" not in response.headers
    assert "X-Prometheus-Remote-Write-Histograms-Written" not in response.headers
    assert "X-Prometheus-Remote-Write-Exemplars-Written" not in response.headers
    assert_eq_with_retry(
        node,
        "SELECT count() FROM timeSeriesData(prometheus) "
        "WHERE id IN (SELECT id FROM timeSeriesTags(prometheus) "
        f"WHERE metric_name = '{metric_name}')",
        "1",
        retry_count=60,
    )


def test_remote_write_v2_rejects_sample_start_timestamp():
    start_time = 1724118875
    metric_name = "rw2_start_timestamp"
    protobuf = convert_time_series_to_write_v2_protobuf(
        [({"__name__": metric_name}, {start_time: 1.0})]
    )
    protobuf.timeseries[0].samples[0].start_timestamp = (start_time - 10) * 1000
    response = get_response_to_remote_write(
        node.ip_address,
        9093,
        "/write",
        protobuf,
        content_type=WRITE_V2_CONTENT_TYPE,
        headers={"X-Prometheus-Remote-Write-Version": "2.0.0"},
    )
    assert response.status_code == requests.codes.bad_request
    assert_remote_write_v2_written_headers(response, 0)
    assert _read_samples(metric_name, start_time, start_time + 1) == []


def test_remote_write_v2_rejects_histogram_start_timestamp():
    start_time = 1724118880
    metric_name = "rw2_histogram_start_timestamp"
    protobuf = convert_time_series_to_write_v2_protobuf([({"__name__": metric_name}, {})])
    protobuf.timeseries[0].histograms.add(
        count_int=1,
        sum=1.0,
        positive_spans=[write_v2_pb2.BucketSpan(offset=0, length=1)],
        positive_deltas=[1],
        timestamp=start_time * 1000,
        start_timestamp=(start_time - 10) * 1000,
    )
    response = get_response_to_remote_write(
        node.ip_address,
        9093,
        "/write",
        protobuf,
        content_type=WRITE_V2_CONTENT_TYPE,
        headers={"X-Prometheus-Remote-Write-Version": "2.0.0"},
    )
    assert response.status_code == requests.codes.bad_request
    assert_remote_write_v2_written_headers(response, 0)
    assert _read_samples(metric_name, start_time, start_time + 1) == []


def test_remote_write_v2_duplicate_empty_metric_name_with_metadata():
    start_time = 1724118885
    metric_name = "rw2_duplicate_empty_name"
    protobuf = convert_time_series_to_write_v2_protobuf(
        [({"__name__": metric_name}, {start_time: 5.0})]
    )
    name_ref = list(protobuf.symbols).index("__name__")
    protobuf.timeseries[0].labels_refs.extend([name_ref, 0])
    series_metadata = protobuf.timeseries[0].metadata
    series_metadata.type = series_metadata.MetricType.Value("METRIC_TYPE_GAUGE")
    series_metadata.help_ref = len(protobuf.symbols)
    protobuf.symbols.append("Gauge with trailing empty name")
    response = get_response_to_remote_write(
        node.ip_address,
        9093,
        "/write",
        protobuf,
        content_type=WRITE_V2_CONTENT_TYPE,
        headers={"X-Prometheus-Remote-Write-Version": "2.0.0"},
    )
    assert response.status_code == requests.codes.no_content, response.text
    assert_remote_write_v2_written_headers(response, 1)
    assert (
        node.query(
            "SELECT metric_family, type, help "
            "FROM timeSeriesMetricFamilies(prometheus) "
            f"WHERE metric_family = '{metric_name}'"
        )
        == f"{metric_name}\tgauge\tGauge with trailing empty name\n"
    )


def test_remote_write_v2_rejects_exemplars():
    start_time = 1724118900
    metric_name = "rw2_exemplars"
    protobuf = convert_time_series_to_write_v2_protobuf(
        [({"__name__": metric_name}, {start_time: 1.0})]
    )
    protobuf.timeseries[0].exemplars.add(timestamp=start_time * 1000, value=1.0)
    response = get_response_to_remote_write(
        node.ip_address,
        9093,
        "/write",
        protobuf,
        content_type=WRITE_V2_CONTENT_TYPE,
        headers={"X-Prometheus-Remote-Write-Version": "2.0.0"},
    )
    assert response.status_code == requests.codes.bad_request
    assert_remote_write_v2_written_headers(response, 0)
    series = _read_samples(metric_name, start_time, start_time + 1)
    assert series == []


def get_scalar_from_prometheus_writer(query):
    result = json.loads(execute_query_in_prometheus_writer(query, None))["result"]
    assert len(result) == 1, result
    return float(result[0]["value"][1])


def wait_for_positive_scalar_in_prometheus_writer(query):
    # Prometheus sees its own counters through its self-scrape, which lags behind what it has just sent.
    return wait_condition(lambda: get_scalar_from_prometheus_writer(query), lambda value: value > 0, max_attempts=60, delay=0.5)


def expand_buckets(spans, values, cumulative):
    """The populated buckets of one side as {bucket index: count}, the spans expanded as Prometheus iterates them. The values of
    integer buckets arrive as deltas (`cumulative`), the values of float buckets as counts. Empty buckets are dropped: the client pads
    small gaps with them, and Prometheus inserts more into the samples of a chunk when a later sample brings new buckets, while
    ClickHouse returns the buckets as sent."""
    buckets, index, position, count = {}, 0, 0, 0
    for bucket_span in spans:
        index += bucket_span.offset
        for _ in range(bucket_span.length):
            count = count + values[position] if cumulative else values[position]
            if count != 0:
                buckets[index] = count
            index += 1
            position += 1
    return buckets


def canonical_histogram(histogram):
    """The content of a `prompb.Histogram` regardless of how its buckets are cut into spans and of the counter reset hint, which
    Prometheus derives from its chunk boundaries. The sum is taken as bits, so that a stale marker (a NaN) compares equal to itself."""
    is_float = histogram.HasField("count_float")
    if is_float:
        count, zero_count = histogram.count_float, histogram.zero_count_float
        positive = expand_buckets(histogram.positive_spans, histogram.positive_counts, cumulative=False)
        negative = expand_buckets(histogram.negative_spans, histogram.negative_counts, cumulative=False)
    else:
        count, zero_count = histogram.count_int, histogram.zero_count_int
        positive = expand_buckets(histogram.positive_spans, histogram.positive_deltas, cumulative=True)
        negative = expand_buckets(histogram.negative_spans, histogram.negative_deltas, cumulative=True)
    return (
        is_float, histogram.timestamp, count, zero_count, struct.pack("<d", histogram.sum), histogram.schema, histogram.zero_threshold,
        positive, negative, list(histogram.custom_values),
    )


def remote_read_scraped_series(host, port, path, end_timestamp_ms):
    """Every time series scraped by the "writer" Prometheus (the job `prometheus`, so the series sent to ClickHouse by the tests
    directly are left out) with samples in [0, end_timestamp_ms], read over the remote-read protocol: {sorted labels: prompb.TimeSeries}."""
    read_request = remote_pb2.ReadRequest()
    query = read_request.queries.add()
    query.start_timestamp_ms = 0
    query.end_timestamp_ms = end_timestamp_ms
    query.matchers.append(types_pb2.LabelMatcher(type=types_pb2.LabelMatcher.Type.EQ, name="job", value="prometheus"))
    response = extract_protobuf_from_remote_read_response(get_response_to_remote_read(host, port, path, read_request))
    return {
        tuple(sorted((label.name, label.value) for label in series.labels)): series for series in response.results[0].timeseries
    }


def canonical_series(series, max_timestamp_ms):
    """The samples of a `prompb.TimeSeries` up to `max_timestamp_ms` in a form comparable across systems: the float samples as
    (timestamp, bits), so that NaN values compare, and the histograms as `canonical_histogram`."""
    floats = [(sample.timestamp, struct.pack("<d", sample.value)) for sample in series.samples if sample.timestamp <= max_timestamp_ms]
    histograms = [canonical_histogram(histogram) for histogram in series.histograms if histogram.timestamp <= max_timestamp_ms]
    return floats, histograms


def test_remote_read_matches_prometheus():
    # Everything Prometheus scraped and sent is read back from both systems over the remote-read protocol and compared series by
    # series and sample by sample after canonicalization, since the same buckets come back cut into other spans and with other
    # counter reset hints, which each system derives from its storage.
    # Prometheus keeps scraping while the test runs and sends every series in order, so what ClickHouse holds of a series is a
    # prefix of what Prometheus holds: the comparison stops at the last timestamp ClickHouse has stored for the series, and
    # ClickHouse is read first, so that Prometheus has everything ClickHouse has.
    end_timestamp_ms = int(time.time() * 1000) + 3_600_000
    from_clickhouse = remote_read_scraped_series(node.ip_address, 9093, "/read", end_timestamp_ms)
    from_prometheus = remote_read_scraped_series(
        cluster.prometheus_ip["writer"], cluster.prometheus_port["writer"], "/api/v1/read", end_timestamp_ms
    )

    only_in_clickhouse = sorted(set(from_clickhouse) - set(from_prometheus))
    assert not only_in_clickhouse, f"Series unknown to Prometheus: {only_in_clickhouse[:5]}"

    canonical = {}
    for labels, series in from_clickhouse.items():
        max_timestamp_ms = max([sample.timestamp for sample in series.samples] + [histogram.timestamp for histogram in series.histograms])
        canonical[labels] = (canonical_series(series, max_timestamp_ms), canonical_series(from_prometheus[labels], max_timestamp_ms))

    mismatches = {labels: pair for labels, pair in canonical.items() if pair[0] != pair[1]}
    assert not mismatches, f"{len(mismatches)} of {len(canonical)} series differ, e.g. {next(iter(mismatches.items()))}"

    # A digest of the compared data for the log; the counts make sure both kinds of samples took part.
    digest = hashlib.sha256(repr(sorted((labels, clickhouse) for labels, (clickhouse, _) in canonical.items())).encode()).hexdigest()
    num_floats = sum(len(floats) for (floats, _), _ in canonical.values())
    num_histograms = sum(len(histograms) for (_, histograms), _ in canonical.values())
    print(f"Remote-read digest {digest[:16]}: {len(canonical)} series, {num_floats} float samples, {num_histograms} histograms")
    assert num_floats > 0 and num_histograms > 0


def test_nothing_is_lost():
    # Prometheus counts the samples and histograms it sent and the ones the receiver rejected; ClickHouse counts the histograms it dropped.
    wait_for_positive_scalar_in_prometheus_writer("sum(prometheus_remote_storage_histograms_total)")
    # The failed and dropped counters have one series per reason, so they have no series at all when nothing was lost.
    assert get_scalar_from_prometheus_writer("sum(prometheus_remote_storage_samples_failed_total) or vector(0)") == 0
    assert get_scalar_from_prometheus_writer("sum(prometheus_remote_storage_histograms_failed_total) or vector(0)") == 0
    assert get_scalar_from_prometheus_writer("sum(prometheus_remote_storage_histograms_dropped_total) or vector(0)") == 0
    assert node.query("SELECT sum(value) FROM system.events WHERE event = 'PrometheusRemoteWriteDroppedHistograms'") == "0\n"
