import pytest

from helpers.cluster import ClickHouseCluster
from .prometheus_test_utils import (
    convert_metrics_metadata_to_protobuf,
    convert_read_request_to_protobuf,
    convert_time_series_to_protobuf,
    execute_query_via_http_api,
    execute_range_query_via_http_api,
    get_response_to_http_api,
    get_response_to_remote_write,
    receive_protobuf_from_remote_read,
    send_protobuf_to_remote_write,
    types_pb2,
)


cluster = ClickHouseCluster(__file__)

MAIN_HTTP_PORT = 8123
MAIN_HTTP_TIMESERIES_TABLE = "prometheus_http"

node = cluster.add_instance(
    "node",
    main_configs=["configs/http_port.xml"],
    user_configs=["configs/allow_experimental_time_series_table.xml"],
)


def send_to_clickhouse(time_series, write_path="/prometheus/api/v1/write"):
    protobuf = convert_time_series_to_protobuf(time_series)
    send_protobuf_to_remote_write(
        node.ip_address,
        MAIN_HTTP_PORT,
        write_path,
        protobuf,
    )


def read_metric_names(metric_name, start_timestamp, end_timestamp, read_path="/prometheus/api/v1/read"):
    read_request = convert_read_request_to_protobuf(
        "^{}$".format(metric_name), start_timestamp, end_timestamp
    )
    read_response = receive_protobuf_from_remote_read(
        node.ip_address,
        MAIN_HTTP_PORT,
        read_path,
        read_request,
    )
    metric_names = []
    for result in read_response.results:
        for time_series in result.timeseries:
            for label in time_series.labels:
                if label.name == "__name__":
                    metric_names.append(label.value)
    return metric_names


@pytest.fixture(scope="module", autouse=True)
def start_cluster():
    try:
        cluster.start()
        node.query(
            f"CREATE TABLE {MAIN_HTTP_TIMESERIES_TABLE} ENGINE=TimeSeries"
        )
        yield cluster
    finally:
        cluster.shutdown()


def test_main_http_prefixed_remote_write():
    timestamp = 1_700_001_000.0
    metric_name = "main_http_prefixed_write_target"
    before = int(
        node.query(
            f"SELECT count() FROM timeSeriesData({MAIN_HTTP_TIMESERIES_TABLE})"
        ).strip()
    )

    send_to_clickhouse([({"__name__": metric_name}, {timestamp: 11.0})])

    after = int(
        node.query(
            f"SELECT count() FROM timeSeriesData({MAIN_HTTP_TIMESERIES_TABLE})"
        ).strip()
    )
    assert after > before


def test_main_http_prefixed_remote_read():
    timestamp = 1_700_001_100.0
    metric_name = "main_http_prefixed_read_target"

    send_to_clickhouse([({"__name__": metric_name}, {timestamp: 12.0})])

    metric_names = read_metric_names(metric_name, timestamp - 1, timestamp + 1)
    assert metric_name in metric_names


def test_remote_read_with_empty_matching_label_matcher():
    timestamp = 1_700_001_150.0
    metric_name = "remote_read_empty_matching_label_matcher"

    send_to_clickhouse(
        [({"__name__": metric_name, "job": "test"}, {timestamp: 12.0})]
    )

    read_request = convert_read_request_to_protobuf(
        "",
        timestamp,
        timestamp,
        [(types_pb2.LabelMatcher.Type.RE, "job", ".*")],
    )
    read_response = receive_protobuf_from_remote_read(
        node.ip_address,
        MAIN_HTTP_PORT,
        "/prometheus/api/v1/read",
        read_request,
    )

    assert len(read_response.results) == 1
    assert len(read_response.results[0].timeseries) == 1
    labels = {
        label.name: label.value
        for label in read_response.results[0].timeseries[0].labels
    }
    assert labels["__name__"] == metric_name


def test_remote_read_merges_identifiers_with_same_tags():
    timestamp = 1_700_001_160
    metric_name = "remote_read_same_tags"
    table = MAIN_HTTP_TIMESERIES_TABLE

    send_to_clickhouse([({"__name__": metric_name, "job": "test"}, {float(timestamp): 1.0})])

    # The same tags with another identifier and a sample 10 seconds later.
    other_id = "tuple(id.1, toUUID('00000000-0000-0000-0000-000000000001'))"
    node.query(
        f"INSERT INTO FUNCTION timeSeriesSamples({table}) (id, samples, bucket, min_time, max_time) "
        f"SELECT {other_id}, [(toDateTime64({timestamp + 10}, 3), 2.)], bucket, {timestamp + 10}, {timestamp + 10} "
        f"FROM timeSeriesSamples({table}) "
        f"WHERE id IN (SELECT id FROM timeSeriesTags({table}) WHERE metric_name = '{metric_name}')"
    )
    node.query(
        f"INSERT INTO FUNCTION timeSeriesTags({table}) (id, metric_name, tags, bucket) "
        f"SELECT {other_id}, metric_name, tags, bucket FROM timeSeriesTags({table}) WHERE metric_name = '{metric_name}'"
    )

    read_response = receive_protobuf_from_remote_read(
        node.ip_address,
        MAIN_HTTP_PORT,
        "/prometheus/api/v1/read",
        convert_read_request_to_protobuf(metric_name, timestamp, timestamp + 10),
    )

    assert len(read_response.results) == 1
    time_series = read_response.results[0].timeseries
    assert len(time_series) == 1
    assert {label.name: label.value for label in time_series[0].labels} == {
        "__name__": metric_name,
        "job": "test",
    }
    assert [(sample.timestamp, sample.value) for sample in time_series[0].samples] == [
        (timestamp * 1000, 1.0),
        ((timestamp + 10) * 1000, 2.0),
    ]


def test_main_http_prefixed_query_api():
    timestamp = 1_700_001_200.0
    metric_name = "main_http_prefixed_query_target"

    send_to_clickhouse([({"__name__": metric_name}, {timestamp: 13.0})])

    data = execute_query_via_http_api(
        node.ip_address,
        MAIN_HTTP_PORT,
        "/prometheus/api/v1/query",
        metric_name,
        timestamp=timestamp,
    )
    assert metric_name in data


def test_main_http_prefixed_query_range_api():
    timestamp = 1_700_001_250.0
    metric_name = "main_http_prefixed_query_range_target"

    send_to_clickhouse([({"__name__": metric_name}, {timestamp: 13.5})])

    data = execute_range_query_via_http_api(
        node.ip_address,
        MAIN_HTTP_PORT,
        "/prometheus/api/v1/query_range",
        metric_name,
        timestamp - 1,
        timestamp + 1,
        "1",
    )
    assert metric_name in data


def test_main_http_prefixed_metadata_api():
    metric_name = "main_http_prefixed_metadata_target"
    help_text = "Metadata routed through the main HTTP port"

    send_protobuf_to_remote_write(
        node.ip_address,
        MAIN_HTTP_PORT,
        "/prometheus/api/v1/write",
        convert_metrics_metadata_to_protobuf([(metric_name, "COUNTER", help_text, "")]),
    )

    url = (
        f"http://{node.ip_address}:{MAIN_HTTP_PORT}"
        f"/prometheus/api/v1/metadata?metric={metric_name}"
    )
    response = get_response_to_http_api(url)
    assert response.status_code == 200, response.text
    data = response.json()
    assert data["status"] == "success"
    assert data["data"] == {
        metric_name: [{"type": "counter", "help": help_text, "unit": ""}]
    }


def test_main_http_prefixed_label_values_api():
    timestamp = 1_700_001_275.0
    metric_name = "main_http_prefixed_label_values_target"
    # No other test of this module writes a time series with this label.
    label_name = "main_http_prefixed_label"
    label_value = "integration_test"

    send_to_clickhouse(
        [({"__name__": metric_name, label_name: label_value}, {timestamp: 1.0})]
    )

    url = (
        f"http://{node.ip_address}:{MAIN_HTTP_PORT}"
        f"/prometheus/api/v1/label/{label_name}/values"
        f"?start={int(timestamp - 1)}"
        f"&end={int(timestamp + 1)}"
    )
    response = get_response_to_http_api(url)
    assert response.status_code == 200, response.text
    data = response.json()
    assert data["status"] == "success"
    assert data["data"] == [label_value]


def test_main_http_prefixed_error_before_dispatch():
    # The query API answers in JSON, while remote write keeps the plain text error.
    response = get_response_to_http_api(
        f"http://{node.ip_address}:{MAIN_HTTP_PORT}"
        f"/prometheus/api/v1/query?query=vector(1)&no_such_setting=1"
    )
    assert response.status_code == 404, response.text
    assert response.headers["Content-Type"] == "application/json"
    assert response.json()["status"] == "error"
    assert "UNKNOWN_SETTING" in response.json()["error"]

    response = get_response_to_remote_write(
        node.ip_address,
        MAIN_HTTP_PORT,
        "/prometheus/api/v1/write?no_such_setting=1",
        convert_time_series_to_protobuf([({"__name__": "unused"}, {1.0: 1.0})]),
    )
    assert response.status_code == 404, response.text
    assert response.text.startswith("Code: 115."), response.text


def test_main_http_prefixed_and_bare_share_table():
    timestamp = 1_700_001_600.0
    prefixed_metric = "main_http_coexist_prefixed"
    bare_metric = "main_http_coexist_bare"

    send_to_clickhouse([({"__name__": prefixed_metric}, {timestamp: 17.0})])
    prefixed_read = read_metric_names(
        prefixed_metric,
        timestamp - 1,
        timestamp + 1,
        "/api/v1/read",
    )
    assert prefixed_metric in prefixed_read

    send_to_clickhouse(
        [({"__name__": bare_metric}, {timestamp + 1: 18.0})],
        "/api/v1/write",
    )
    bare_read = read_metric_names(bare_metric, timestamp, timestamp + 2)
    assert bare_metric in bare_read
