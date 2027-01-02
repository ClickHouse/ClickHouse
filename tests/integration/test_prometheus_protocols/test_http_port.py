import pytest

from helpers.cluster import ClickHouseCluster
from .prometheus_test_utils import (
    convert_metrics_metadata_to_protobuf,
    convert_read_request_to_protobuf,
    convert_time_series_to_protobuf,
    execute_query_via_http_api,
    execute_range_query_via_http_api,
    get_response_to_http_api,
    get_response_to_http_api_query,
    get_response_to_remote_read,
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


def test_hidden_table_has_the_same_answer_as_a_missing_one():
    def get_answers(user):
        """The status and the text of the answers of write, read and query for each name."""
        write_request = convert_time_series_to_protobuf([({"__name__": "hidden"}, {1_700_001_700.0: 1.0})])
        read_request = convert_read_request_to_protobuf("^hidden$", 1_700_001_699.0, 1_700_001_701.0)
        answers = {"write": [], "read": [], "query": []}
        for database, table in [
            ("hidden_db", "hidden_ts"),
            ("hidden_db", "hidden_mt"),
            ("hidden_db", "absent_table"),
            ("absent_db", "hidden_ts"),
        ]:
            params = {"user": user, "database": database, "table": table}
            query_string = "&".join(f"{name}={value}" for name, value in params.items())
            responses = {
                "write": get_response_to_remote_write(
                    node.ip_address, MAIN_HTTP_PORT, f"/any_table/api/v1/write?{query_string}", write_request
                ),
                "read": get_response_to_remote_read(
                    node.ip_address, MAIN_HTTP_PORT, f"/any_table/api/v1/read?{query_string}", read_request
                ),
                "query": get_response_to_http_api_query(
                    node.ip_address, MAIN_HTTP_PORT, "/any_table/api/v1/query", "hidden", params=params
                ),
            }
            for api, response in responses.items():
                text = "" if response.ok else response.text.replace(database, "{database}").replace(table, "{table}")
                answers[api].append((response.status_code, text))
        return answers

    node.query(
        """
        CREATE DATABASE hidden_db;
        CREATE TABLE hidden_db.hidden_ts ENGINE = TimeSeries;
        CREATE TABLE hidden_db.hidden_mt (x UInt8) ENGINE = MergeTree ORDER BY x;
        CREATE USER no_grants_user, granted_user IDENTIFIED WITH no_password;
        GRANT SELECT, INSERT ON hidden_db.* TO granted_user;
        GRANT SELECT, INSERT ON absent_db.* TO granted_user;
        GRANT CREATE TEMPORARY TABLE ON *.* TO granted_user;
        """
    )
    try:
        for api, answers in get_answers("no_grants_user").items():
            grant = "INSERT" if api == "write" else "SELECT"
            assert len(set(answers)) == 1, (api, answers)
            assert answers[0][0] == 403, (api, answers)
            assert f"necessary to have the grant {grant} ON {{database}}.{{table}}" in answers[0][1], (api, answers)

        # A user who can see the names is told what is wrong with them.
        for api, answers in get_answers("granted_user").items():
            assert answers[0][0] in (200, 204), (api, answers)
            assert "UNKNOWN_TABLE" in answers[2][1], (api, answers)
            assert "UNKNOWN_DATABASE" in answers[3][1], (api, answers)
    finally:
        node.query("DROP USER no_grants_user, granted_user; DROP DATABASE hidden_db;")
