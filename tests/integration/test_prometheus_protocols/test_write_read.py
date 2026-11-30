import pytest

from helpers.cluster import ClickHouseCluster
from helpers.test_tools import assert_eq_with_retry
from .prometheus_test_utils import (
    compress_remote_write_request,
    convert_read_request_to_protobuf,
    convert_time_series_to_protobuf,
    execute_query_via_http_api,
    get_response_to_remote_read,
    get_response_to_remote_write,
    receive_protobuf_from_remote_read,
    send_protobuf_to_remote_write,
    types_pb2,
)
import http.client
import re
import requests
import time
import urllib.parse
import uuid


cluster = ClickHouseCluster(__file__)

node = cluster.add_instance(
    "node",
    main_configs=["configs/prometheus.xml"],
    user_configs=["configs/allow_experimental_time_series_table.xml"],
    with_prometheus_writer=True,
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
        f"SELECT * FROM prometheusQuery(prometheus, '{query}', {timestamp})"
    )


@pytest.fixture(scope="module", autouse=True)
def start_cluster():
    try:
        cluster.start()
        node.query("CREATE TABLE prometheus ENGINE=TimeSeries")
        wait_for_scraped_data()
        send_big_data()
        node.query(
            "CREATE TABLE prometheus_dynamic ENGINE=TimeSeries "
            "SETTINGS prometheus_remote_write_dynamic_routing_enabled = 1"
        )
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
    chpattern = "\\[\\('__name__','up'\\),\\('instance','localhost:9090'\\),\\('job','prometheus'\\)]\t[^\t]*\t1\n"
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


def test_remote_write_dynamic_routing():
    timestamp = time.time()
    write_request = convert_time_series_to_protobuf(
        [({"__name__": "dynamic_metric", "job": "dynamic_test"}, {timestamp: 1.0})]
    )
    send_protobuf_to_remote_write(
        node.ip_address,
        9093,
        "default/prometheus_dynamic/write",
        write_request,
    )
    assert_eq_with_retry(
        node, "SELECT count() > 0 FROM timeSeriesData(prometheus_dynamic)", "1"
    )


def test_api_v1_remote_write_dynamic_routing():
    timestamp = time.time()
    write_request = convert_time_series_to_protobuf(
        [({"__name__": "dynamic_api_v1_metric", "job": "dynamic_test"}, {timestamp: 1.0})]
    )
    send_protobuf_to_remote_write(
        node.ip_address,
        9093,
        "default/prometheus_dynamic/api/v1/write",
        write_request,
    )
    assert_eq_with_retry(
        node,
        "SELECT count() FROM timeSeriesTags(prometheus_dynamic) "
        "WHERE metric_name = 'dynamic_api_v1_metric'",
        "1",
    )


def test_remote_write_dynamic_routing_decodes_url_path_segments():
    table_name = "prometheus dynamic encoded"
    quoted_table_name = f"`{table_name}`"
    node.query(f"DROP TABLE IF EXISTS {quoted_table_name} SYNC")
    node.query(
        f"CREATE TABLE {quoted_table_name} ENGINE=TimeSeries "
        "SETTINGS prometheus_remote_write_dynamic_routing_enabled = 1"
    )

    try:
        timestamp = time.time()
        write_request = convert_time_series_to_protobuf(
            [({"__name__": "dynamic_encoded_metric", "job": "dynamic_test"}, {timestamp: 1.0})]
        )
        encoded_table_name = urllib.parse.quote(table_name, safe="")
        send_protobuf_to_remote_write(
            node.ip_address,
            9093,
            f"default/{encoded_table_name}/write",
            write_request,
        )
        assert_eq_with_retry(
            node,
            f"SELECT count() FROM timeSeriesTags({quoted_table_name}) "
            "WHERE metric_name = 'dynamic_encoded_metric'",
            "1",
        )
    finally:
        node.query(f"DROP TABLE IF EXISTS {quoted_table_name} SYNC")


def test_remote_write_dynamic_routing_disabled_for_table():
    timestamp = time.time()
    write_request = convert_time_series_to_protobuf(
        [({"__name__": "disabled_dynamic_metric", "job": "dynamic_test"}, {timestamp: 1.0})]
    )

    response = get_response_to_remote_write(
        node.ip_address,
        9093,
        "default/prometheus/write",
        write_request,
    )

    assert response.status_code == requests.codes.bad_request
    assert "Prometheus remote write dynamic routing is disabled" in response.text
    assert "default.prometheus" in response.text
    assert (
        node.query(
            "SELECT count() FROM timeSeriesTags(prometheus) "
            "WHERE metric_name = 'disabled_dynamic_metric'"
        ).strip()
        == "0"
    )


def test_remote_write_dynamic_routing_requires_insert_privilege():
    # The `INSERT` privilege must be checked before the target table is looked up in the catalog, so that a user
    # without it cannot use a table-less dynamic handler to probe table names: a missing table, a table with a
    # wrong engine and a table that did not opt into dynamic routing must all look the same (`ACCESS_DENIED`).
    timestamp = time.time()
    write_request = convert_time_series_to_protobuf(
        [({"__name__": "no_insert_privilege_metric", "job": "dynamic_test"}, {timestamp: 1.0})]
    )
    node.query("CREATE USER prometheus_no_insert IDENTIFIED BY 'secret'")
    node.query("GRANT SELECT ON default.* TO prometheus_no_insert")
    node.query("CREATE TABLE prometheus_not_time_series (x UInt8) ENGINE=Memory")
    try:
        for path in [
            "default/prometheus_dynamic/write",
            "default/prometheus/write",
            "default/prometheus_not_time_series/write",
            "default/prometheus_no_such_table/write",
            "no_such_database/prometheus_dynamic/write",
        ]:
            response = get_response_to_remote_write(
                node.ip_address,
                9093,
                path,
                write_request,
                headers={"X-ClickHouse-User": "prometheus_no_insert", "X-ClickHouse-Key": "secret"},
            )
            assert response.status_code == requests.codes.forbidden, path
            assert "ACCESS_DENIED" in response.text, path
            assert "Not enough privileges" in response.text, path
            assert "UNKNOWN_TABLE" not in response.text, path
            assert "UNKNOWN_DATABASE" not in response.text, path
            assert "dynamic routing is disabled" not in response.text, path
            assert "is not TimeSeries" not in response.text, path

        assert (
            node.query(
                "SELECT count() FROM timeSeriesTags(prometheus_dynamic) "
                "WHERE metric_name = 'no_insert_privilege_metric'"
            ).strip()
            == "0"
        )

        # With the `INSERT` privilege the same user can write through the dynamic handler. The grant covers the
        # whole database because the `TimeSeries` sink inserts into the inner tables with the caller's context.
        node.query("GRANT INSERT ON default.* TO prometheus_no_insert")
        send_protobuf_to_remote_write(
            node.ip_address,
            9093,
            "default/prometheus_dynamic/write",
            write_request,
            headers={"X-ClickHouse-User": "prometheus_no_insert", "X-ClickHouse-Key": "secret"},
        )
        assert_eq_with_retry(
            node,
            "SELECT count() FROM timeSeriesTags(prometheus_dynamic) "
            "WHERE metric_name = 'no_insert_privilege_metric'",
            "1",
        )
    finally:
        node.query("DROP USER IF EXISTS prometheus_no_insert")
        node.query("DROP TABLE IF EXISTS prometheus_not_time_series")


def test_remote_write_query_parameter_routing_keeps_existing_behavior_without_table_setting():
    timestamp = time.time()
    write_request = convert_time_series_to_protobuf(
        [({"__name__": "query_parameter_route_metric", "job": "dynamic_test"}, {timestamp: 1.0})]
    )

    send_protobuf_to_remote_write(
        node.ip_address,
        9093,
        "write_query_params?database=default&table=prometheus",
        write_request,
    )
    assert_eq_with_retry(
        node,
        "SELECT count() FROM timeSeriesTags(prometheus) "
        "WHERE metric_name = 'query_parameter_route_metric'",
        "1",
    )


def test_remote_write_url_path_routing_rejects_query_parameter_target_table():
    timestamp = time.time()
    write_request = convert_time_series_to_protobuf(
        [({"__name__": "conflicting_dynamic_route_metric", "job": "dynamic_test"}, {timestamp: 1.0})]
    )

    response = get_response_to_remote_write(
        node.ip_address,
        9093,
        "default/prometheus_dynamic/write?database=default&table=prometheus",
        write_request,
    )

    assert response.status_code == requests.codes.bad_request
    assert "URL path routing cannot be combined with the 'database' or 'table' query parameters" in response.text
    assert (
        node.query(
            "SELECT count() FROM timeSeriesTags(prometheus_dynamic) "
            "WHERE metric_name = 'conflicting_dynamic_route_metric'"
        ).strip()
        == "0"
    )
    assert (
        node.query(
            "SELECT count() FROM timeSeriesTags(prometheus) "
            "WHERE metric_name = 'conflicting_dynamic_route_metric'"
        ).strip()
        == "0"
    )


def test_remote_write_dynamic_routing_setting_can_be_altered():
    table_name = "prometheus_dynamic_alter"
    node.query(f"DROP TABLE IF EXISTS {table_name} SYNC")
    node.query(f"CREATE TABLE {table_name} ENGINE=TimeSeries")

    try:
        timestamp = time.time()
        write_request = convert_time_series_to_protobuf(
            [({"__name__": "alter_dynamic_metric", "job": "dynamic_test"}, {timestamp: 1.0})]
        )

        response = get_response_to_remote_write(
            node.ip_address,
            9093,
            f"default/{table_name}/write",
            write_request,
        )
        assert response.status_code == requests.codes.bad_request
        assert "Prometheus remote write dynamic routing is disabled" in response.text
        assert f"default.{table_name}" in response.text

        node.query(
            f"ALTER TABLE {table_name} MODIFY SETTING "
            "prometheus_remote_write_dynamic_routing_enabled = 1"
        )
        send_protobuf_to_remote_write(
            node.ip_address,
            9093,
            f"default/{table_name}/write",
            write_request,
        )
        assert_eq_with_retry(
            node,
            f"SELECT count() FROM timeSeriesTags({table_name}) "
            "WHERE metric_name = 'alter_dynamic_metric'",
            "1",
        )

        node.query(
            f"ALTER TABLE {table_name} RESET SETTING "
            "prometheus_remote_write_dynamic_routing_enabled"
        )
        disabled_write_request = convert_time_series_to_protobuf(
            [({"__name__": "alter_dynamic_metric_after_reset", "job": "dynamic_test"}, {time.time(): 1.0})]
        )
        response = get_response_to_remote_write(
            node.ip_address,
            9093,
            f"default/{table_name}/write",
            disabled_write_request,
        )
        assert response.status_code == requests.codes.bad_request
        assert "Prometheus remote write dynamic routing is disabled" in response.text
        assert (
            node.query(
                f"SELECT count() FROM timeSeriesTags({table_name}) "
                "WHERE metric_name = 'alter_dynamic_metric_after_reset'"
            ).strip()
            == "0"
        )
    finally:
        node.query(f"DROP TABLE IF EXISTS {table_name} SYNC")


def test_remote_write_url_path_routing_with_encoded_slash_in_table_name():
    # Regression test: the request path must be split into segments *before* percent-decoding, otherwise
    # a `%2F` inside the table name decodes into a segment separator and a `TimeSeries` table whose name
    # contains a slash becomes unreachable (the path would look like it has one segment too many).
    table_name = "prometheus_dynamic/slash"
    encoded_table_name = "prometheus_dynamic%2Fslash"
    node.query(f"DROP TABLE IF EXISTS `{table_name}` SYNC")
    node.query(
        f"CREATE TABLE `{table_name}` ENGINE=TimeSeries "
        "SETTINGS prometheus_remote_write_dynamic_routing_enabled = 1"
    )

    try:
        timestamp = time.time()
        write_request = convert_time_series_to_protobuf(
            [({"__name__": "encoded_slash_metric", "job": "dynamic_test"}, {timestamp: 1.0})]
        )

        send_protobuf_to_remote_write(
            node.ip_address,
            9093,
            f"default/{encoded_table_name}/write",
            write_request,
        )

        assert_eq_with_retry(
            node,
            f"SELECT count() FROM timeSeriesTags(`{table_name}`) "
            "WHERE metric_name = 'encoded_slash_metric'",
            "1",
        )
    finally:
        node.query(f"DROP TABLE IF EXISTS `{table_name}` SYNC")


def test_api_v1_url_path_routing_rejects_legacy_fixed_prefix():
    # Regression test: a `prometheus_api_v1` handler that enables URL path routing on the legacy fixed
    # `/prometheus/api/v1` prefix must reject a request to `/prometheus/api/v1/write` (the path does not
    # match `/{database}/{table}/api/v1/write`) instead of silently reinterpreting it as database
    # `prometheus`, table `api` and inserting into an opted-in `prometheus.api` table.
    node.query("CREATE DATABASE IF NOT EXISTS prometheus")
    node.query("DROP TABLE IF EXISTS prometheus.api SYNC")
    node.query(
        "CREATE TABLE prometheus.api ENGINE=TimeSeries "
        "SETTINGS prometheus_remote_write_dynamic_routing_enabled = 1"
    )

    try:
        timestamp = time.time()
        write_request = convert_time_series_to_protobuf(
            [({"__name__": "legacy_prefix_route_metric", "job": "dynamic_test"}, {timestamp: 1.0})]
        )

        response = get_response_to_remote_write(
            node.ip_address,
            9093,
            "prometheus/api/v1/write",
            write_request,
        )

        assert response.status_code == requests.codes.bad_request
        assert "does not match the expected dynamic routing shape" in response.text
        assert (
            node.query(
                "SELECT count() FROM timeSeriesTags(prometheus.api) "
                "WHERE metric_name = 'legacy_prefix_route_metric'"
            ).strip()
            == "0"
        )
    finally:
        node.query("DROP TABLE IF EXISTS prometheus.api SYNC")
        node.query("DROP DATABASE IF EXISTS prometheus SYNC")


def test_remote_write_dynamic_routing_rejects_invalid_percent_escape():
    # A malformed percent-escape in the request target is a client mistake: it must be answered with HTTP 400,
    # not HTTP 500, otherwise remote-write senders treat it as a retriable server failure.
    # The credentials in the query string must not leak into the error message or the server log.
    timestamp = time.time()
    write_request = convert_time_series_to_protobuf(
        [({"__name__": "invalid_escape_metric", "job": "dynamic_test"}, {timestamp: 1.0})]
    )

    secret = "invalid_escape_leaked_secret"
    for target in [
        "/default/%ZZ/write",
        "/default/%ZZ/api/v1/write",
        f"/default/%ZZ/write?user=default&password={secret}",
        f"/default/%ZZ/api/v1/write?user=default&password={secret}",
        f"/default/prometheus_dynamic/write?user=default&password=%ZZ{secret}",
        f"/default/prometheus_dynamic/api/v1/write?user=default&password=%ZZ{secret}",
    ]:
        # `requests` would re-quote the invalid escape as `%25ZZ`, so send the raw request target with `http.client`.
        connection = http.client.HTTPConnection(node.ip_address, 9093, timeout=30)
        try:
            connection.request(
                "POST",
                target,
                body=write_request.SerializeToString(),
                headers={
                    "Content-Encoding": "snappy",
                    "Content-Type": "application/x-protobuf",
                },
            )
            response = connection.getresponse()
            body = response.read().decode(errors="replace")
        finally:
            connection.close()

        assert response.status == 400, (target, body)
        assert "BAD_ARGUMENTS" in body, (target, body)
        assert secret not in body, (target, body)

    node.query("SYSTEM FLUSH LOGS")
    assert not node.contains_in_log(secret)


def test_remote_write_dynamic_routing_ignores_url_in_query_parameter():
    # Only the path of the request target selects the table: a URL passed as the value of a query parameter
    # must not be taken for the authority of an absolute-form target.
    table_name = "prometheus_dynamic_other"
    node.query(f"DROP TABLE IF EXISTS {table_name} SYNC")
    node.query(
        f"CREATE TABLE {table_name} ENGINE=TimeSeries "
        "SETTINGS prometheus_remote_write_dynamic_routing_enabled = 1"
    )

    try:
        write_request = convert_time_series_to_protobuf(
            [({"__name__": "url_in_query_parameter_metric", "job": "dynamic_test"}, {time.time(): 1.0})]
        )
        send_protobuf_to_remote_write(
            node.ip_address,
            9093,
            f"default/prometheus_dynamic/write?query_id=http://host/default/{table_name}/write",
            write_request,
        )
        assert_eq_with_retry(
            node,
            "SELECT count() FROM timeSeriesTags(prometheus_dynamic) "
            "WHERE metric_name = 'url_in_query_parameter_metric'",
            "1",
        )
        assert (
            node.query(
                f"SELECT count() FROM timeSeriesTags({table_name}) "
                "WHERE metric_name = 'url_in_query_parameter_metric'"
            ).strip()
            == "0"
        )
    finally:
        node.query(f"DROP TABLE IF EXISTS {table_name} SYNC")


def test_remote_write_with_column_level_insert_grants():
    # A sender may have `INSERT` granted only on the columns remote write inserts, as for any `INSERT`.
    # This works both with a fixed target table and with dynamic routing.
    table_name = "prometheus_column_grants"
    node.query(f"DROP TABLE IF EXISTS {table_name} SYNC")
    node.query(
        f"CREATE TABLE {table_name} ENGINE=TimeSeries "
        "SETTINGS prometheus_remote_write_dynamic_routing_enabled = 1"
    )
    node.query("DROP USER IF EXISTS prometheus_column_grants")
    node.query("CREATE USER prometheus_column_grants IDENTIFIED BY 'secret'")

    try:
        node.query(
            f"GRANT INSERT(metric_name, tags, samples) ON default.{table_name} TO prometheus_column_grants"
        )
        # The `TimeSeries` sink inserts into the inner tables with the caller's context.
        uuid = node.query(
            f"SELECT uuid FROM system.tables WHERE database = 'default' AND name = '{table_name}'"
        ).strip()
        inner_tables = node.query(
            f"SELECT name FROM system.tables WHERE database = 'default' AND name LIKE '.inner_id.%.{uuid}'"
        ).split()
        assert inner_tables
        for inner_table in inner_tables:
            node.query(f"GRANT INSERT ON default.`{inner_table}` TO prometheus_column_grants")

        headers = {"X-ClickHouse-User": "prometheus_column_grants", "X-ClickHouse-Key": "secret"}
        for path, metric_name in [
            (f"write_query_params?database=default&table={table_name}", "column_grants_fixed_metric"),
            (f"default/{table_name}/write", "column_grants_dynamic_metric"),
        ]:
            write_request = convert_time_series_to_protobuf(
                [({"__name__": metric_name, "job": "dynamic_test"}, {time.time(): 1.0})]
            )
            send_protobuf_to_remote_write(node.ip_address, 9093, path, write_request, headers=headers)
            assert_eq_with_retry(
                node,
                f"SELECT count() FROM timeSeriesTags({table_name}) WHERE metric_name = '{metric_name}'",
                "1",
            )
    finally:
        node.query("DROP USER IF EXISTS prometheus_column_grants")
        node.query(f"DROP TABLE IF EXISTS {table_name} SYNC")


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
