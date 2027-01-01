import pytest

from helpers.cluster import ClickHouseCluster
from helpers.test_tools import assert_eq_with_retry, wait_condition
from .prometheus_test_utils import (
    WRITE_V1_CONTENT_TYPE,
    WRITE_V2_CONTENT_TYPE,
    WriteV2RequestBuilder,
    assert_no_remote_write_v2_written_headers,
    assert_remote_write_v2_written_headers,
    compress_remote_write_request,
    convert_read_request_to_protobuf,
    convert_time_series_to_protobuf,
    convert_time_series_to_write_v2_protobuf,
    execute_query_via_http_api,
    extract_protobuf_from_remote_read_response,
    get_response_to_remote_read,
    get_response_to_remote_write,
    get_response_to_remote_write_v2,
    receive_protobuf_from_remote_read,
    remote_pb2,
    send_protobuf_to_remote_write,
    types_pb2,
    write_v2_pb2,
)
import hashlib
import http.client
import json
import re
import requests
import struct
import time
import urllib.parse
import uuid
from pathlib import Path


# The "writer" Prometheus scrapes itself with native histograms enabled and sends them to ClickHouse over remote-write together with
# the float samples. Prometheus exposes a native histogram about itself (`prometheus_http_request_duration_seconds`). Native histograms
# with custom buckets never arrive this way: Prometheus 3.7 and later don't send them over remote-write 1.0 (see test_native_histograms.py
# for hand-crafted ones).
# The same Prometheus sends the same data once more, over remote-write 2.0, to the table `prometheus_v2`.

cluster = ClickHouseCluster(__file__)

# The handlers (configs/prometheus.xml) are added after the table exists, see `start_cluster`.
node = cluster.add_instance(
    "node",
    user_configs=["configs/allow_experimental_time_series_table.xml"],
    with_prometheus_writer=True,
    prometheus_writer_native_histograms=True,
    with_prometheus_reader=True,
    handle_prometheus_remote_write=(9093, "/write"),
    handle_prometheus_remote_write_v2=(9093, "/write_v2"),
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
        f"SELECT * EXCEPT (histogram, histograms) FROM prometheusQuery(prometheus, '{query}', time = {timestamp})"
    )


@pytest.fixture(scope="module", autouse=True)
def start_cluster():
    try:
        cluster.start()
        node.query("CREATE TABLE prometheus ENGINE=TimeSeries")
        node.query("CREATE TABLE prometheus_v2 ENGINE=TimeSeries")
        # Open the remote-write listener after its destinations exist. Earlier connection failures are retryable;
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

    for content_type in ("text/plain", "application/x-protobuf;proto=io.prometheus.write.v3.Request"):
        response = get_response_to_remote_write(
            node.ip_address, 9093, "/write", protobuf, content_type=content_type
        )
        assert response.status_code == requests.codes.unsupported_media_type
        assert "Content-Type" in response.text
        assert_no_remote_write_v2_written_headers(response)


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
    assert "Cannot parse the request body" in response.text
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


def test_remote_write_invalid_utf8():
    """Text that isn't valid UTF-8 (here "°C" in Latin-1) is stored as it is, like Prometheus does,
    instead of failing the whole request."""
    v1_metric_name = f"invalid_utf8_{uuid.uuid4().hex}"
    v1_request = convert_time_series_to_protobuf([({"__name__": v1_metric_name, "temperature": "~C"}, {1724117000: 1.0})])
    v1_request.metadata.append(
        types_pb2.MetricMetadata(
            metric_family_name=v1_metric_name, type=types_pb2.MetricMetadata.MetricType.GAUGE, help="~C", unit="~C"
        )
    )
    v2_metric_name = f"invalid_utf8_v2_{uuid.uuid4().hex}"
    v2_builder = WriteV2RequestBuilder()
    v2_builder.add_series(
        {"__name__": v2_metric_name, "temperature": "~C"}, {1724117000: 1.0}, metadata=("METRIC_TYPE_GAUGE", "~C", "~C")
    )

    # A remote-write 2.0 request has the text once, in its symbols.
    for metric_name, write_request, content_type, text_count in [
        (v1_metric_name, v1_request, "application/x-protobuf", 3),
        (v2_metric_name, v2_builder.request, WRITE_V2_CONTENT_TYPE, 1),
    ]:
        # The Python stubs refuse invalid UTF-8, so it's put into the serialized request.
        serialized = write_request.SerializeToString()
        assert serialized.count(b"~C") == text_count
        response = requests.post(
            f"http://{node.ip_address}:9093/write",
            data=compress_remote_write_request(serialized.replace(b"~C", b"\xb0C"), "snappy"),
            headers={
                "Content-Encoding": "snappy",
                "Content-Type": content_type,
                "User-Agent": requests.utils.default_user_agent(),
                "X-Prometheus-Remote-Write-Version": "0.1.0",
            },
        )
        assert response.status_code == requests.codes.no_content, response.text
        assert (
            node.query(f"SELECT hex(tags['temperature']) FROM timeSeriesTags(prometheus) WHERE metric_name = '{metric_name}'")
            == "B043\n"
        )
        assert (
            node.query(
                f"SELECT hex(help), hex(unit) FROM timeSeriesMetricFamilies(prometheus) WHERE metric_family = '{metric_name}'"
            )
            == "B043\tB043\n"
        )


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


def post_write_v2(protobuf, path="/write", content_encoding="snappy"):
    return get_response_to_remote_write_v2(
        node.ip_address, 9093, path, protobuf, content_encoding=content_encoding
    )


# The stored rows of the metrics whose names start with `prefix`, with the prefix removed.
# The column `type` joins the time series with their metric families.
def read_stored(prefix):
    time_series = node.query(
        f"SELECT replaceOne(metric_name, '{prefix}', ''), replaceAll(toString(tags), '{prefix}', ''), toString(samples), type "
        f"FROM prometheus WHERE startsWith(metric_name, '{prefix}') ORDER BY ALL"
    )
    metric_families = node.query(
        f"SELECT replaceOne(metric_family, '{prefix}', ''), type, unit, help "
        f"FROM timeSeriesMetricFamilies(prometheus) WHERE startsWith(metric_family, '{prefix}') ORDER BY ALL"
    )
    return time_series, metric_families


# Start timestamps and an empty metadata change nothing.
def test_remote_write_v2_writes_the_same_as_v1():
    timestamp = 1724118000
    v1_prefix = f"rw1_{uuid.uuid4().hex}_"
    v2_prefix = f"rw2_{uuid.uuid4().hex}_"

    def time_series(prefix):
        return [
            ({"__name__": prefix + "up", "job": "test"}, {timestamp: 1.0, timestamp + 1: 2.0}),
            # A classic histogram of the family `duration`.
            ({"__name__": prefix + "duration_bucket", "le": "+Inf"}, {timestamp: 4.0}),
            ({"__name__": prefix + "duration_sum"}, {timestamp: 2.5}),
            ({"__name__": prefix + "no_metadata"}, {timestamp: 3.0}),
            # A summary whose family name ends like a suffix.
            ({"__name__": prefix + "calls_count", "quantile": "0.9"}, {timestamp: 0.5}),
            ({"__name__": prefix + "calls_count_sum"}, {timestamp: 5.0}),
            ({"__name__": prefix + "calls_count_count"}, {timestamp: 10.0}),
        ]

    v1_request = convert_time_series_to_protobuf(time_series(v1_prefix))
    v1_request.metadata.add(
        type=types_pb2.MetricMetadata.GAUGE, metric_family_name=v1_prefix + "up", help="Whether the target is up"
    )
    v1_request.metadata.add(
        type=types_pb2.MetricMetadata.HISTOGRAM,
        metric_family_name=v1_prefix + "duration",
        help="Duration of requests",
        unit="seconds",
    )
    v1_request.metadata.add(
        type=types_pb2.MetricMetadata.SUMMARY, metric_family_name=v1_prefix + "calls_count", help="Count of calls"
    )
    send_protobuf_to_remote_write(
        node.ip_address, 9093, "/write", v1_request, headers={"Content-Type": WRITE_V1_CONTENT_TYPE}
    )

    builder = WriteV2RequestBuilder()
    histogram_metadata = ("METRIC_TYPE_HISTOGRAM", "Duration of requests", "seconds")
    summary_metadata = ("METRIC_TYPE_SUMMARY", "Count of calls", "")
    metadata = [("METRIC_TYPE_GAUGE", "Whether the target is up", ""), histogram_metadata, histogram_metadata, None]
    metadata += [summary_metadata] * 3
    for (labels, samples), series_metadata in zip(time_series(v2_prefix), metadata):
        builder.add_series(labels, samples, metadata=series_metadata)
    for sample in builder.request.timeseries[0].samples:
        sample.start_timestamp = (timestamp - 60) * 1000
    response = post_write_v2(builder.request, content_encoding="zstd")
    assert response.status_code == requests.codes.no_content, response.text
    assert_remote_write_v2_written_headers(response, 8)

    stored_v1 = read_stored(v1_prefix)
    assert stored_v1[0].count("\n") == 7 and stored_v1[1].count("\n") == 3, stored_v1
    assert read_stored(v2_prefix) == stored_v1


# Prometheus sends an exemplar in a time series without samples. Such a time series names no metric family:
# only the samples tell whether a histogram is a native one.
def test_remote_write_v2_time_series_without_samples():
    timestamp = 1724118100
    prefix = f"rw2_{uuid.uuid4().hex}_"
    builder = WriteV2RequestBuilder()
    exemplar = write_v2_pb2.Exemplar(
        labels_refs=[builder.ref("trace_id"), builder.ref("abc")], value=1.0, timestamp=timestamp * 1000
    )
    builder.add_series({"__name__": prefix + "with_samples"}, {timestamp: 1.0}).exemplars.append(exemplar)
    builder.add_series(
        {"__name__": prefix + "requests_bucket", "le": "1"},
        metadata=("METRIC_TYPE_HISTOGRAM", "Number of requests", ""),
    ).exemplars.append(exemplar)
    builder.add_series({"__name__": prefix + "nothing"})

    response = post_write_v2(builder.request)
    # The exemplars are dropped, and a partial write gets the status 400.
    assert response.status_code == requests.codes.bad_request, response.text
    assert "Dropped 2 exemplars" in response.text, response.text
    assert_remote_write_v2_written_headers(response, 1)
    assert (
        node.query(f"SELECT metric_name FROM timeSeriesTags(prometheus) WHERE startsWith(metric_name, '{prefix}')")
        == f"{prefix}with_samples\n"
    )
    assert read_stored(prefix)[1] == ""


# Nothing of an invalid request is written.
def test_remote_write_v2_rejects_invalid_requests():
    timestamp = 1724118200

    def odd_number_of_labels_refs(builder, series):
        series.labels_refs.append(builder.ref("job"))

    def unknown_symbol_of_a_label(builder, series):
        series.labels_refs.extend([builder.ref("job"), len(builder.request.symbols)])

    def unknown_symbol_of_the_help(builder, series):
        series.metadata.help_ref = len(builder.request.symbols)

    def first_symbol_is_not_empty(builder, series):
        builder.request.symbols[0] = "not empty"

    def no_metric_name(builder, series):
        del series.labels_refs[:]
        series.labels_refs.extend([builder.ref("job"), builder.ref("test")])

    def empty_label_name(builder, series):
        series.labels_refs.extend([0, builder.ref("value")])

    def two_values_of_a_label(builder, series):
        series.labels_refs.extend([builder.ref("job"), builder.ref("a"), builder.ref("job"), builder.ref("b")])

    # The table rejects the last two requests during the insert. A failed insert can leave a part of a request written,
    # so its response has no headers with the written counts.
    cases = [
        (odd_number_of_labels_refs, "odd number of `labels_refs`", True),
        (unknown_symbol_of_a_label, "refers to the symbol", True),
        (unknown_symbol_of_the_help, "refers to the symbol", True),
        (first_symbol_is_not_empty, "must start with an empty string", True),
        (no_metric_name, "Metric name is missing", True),
        (empty_label_name, "Tag name must not be empty", False),
        (two_values_of_a_label, "two tags with the same name", False),
    ]
    for make_invalid, expected_error, rejected_before_insert in cases:
        prefix = f"rw2_{uuid.uuid4().hex}_"
        builder = WriteV2RequestBuilder()
        builder.add_series(
            {"__name__": prefix + "valid"}, {timestamp: 1.0}, metadata=("METRIC_TYPE_GAUGE", "Valid help", "")
        )
        make_invalid(builder, builder.add_series({"__name__": prefix + "invalid"}, {timestamp: 2.0}))
        # An asynchronous insert would fail the requests of the real Prometheus which are flushed with this one.
        response = post_write_v2(builder.request, path="/write?async_insert=0")
        assert response.status_code == requests.codes.bad_request, (make_invalid.__name__, response.text)
        assert expected_error in response.text, (make_invalid.__name__, response.text)
        if rejected_before_insert:
            assert_remote_write_v2_written_headers(response, 0)
        else:
            assert_no_remote_write_v2_written_headers(response)
        assert read_stored(prefix) == ("", ""), make_invalid.__name__


# A request of the other version is not an empty request.
def test_remote_write_wrong_schema():
    v1_request = convert_time_series_to_protobuf(
        [({"__name__": "rw1_as_rw2"}, {1724118380: 1.0})]
    )
    response = post_write_v2(v1_request)
    assert response.status_code == requests.codes.bad_request
    assert "is not a message `io.prometheus.write.v2.Request`" in response.text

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
    assert "is not a message `prometheus.WriteRequest`" in response.text

    response = post_write_v2(write_v2_pb2.Request())
    assert response.status_code == requests.codes.no_content, response.text
    assert_remote_write_v2_written_headers(response, 0)


# A timed-out request can still be written later.
def test_remote_write_v2_async_insert_timeout_omits_written_headers():
    start_time = 1724118850
    metric_name = "rw2_async_timeout"
    protobuf = convert_time_series_to_write_v2_protobuf(
        [({"__name__": metric_name}, {start_time: 1.0})]
    )
    response = post_write_v2(
        protobuf,
        path="/write?async_insert=1&wait_for_async_insert_timeout=0"
        "&async_insert_use_adaptive_busy_timeout=0&async_insert_busy_timeout_max_ms=3000",
    )
    assert response.status_code == requests.codes.service_unavailable
    assert_no_remote_write_v2_written_headers(response)
    assert_eq_with_retry(
        node,
        "SELECT count() FROM timeSeriesData(prometheus) "
        "WHERE id IN (SELECT id FROM timeSeriesTags(prometheus) "
        f"WHERE metric_name = '{metric_name}')",
        "1",
        retry_count=60,
    )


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


def test_remote_write_v2_from_prometheus():
    assert_eq_with_retry(
        node, "SELECT sum(length(histograms)) > 0 FROM timeSeriesSamples(prometheus_v2)", "1", retry_count=120
    )
    # Prometheus sends each of its queues on its own, so a new time series reaches one of the tables first.
    scraped = "SELECT metric_name, tags FROM timeSeriesTags({}) WHERE tags['job'] = 'prometheus'"
    for table, other_table in (("prometheus", "prometheus_v2"), ("prometheus_v2", "prometheus")):
        assert_eq_with_retry(
            node,
            f"SELECT count() FROM ({scraped.format(table)} EXCEPT {scraped.format(other_table)})",
            "0",
            retry_count=60,
        )
    # Prometheus sends an empty metadata by default.
    assert node.query("SELECT count() FROM timeSeriesMetricFamilies(prometheus_v2)") == "0\n"


def test_nothing_is_lost():
    # Prometheus counts the samples and histograms it sent and the ones the receiver rejected; ClickHouse counts the histograms it dropped.
    wait_for_positive_scalar_in_prometheus_writer("sum(prometheus_remote_storage_histograms_total)")
    # The failed and dropped counters have one series per reason, so they have no series at all when nothing was lost.
    assert get_scalar_from_prometheus_writer("sum(prometheus_remote_storage_samples_failed_total) or vector(0)") == 0
    assert get_scalar_from_prometheus_writer("sum(prometheus_remote_storage_histograms_failed_total) or vector(0)") == 0
    assert get_scalar_from_prometheus_writer("sum(prometheus_remote_storage_histograms_dropped_total) or vector(0)") == 0
    assert node.query("SELECT sum(value) FROM system.events WHERE event = 'PrometheusRemoteWriteDroppedHistograms'") == "0\n"
