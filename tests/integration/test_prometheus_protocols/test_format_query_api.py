"""Tests for the Prometheus /api/v1/format_query and /api/v1/features endpoints."""

import json
import time

import pytest
import requests

from helpers.cluster import ClickHouseCluster

cluster = ClickHouseCluster(__file__)

# Formatting and feature discovery do not need a TimeSeries table. None is created,
# so the tests also catch accidental table resolution.
node = cluster.add_instance(
    "node",
    main_configs=["configs/prometheus.xml"],
)


def wait_for_prometheus_handlers(timeout=120):
    # cluster.start() waits for the native TCP port, and the Prometheus protocols port
    # can start accepting connections slightly later, so poll it before running the tests.
    deadline = time.monotonic() + timeout
    while True:
        try:
            requests.get(
                f"http://{node.ip_address}:9093/api/v1/format_query",
                params={"query": "up"},
                timeout=5,
            )
            return
        except requests.exceptions.ConnectionError:
            if time.monotonic() >= deadline:
                raise
            time.sleep(0.5)


@pytest.fixture(scope="module", autouse=True)
def setup():
    try:
        cluster.start()
        wait_for_prometheus_handlers()
        yield cluster
    finally:
        cluster.shutdown()


def format_query(query):
    response = requests.get(
        f"http://{node.ip_address}:9093/api/v1/format_query",
        params={"query": query},
    )
    assert (
        response.status_code == 200
    ), f"Expected 200, got {response.status_code}: {response.text}"
    data = response.json()
    assert data["status"] == "success", f"Expected success, got: {data}"
    return data["data"]


@pytest.mark.parametrize(
    ("query", "expected"),
    [
        # Whitespace is normalized around operators.
        ("foo/bar", "foo / bar"),
        ("  foo   %  bar  ", "foo % bar"),
        # Comments are removed.
        ("# comment\nfoo", "foo"),
        # Redundant parentheses are dropped; necessary ones are kept.
        ("(((foo)))", "foo"),
        ("(foo + bar) * baz", "(foo + bar) * baz"),
        # A __name__ matcher is printed as the metric name.
        ('{__name__="up"}', "up"),
        # The matcher order is preserved.
        ('foo{z="1", a="2"}', 'foo{z="1",a="2"}'),
        # Aggregation and vector-matching modifiers.
        (
            'sum by(job)(rate(http_requests_total{code="200"}[5m]))/2',
            'sum by (job) (rate(http_requests_total{code="200"}[5m])) / 2',
        ),
        ("bar + on(a, b) group_left(c) baz", "bar + on(a, b) group_left(c) baz"),
        # Durations are printed in the units the parser accepts, and subqueries keep their structure.
        (
            "min_over_time(rate(foo[5m])[30m:5s])",
            "min_over_time(rate(foo[5m])[30m:5s])",
        ),
        # A duration that is not a whole number of one unit is spelled with each unit it needs.
        ("rate(foo[90s])", "rate(foo[1m30s])"),
        # A scalar written with time units keeps them too, instead of becoming a number of seconds.
        ("rate(foo[5m]) / 1m", "rate(foo[5m]) / 1m"),
        ("3h20m10s5ms", "3h20m10s5ms"),
        # A scalar is canonicalized like any other duration, so both sides of this agree.
        ("90s", "1m30s"),
        ("1h00m", "1h"),
        ("rate(foo[90s]) / 90s", "rate(foo[1m30s]) / 1m30s"),
        # Longer than a double can carry in whole milliseconds: returned as written rather than
        # rounded into a duration it is not.
        ("9223372036854776s", "9223372036854776s"),
        # Large duration with millisecond precision preserved exactly without float rounding.
        ("4503599627360521ms", "52124995d16h29m20s521ms"),
        # Numeric literals are canonicalized, and a hexadecimal one is not a duration even when its
        # digits contain the letter of a time unit.
        ("100 * 0x1F", "100 * 31"),
        ("0x3d", "61"),
        # @ timestamps are parsed with millisecond precision, like in Prometheus.
        ("foo @ 1.23456789", "foo @ 1.234"),
        ("foo @ 1609746183 offset 5m", "foo @ 1609746183 offset 5m"),
    ],
)
def test_format_query(query, expected):
    assert format_query(query) == expected


def test_format_query_post_urlencoded():
    response = requests.post(
        f"http://{node.ip_address}:9093/api/v1/format_query",
        data={"query": "sum   by(job)  (rate(http_requests_total[5m]))"},
    )
    assert response.status_code == 200, response.text
    data = response.json()
    assert data == {
        "status": "success",
        "data": "sum by (job) (rate(http_requests_total[5m]))",
    }


@pytest.mark.parametrize(
    "query",
    [
        "",  # empty expression
        "foo +",  # incomplete expression
        'foo{bar="unclosed',  # unterminated string
        "foo bar",  # trailing garbage
        "foo_bar(x)",  # unknown function
    ],
)
def test_format_query_rejects_invalid_query(query):
    response = requests.get(
        f"http://{node.ip_address}:9093/api/v1/format_query",
        params={"query": query},
    )
    assert response.status_code == 400, response.text
    data = response.json()
    assert data["status"] == "error", f"Expected error, got: {data}"
    assert data["errorType"] == "bad_data", f"Expected bad_data, got: {data}"


def test_format_query_missing_query_parameter_is_rejected():
    response = requests.get(f"http://{node.ip_address}:9093/api/v1/format_query")
    assert response.status_code == 400, response.text
    assert response.json()["status"] == "error"


@pytest.mark.parametrize("path", ["/api/v1/features", "/no_bounds/api/v1/features"])
@pytest.mark.parametrize(
    "params",
    [
        pytest.param({}, id="no-table-parameter"),
        pytest.param(
            {"database": "missing_database", "table": "missing_table"},
            id="nonexistent-table",
        ),
        pytest.param({"database": "system", "table": "one"}, id="non-timeseries-table"),
    ],
)
def test_features_without_table(path, params):
    # /no_bounds has a fixed table in the config, but that table does not exist here.
    # Neither configured nor request-supplied table names should be resolved.
    response = requests.get(
        f"http://{node.ip_address}:9093{path}", params=params, timeout=10
    )

    assert response.status_code == 200, response.text
    assert response.headers["Content-Type"].split(";")[0] == "application/json"
    # Reject duplicate feature names before JSON decoding would silently overwrite them.
    def reject_duplicate_keys(pairs):
        result = dict(pairs)
        assert len(result) == len(pairs), "Duplicate JSON feature keys"
        return result

    response_json = json.loads(response.text, object_pairs_hook=reject_duplicate_keys)
    assert response_json["status"] == "success"

    features = response_json["data"]
    assert set(features) == {"api", "promql", "promql_functions", "promql_operators"}

    # A supported function may still have limitations on some argument forms.
    assert "histogram_quantile" in features["promql_functions"]
    assert "quantile_over_time" in features["promql_functions"]
    assert "quantile" in features["promql_operators"]

    expected_api = {
        "label_values_match", "time_range_labels", "time_range_series",
    }
    expected_promql = {
        "at_modifier", "bool", "by", "group_left", "group_right",
        "ignoring", "negative_offset", "offset", "on", "per_query_lookback_delta",
        "subqueries", "without",
    }
    # Keep the experimental functions covered by 05995_promql_start_end.sql and
    # 05233_promql_min_max_of.sql discoverable.
    expected_functions = {
        "abs", "absent", "absent_over_time", "acos", "acosh", "asin", "asinh", "atan",
        "atanh", "avg_over_time", "ceil", "changes", "clamp", "clamp_max", "clamp_min",
        "cos", "cosh", "count_over_time", "day_of_month", "day_of_week", "day_of_year",
        "days_in_month", "deg", "delta", "deriv", "double_exponential_smoothing", "end",
        "exp", "first_over_time", "floor", "histogram_quantile", "hour", "idelta",
        "increase", "integral", "irate", "label_join", "label_replace", "last_over_time",
        "ln", "log10", "log2", "mad_over_time", "max_of", "max_over_time", "min_of",
        "min_over_time", "minute", "month", "pi", "predict_linear", "present_over_time",
        "quantile_over_time", "rad", "range", "rate", "resets", "round", "scalar", "sgn",
        "sin", "sinh", "sort", "sort_by_label", "sort_by_label_desc", "sort_desc", "sqrt",
        "start", "stddev_over_time", "stdvar_over_time", "step", "sum_over_time", "tan",
        "tanh", "time", "timestamp", "ts_of_first_over_time", "ts_of_last_over_time",
        "ts_of_max_over_time", "ts_of_min_over_time", "vector", "year",
    }
    expected_operators = {
        "!=", "!~", "%", "*", "+", "-", "/", "<", "<=", "==", "=~", ">", ">=", "@", "^",
        "and", "atan2", "avg", "bottomk", "count", "count_values", "group", "limitk",
        "max", "min", "or", "quantile", "stddev", "stdvar", "sum", "topk", "unless",
    }

    assert set(features["api"]) == expected_api
    assert set(features["promql"]) == expected_promql
    assert set(features["promql_functions"]) == expected_functions
    assert set(features["promql_operators"]) == expected_operators
    assert all(value is True for category in features.values() for value in category.values())
