import json

import pytest

from helpers.cluster import ClickHouseCluster
from .prometheus_test_utils import execute_query_via_http_api

cluster = ClickHouseCluster(__file__)

node = cluster.add_instance(
    "node",
    main_configs=["configs/prometheus.xml"],
    user_configs=["configs/allow_experimental_time_series_table.xml"],
)

EVALUATION_TIME = 1700000000


@pytest.fixture(scope="module", autouse=True)
def start_cluster():
    try:
        cluster.start()
        node.query(
            "CREATE TABLE prometheus (samples Array(Tuple(DateTime64(3, 'UTC'), Float64))) ENGINE = TimeSeries"
        )
        node.query(
            "INSERT INTO prometheus (metric_name, tags, samples)"
            " VALUES ('up', {'instance':'host1'}, [(toDateTime64(1700000000, 3, 'UTC'), 1)])"
        )
        yield cluster
    finally:
        cluster.shutdown()


@pytest.fixture(autouse=True)
def clear_query_cache():
    node.query("SYSTEM DROP QUERY CACHE")
    yield


def run_instant_query(params, expect_error=False, query="up"):
    result = execute_query_via_http_api(
        node.ip_address,
        9093,
        "/api/v1/query",
        query,
        timestamp=EVALUATION_TIME,
        params=params,
        expect_error=expect_error,
    )
    return result if expect_error else json.loads(result)


def get_query_cache_hits():
    return int(node.query("SELECT sum(value) FROM system.events WHERE event = 'QueryCacheHits'"))


@pytest.mark.parametrize("query, value", [("up", "1"), ("sum(rate(up[5m]))", None), ("sum(sum_over_time(up[5m]))", "1")])
def test_query_cache_stores_and_hits_by_default(query, value):
    # The transpiled SQL contains only deterministic functions, so the default
    # query_cache_nondeterministic_function_handling = 'throw' doesn't reject the query.
    result = run_instant_query({"use_query_cache": 1}, query=query)
    # The rate of a series with one sample is empty.
    assert [row["value"][1] for row in result["result"]] == ([value] if value else [])
    assert int(node.query("SELECT count() FROM system.query_cache")) == 1

    hits_before = get_query_cache_hits()
    assert run_instant_query({"use_query_cache": 1}, query=query) == result
    assert get_query_cache_hits() == hits_before + 1


def test_query_cache_rejected_by_default():
    # The transpiled SQL contains `timeSeriesRemoveAllTagsExcept`, which is non-deterministic, so the default
    # query_cache_nondeterministic_function_handling = 'throw' must reject the query.
    error = run_instant_query({"use_query_cache": 1}, expect_error=True, query="sum by (instance) (up)")
    assert "non-deterministic" in error
    assert int(node.query("SELECT count() FROM system.query_cache")) == 0


def test_query_cache_stores_and_hits():
    params = {
        "use_query_cache": 1,
        "query_cache_nondeterministic_function_handling": "save",
    }
    expected = {
        "resultType": "vector",
        "result": [
            {
                "metric": {"__name__": "up", "instance": "host1"},
                "value": [EVALUATION_TIME, "1"],
            }
        ],
    }

    assert run_instant_query(params) == expected
    assert int(node.query("SELECT count() FROM system.query_cache")) == 1

    hits_before = get_query_cache_hits()
    assert run_instant_query(params) == expected
    assert get_query_cache_hits() == hits_before + 1
