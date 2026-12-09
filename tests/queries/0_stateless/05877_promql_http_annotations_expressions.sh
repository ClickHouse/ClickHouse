#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: ANTLR4 support is disabled in the fast-test build, and the PromQL grammar requires it.

# The `warnings` and `infos` arrays of /api/v1/query and /api/v1/query_range: larger expressions, label matcher pushdown,
# subqueries, the cap of 10 annotations of each kind, range queries and errors. The expected strings are what Prometheus v3.5.0 returns
# for the same data, except that it returns them in a random order.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./05616_promql_http_annotations.lib
. "$CUR_DIR"/05616_promql_http_annotations.lib

create_annotations_table

echo "--- rate inside a larger expression: the position of its selector"
instant $T 'rate(foo[5m]) > 1e9'
instant $T 'rate(foo[5m]) + rate(foo[10m])'
instant $T 'sum(rate(foo[5m])) / count(rate(foo[5m]))'
instant $T 'label_replace(rate(foo[5m]), "x", "y", "", "")'
instant $T 'sum(
  rate(
    foo[5m]))'

echo "--- annotations are collected from the original tree, before the pushdown of label matchers"
instant $T 'rate(foo[5m]) and on(job) bar_total{job="missing"}'
instant $T 'rate(foo[5m]) and on(job) bar_total{job="missing"}' --data-urlencode 'promql_push_down_label_matchers=0'

echo "--- a subquery argument is reported at 1:1, as Prometheus does"
instant $T 'rate(foo[5m:1m])'
instant $T 'rate((foo + 1)[5m:1m])'
instant $T 'rate(bar_total[5m:1m])'
instant $T 'rate({__name__=~"foo|bar_total"}[5m:1m])'
instant $T 'rate((foo offset 1m)[5m:1m])'

echo "--- at most 10 of each kind"
instant $T 'rate({__name__=~"m.+"}[5m])'
instant $T 'quantile(2, rate({__name__=~"m.+"}[5m])) + quantile(3, foo)'

echo "--- range queries"
range 'quantile(2, foo)'
range 'quantile_over_time(2, baz[5m])'
range 'rate(foo[5m])'

echo "--- no annotations in an error"
instant $T 'quantile(2, foo) + rate(foo)'

# Prints the error of a request and whether its response has the `warnings` or `infos` key.
instant_error()
{
    echo "query: $1"
    ${CLICKHOUSE_CURL} -sS --get "${BASE}/query" --data-urlencode "query=$1" --data-urlencode "time=$T" \
        --data-urlencode "database=${CLICKHOUSE_DATABASE}" --data-urlencode "table=ts" \
        --data-urlencode "enable_time_series_aggregate_functions=1" \
        | python3 -c 'import json, sys; d = json.load(sys.stdin); print(d["status"], d["errorType"], "warnings" in d, "infos" in d, d["error"])'
}

echo "--- a call with a wrong argument fails with its type error before an annotation probe is built"
instant_error 'quantile(2, foo) + rate(foo)'
instant_error 'quantile(2, foo) + increase(foo)'
instant_error 'quantile(2, foo) + rate("x")'
instant_error 'quantile(2, foo) + quantile_over_time(2, foo)'
instant_error 'quantile(2, foo) + quantile_over_time(2, "x")'

$CLICKHOUSE_CLIENT -q "DROP TABLE ts"
