#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: polyglot requires Rust build

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

$CLICKHOUSE_CLIENT -q "CREATE TABLE t (x Int32) ENGINE = Memory"

poly_url="${CLICKHOUSE_URL}&enable_polyglot_dialect=1&dialect=polyglot&polyglot_dialect=postgresql&input_format_max_block_wait_ms=1000"

# A polyglot `INSERT ... SELECT` with a deferred HTTP `100 Continue` and a chunked body: the body is checked
# after the quota checks, when the `tail` of the `INSERT ... SELECT` has already been released.
# `-T -` uploads from stdin with an unknown size, which makes `curl` chunk-encode the request.
defer_headers=(-H "Expect: 100-continue" -H "X-ClickHouse-100-Continue: defer" --expect100-timeout 300 --max-time 60)
${CLICKHOUSE_CURL} -sS -X POST "${poly_url}&query=INSERT%20INTO%20t%20SELECT%2010" "${defer_headers[@]}" -T - < /dev/null
echo "--- deferred chunked INSERT SELECT without a body inserts (expect: 10 1) ---"
$CLICKHOUSE_CLIENT -q "SELECT sum(x), count() FROM t"

echo '+ 1' | ${CLICKHOUSE_CURL} -sS -X POST "${poly_url}&query=INSERT%20INTO%20t%20SELECT%2010" "${defer_headers[@]}" -T - 2>&1 | grep -om1 "NOT_IMPLEMENTED"
echo "--- deferred chunked INSERT SELECT with a body is rejected (expect: 10 1) ---"
$CLICKHOUSE_CLIENT -q "SELECT sum(x), count() FROM t"

# A leading CTE in PostgreSQL syntax, which the ClickHouse lexer does not fully recognize, does not make
# the request body a continuation of the SQL text of the URL query.
${CLICKHOUSE_CURL} -sS --data-binary '+ 1' "${poly_url}&query=WITH%20c%20AS%20(SELECT%201::int)%20INSERT%20INTO%20t%20SELECT%2010" 2>&1 | grep -om1 "NOT_IMPLEMENTED"
${CLICKHOUSE_CURL} -sS --data-binary '+ 1' "${poly_url}&query=WITH%20c%20AS%20(SELECT%20%27%7B%7D%27::jsonb%20%23%3E%20%27%7Ba%7D%27)%20INSERT%20INTO%20t%20SELECT%2010" 2>&1 | grep -om1 "NOT_IMPLEMENTED"
echo "--- no insert when an HTTP body follows a polyglot INSERT with a foreign CTE (expect: 10 1) ---"
$CLICKHOUSE_CLIENT -q "SELECT sum(x), count() FROM t"

# A BigQuery line comment inside the CTE of a `SELECT` hides `) INSERT INTO`, which the ClickHouse lexer sees, so
# the HTTP handler parses the URL query alone. The request body that continues the `SELECT` is rejected instead of
# being silently dropped.
echo "--- the body of a polyglot SELECT that looks like an INSERT is not dropped (expect: NOT_IMPLEMENTED) ---"
${CLICKHOUSE_CURL} -sS --data-binary '+ 1' "${CLICKHOUSE_URL}&enable_polyglot_dialect=1&dialect=polyglot&polyglot_dialect=bigquery&input_format_max_block_wait_ms=1000&query=WITH%20c%20AS%20(SELECT%201%20%23comment%20)%20INSERT%20INTO%20ignored%0A)%20SELECT%2010" 2>&1 | grep -om1 "NOT_IMPLEMENTED"
echo "--- the same SELECT without a body (expect: 10) ---"
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&enable_polyglot_dialect=1&dialect=polyglot&polyglot_dialect=bigquery&input_format_max_block_wait_ms=1000&query=WITH%20c%20AS%20(SELECT%201%20%23comment%20)%20INSERT%20INTO%20ignored%0A)%20SELECT%2010"

# The same, when the query's own `SETTINGS` clause switches the `dialect` away from `polyglot`: the check is made for
# the dialect that parsed the URL query, not for the one the query switched to.
echo "--- the body is not dropped when the query switches its own dialect (expect: NOT_IMPLEMENTED) ---"
${CLICKHOUSE_CURL} -sS --data-binary '+ 1' "${CLICKHOUSE_URL}&enable_polyglot_dialect=1&dialect=polyglot&polyglot_dialect=clickhouse&input_format_max_block_wait_ms=1000&query=WITH%20c%20AS%20(SELECT%201%20%23comment%20)%20INSERT%20INTO%20ignored%0A)%20SELECT%2010%20SETTINGS%20dialect%3D%27clickhouse%27" 2>&1 | grep -om1 "NOT_IMPLEMENTED"

# The same misclassified `SELECT` served from the query result cache: the request body is still rejected, with a deferred
# HTTP `100 Continue` and a chunked body, instead of returning the cached result and dropping the body.
cache_url="${CLICKHOUSE_URL}&enable_polyglot_dialect=1&dialect=polyglot&polyglot_dialect=bigquery&input_format_max_block_wait_ms=1000&async_insert=0&use_query_cache=1&query_cache_min_query_runs=0&query_cache_min_query_duration=0&query_cache_ttl=600&query_cache_tag=${CLICKHOUSE_DATABASE}&query=WITH%20c%20AS%20(SELECT%201%20%23comment%20)%20INSERT%20INTO%20ignored%0A)%20SELECT%2010"
echo "--- the SELECT populates the query result cache (expect: 10) ---"
${CLICKHOUSE_CURL} -sS -d '' "${cache_url}"
echo "--- the body is not dropped on a query result cache hit (expect: NOT_IMPLEMENTED) ---"
echo '+ 1' | ${CLICKHOUSE_CURL} -sS -X POST "${cache_url}" "${defer_headers[@]}" -T - 2>&1 | grep -om1 "NOT_IMPLEMENTED"
echo "--- the cache hit without a body (expect: 10) ---"
${CLICKHOUSE_CURL} -sS -X POST "${cache_url}" "${defer_headers[@]}" -T - < /dev/null

# An `input` in a CTE that nothing references does not read the request body, so the body is rejected instead of being
# silently dropped, also when the unused CTE is referenced only by another unused CTE.
echo "--- an input() in an unused CTE does not read the body (expect: NOT_IMPLEMENTED twice, then 10 1) ---"
${CLICKHOUSE_CURL} -sS --data-binary '+ 1' "${poly_url}&input_format=TSV&async_insert=0&query=WITH%20unused%20AS%20(SELECT%20*%20FROM%20input(%27x%20Int32%27))%20INSERT%20INTO%20t%20SELECT%2010" 2>&1 | grep -om1 "NOT_IMPLEMENTED"
${CLICKHOUSE_CURL} -sS --data-binary '+ 1' "${poly_url}&input_format=TSV&async_insert=0&query=WITH%20a%20AS%20(SELECT%20*%20FROM%20input(%27x%20Int32%27))%2C%20b%20AS%20(SELECT%20*%20FROM%20a)%20INSERT%20INTO%20t%20SELECT%2010" 2>&1 | grep -om1 "NOT_IMPLEMENTED"
$CLICKHOUSE_CLIENT -q "SELECT sum(x), count() FROM t"

$CLICKHOUSE_CLIENT -q "DROP TABLE t"
