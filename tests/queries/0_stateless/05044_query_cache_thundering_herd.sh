#!/usr/bin/env bash
# Tags: no-parallel, no-fasttest
# Tag no-parallel: Pauses query cache writes with a server-wide failpoint.
# Tag no-fasttest: Tests using server-wide failpoints must run in isolation.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=query_cache_herd.lib
. "$CUR_DIR"/query_cache_herd.lib
set -e

# This timeout fits in a settings field but would overflow a nanosecond deadline without saturation.
QUERY="SELECT sum(number) FROM numbers(10) SETTINGS use_query_cache=1, query_cache_min_query_duration=0, query_cache_min_query_runs=0, query_cache_herd_wait_timeout=10000000000"

${CLICKHOUSE_CLIENT} --query "SYSTEM CLEAR QUERY CACHE"

prefix="qrc_thundering_herd_${CLICKHOUSE_DATABASE}"
run_query_cache_herd "${prefix}" "${QUERY}"
print_cache_writes_and_reads "${prefix}_" 5

${CLICKHOUSE_CLIENT} --query "SYSTEM CLEAR QUERY CACHE"

# Compare all five outputs, including totals and extremes, with an uncached run.
check_outputs()
{
    local prefix=$1 query=$2 settings=$3 i
    local expected="${CLICKHOUSE_TMP}/${prefix}_expected"
    $CLICKHOUSE_CLIENT --query "${query} SETTINGS ${settings}" > "${expected}"
    run_query_cache_herd "${prefix}" "${query} SETTINGS ${settings}, use_query_cache=1, query_cache_min_query_runs=0, query_cache_min_query_duration=0"
    for i in 1 2 3 4 5; do
        diff -u "${expected}" "${CLICKHOUSE_TMP}/${prefix}_${i}"
    done
    echo 1
}

check_outputs "qrc_totals_${CLICKHOUSE_DATABASE}" \
    "SELECT number % 2 AS k, count() FROM numbers(6) GROUP BY k WITH TOTALS ORDER BY k" "extremes=0"
check_outputs "qrc_extremes_${CLICKHOUSE_DATABASE}" "SELECT number FROM numbers(5)" "extremes=1"

${CLICKHOUSE_CLIENT} --query "SYSTEM CLEAR QUERY CACHE"
