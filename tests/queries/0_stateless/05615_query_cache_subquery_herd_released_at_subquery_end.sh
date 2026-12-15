#!/usr/bin/env bash
# Tags: no-parallel, no-fasttest, no-parallel-replicas
# Tag no-parallel: Pauses query cache writes with a server-wide failpoint.
# Tag no-fasttest: Tests using server-wide failpoints must run in isolation.
# Tag no-parallel-replicas: Subquery results are not cached in plans built for plan-based parallel replicas

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=query_cache_herd.lib
. "$CUR_DIR"/query_cache_herd.lib
set -e

# The fast query must wake when the shared subquery completes, while the
# enclosing query is still running. Both queries use the same subquery position.
SUBQUERY="SELECT sum(number) AS x FROM numbers(1000) WHERE toString(number) != '${CLICKHOUSE_DATABASE}'"
SETTINGS="enable_analyzer=1, use_query_cache=1, query_cache_for_subqueries=1, query_cache_min_query_runs=0, query_cache_min_query_duration=0, query_cache_herd_wait_timeout=300"
SLOW_QUERY_ID="qrc_subquery_herd_slow_${CLICKHOUSE_DATABASE}"
FAST_QUERY_ID="qrc_subquery_herd_fast_${CLICKHOUSE_DATABASE}"

cleanup()
{
    $CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT query_result_cache_before_buffer"
    $CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT query_result_cache_after_subquery"
}
trap cleanup EXIT

$CLICKHOUSE_CLIENT --query "SYSTEM CLEAR QUERY CACHE"
$CLICKHOUSE_CLIENT --query "SYSTEM ENABLE FAILPOINT query_result_cache_before_buffer"
$CLICKHOUSE_CLIENT --query "SYSTEM ENABLE FAILPOINT query_result_cache_after_subquery"
$CLICKHOUSE_CLIENT --query_id "${SLOW_QUERY_ID}" --query "SELECT 1, s.x FROM numbers(1) AS n, (${SUBQUERY}) AS s SETTINGS ${SETTINGS}" >/dev/null &
slow_pid=$!
wait_for_cache_pause query_result_cache_before_buffer

timeout --kill-after=2s 45s $CLICKHOUSE_CLIENT --query_id "${FAST_QUERY_ID}" --query "SELECT 2, s.x FROM numbers(1) AS n, (${SUBQUERY}) AS s SETTINGS ${SETTINGS}" &
fast_pid=$!
wait_for_cache_waiters "${FAST_QUERY_ID}" 1

# Let the subquery publish its result, then keep the executor paused until all checks finish.
$CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT query_result_cache_before_buffer"
wait_for_cache_pause query_result_cache_after_subquery
wait "${fast_pid}"
$CLICKHOUSE_CLIENT --query "SELECT count() FROM system.processes WHERE query_id = '${SLOW_QUERY_ID}'"
$CLICKHOUSE_CLIENT --query "SELECT count() FROM system.query_cache WHERE is_subquery = 1 AND query_id = '${SLOW_QUERY_ID}'"

$CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT query_result_cache_after_subquery"
trap - EXIT
wait "${slow_pid}"
$CLICKHOUSE_CLIENT --query "SYSTEM CLEAR QUERY CACHE"
