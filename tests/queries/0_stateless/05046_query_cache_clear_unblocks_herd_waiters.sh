#!/usr/bin/env bash
# Tags: no-parallel, no-fasttest
# Tag no-parallel: Pauses query cache writes with a server-wide failpoint.
# Tag no-fasttest: Tests using server-wide failpoints must run in isolation.
#
# A waiter that joined before `SYSTEM CLEAR QUERY CACHE` still reads the original
# executor's result. `QueryResultCacheHerdClear` covers arrivals after the clear.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=query_cache_herd.lib
. "$CUR_DIR"/query_cache_herd.lib
set -e

EXECUTOR_ID="qcache_herd_clear_exec_${CLICKHOUSE_DATABASE}"
WAITER_ID="qcache_herd_clear_wait_${CLICKHOUSE_DATABASE}"

${CLICKHOUSE_CLIENT} --query "SYSTEM CLEAR QUERY CACHE"

QUERY="SELECT sum(number) FROM numbers(10) SETTINGS use_query_cache=1, query_cache_min_query_duration=0, query_cache_min_query_runs=0"

trap '$CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT query_result_cache_before_buffer"' EXIT
$CLICKHOUSE_CLIENT --query "SYSTEM ENABLE FAILPOINT query_result_cache_before_buffer"
$CLICKHOUSE_CLIENT --query "${QUERY}" --query_id="${EXECUTOR_ID}" >/dev/null &
PID1=$!
wait_for_cache_pause query_result_cache_before_buffer

$CLICKHOUSE_CLIENT --query "${QUERY}" --query_id="${WAITER_ID}" >/dev/null &
PID2=$!
wait_for_cache_waiters "${WAITER_ID}" 1

$CLICKHOUSE_CLIENT --query "SYSTEM CLEAR QUERY CACHE"
$CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT query_result_cache_before_buffer"
trap - EXIT
wait "${PID1}"
wait "${PID2}"

cache_batch_log "${WAITER_ID}" 1 "any(query_cache_usage)"

${CLICKHOUSE_CLIENT} --query "SYSTEM CLEAR QUERY CACHE"
