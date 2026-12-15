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

# A query waiting for a concurrent, identical query to compute the result for the query result cache ("thundering herd"
# avoidance) must react to the cancellation by its client while the executor is still running: the native protocol
# receives the `Cancel` packet only when the server polls the connection.

EXECUTOR_QUERY_ID="05493_executor_${CLICKHOUSE_DATABASE}"
WAITER_QUERY_ID="05493_waiter_${CLICKHOUSE_DATABASE}"

QUERY="SELECT sum(number) FROM numbers(10) SETTINGS use_query_cache=1, query_cache_min_query_duration=0, query_cache_min_query_runs=0, query_cache_herd_wait_timeout=300"

$CLICKHOUSE_CLIENT --query "SYSTEM DROP QUERY CACHE"
trap '$CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT query_result_cache_before_buffer"' EXIT
$CLICKHOUSE_CLIENT --query "SYSTEM ENABLE FAILPOINT query_result_cache_before_buffer"
$CLICKHOUSE_CLIENT --query "${QUERY}" --query_id "${EXECUTOR_QUERY_ID}" >/dev/null &
executor_pid=$!
wait_for_cache_pause query_result_cache_before_buffer

$CLICKHOUSE_CLIENT --query "${QUERY}" --query_id "${WAITER_QUERY_ID}" >/dev/null 2>&1 &
waiter_pid=$!
wait_for_cache_waiters "${WAITER_QUERY_ID}" 1

# The client sends the `Cancel` packet on `SIGINT`. Wait for the server to drop
# the waiter while the executor is still paused.
kill -INT "${waiter_pid}"
wait_for_cache_waiters "${WAITER_QUERY_ID}" 0
wait "${waiter_pid}" || true
$CLICKHOUSE_CLIENT --query "SELECT 'executor is still running' FROM system.processes WHERE query_id = '${EXECUTOR_QUERY_ID}'"

$CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT query_result_cache_before_buffer"
trap - EXIT
wait "${executor_pid}"
$CLICKHOUSE_CLIENT --query "SYSTEM DROP QUERY CACHE"
