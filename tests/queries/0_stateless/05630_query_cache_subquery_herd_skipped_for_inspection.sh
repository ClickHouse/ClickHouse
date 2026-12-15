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

# A plan built only to be inspected (`EXPLAIN`, `EXPLAIN PIPELINE`, `DESCRIBE (SELECT ...)`) is never executed, so it must
# not wait for a concurrent execution of the identical cached subquery ("thundering herd" avoidance).

EXECUTOR_QUERY_ID="05630_executor_${CLICKHOUSE_DATABASE}"

# `EXPLAIN` sets these two settings itself, so set them for the subquery explicitly to get the same cache key.
SETTINGS="enable_analyzer = 1, use_query_cache = 1, query_cache_for_subqueries = 1, \
    query_cache_min_query_duration = 0, query_cache_min_query_runs = 0, \
    query_cache_herd_wait_timeout = 60, use_query_condition_cache = 0, use_skip_indexes_on_data_read = 0, \
    parallel_replicas_plan_based = 0"

SUBQUERY="SELECT sum(number) AS x FROM numbers(120)"

check_prompt()
{
    timeout --kill-after=2s 30s $CLICKHOUSE_CLIENT --query "$2" >/dev/null
    echo "$1: OK"
}

$CLICKHOUSE_CLIENT --query "SYSTEM DROP QUERY CACHE"
trap '$CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT query_result_cache_before_buffer"' EXIT
$CLICKHOUSE_CLIENT --query "SYSTEM ENABLE FAILPOINT query_result_cache_before_buffer"
$CLICKHOUSE_CLIENT --query "SELECT 0, x FROM (${SUBQUERY}) SETTINGS ${SETTINGS}" --query_id "${EXECUTOR_QUERY_ID}" >/dev/null &
executor_pid=$!
wait_for_cache_pause query_result_cache_before_buffer

# A normal execution of the subquery waits. The same query inspected below must finish.
WAITER_QUERY_ID="05630_waiter_${CLICKHOUSE_DATABASE}"
$CLICKHOUSE_CLIENT --query "SELECT 1, x FROM (${SUBQUERY}) SETTINGS ${SETTINGS}" --query_id "${WAITER_QUERY_ID}" >/dev/null &
waiter_pid=$!
wait_for_cache_waiters "${WAITER_QUERY_ID}" 1

check_prompt "EXPLAIN" "EXPLAIN SELECT 1, x FROM (${SUBQUERY}) SETTINGS ${SETTINGS}"
check_prompt "EXPLAIN PIPELINE" "EXPLAIN PIPELINE SELECT 2, x FROM (${SUBQUERY}) SETTINGS ${SETTINGS}"
check_prompt "DESCRIBE" "DESCRIBE (SELECT 3, x FROM (${SUBQUERY}) SETTINGS ${SETTINGS})"

$CLICKHOUSE_CLIENT --query "SELECT 'executor is still running' FROM system.processes WHERE query_id = '${EXECUTOR_QUERY_ID}'"

$CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT query_result_cache_before_buffer"
trap - EXIT
wait "${executor_pid}"
wait "${waiter_pid}"
$CLICKHOUSE_CLIENT --query "SYSTEM DROP QUERY CACHE"
