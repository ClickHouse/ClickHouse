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

# Hold the original executor and then its successor at their only result chunk.
# All six waiters must join the original token and five must rejoin the successor.
NUM_WAITERS=6
EXECUTOR_QUERY_ID="05049_herd_kill_${CLICKHOUSE_DATABASE}_executor"
WAITER_PREFIX="05049_herd_kill_${CLICKHOUSE_DATABASE}_waiter_"
QUERY="SELECT sum(number) FROM numbers(10) SETTINGS use_query_cache=1, query_cache_min_query_duration=0, query_cache_min_query_runs=0, query_cache_herd_wait_timeout=300"

$CLICKHOUSE_CLIENT --query "SYSTEM CLEAR QUERY CACHE"
trap '$CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT query_result_cache_before_buffer"' EXIT
$CLICKHOUSE_CLIENT --query "SYSTEM ENABLE FAILPOINT query_result_cache_before_buffer"
executor_error="${CLICKHOUSE_TMP}/${EXECUTOR_QUERY_ID}.err"
$CLICKHOUSE_CLIENT --query "${QUERY}" --query_id "${EXECUTOR_QUERY_ID}" >/dev/null 2>"${executor_error}" &
executor_pid=$!
wait_for_cache_pause query_result_cache_before_buffer

waiter_pids=()
for i in $(seq 1 "${NUM_WAITERS}"); do
    $CLICKHOUSE_CLIENT --query "${QUERY}" --query_id "${WAITER_PREFIX}${i}" >/dev/null &
    waiter_pids+=("$!")
done
wait_for_cache_waiters "${WAITER_PREFIX}" "${NUM_WAITERS}"

# A synchronous kill would wait for the paused thread. Resume just this execution,
# keeping the failpoint enabled for the waiter which takes over.
$CLICKHOUSE_CLIENT --query "KILL QUERY WHERE query_id = '${EXECUTOR_QUERY_ID}' ASYNC FORMAT Null"
$CLICKHOUSE_CLIENT --query "SYSTEM NOTIFY FAILPOINT query_result_cache_before_buffer"
if wait "${executor_pid}" || ! grep -qF QUERY_WAS_CANCELLED "${executor_error}"; then
    echo "Expected the original executor to report QUERY_WAS_CANCELLED" >&2
    cat "${executor_error}" >&2
    exit 1
fi
wait_for_cache_pause query_result_cache_before_buffer
wait_for_cache_waiters "${WAITER_PREFIX}" "$((NUM_WAITERS - 1))" 2
$CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT query_result_cache_before_buffer"
trap - EXIT
for pid in "${waiter_pids[@]}"; do
    wait "${pid}"
done

print_cache_writes_and_reads "${WAITER_PREFIX}" "${NUM_WAITERS}"
${CLICKHOUSE_CLIENT} --query "SYSTEM CLEAR QUERY CACHE"
