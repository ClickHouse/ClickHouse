#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

query_id="kill_during_alloc_${CLICKHOUSE_DATABASE}_$$"
err_file="${CLICKHOUSE_TMP}/${query_id}.err"
trap 'rm -f "$err_file"' EXIT

# Start a query that allocates steadily inside a long-running aggregation loop without hitting
# `max_memory_usage` quickly. Before propagating cancellation through `MemoryTracker::cancel_error_code`,
# `KILL QUERY` could stall until the operator finished allocating.
$CLICKHOUSE_CLIENT --query_id="$query_id" \
    --max_rows_to_read=0 \
    --max_memory_usage='4Gi' \
    --query="SELECT length(groupArray(number)) FROM numbers(1000000000) FORMAT Null" \
    2>"$err_file" &
client_pid=$!

# Wait until the query is registered in `system.processes`, stopping early if the client exited.
for _ in $(seq 1 200); do
    if ! kill -0 "$client_pid" 2>/dev/null; then
        break
    fi
    if [ "$($CLICKHOUSE_CLIENT --query="SELECT count() FROM system.processes WHERE query_id = '$query_id'")" -ge 1 ]; then
        break
    fi
    sleep 0.05
done

$CLICKHOUSE_CLIENT --query="KILL QUERY WHERE query_id = '$query_id' SYNC FORMAT Null"
wait "$client_pid" || true

if grep -q "QUERY_WAS_CANCELLED" "$err_file"; then
    echo "CANCELLED_OK"
else
    cat "$err_file"
fi

# Regression test: a query cancelled while `PipelineExecutor` is actively executing with a tiny
# `max_untracked_memory` budget must still record its rows in `system.processors_profile_log`.
# Wait for `read_rows >= 1` before sending `KILL QUERY` so we never race against query planning
# on slow sanitizer/debug runners.
profile_query_id="cancel_profiles_${CLICKHOUSE_DATABASE}_$$"
$CLICKHOUSE_CLIENT --query_id="$profile_query_id" --query="
    SELECT sleepEachRow(0.2) FROM numbers(300)
    SETTINGS max_block_size = 1, max_untracked_memory = 1,
        max_threads = 1, log_processors_profiles = 1, log_queries = 1
    FORMAT Null
" 2>/dev/null &
profile_pid=$!

for _ in $(seq 1 200); do
    if ! kill -0 "$profile_pid" 2>/dev/null; then
        break
    fi
    if [ "$($CLICKHOUSE_CLIENT --query="SELECT count() FROM system.processes WHERE query_id = '$profile_query_id' AND read_rows >= 1")" -ge 1 ]; then
        break
    fi
    sleep 0.05
done

$CLICKHOUSE_CLIENT --query="KILL QUERY WHERE query_id = '$profile_query_id' SYNC FORMAT Null"
wait "$profile_pid" || true

$CLICKHOUSE_CLIENT --query="SYSTEM FLUSH LOGS query_log, processors_profile_log"
$CLICKHOUSE_CLIENT --query="
    SELECT count() > 0
    FROM system.processors_profile_log
    WHERE query_id IN
    (
        SELECT query_id FROM system.query_log
        WHERE current_database = currentDatabase()
            AND query_id = '${profile_query_id}'
            AND type = 'ExceptionWhileProcessing'
    )
"

$CLICKHOUSE_CLIENT --query="SELECT name, changeable_without_restart FROM system.server_settings WHERE name = 'memory_worker_cancel_queries_threshold_ratio'"
