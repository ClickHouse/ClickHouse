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

$CLICKHOUSE_CLIENT --query="SELECT name, changeable_without_restart FROM system.server_settings WHERE name = 'memory_worker_cancel_queries_threshold_ratio'"
