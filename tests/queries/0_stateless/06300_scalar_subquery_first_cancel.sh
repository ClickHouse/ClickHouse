#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -e

cancel_after_reading()
{
    local pid=$1
    # Wait for the nested source to start, not just for the query to be registered.
    for _ in {1..100}; do
        if [[ $($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.processes WHERE query_id = '$query_id' AND read_rows >= 5") == 1 ]]; then
            kill -INT "$pid"
            wait "$pid"
            return 0
        fi
        sleep 0.1
    done

    echo "Scalar subquery did not start" >&2
    return 1
}

# Keep the scalar subquery busy beyond the execution limit unless the first
# native Cancel packet stops its source. Send the setting in the packet and SQL.
query_id="${CLICKHOUSE_DATABASE}_scalar_subquery_first_cancel"
$CLICKHOUSE_CLIENT --query_id="$query_id" --partial_result_on_first_cancel=1 -q "
    SELECT (SELECT sum(sleepEachRow(0.05)) FROM numbers(400))
    SETTINGS partial_result_on_first_cancel = 1, use_query_cache = 0, max_block_size = 1, max_threads = 1,
             max_execution_time = 10, timeout_overflow_mode = 'throw', interactive_delay = 100000
    FORMAT Null" &
pid=$!
trap 'kill -TERM "$pid" 2>/dev/null || true' EXIT
cancel_after_reading "$pid"
trap - EXIT
echo "Finished after one cancel"

# Reject the combination before execution, even without an actual cancellation.
if error=$($CLICKHOUSE_CLIENT -q "
    SELECT (SELECT sum(number) FROM numbers(100))
    SETTINGS use_query_cache = 1, partial_result_on_first_cancel = 1" 2>&1); then
    echo "Expected incompatible query cache settings to fail" >&2
    exit 1
fi
if [[ "$error" != *"use_query_cache and partial_result_on_first_cancel cannot be used together"* ]]; then
    echo "$error" >&2
    exit 1
fi

# With soft cancellation disabled the same query can still populate the cache.
tag="${CLICKHOUSE_DATABASE}_scalar_cancel_cache_$$"
$CLICKHOUSE_CLIENT -q "
    SELECT (SELECT sum(number) FROM numbers(100))
    SETTINGS partial_result_on_first_cancel = 0, use_query_cache = 1,
             query_cache_min_query_duration = 0, query_cache_min_query_runs = 0,
             query_cache_tag = '$tag'"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.query_cache WHERE tag = '$tag' AND NOT is_subquery SETTINGS use_query_cache = 0"
