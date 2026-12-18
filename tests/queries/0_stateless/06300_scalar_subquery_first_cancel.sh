#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -e

# Keep the scalar subquery busy beyond the execution limit unless the first
# native Cancel packet stops its source. Send the setting in the packet and SQL.
query_id="${CLICKHOUSE_DATABASE}_scalar_subquery_first_cancel"
$CLICKHOUSE_CLIENT --query_id="$query_id" --partial_result_on_first_cancel=1 -q "
    SELECT (SELECT sum(sleepEachRow(0.05)) FROM numbers(400))
    SETTINGS partial_result_on_first_cancel = 1, max_block_size = 1, max_threads = 1,
             max_execution_time = 10, timeout_overflow_mode = 'throw', interactive_delay = 100000
    FORMAT Null" &
pid=$!
trap 'kill -TERM "$pid" 2>/dev/null || true' EXIT

# Wait for the nested source to start, not just for the query to be registered.
for _ in {1..100}; do
    if [[ $($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.processes WHERE query_id = '$query_id' AND read_rows > 0") == 1 ]]; then
        kill -INT "$pid"
        wait "$pid"
        trap - EXIT
        echo "Finished after one cancel"
        exit 0
    fi
    sleep 0.1
done

echo "Scalar subquery did not start" >&2
exit 1
