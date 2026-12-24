#!/usr/bin/env bash
# Tags: no-fasttest
# Test that clickhouse-local can cancel scalar subqueries via SIGINT.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

err="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.err"

# Start a query with an infinite scalar subquery
${CLICKHOUSE_LOCAL} --progress=err --query="SELECT (SELECT max(number) FROM system.numbers) + 1 SETTINGS max_rows_to_read = 0, max_bytes_to_read = 0" >/dev/null 2>"$err" &
local_pid=$!

# Wait until the scalar subquery reports progress. A background job starts with SIGINT ignored
# until clickhouse-local installs its handler, so a signal sent earlier is lost.
i=0
until grep -qsF ' Progress: ' "$err"
do
    sleep 0.1
    i=$((i + 1))
    if [ "$i" -gt 600 ]; then
        echo "The query did not start in time" >&2
        kill -9 $local_pid 2>/dev/null
        exit 1
    fi
done

# Send SIGINT to cancel the query
kill -INT $local_pid 2>/dev/null

# Wait for the process to exit — cancellation should be near-instant,
# but give enough margin for slow CI machines.
for _ in {0..60}
do
    if ! kill -0 $local_pid 2>/dev/null; then
        echo "CANCELLED"
        exit 0
    fi
    sleep 0.5
done

# If still running after 30 seconds, cancellation failed
kill -9 $local_pid 2>/dev/null
wait $local_pid 2>/dev/null
echo "HUNG"
