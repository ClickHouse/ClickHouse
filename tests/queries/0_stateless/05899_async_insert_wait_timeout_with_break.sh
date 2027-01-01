#!/usr/bin/env bash
# `timeout_overflow_mode = 'break'` stops a query at `max_execution_time` with a partial result, but an async insert
# whose `wait_for_async_insert_timeout` ends after that deadline must still fail with TIMEOUT_EXCEEDED: the client
# was promised the flush, and the data is still queued. Checked over HTTP and the native protocol.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The busy timeout is far above the wait timeout, so only the explicit flush below drains the queue.
# The wait timeout is above `max_execution_time`, so the wait ends after the query's deadline.
SETTINGS="async_insert = 1,
    wait_for_async_insert = 1, wait_for_async_insert_timeout = 1,
    async_insert_use_adaptive_busy_timeout = 0,
    async_insert_busy_timeout_min_ms = 30000, async_insert_busy_timeout_max_ms = 30000,
    max_execution_time = 0.5, timeout_overflow_mode = 'break'"
URL_SETTINGS=$(echo "$SETTINGS" | tr -d " \n'" | tr ',' '&')

${CLICKHOUSE_CLIENT} -q "DROP TABLE IF EXISTS t_async_wait_break"
${CLICKHOUSE_CLIENT} -q "CREATE TABLE t_async_wait_break (n UInt64) ENGINE = MergeTree ORDER BY n"

${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&${URL_SETTINGS}" --data-binary "INSERT INTO t_async_wait_break VALUES (1)" 2>&1 \
    | grep -m1 -o "Wait for async insert timeout (1000 ms) exceeded"
${CLICKHOUSE_CLIENT} -q "INSERT INTO t_async_wait_break SETTINGS $SETTINGS VALUES (2)" 2>&1 \
    | grep -m1 -o "Wait for async insert timeout (1000 ms) exceeded"

# Both rows are still queued, not in the table.
${CLICKHOUSE_CLIENT} -q "SELECT count() FROM t_async_wait_break"
${CLICKHOUSE_CLIENT} -q "SELECT sum(length(entries.query_id)) FROM system.asynchronous_inserts
    WHERE database = currentDatabase() AND table = 't_async_wait_break'"

# The flush runs with the entries' settings, so `max_execution_time` can stop a slow flush (on a remote disk) and
# roll its part back: the rows are not checked after it. It only drains the queue before the table is dropped.
${CLICKHOUSE_CLIENT} -q "SYSTEM FLUSH ASYNC INSERT QUEUE t_async_wait_break"

${CLICKHOUSE_CLIENT} -q "DROP TABLE t_async_wait_break"
