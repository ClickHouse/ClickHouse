#!/usr/bin/env bash
# The flush of asynchronous inserts run by `SYSTEM FLUSH ASYNC INSERT QUEUE` runs for the user that queued the inserts,
# whose quota is charged from the profile events of the flush, so it reports its own `MemoryCredits` even though its
# memory is also charged to the enclosing query.
# The flush runs in a context made from the global one, so its `current_database` is not the database of the test.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

TABLE="memory_credits_flush_$CLICKHOUSE_DATABASE"

${CLICKHOUSE_CLIENT} --query "CREATE TABLE $TABLE (n UInt64, s String) ENGINE = MergeTree ORDER BY n"

# A long busy timeout, so that the queue is flushed by the `SYSTEM FLUSH ASYNC INSERT QUEUE` below.
python3 -c 'for n in range(2000): print(n, "x" * 16384, sep=",")' | ${CLICKHOUSE_CLIENT} \
    --async_insert 1 --wait_for_async_insert 0 --async_insert_use_adaptive_busy_timeout 0 \
    --async_insert_busy_timeout_min_ms 600000 --async_insert_busy_timeout_max_ms 600000 \
    --async_insert_max_data_size 1000000000 --query "INSERT INTO $TABLE FORMAT CSV"

${CLICKHOUSE_CLIENT} --query "SYSTEM FLUSH ASYNC INSERT QUEUE $TABLE"
${CLICKHOUSE_CLIENT} --query "SYSTEM FLUSH LOGS query_log"

${CLICKHOUSE_CLIENT} --query "
    SELECT count(), min(ProfileEvents['MemoryCredits'] > 0)
    FROM system.query_log
    WHERE event_date >= yesterday() AND type = 'QueryFinish' AND query_kind = 'AsyncInsertFlush'
        AND has(databases, currentDatabase()) AND has(tables, currentDatabase() || '.$TABLE')"

${CLICKHOUSE_CLIENT} --query "SELECT count() FROM $TABLE"
${CLICKHOUSE_CLIENT} --query "DROP TABLE $TABLE"
