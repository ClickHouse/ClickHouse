#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# An `INSERT ... SELECT` into a `Merge` table with a fixed table to write is written by as many streams
# as an insert into that table directly.
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE dst (a UInt64) ENGINE = MergeTree ORDER BY tuple();
    CREATE TABLE m (a UInt64) ENGINE = Merge(currentDatabase(), '^dst$', dst);
"

SETTINGS="SETTINGS async_insert = 0, max_insert_threads = 4, max_threads = 4, max_threads_min_free_memory_per_thread = 0, max_insert_threads_min_free_memory_per_thread = 0"

merge_sinks=$($CLICKHOUSE_CLIENT -q "EXPLAIN PIPELINE compact = 0 INSERT INTO m SELECT number FROM numbers(1000) $SETTINGS" | grep -c "NestedInsertSink")
direct_sinks=$($CLICKHOUSE_CLIENT -q "EXPLAIN PIPELINE compact = 0 INSERT INTO dst SELECT number FROM numbers(1000) $SETTINGS" | grep -c "MergeTreeSink")
echo "$((merge_sinks > 1)) $((merge_sinks == direct_sinks))"

$CLICKHOUSE_CLIENT -q "INSERT INTO m SELECT number FROM numbers(1000) $SETTINGS"
$CLICKHOUSE_CLIENT -q "SELECT count(), sum(a) FROM dst"

# An asynchronous insert into a `Merge` table with `auto` is not queued: the background flush would choose the table
# to write again, and write into a table created after the query.
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE dst_auto_1 (a UInt64) ENGINE = MergeTree ORDER BY tuple();
    CREATE TABLE m_auto (a UInt64) ENGINE = Merge(currentDatabase(), '^dst_auto_\\\\d+\$', auto);
"
$CLICKHOUSE_CLIENT -q "INSERT INTO m_auto SETTINGS async_insert = 1, wait_for_async_insert = 0, async_insert_busy_timeout_ms = 600000, async_insert_use_adaptive_busy_timeout = 0 VALUES (1)"
$CLICKHOUSE_CLIENT -q "CREATE TABLE dst_auto_2 (a UInt64) ENGINE = MergeTree ORDER BY tuple()"
$CLICKHOUSE_CLIENT -q "SYSTEM FLUSH ASYNC INSERT QUEUE m_auto, dst_auto_1, dst_auto_2"
$CLICKHOUSE_CLIENT -q "SELECT 'dst_auto_1', count() FROM dst_auto_1"
$CLICKHOUSE_CLIENT -q "SELECT 'dst_auto_2', count() FROM dst_auto_2"
