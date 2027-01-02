#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# An asynchronous insert that reaches a `Merge` table with `auto` through a materialized view is not queued either:
# the background flush would choose the table to write again, and write into a table created after the query.
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE dst_1 (a UInt64) ENGINE = MergeTree ORDER BY tuple();
    CREATE TABLE m_auto (a UInt64) ENGINE = Merge(currentDatabase(), '^dst_[0-9]+\$', auto);
    CREATE TABLE src (a UInt64) ENGINE = Null;
    CREATE MATERIALIZED VIEW mv TO m_auto AS SELECT a FROM src;
"

ASYNC="SETTINGS async_insert = 1, wait_for_async_insert = 0, async_insert_use_adaptive_busy_timeout = 0, async_insert_busy_timeout_ms = 600000"
$CLICKHOUSE_CLIENT -q "INSERT INTO mv $ASYNC VALUES (1)"
$CLICKHOUSE_CLIENT -q "INSERT INTO src $ASYNC VALUES (2)"
$CLICKHOUSE_CLIENT -q "CREATE TABLE dst_2 (a UInt64) ENGINE = MergeTree ORDER BY tuple()"
$CLICKHOUSE_CLIENT -q "SYSTEM FLUSH ASYNC INSERT QUEUE mv, src, m_auto, dst_1, dst_2"
$CLICKHOUSE_CLIENT -q "SELECT 'dst_1', groupArraySorted(10)(a) FROM dst_1"
$CLICKHOUSE_CLIENT -q "SELECT 'dst_2', count() FROM dst_2"
