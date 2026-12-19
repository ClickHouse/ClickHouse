#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# An async insert reaching `Merge(..., auto)` through a long chain of materialized views runs synchronously
# and writes into the table chosen at the time of the query, however long the chain is.

queries="
CREATE TABLE dst_1 (a UInt64) ENGINE = Memory;
CREATE TABLE auto_m (a UInt64) ENGINE = Merge(currentDatabase(), '^dst_[0-9]+\$', auto);
"
for i in $(seq 0 19); do
    queries+="CREATE TABLE src_$i (a UInt64) ENGINE = Null;"
done
for i in $(seq 0 19); do
    target=auto_m
    if (( i < 19 )); then target=src_$((i + 1)); fi
    queries+="CREATE MATERIALIZED VIEW mv_$i TO $target AS SELECT a FROM src_$i;"
done
$CLICKHOUSE_CLIENT -m -q "$queries"

$CLICKHOUSE_CLIENT -q "INSERT INTO src_0 SETTINGS async_insert = 0 VALUES (10)"
$CLICKHOUSE_CLIENT -q "INSERT INTO src_0 SETTINGS async_insert = 1, wait_for_async_insert = 0, async_insert_use_adaptive_busy_timeout = 0, async_insert_busy_timeout_ms = 600000 VALUES (20)"
$CLICKHOUSE_CLIENT -q "CREATE TABLE dst_2 (a UInt64) ENGINE = Memory"
$CLICKHOUSE_CLIENT -q "SYSTEM FLUSH ASYNC INSERT QUEUE src_0"
$CLICKHOUSE_CLIENT -q "SELECT (SELECT count() FROM dst_1), (SELECT count() FROM dst_2)"
