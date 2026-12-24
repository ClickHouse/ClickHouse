#!/usr/bin/env bash
# Tags: no-replicated-database
# no-replicated-database: the database engine is replaced, which drops the `lazy_load_tables` setting.

# An asynchronous insert reaching `Merge(..., auto)` through a materialized view of a database with `lazy_load_tables`
# that is not loaded yet runs synchronously and writes into the table chosen at the time of the query.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

db="${CLICKHOUSE_DATABASE}_lazy"

$CLICKHOUSE_CLIENT --multiline -q "
    DROP DATABASE IF EXISTS $db;
    CREATE DATABASE $db ENGINE = Atomic SETTINGS lazy_load_tables = 1;
    CREATE TABLE $db.dst_1 (a UInt64) ENGINE = MergeTree ORDER BY tuple();
    CREATE TABLE $db.auto_m (a UInt64) ENGINE = Merge('$db', '^dst_[0-9]+\$', auto);
    CREATE TABLE $db.src (a UInt64) ENGINE = Null;
    CREATE MATERIALIZED VIEW $db.mv TO $db.auto_m AS SELECT a FROM $db.src;
"
$CLICKHOUSE_CLIENT -q "DETACH DATABASE $db"
$CLICKHOUSE_CLIENT -q "ATTACH DATABASE $db"

$CLICKHOUSE_CLIENT -q "INSERT INTO $db.src SETTINGS async_insert = 1, wait_for_async_insert = 0, async_insert_use_adaptive_busy_timeout = 0, async_insert_busy_timeout_ms = 600000 VALUES (42)"
$CLICKHOUSE_CLIENT -q "CREATE TABLE $db.dst_2 (a UInt64) ENGINE = MergeTree ORDER BY tuple()"
$CLICKHOUSE_CLIENT -q "SYSTEM FLUSH ASYNC INSERT QUEUE $db.src"
$CLICKHOUSE_CLIENT -q "SELECT (SELECT count() FROM $db.dst_1), (SELECT count() FROM $db.dst_2)"

$CLICKHOUSE_CLIENT -q "DROP DATABASE $db"
