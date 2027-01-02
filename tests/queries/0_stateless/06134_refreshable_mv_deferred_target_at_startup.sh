#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database
# Tag no-fasttest: Iceberg needs Avro and Parquet, which the fasttest build lacks.
# Tag no-replicated-database: detaches and attaches an `Atomic` database.
# A refreshable view looks at its target when it starts up. It must not build a target that is created
# `AS <table function>`: here one over an Iceberg table whose files are gone. The view waits for it instead.
# Nor may it load a target of a `lazy_load_tables` database.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

STORE="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
ICE="${STORE}_ice"
LAZY="${STORE}_lazy"
rm -rf "$STORE" "$ICE" "$ICE.moved" "$LAZY"

# Only the Iceberg files are kept: when `clickhouse local` restarts on `$STORE`, nothing but `t` reads them.
$CLICKHOUSE_LOCAL -q "CREATE TABLE ice (k Int64) ENGINE = IcebergLocal('$ICE/', 'Parquet')"

# `clickhouse local` loads the tables of its `--path` like a server does at startup.
$CLICKHOUSE_LOCAL --path "$STORE" --multiline -q "
CREATE TABLE t (k Int64) AS icebergLocal('$ICE/', 'Parquet');
CREATE MATERIALIZED VIEW mv REFRESH EVERY 10 YEAR APPEND TO t EMPTY AS SELECT toInt64(1) AS k;
"

mv "$ICE" "$ICE.moved"
$CLICKHOUSE_LOCAL --path "$STORE" --multiline -q "
SELECT name FROM system.tables WHERE database = currentDatabase() ORDER BY name;
SELECT view, status, startsWith(exception, 'Refreshes wait until') FROM system.view_refreshes WHERE database = currentDatabase();
"
$CLICKHOUSE_LOCAL --path "$STORE" -q "SELECT * FROM t" 2>&1 | grep -o -m1 'FILE_DOESNT_EXIST'

# A view stopped on startup does not ask again, so an error here can only come from its startup building `t`.
# `clickhouse local` starts its tables in the background: `system.tables` waits for that, `SYSTEM WAIT VIEW` does not.
$CLICKHOUSE_LOCAL --path "$STORE" --stop_refreshable_materialized_views_on_startup=1 --max_execution_time 60 --multiline -q "
SELECT name FROM system.tables WHERE database = currentDatabase() FORMAT Null;
SYSTEM WAIT VIEW mv;
SELECT view, status FROM system.view_refreshes WHERE database = currentDatabase();
SELECT sum(value) FROM system.errors WHERE name = 'FILE_DOESNT_EXIST';
"
rm -rf "$STORE" "$ICE.moved"

# A target in a `lazy_load_tables` database stays unloaded.
$CLICKHOUSE_LOCAL --path "$LAZY" --multiline -q "
CREATE DATABASE lz ENGINE = Atomic SETTINGS lazy_load_tables = 1;
CREATE TABLE lz.tgt (k Int64) ENGINE = MergeTree ORDER BY k;
CREATE MATERIALIZED VIEW lz.mv REFRESH EVERY 10 YEAR APPEND TO lz.tgt EMPTY AS SELECT toInt64(1) AS k;
"
$CLICKHOUSE_LOCAL --path "$LAZY" --stop_refreshable_materialized_views_on_startup=1 --max_execution_time 60 --multiline -q "
SELECT name FROM system.tables WHERE database = 'lz' FORMAT Null;
SYSTEM WAIT VIEW lz.mv;
SELECT engine FROM system.tables WHERE database = 'lz' AND name = 'tgt';
"
rm -rf "$LAZY"

# On a running server the view stops waiting once `t` can be built again, and keeps its persisted schedule.
LAKE="${CLICKHOUSE_USER_FILES_UNIQUE}_ice"
rm -rf "$LAKE" "$LAKE.moved"
$CLICKHOUSE_CLIENT --multiline -q "
DROP DATABASE IF EXISTS $CLICKHOUSE_DATABASE_1;
CREATE DATABASE $CLICKHOUSE_DATABASE_1 ENGINE = Atomic;
CREATE TABLE $CLICKHOUSE_DATABASE_1.ice (k Int64) ENGINE = IcebergLocal('$LAKE/', 'Parquet');
CREATE TABLE $CLICKHOUSE_DATABASE_1.t (k Int64) AS icebergLocal('$LAKE/', 'Parquet');
CREATE MATERIALIZED VIEW $CLICKHOUSE_DATABASE_1.mv REFRESH EVERY 10 YEAR APPEND TO $CLICKHOUSE_DATABASE_1.t EMPTY AS SELECT toInt64(1) AS k;
SYSTEM WAIT VIEW $CLICKHOUSE_DATABASE_1.mv;
DETACH DATABASE $CLICKHOUSE_DATABASE_1;
"
mv "$LAKE" "$LAKE.moved"
$CLICKHOUSE_CLIENT --multiline -q "
ATTACH DATABASE $CLICKHOUSE_DATABASE_1;
SELECT view, status, startsWith(exception, 'Refreshes wait until') FROM system.view_refreshes WHERE database = '$CLICKHOUSE_DATABASE_1';
"
mv "$LAKE.moved" "$LAKE"
$CLICKHOUSE_CLIENT --max_execution_time 60 --multiline -q "
SYSTEM WAIT VIEW $CLICKHOUSE_DATABASE_1.mv;
SELECT view, status IN ('Scheduled', 'Scheduling'), exception = '' FROM system.view_refreshes WHERE database = '$CLICKHOUSE_DATABASE_1';
SELECT count() FROM $CLICKHOUSE_DATABASE_1.t;
DROP DATABASE $CLICKHOUSE_DATABASE_1;
"
rm -rf "$LAKE" "$LAKE.moved"
