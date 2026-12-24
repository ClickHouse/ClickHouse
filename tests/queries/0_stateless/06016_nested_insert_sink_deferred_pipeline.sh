#!/usr/bin/env bash
# The nested `INSERT` of a table that forwards inserts (`Alias`, `Merge`) is built when the pipeline runs,
# not when it is planned.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

echo "--- EXPLAIN PIPELINE does not truncate the file of the target table"
$CLICKHOUSE_CLIENT --multiline -q "
    CREATE TABLE file_dst (a UInt64) ENGINE = File(TSV);
    INSERT INTO file_dst VALUES (42);
    CREATE TABLE file_alias ENGINE = Alias(currentDatabase(), 'file_dst');
    CREATE TABLE file_merge (a UInt64) ENGINE = Merge(currentDatabase(), '^file_dst$', file_dst);
"
$CLICKHOUSE_CLIENT -q "EXPLAIN PIPELINE INSERT INTO file_alias SETTINGS engine_file_truncate_on_insert = 1 VALUES (99)" > /dev/null
$CLICKHOUSE_CLIENT -q "EXPLAIN PIPELINE INSERT INTO file_merge SETTINGS engine_file_truncate_on_insert = 1 VALUES (99)" > /dev/null
$CLICKHOUSE_CLIENT -q "SELECT * FROM file_dst"

echo "--- materialized_views_ignore_errors applies to an error of the nested INSERT"
$CLICKHOUSE_CLIENT --multiline -q "
    CREATE TABLE export_src (a UInt64) ENGINE = Memory;
    CREATE TABLE export_dst (a UInt64) ENGINE = File(Parquet);
    CREATE TABLE export_alias ENGINE = Alias(currentDatabase(), 'export_dst');
    CREATE MATERIALIZED VIEW export_mv TO export_alias AS SELECT a FROM export_src;
    INSERT INTO export_src SETTINGS async_insert = 0, materialized_views_ignore_errors = 1 VALUES (1);
"
# `File(Parquet)` cannot append to an existing file, the error is ignored for the materialized view.
$CLICKHOUSE_CLIENT --send_logs_level=fatal -q "INSERT INTO export_src SETTINGS async_insert = 0, materialized_views_ignore_errors = 1 VALUES (2)"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM export_src"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM export_dst"
