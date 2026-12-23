#!/usr/bin/env bash
# Tags: no-fasttest, no-msan, no-replicated-database
# Tag no-fasttest: delta-kernel-rs is not in fast test
# Tag no-msan: delta-kernel-rs is not built with MSan
# Tag no-replicated-database: the DeltaLake definition has no column list, so every replica reads the files, which only this server has

# A new `CREATE TABLE ... AS deltaLakeLocal(...)` without a column list is stored as a table of the `DeltaLakeLocal` engine with
# the same arguments without `structure`. The engine reads the columns of the existing table and writes nothing to the
# storage, also with `allow_delta_lake_create_table`.
# A query with a column list, a call with a `structure` and `CREATE OR REPLACE` keep the table function.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

P="${CLICKHOUSE_USER_FILES_UNIQUE}"

rm -rf "$P"
trap 'rm -rf "$P"' EXIT

function log_files()
{
    find "${P}/_delta_log" -type f | wc -l
}

$CLICKHOUSE_CLIENT -q "
    SET allow_experimental_delta_kernel_rs = 1;
    SET allow_delta_lake_writes = 1;
    SET allow_delta_lake_create_table = 1;

    CREATE TABLE src (id Int32, name String) ENGINE = DeltaLakeLocal('$P', Parquet);
    INSERT INTO src SELECT number, toString(number) FROM numbers(5);
"
files_before=$(log_files)

$CLICKHOUSE_CLIENT -q "
    SET allow_experimental_delta_kernel_rs = 1;

    CREATE TABLE t_delta AS deltaLakeLocal('$P');

    -- These keep the table function.
    CREATE TABLE t_delta_structure AS deltaLakeLocal('$P', 'Parquet', 'id Int32');
    CREATE TABLE t_delta_list (id Int32, name String) AS deltaLakeLocal('$P');
    CREATE OR REPLACE TABLE t_delta_replace AS deltaLakeLocal('$P');
"

echo "--- files written to the log by the CREATE queries"
echo "$(($(log_files) - files_before))"

# With a column list, the engine could create a table here. It has none, so it reads the existing one.
$CLICKHOUSE_CLIENT -q "
    SET allow_experimental_delta_kernel_rs = 1;
    SET allow_delta_lake_writes = 1;
    SET allow_delta_lake_create_table = 1;

    CREATE TABLE t_delta_create AS deltaLakeLocal('$P');
"

echo "--- files written to the log with allow_delta_lake_create_table"
echo "$(($(log_files) - files_before))"

$CLICKHOUSE_CLIENT -q "
    SET allow_experimental_delta_kernel_rs = 1;

    SELECT '--- the definitions';
    SELECT name, engine, replaceAll(replaceAll(create_table_query, '$P', 'P'), currentDatabase(), 'db')
    FROM system.tables WHERE database = currentDatabase() AND name LIKE 't_delta%' ORDER BY name;

    SELECT '--- the table reads the existing Delta Lake table';
    SELECT id, name FROM t_delta ORDER BY id;

    DETACH TABLE t_delta;
    ATTACH TABLE t_delta;

    SELECT '--- after the table is attached again';
    SELECT id, name FROM t_delta ORDER BY id;

    DROP TABLE t_delta;
    DROP TABLE t_delta_create;
    DROP TABLE t_delta_structure;
    DROP TABLE t_delta_list;
    DROP TABLE t_delta_replace;
    DROP TABLE src;
"
