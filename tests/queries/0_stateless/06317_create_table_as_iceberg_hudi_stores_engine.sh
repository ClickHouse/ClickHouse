#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database
# Tag no-fasttest: needs Avro and MinIO
# Tag no-replicated-database: the Iceberg definition has no column list, so every replica reads the files, which only this server has

# A new `CREATE TABLE ... AS icebergLocal(...)` without a column list is stored as a table of the `IcebergLocal` engine with the
# same arguments without `structure`. The engine reads the columns of the existing table and creates nothing in the storage.
# `AS hudi(...)` is stored as `(columns) ENGINE = Hudi(...)`.
# A query with a column list, a copy `AS` such a table, a call with a `structure` or with `SETTINGS`, a session that reads a
# change data feed and every `paimon*` call keep the table function.
# A failed CREATE keeps the files of the table it reads, also with `iceberg_delete_data_on_drop`. `CREATE OR REPLACE` and
# `REPLACE` keep the table function, so a failed `REPLACE` keeps them too.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

DIR="${CLICKHOUSE_USER_FILES_UNIQUE}/"
PAIMON="${CLICKHOUSE_USER_FILES_UNIQUE}_paimon"
UNKNOWN="${CLICKHOUSE_USER_FILES_UNIQUE}_unknown"
LOCAL="${CLICKHOUSE_USER_FILES_UNIQUE}_local"
HUDI="06317_create_table_as_hudi/${CLICKHOUSE_TEST_UNIQUE_NAME}"

rm -rf "$DIR" "$PAIMON" "$UNKNOWN" "$LOCAL"
trap 'rm -rf "$DIR" "$PAIMON" "$UNKNOWN" "$LOCAL"' EXIT

function metadata_files()
{
    find "${DIR}metadata" -type f | wc -l
}

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE src (id Int64, s String) ENGINE = IcebergLocal('$DIR', 'Parquet');
    INSERT INTO src SETTINGS allow_insert_into_iceberg = 1, async_insert = 0 VALUES (1, 'a'), (2, 'b');
"
files_before=$(metadata_files)

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE t_ice AS icebergLocal('$DIR', 'Parquet');
    CREATE TABLE t_ice_auto AS icebergLocal('$DIR', 'Parquet', 'auto');
"

# These keep the table function.
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE t_ice_list (id Int64, s String) AS icebergLocal('$DIR', 'Parquet');
    CREATE TABLE t_ice_copy AS t_ice_list;
    CREATE TABLE t_ice_structure AS icebergLocal('$DIR', 'Parquet', 'id Int64');
    CREATE TABLE t_ice_settings AS icebergLocal('$DIR', 'Parquet', SETTINGS iceberg_timezone_for_timestamptz = 'UTC');
    CREATE OR REPLACE TABLE t_ice_replace AS icebergLocal('$DIR', 'Parquet');
"
$CLICKHOUSE_CLIENT --delta_lake_snapshot_start_version 0 -q "CREATE TABLE t_ice_cdf AS icebergLocal('$DIR', 'Parquet')"

$CLICKHOUSE_CLIENT -q "
    SELECT '--- the definitions';
    SELECT name, engine, replaceAll(replaceAll(create_table_query, '$DIR', 'DIR/'), currentDatabase(), 'db')
    FROM system.tables WHERE database = currentDatabase() AND name LIKE 't_ice%' ORDER BY name;

    SELECT '--- the table reads the existing Iceberg table';
    SELECT * FROM t_ice ORDER BY id;
"

echo "--- metadata files written by the CREATE queries"
echo "$(($(metadata_files) - files_before))"

$CLICKHOUSE_CLIENT -q "
    INSERT INTO src SETTINGS allow_insert_into_iceberg = 1, async_insert = 0 VALUES (3, 'c');

    SELECT '--- the table reads the latest snapshot';
    SELECT count() FROM t_ice;

    DETACH TABLE t_ice;
    ATTACH TABLE t_ice;

    SELECT '--- after the table is attached again';
    SELECT count() FROM t_ice;
"

# A Hudi data file is `[FileId]_[FileWriteToken]_[Timestamp].[ext]`.
$CLICKHOUSE_CLIENT -q "
    INSERT INTO FUNCTION s3(s3_conn, filename = '${HUDI}/0000_1-0-1_20260101000000.parquet')
    SETTINGS s3_truncate_on_insert = 1
    SELECT number AS id FROM numbers(3)
"

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE t_hudi AS hudi(s3_conn, filename = '${HUDI}/');

    SELECT '--- hudi';
    SELECT name, engine, replaceAll(replaceAll(create_table_query, '${HUDI}/', 'HUDI/'), currentDatabase(), 'db')
    FROM system.tables WHERE database = currentDatabase() AND name = 't_hudi';
    SELECT id FROM t_hudi ORDER BY id;

    DETACH TABLE t_hudi;
    ATTACH TABLE t_hudi;

    SELECT '--- hudi after the table is attached again';
    SELECT id FROM t_hudi ORDER BY id;
"

# A relative URL (`s3_base`) keeps the table function.
$CLICKHOUSE_CLIENT --s3_base 'http://localhost:11111/test/' -q "
    CREATE TABLE t_hudi_relative AS hudi('${HUDI}/', 'test', 'testtest');

    SELECT '--- hudi with a relative URL';
    SELECT name, position(create_table_query, 'AS hudi(') > 0, position(create_table_query, 'ENGINE = Hudi') = 0
    FROM system.tables WHERE database = currentDatabase() AND name = 't_hudi_relative';
    SELECT id FROM t_hudi_relative ORDER BY id;
"

# Every `paimon*` call keeps the table function, also with the setting that the `Paimon` engines need.
mkdir -p "$PAIMON"
cp -r "${CURDIR}/data_minio/paimon_no_partition/" "${PAIMON}/"

$CLICKHOUSE_CLIENT --enable_time_time64_type=1 --session_timezone="UTC" -q "
    CREATE TABLE t_paimon AS paimonLocal('${PAIMON}/paimon_no_partition')"
$CLICKHOUSE_CLIENT --enable_time_time64_type=1 --session_timezone="UTC" --enable_paimon_storage_engine 1 -q "
    CREATE TABLE t_paimon_enabled AS paimonLocal('${PAIMON}/paimon_no_partition')"

$CLICKHOUSE_CLIENT -q "
    SELECT '--- paimon';
    SELECT name, engine, position(create_table_query, 'AS paimonLocal(') > 0
    FROM system.tables WHERE database = currentDatabase() AND name LIKE 't_paimon%' ORDER BY name;
"

cp -r "${CURDIR}/data_iceberg/unknown_type" "$UNKNOWN"
files_unknown=$(find "$UNKNOWN" -type f | wc -l)

$CLICKHOUSE_CLIENT --iceberg_delete_data_on_drop 1 -q "CREATE TABLE t_ice_unknown AS icebergLocal('$UNKNOWN')" 2>&1 | grep -o -m1 'DATA_TYPE_CANNOT_BE_USED_IN_TABLES'
$CLICKHOUSE_CLIENT --iceberg_delete_data_on_drop 1 -q "CREATE TABLE t_ice_unknown_engine ENGINE = IcebergLocal('$UNKNOWN')" 2>&1 | grep -o -m1 'DATA_TYPE_CANNOT_BE_USED_IN_TABLES'

echo "--- files of the existing table after the failed CREATE queries"
echo "$(($(find "$UNKNOWN" -type f | wc -l) - files_unknown))"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM icebergLocal('$UNKNOWN')"

# A failed REPLACE drops its new table; clickhouse-local applies `iceberg_delete_data_on_drop` from the command line to that drop.
files_dir=$(find "$DIR" -type f | wc -l)
$CLICKHOUSE_LOCAL --path "$LOCAL" --iceberg_delete_data_on_drop 1 -q "
    CREATE DATABASE d ENGINE = Atomic;
    REPLACE TABLE d.absent AS icebergLocal('$DIR', 'Parquet');
" 2>&1 | grep -o -m1 'UNKNOWN_TABLE'
echo "--- files of the existing table after the failed REPLACE"
echo "$(($(find "$DIR" -type f | wc -l) - files_dir))"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM t_ice"

$CLICKHOUSE_CLIENT -q "
    DROP TABLE t_ice;
    DROP TABLE t_ice_auto;
    DROP TABLE t_ice_copy;
    DROP TABLE t_ice_list;
    DROP TABLE t_ice_replace;
    DROP TABLE t_ice_structure;
    DROP TABLE t_ice_settings;
    DROP TABLE t_ice_cdf;
    DROP TABLE t_hudi;
    DROP TABLE t_hudi_relative;
    DROP TABLE t_paimon;
    DROP TABLE t_paimon_enabled;
    DROP TABLE src;
"
