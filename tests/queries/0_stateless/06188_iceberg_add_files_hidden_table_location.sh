#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database
# - no-fasttest: requires `IcebergLocal` (USE_AVRO build option)
# - no-replicated-database: `ALTER TABLE ... EXECUTE` runs as replicated DDL there and returns no result rows

# The expansion of a directory skips hidden files and directories below it, but a hidden component above it, here in
# the table location, must not hide every file of the directory.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

TABLE="t_${CLICKHOUSE_DATABASE}_hidden"
TABLE_PATH="${CLICKHOUSE_USER_FILES_UNIQUE}/.warehouse/${TABLE}/"
CH="${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 --allow_experimental_iceberg_add_files=1"

trap 'rm -rf "${CLICKHOUSE_USER_FILES_UNIQUE}"' EXIT

$CH --query "CREATE TABLE ${TABLE} (x Int32) ENGINE = IcebergLocal('${TABLE_PATH}', 'Parquet')"
mkdir -p "${TABLE_PATH}data/import/.tmp"
$CH --query "INSERT INTO FUNCTION file('${TABLE_PATH}data/import/f.parquet') SELECT toInt32(1) AS x"
$CH --query "INSERT INTO FUNCTION file('${TABLE_PATH}data/import/.tmp/g.parquet') SELECT toInt32(2) AS x"
$CH --query "INSERT INTO FUNCTION file('${TABLE_PATH}data/import/.h.parquet') SELECT toInt32(3) AS x"

# Only the file that is not hidden below the directory is registered.
$CH --query "ALTER TABLE ${TABLE} EXECUTE add_files('data/import/')" | grep files_registered
$CH --query "SELECT x FROM ${TABLE} ORDER BY x"

$CH --query "DROP TABLE ${TABLE} SYNC"
