#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: needs Iceberg and the `Parquet` format

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A table created with `CREATE TABLE ... AS icebergLocal(...)` with the explicit structure is reloaded as a lazy
# `StorageTableFunctionProxy`. It must still be classified as an object storage and a data lake, so that
# `disable_insertion_and_mutation` allows inserts into it, as into the table before the reload.
WORKING_FOLDER="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "${WORKING_FOLDER}"
mkdir -p "${WORKING_FOLDER}"

$CLICKHOUSE_LOCAL --path "${WORKING_FOLDER}/data" -m -q "
    SET allow_insert_into_iceberg = 1, iceberg_delete_data_on_drop = 0;
    CREATE DATABASE d ENGINE = Atomic;
    CREATE TABLE d.seed (x Int64) ENGINE = IcebergLocal('${WORKING_FOLDER}/lake', 'Parquet');
    CREATE TABLE d.t AS icebergLocal('${WORKING_FOLDER}/lake', 'Parquet', 'x Int64');
    INSERT INTO d.t VALUES (1);
    DETACH DATABASE d;
    ATTACH DATABASE d;
    SELECT engine FROM system.tables WHERE database = 'd' AND name = 't';
    INSERT INTO d.t VALUES (2);
    SELECT x FROM d.t ORDER BY x;
" -- --disable_insertion_and_mutation=1

rm -rf "${WORKING_FOLDER}"
