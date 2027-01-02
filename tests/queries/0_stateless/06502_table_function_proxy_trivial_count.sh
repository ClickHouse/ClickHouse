#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: needs the `Parquet` format

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A table created with `CREATE TABLE ... AS file(...)` with the explicit structure is reloaded as a lazy
# `StorageTableFunctionProxy`. `SELECT count()` through it must still count the rows from the Parquet
# metadata as the nested `File` storage does, instead of reading the column data.
WORKING_FOLDER="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "${WORKING_FOLDER}"
mkdir -p "${WORKING_FOLDER}"

$CLICKHOUSE_LOCAL --path "${WORKING_FOLDER}/data" -m -q "
    INSERT INTO FUNCTION file('${WORKING_FOLDER}/data.parquet', Parquet, 'x UInt64') SELECT number FROM numbers(1000000);
    CREATE DATABASE db ENGINE = Atomic;
    CREATE TABLE db.t AS file('${WORKING_FOLDER}/data.parquet', Parquet, 'x UInt64');
    DETACH DATABASE db;
    ATTACH DATABASE db;
    SELECT engine FROM system.tables WHERE database = 'db' AND name = 't';
"

# The counters of a separate process belong to its query only.
selected_bytes()
{
    $CLICKHOUSE_LOCAL --path "${WORKING_FOLDER}/data" -m -q "
        SELECT count() FROM db.t SETTINGS optimize_trivial_count_query = $1;
        SELECT sum(value) > 100000 FROM system.events WHERE event = 'SelectedBytes';
    "
}

echo "trivial count"
selected_bytes 1
echo "reading the data"
selected_bytes 0

rm -rf "${WORKING_FOLDER}"
