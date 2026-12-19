#!/usr/bin/env bash
# Tags: no-fasttest, no-msan
# no-fasttest: the Delta Lake kernel (Rust) is not built in the fast test
# no-msan: the Delta Lake kernel (Rust) is not built with MSan

# An empty string in `partitionValues` of a data file of a Delta Lake table is an empty string for a string partition
# column and NULL for a partition column of any other type, as with the cast of Spark
# (https://github.com/delta-io/delta-kernel-rs/pull/2859). NULL and a partition column without a value are NULL.
# Both readers of the transaction log (`allow_experimental_delta_lake_native_metadata_reader`) read the values
# and skip the data files this way.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

TABLE="${CLICKHOUSE_TEST_UNIQUE_NAME}_table"
TABLE_PATH="${CLICKHOUSE_USER_FILES}/${TABLE}"
rm -rf "$TABLE_PATH"
mkdir -p "$TABLE_PATH/_delta_log"

SCHEMA='{\"type\":\"struct\",\"fields\":[{\"name\":\"x\",\"type\":\"integer\",\"nullable\":true,\"metadata\":{}},{\"name\":\"part\",\"type\":\"string\",\"nullable\":true,\"metadata\":{}},{\"name\":\"n\",\"type\":\"integer\",\"nullable\":true,\"metadata\":{}}]}'

# add <number of the data file> <partition values>
# The data files have only the column `x`.
function add()
{
    $CLICKHOUSE_CLIENT --query "INSERT INTO FUNCTION file('$TABLE/$1.parquet') SELECT $1::Nullable(Int32) AS x"
    echo "{\"add\":{\"path\":\"$1.parquet\",\"partitionValues\":$2,\"size\":$(wc -c < "$TABLE_PATH/$1.parquet"),\"modificationTime\":0,\"dataChange\":true}}"
}

{
    echo '{"protocol":{"minReaderVersion":1,"minWriterVersion":2}}'
    echo "{\"metaData\":{\"id\":\"t\",\"format\":{\"provider\":\"parquet\",\"options\":{}},\"schemaString\":\"$SCHEMA\",\"partitionColumns\":[\"part\",\"n\"],\"configuration\":{}}}"
    add 1 '{"part":"a","n":"1"}'
    add 2 '{"part":"","n":""}'
    add 3 '{"part":null,"n":null}'
    add 4 '{}'
} > "$TABLE_PATH/_delta_log/00000000000000000000.json"

for native in 0 1
do
    echo "native reader: $native"
    $CLICKHOUSE_CLIENT --allow_experimental_delta_lake_native_metadata_reader "$native" --query "
        SELECT x, part, n FROM deltaLakeLocal('$TABLE_PATH') ORDER BY x;
        SELECT 'part is an empty string', groupArray(x) FROM (SELECT x FROM deltaLakeLocal('$TABLE_PATH') WHERE part = '' ORDER BY x);
        SELECT 'part is NULL', groupArray(x) FROM (SELECT x FROM deltaLakeLocal('$TABLE_PATH') WHERE part IS NULL ORDER BY x);
        SELECT 'part is not NULL', groupArray(x) FROM (SELECT x FROM deltaLakeLocal('$TABLE_PATH') WHERE part IS NOT NULL ORDER BY x);
        SELECT 'n is NULL', groupArray(x) FROM (SELECT x FROM deltaLakeLocal('$TABLE_PATH') WHERE n IS NULL ORDER BY x);
        SELECT 'n is 1', groupArray(x) FROM (SELECT x FROM deltaLakeLocal('$TABLE_PATH') WHERE n = 1 ORDER BY x);
    "
done

rm -rf "$TABLE_PATH"
