#!/usr/bin/env bash
# Tags: no-fasttest, no-msan
# no-fasttest: the Delta Lake kernel (Rust) is not built in the fast test
# no-msan: the Delta Lake kernel (Rust) is not built with MSan

# The native reader of the transaction log of Delta Lake tables (`allow_experimental_delta_lake_native_metadata_reader`)
# rejects an `inCommitTimestamp` of a commit which does not fit into `_commit_timestamp` of the change data feed,
# instead of returning a wrapped-around timestamp.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

BASE="${CLICKHOUSE_USER_FILES_UNIQUE}_cdf_ict_overflow"
rm -rf "$BASE"
SCHEMA='{\"type\":\"struct\",\"fields\":[{\"name\":\"x\",\"type\":\"integer\",\"nullable\":true,\"metadata\":{}}]}'

# write_table <table> <inCommitTimestamp>
function write_table()
{
    mkdir -p "$BASE/$1/_delta_log"
    $CLICKHOUSE_LOCAL --query "INSERT INTO FUNCTION file('$BASE/$1/data.parquet', Parquet, 'x Nullable(Int32)') VALUES (1)"
    local size
    size=$(stat -c %s "$BASE/$1/data.parquet")
    printf '%s\n' "{\"commitInfo\":{\"timestamp\":1700000000000,\"inCommitTimestamp\":$2}}" \
        '{"protocol":{"minReaderVersion":1,"minWriterVersion":7,"writerFeatures":["changeDataFeed","inCommitTimestamp"]}}' \
        "{\"metaData\":{\"id\":\"t\",\"format\":{\"provider\":\"parquet\",\"options\":{}},\"schemaString\":\"$SCHEMA\",\"partitionColumns\":[],\"configuration\":{\"delta.enableChangeDataFeed\":\"true\",\"delta.enableInCommitTimestamps\":\"true\"}}}" \
        "{\"add\":{\"path\":\"data.parquet\",\"partitionValues\":{},\"dataChange\":true,\"size\":$size,\"modificationTime\":0,\"stats\":\"{\\\"numRecords\\\":1}\"}}" \
        > "$BASE/$1/_delta_log/00000000000000000000.json"
}

function check()
{
    local description="$1" table="$2" expected="$3"
    echo -n "$description: "
    $CLICKHOUSE_LOCAL --allow_experimental_delta_lake_native_metadata_reader 1 --delta_lake_snapshot_start_version 0 \
        --query "SELECT toUnixTimestamp64Milli(_commit_timestamp), count() FROM deltaLakeLocal('$BASE/$table') GROUP BY ALL" 2>&1 </dev/null \
        | tr '\t' ' ' | grep -o -m1 -E "$expected" || echo "no $expected"
}

write_table valid 1700000000123
write_table overflow 9223372036854775807
write_table negative_overflow -9223372036854775807

check 'a valid timestamp' valid '^1700000000123 1$'
check 'an overflowing timestamp' overflow 'timestamp 9223372036854775807 of the commit of version 0 is out of range'
check 'a negative overflowing timestamp' negative_overflow 'timestamp -9223372036854775807 of the commit of version 0 is out of range'

rm -rf "$BASE"
