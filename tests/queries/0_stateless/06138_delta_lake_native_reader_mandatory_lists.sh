#!/usr/bin/env bash
# Tags: no-fasttest, no-msan
# no-fasttest: the Delta Lake kernel (Rust) is not built in the fast test
# no-msan: the Delta Lake kernel (Rust) is not built with MSan

# The native reader of the transaction log of Delta Lake tables (`allow_experimental_delta_lake_native_metadata_reader`)
# does not read a malformed mandatory list of the `metaData` or `protocol` action as an empty one:
# a list with a NULL element in a commit, and a checkpoint in Parquet without `partitionColumns` or `configuration`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

BASE="${CLICKHOUSE_USER_FILES_UNIQUE}_mandatory_lists"
rm -rf "$BASE"
SCHEMA='{\"type\":\"struct\",\"fields\":[{\"name\":\"x\",\"type\":\"integer\",\"nullable\":true,\"metadata\":{}}]}'

# write_commit <table> <actions>...
function write_commit()
{
    mkdir -p "$BASE/$1/_delta_log"
    printf '%s\n' "${@:2}" > "$BASE/$1/_delta_log/00000000000000000000.json"
}

function metadata()
{
    echo "{\"metaData\":{\"id\":\"t\",\"format\":{\"provider\":\"parquet\",\"options\":{}},\"schemaString\":\"$SCHEMA\"$1}}"
}

# write_checkpoint <table> <fields of metaData besides id and schemaString> <their values>
# Writes a checkpoint in Parquet of the version 0 with a `protocol` and a `metaData` action.
function write_checkpoint()
{
    mkdir -p "$BASE/$1/_delta_log"
    $CLICKHOUSE_LOCAL --query "
        INSERT INTO FUNCTION file('$BASE/$1/_delta_log/00000000000000000000.checkpoint.parquet', Parquet,
            'protocol Tuple(minReaderVersion Int32, minWriterVersion Int32),
             metaData Tuple(id String, schemaString String$2)')
        SELECT (1, 2), tuple('t', '$(sed 's/\\//g' <<< "$SCHEMA")'$3)"
    echo '{"version":0,"size":1}' > "$BASE/$1/_delta_log/_last_checkpoint"
}

function check()
{
    local description="$1" table="$2" expected="$3"
    echo -n "$description: "
    $CLICKHOUSE_LOCAL --allow_experimental_delta_lake_native_metadata_reader 1 \
        --query "SELECT count() FROM deltaLakeLocal('$BASE/$table') WHERE NOT ignore(*)" 2>&1 \
        | grep -o -m1 -E "$expected" || echo "no $expected"
}

write_commit null_partition_column '{"protocol":{"minReaderVersion":1,"minWriterVersion":2}}' \
    "$(metadata ',"partitionColumns":[null],"configuration":{}')"
write_commit null_reader_feature \
    '{"protocol":{"minReaderVersion":3,"minWriterVersion":7,"readerFeatures":[null],"writerFeatures":[]}}' \
    "$(metadata ',"partitionColumns":[],"configuration":{}')"
write_commit null_writer_feature \
    '{"protocol":{"minReaderVersion":3,"minWriterVersion":7,"readerFeatures":[],"writerFeatures":[null]}}' \
    "$(metadata ',"partitionColumns":[],"configuration":{}')"

write_checkpoint checkpoint ', partitionColumns Array(String), configuration Map(String, String)' ', [], map()'
write_checkpoint checkpoint_without_partition_columns ', configuration Map(String, String)' ', map()'
write_checkpoint checkpoint_without_configuration ', partitionColumns Array(String)' ', []'

check 'a NULL partition column' null_partition_column 'INCORRECT_DATA'
check 'a NULL reader feature' null_reader_feature 'INCORRECT_DATA'
check 'a NULL writer feature' null_writer_feature 'INCORRECT_DATA'
check 'a checkpoint in Parquet' checkpoint '^0$'
check 'a checkpoint in Parquet without partition columns' checkpoint_without_partition_columns 'INCORRECT_DATA'
check 'a checkpoint in Parquet without a configuration' checkpoint_without_configuration 'INCORRECT_DATA'

rm -rf "$BASE"
