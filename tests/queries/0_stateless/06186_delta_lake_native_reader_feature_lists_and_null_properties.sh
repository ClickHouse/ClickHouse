#!/usr/bin/env bash
# Tags: no-fasttest, no-msan
# no-fasttest: the Delta Lake kernel (Rust) is not built in the fast test
# no-msan: the Delta Lake kernel (Rust) is not built with MSan

# The native reader of the transaction log of Delta Lake tables (`allow_experimental_delta_lake_native_metadata_reader`)
# rejects a `protocol` action of the reader version 3 or the writer version 7 without the list of the features
# (otherwise the features of the table, e.g. `catalogManaged`, would be lost), and a `metaData` action with a NULL
# value of a property (otherwise e.g. `delta.enableInCommitTimestamps` = null would be read as an absent property).

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

BASE="${CLICKHOUSE_USER_FILES_UNIQUE}_feature_lists"
rm -rf "$BASE"
SCHEMA='{\"type\":\"struct\",\"fields\":[{\"name\":\"x\",\"type\":\"integer\",\"nullable\":true,\"metadata\":{}}]}'

# write_commit <table> <protocol> <configuration>
function write_commit()
{
    mkdir -p "$BASE/$1/_delta_log"
    printf '%s\n' "{\"protocol\":$2}" \
        "{\"metaData\":{\"id\":\"t\",\"format\":{\"provider\":\"parquet\",\"options\":{}},\"schemaString\":\"$SCHEMA\",\"partitionColumns\":[],\"configuration\":$3}}" \
        > "$BASE/$1/_delta_log/00000000000000000000.json"
}

function check()
{
    local description="$1" table="$2" expected="$3"
    echo -n "$description: "
    $CLICKHOUSE_LOCAL --allow_experimental_delta_lake_native_metadata_reader 1 \
        --query "SELECT count() FROM deltaLakeLocal('$BASE/$table') WHERE NOT ignore(*)" 2>&1 </dev/null \
        | grep -o -m1 -E "$expected" || echo "no $expected"
}

write_commit empty_features '{"minReaderVersion":3,"minWriterVersion":7,"readerFeatures":[],"writerFeatures":[]}' '{}'
write_commit no_reader_features '{"minReaderVersion":3,"minWriterVersion":7,"writerFeatures":[]}' '{}'
write_commit no_writer_features '{"minReaderVersion":3,"minWriterVersion":7,"readerFeatures":[]}' '{}'
write_commit null_reader_features '{"minReaderVersion":3,"minWriterVersion":7,"readerFeatures":null,"writerFeatures":[]}' '{}'
write_commit no_features '{"minReaderVersion":3,"minWriterVersion":7}' '{}'
write_commit old_versions_without_features '{"minReaderVersion":1,"minWriterVersion":2}' '{}'
write_commit property '{"minReaderVersion":1,"minWriterVersion":2}' '{"delta.appendOnly":"false"}'
write_commit null_property '{"minReaderVersion":1,"minWriterVersion":2}' '{"delta.enableInCommitTimestamps":null}'

check 'empty lists of features' empty_features '^0$'
check 'no reader features' no_reader_features 'reader features must be present'
check 'no writer features' no_writer_features 'writer features must be present'
check 'NULL reader features' null_reader_features 'reader features must be present'
check 'no features' no_features 'reader features must be present'
check 'old versions without features' old_versions_without_features '^0$'
check 'a property' property '^0$'
check 'a NULL property' null_property 'NULL value of the key `delta.enableInCommitTimestamps`'

rm -rf "$BASE"
