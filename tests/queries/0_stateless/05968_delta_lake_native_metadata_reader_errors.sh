#!/usr/bin/env bash
# Tags: no-fasttest, no-msan
# no-fasttest: the Delta Lake kernel (Rust) is not built in the fast test
# no-msan: the Delta Lake kernel (Rust) is not built with MSan

# The errors of the native reader of the transaction log of Delta Lake tables
# (`allow_experimental_delta_lake_native_metadata_reader`) for the tables and the requests that cannot be read.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DATA="$CUR_DIR/data_delta_lake"

# Prints the expected error code if the query fails with it.
function check()
{
    local description="$1" table="$2" settings="$3" expected="$4"
    echo -n "$description: "
    $CLICKHOUSE_LOCAL --allow_experimental_delta_lake_native_metadata_reader 1 \
        --query "SELECT count() FROM deltaLakeLocal('$DATA/$table') WHERE NOT ignore(*) $settings FORMAT Null" 2>&1 \
        | grep -o -m1 -F "$expected" || echo "no error $expected"
}

check 'a version after the latest one' 'kernel_golden/basic-decimal-table/delta' 'SETTINGS delta_lake_snapshot_version = 100' 'BAD_ARGUMENTS'
check 'a gap between commits' 'kernel_golden/versions-not-contiguous/delta' '' 'INCORRECT_DATA'
check 'a checkpoint without the metadata' 'kernel_golden/deltalog-state-reconstruction-from-checkpoint-missing-metadata/delta' '' 'INCORRECT_DATA'
check 'a reader version that is not supported' 'delta_rs/simple_table_features' '' 'NOT_IMPLEMENTED'
check 'column mapping annotations without column mapping' 'duckdb/column_mapping/mode_without_feature' '' 'INCORRECT_DATA'
check 'a column mapping identifier that is not a number' 'duckdb/column_mapping/invalid_id_string' '' 'INCORRECT_DATA'
check 'a table managed by a catalog' 'duckdb/catalog_managed/delta_lake' '' 'NOT_IMPLEMENTED'
check 'the Variant data type' 'kernel_data/unshredded-variant' '' 'NOT_IMPLEMENTED'
check 'a change data feed that is not enabled' 'kernel_golden/basic-decimal-table/delta' 'SETTINGS delta_lake_snapshot_start_version = 0' 'BAD_ARGUMENTS'
check 'a change data feed from a version after the latest one' 'kernel_data/cdf-table' 'SETTINGS delta_lake_snapshot_start_version = 100' 'BAD_ARGUMENTS'
check 'a change data feed with the end before the start' 'kernel_data/cdf-table' 'SETTINGS delta_lake_snapshot_start_version = 1, delta_lake_snapshot_end_version = 0' 'BAD_ARGUMENTS'
check 'a data file outside of the table' 'kernel_golden/canonicalized-paths-normal-a/delta' '' 'PATH_ACCESS_DENIED'

# A log with an action without its mandatory field is not read as a log without the action.
# The logs are hand-written in the user files of the server.
BASE="${CLICKHOUSE_USER_FILES_UNIQUE}_native_errors"
rm -rf "$BASE"
SCHEMA='{\"type\":\"struct\",\"fields\":[{\"name\":\"x\",\"type\":\"integer\",\"nullable\":true,\"metadata\":{}}]}'

# write_log <table> <writer version> <configuration> <action>
function write_log()
{
    mkdir -p "$BASE/$1/_delta_log"
    {
        echo "{\"protocol\":{\"minReaderVersion\":1,\"minWriterVersion\":$2}}"
        echo "{\"metaData\":{\"id\":\"$1\",\"format\":{\"provider\":\"parquet\",\"options\":{}},\"schemaString\":\"$SCHEMA\",\"partitionColumns\":[],\"configuration\":$3}}"
        echo "$4"
    } > "$BASE/$1/_delta_log/00000000000000000000.json"
}

function check_log()
{
    local description="$1" table="$2" settings="$3" expected="$4"
    echo -n "$description: "
    $CLICKHOUSE_CLIENT --allow_experimental_delta_lake_native_metadata_reader 1 \
        --query "SELECT count() FROM deltaLakeLocal('$BASE/$table') WHERE NOT ignore(*) $settings FORMAT Null" 2>&1 \
        | grep -o -m1 -F "$expected" || echo "no error $expected"
}

write_log add_without_path 2 '{}' '{"add":{"partitionValues":{},"size":1,"modificationTime":0,"dataChange":true}}'
write_log remove_without_path 2 '{}' '{"remove":{"deletionTimestamp":0,"dataChange":true}}'
write_log cdc_without_path 4 '{"delta.enableChangeDataFeed":"true"}' '{"cdc":{"partitionValues":{},"size":1,"dataChange":false}}'
write_log add_with_only_deletion_vector 2 '{}' '{"add":{"deletionVector":{"pathOrInlineDv":"x","sizeInBytes":34,"cardinality":1}}}'
write_log remove_with_only_deletion_vector 2 '{}' '{"remove":{"deletionVector":{"sizeInBytes":34}}}'
write_log deletion_vector_without_storage_type 2 '{}' '{"add":{"path":"a.parquet","partitionValues":{},"size":1,"modificationTime":0,"dataChange":true,"deletionVector":{"pathOrInlineDv":"x","sizeInBytes":34,"cardinality":1}}}'

check_log 'an add action without a path' 'add_without_path' '' 'INCORRECT_DATA'
check_log 'a remove action without a path' 'remove_without_path' '' 'INCORRECT_DATA'
check_log 'a cdc action without a path' 'cdc_without_path' 'SETTINGS delta_lake_snapshot_start_version = 0' 'INCORRECT_DATA'
check_log 'an add action with only a part of a deletion vector' 'add_with_only_deletion_vector' '' 'INCORRECT_DATA'
check_log 'a remove action with only a part of a deletion vector' 'remove_with_only_deletion_vector' '' 'INCORRECT_DATA'
check_log 'a deletion vector without a storage type' 'deletion_vector_without_storage_type' '' 'INCORRECT_DATA'

rm -rf "$BASE"
