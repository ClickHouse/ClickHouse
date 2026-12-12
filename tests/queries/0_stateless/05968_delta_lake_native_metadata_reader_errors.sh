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

# A log with an action without its mandatory field is not read as a log without the action or with an empty field.
# The logs are hand-written in the user files of the server.
BASE="${CLICKHOUSE_USER_FILES_UNIQUE}_native_errors"
rm -rf "$BASE"
SCHEMA='{\"type\":\"struct\",\"fields\":[{\"name\":\"x\",\"type\":\"integer\",\"nullable\":true,\"metadata\":{}}]}'

PROTOCOL='{"protocol":{"minReaderVersion":1,"minWriterVersion":2}}'
ADD='{"add":{"path":"a.parquet","partitionValues":{},"size":1,"modificationTime":0,"dataChange":true}}'

# write_actions <table> <actions of the only commit>...
function write_actions()
{
    local table="$1"
    shift
    mkdir -p "$BASE/$table/_delta_log"
    printf '%s\n' "$@" > "$BASE/$table/_delta_log/00000000000000000000.json"
}

# metadata <fields>: a `metaData` action with the format of the data files and with the given fields.
function metadata()
{
    echo "{\"metaData\":{\"format\":{\"provider\":\"parquet\",\"options\":{}}$1}}"
}

# write_log <table> <writer version> <configuration> <action>
function write_log()
{
    write_actions "$1" "{\"protocol\":{\"minReaderVersion\":1,\"minWriterVersion\":$2}}" \
        "$(metadata ",\"id\":\"$1\",\"schemaString\":\"$SCHEMA\",\"partitionColumns\":[],\"configuration\":$3")" "$4"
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
write_log deletion_vector_without_cardinality 2 '{}' '{"add":{"path":"a.parquet","partitionValues":{},"size":1,"modificationTime":0,"dataChange":true,"deletionVector":{"storageType":"u","pathOrInlineDv":"ab^-aqEH.-t@S}K{vb[*k^","offset":1,"sizeInBytes":34}}}'
write_log add_without_size 2 '{}' '{"add":{"path":"a.parquet","partitionValues":{},"modificationTime":0,"dataChange":true}}'
write_log cdc_without_size 4 '{"delta.enableChangeDataFeed":"true"}' '{"cdc":{"path":"a.parquet","partitionValues":{},"dataChange":false}}'
write_log add_without_data_change 4 '{"delta.enableChangeDataFeed":"true"}' '{"add":{"path":"a.parquet","partitionValues":{},"size":1,"modificationTime":0}}'
write_log remove_without_data_change 4 '{"delta.enableChangeDataFeed":"true"}' '{"remove":{"path":"a.parquet","deletionTimestamp":0}}'
write_actions protocol_without_writer_version '{"protocol":{"minReaderVersion":1}}' \
    "$(metadata ",\"id\":\"t\",\"schemaString\":\"$SCHEMA\",\"partitionColumns\":[],\"configuration\":{}")" "$ADD"
write_actions metadata_without_id "$PROTOCOL" "$(metadata ",\"schemaString\":\"$SCHEMA\",\"partitionColumns\":[],\"configuration\":{}")" "$ADD"
write_actions metadata_without_schema "$PROTOCOL" "$(metadata ",\"id\":\"t\",\"partitionColumns\":[],\"configuration\":{}")" "$ADD"
write_actions metadata_without_partition_columns "$PROTOCOL" "$(metadata ",\"id\":\"t\",\"schemaString\":\"$SCHEMA\",\"configuration\":{}")" "$ADD"
write_actions metadata_with_null_partition_columns "$PROTOCOL" "$(metadata ",\"id\":\"t\",\"schemaString\":\"$SCHEMA\",\"partitionColumns\":null,\"configuration\":{}")" "$ADD"
write_actions metadata_without_configuration "$PROTOCOL" "$(metadata ",\"id\":\"t\",\"schemaString\":\"$SCHEMA\",\"partitionColumns\":[]")" "$ADD"

check_log 'an add action without a path' 'add_without_path' '' 'INCORRECT_DATA'
check_log 'a remove action without a path' 'remove_without_path' '' 'INCORRECT_DATA'
check_log 'a cdc action without a path' 'cdc_without_path' 'SETTINGS delta_lake_snapshot_start_version = 0' 'INCORRECT_DATA'
check_log 'an add action with only a part of a deletion vector' 'add_with_only_deletion_vector' '' 'INCORRECT_DATA'
check_log 'a remove action with only a part of a deletion vector' 'remove_with_only_deletion_vector' '' 'INCORRECT_DATA'
check_log 'a deletion vector without a storage type' 'deletion_vector_without_storage_type' '' 'INCORRECT_DATA'
check_log 'a deletion vector without a cardinality' 'deletion_vector_without_cardinality' '' 'INCORRECT_DATA'
check_log 'an add action without a size' 'add_without_size' '' 'INCORRECT_DATA'
check_log 'a cdc action without a size' 'cdc_without_size' 'SETTINGS delta_lake_snapshot_start_version = 0' 'INCORRECT_DATA'
check_log 'an add action without a data change in a change data feed' 'add_without_data_change' 'SETTINGS delta_lake_snapshot_start_version = 0' 'INCORRECT_DATA'
check_log 'a remove action without a data change in a change data feed' 'remove_without_data_change' 'SETTINGS delta_lake_snapshot_start_version = 0' 'INCORRECT_DATA'
check_log 'a protocol without a writer version' 'protocol_without_writer_version' '' 'INCORRECT_DATA'
check_log 'a metadata without an identifier' 'metadata_without_id' '' 'INCORRECT_DATA'
check_log 'a metadata without a schema' 'metadata_without_schema' '' 'INCORRECT_DATA'
check_log 'a metadata without partition columns' 'metadata_without_partition_columns' '' 'INCORRECT_DATA'
check_log 'a metadata with NULL instead of partition columns' 'metadata_with_null_partition_columns' '' 'INCORRECT_DATA'
check_log 'a metadata without a configuration' 'metadata_without_configuration' '' 'INCORRECT_DATA'

# The path of a sidecar of a V2 checkpoint is read from the log: it must not lead outside of the directory of the sidecars.
# Here it leads to the commit of another table.
V2_PROTOCOL='{"protocol":{"minReaderVersion":3,"minWriterVersion":7,"readerFeatures":["v2Checkpoint"],"writerFeatures":["v2Checkpoint"]}}'
V2_METADATA="$(metadata ",\"id\":\"t\",\"schemaString\":\"$SCHEMA\",\"partitionColumns\":[],\"configuration\":{}")"
write_actions sidecar_outside_of_table "$V2_PROTOCOL" "$V2_METADATA"
printf '%s\n' '{"checkpointMetadata":{"version":0}}' "$V2_PROTOCOL" "$V2_METADATA" \
    '{"sidecar":{"path":"../../../add_without_path/_delta_log/00000000000000000000.json","sizeInBytes":1,"modificationTime":0}}' \
    > "$BASE/sidecar_outside_of_table/_delta_log/00000000000000000000.checkpoint.80a083e8-7026-4e79-81be-64bd76c43a11.json"
check_log 'a sidecar of a checkpoint outside of the table' 'sidecar_outside_of_table' '' 'PATH_ACCESS_DENIED'

rm -rf "$BASE"
