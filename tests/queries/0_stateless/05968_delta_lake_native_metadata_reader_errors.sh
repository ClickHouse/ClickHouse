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
