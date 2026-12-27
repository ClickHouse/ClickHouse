#!/usr/bin/env bash
# Tags: no-fasttest, no-msan
# no-fasttest: the Delta Lake kernel (Rust) is not built in the fast test
# no-msan: the Delta Lake kernel (Rust) is not built with MSan

# Compares the native reader of the transaction log of Delta Lake tables with delta-kernel-rs.
# The tables of the data lake corpus (see `05560_delta_lake_corpus`), written by Spark with Delta Lake and by delta-rs,
# and the tables with column mapping in nested types.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./delta_lake_native_metadata_reader.lib
. "$CUR_DIR"/delta_lake_native_metadata_reader.lib

compare_delta_lake_metadata_readers "$CUR_DIR/data_lake_corpus/delta"
compare_delta_lake_metadata_readers "$CUR_DIR/data_delta_lake/column_mapping_nested"
compare_delta_lake_metadata_readers "$CUR_DIR/data_delta_lake/struct_column_mapping"
compare_delta_lake_metadata_readers "$CUR_DIR/data_delta_lake/lakehouses"
