#!/usr/bin/env bash
# Tags: no-fasttest, no-msan
# no-fasttest: the Delta Lake kernel (Rust) is not built in the fast test
# no-msan: the Delta Lake kernel (Rust) is not built with MSan

# Compares the native reader of the transaction log of Delta Lake tables with delta-kernel-rs.
# The test tables of Trino (see data_delta_lake/trino/README.md), written by many versions of Databricks, Delta Lake and Trino.
# The first half of the tables, the second half is in `05970_delta_lake_native_metadata_reader_trino_2`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./delta_lake_native_metadata_reader.lib
. "$CUR_DIR"/delta_lake_native_metadata_reader.lib

compare_delta_lake_metadata_readers "$CUR_DIR/data_delta_lake/trino" 0 2
