#!/usr/bin/env bash
# Tags: no-fasttest, no-msan
# no-fasttest: the Delta Lake kernel (Rust) is not built in the fast test
# no-msan: the Delta Lake kernel (Rust) is not built with MSan

# Compares the native reader of the transaction log of Delta Lake tables with delta-kernel-rs.
# The test tables of delta-kernel-rs (see data_delta_lake/kernel_data/README.md): the change data feed,
# the V2 checkpoints, the statistics, the deletion vectors and the type widening.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./delta_lake_native_metadata_reader.lib
. "$CUR_DIR"/delta_lake_native_metadata_reader.lib

compare_delta_lake_metadata_readers "$CUR_DIR/data_delta_lake/kernel_data"
