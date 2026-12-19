#!/usr/bin/env bash
# Tags: no-fasttest, no-msan
# no-fasttest: the Delta Lake kernel (Rust) is not built in the fast test
# no-msan: the Delta Lake kernel (Rust) is not built with MSan

# Compares the native reader of the transaction log of Delta Lake tables with delta-kernel-rs.
# The golden tables of delta-kernel-rs (see data_delta_lake/kernel_golden/README.md): the data types, the checkpoints,
# the log replay, the deletion vectors, the time travel and the tables with errors in the log.
# The first half of the tables, the second half is in `05969_delta_lake_native_metadata_reader_kernel_golden_2`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./delta_lake_native_metadata_reader.lib
. "$CUR_DIR"/delta_lake_native_metadata_reader.lib

compare_delta_lake_metadata_readers "$CUR_DIR/data_delta_lake/kernel_golden" 0 2
