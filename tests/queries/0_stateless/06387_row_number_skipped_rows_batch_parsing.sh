#!/usr/bin/env bash
# Tags: no-fasttest
# Test that _row_number keeps the physical row number of each emitted row when a row
# is skipped by `input_format_allow_errors_num` and the next rows of the block are
# parsed in batches.
# https://github.com/ClickHouse/ClickHouse/issues/144522

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

FILE_NAME="${CLICKHOUSE_TEST_UNIQUE_NAME}_row_number_skipped_batches.csv"

# 100 lines, line i holds i, line 1 ('garbage') is bad and gets skipped.
${CLICKHOUSE_CLIENT} --query "INSERT INTO FUNCTION file('${FILE_NAME}', RawBLOB) SELECT concat('0\ngarbage\n', arrayStringConcat(arrayMap(x -> toString(x), range(2, 100)), '\n'))"

for format in CSV TSV; do
    echo "--- ${format}"
    ${CLICKHOUSE_CLIENT} --query "SELECT count(), countIf(_row_number = x) FROM file('${FILE_NAME}', ${format}, 'x UInt32') SETTINGS input_format_parallel_parsing = 0, input_format_text_batch_parsing = 1, input_format_allow_errors_num = 1, max_block_size = 10"
    ${CLICKHOUSE_CLIENT} --query "SELECT _row_number, x FROM file('${FILE_NAME}', ${format}, 'x UInt32') ORDER BY x LIMIT 4 SETTINGS input_format_parallel_parsing = 0, input_format_text_batch_parsing = 1, input_format_allow_errors_num = 1, max_block_size = 10"
done
