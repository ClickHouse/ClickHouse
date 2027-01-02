#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: Avro format is not available in the fast test build.

# `input_format_max_block_size_bytes` is checked after every row, whatever the widths of the rows: a short row followed by
# many long ones must not make a block of all of them because the first row was short. Each long value is 64 KiB, so a
# block of 1 MiB holds at most 17 rows (the short one and 16 long ones, the last of which reaches the limit).

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

FILE="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.avro"

${CLICKHOUSE_LOCAL} -q "SELECT if(number = 0, 'a', repeat('x', 65536)) AS s FROM numbers(101) FORMAT Avro" > "$FILE"

${CLICKHOUSE_LOCAL} --input-format Avro --structure "s String" \
    --input_format_parallel_parsing 0 --max_block_size 65536 --input_format_max_block_size_bytes 1048576 \
    -q "SELECT count(), sum(length(s)), max(blockSize()) <= 17 FROM table" < "$FILE"

rm -f "$FILE"
