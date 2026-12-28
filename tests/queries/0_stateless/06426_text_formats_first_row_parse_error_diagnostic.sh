#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

grep_diagnostic_lines() {
    grep -E '^(Row [0-9]+:|Column [0-9]+,|ERROR: |: Could not print diagnostic info because the row with error)' || true
}

# A single-row CSV whose row has more columns than the schema, with header detection enabled.
# Header detection reads the row up to EOF and rolls back, but the first row must still get
# the column-level diagnostic instead of the "Could not print diagnostic info" fallback.
printf '1,2\n' | ${CLICKHOUSE_LOCAL} --query 'SELECT * FROM table' --structure 'a String' --input-format CSV 2>&1 | grep_diagnostic_lines

printf '1,2' | ${CLICKHOUSE_LOCAL} --query 'SELECT * FROM table' --structure 'a String' --input-format CSV 2>&1 | grep_diagnostic_lines

# TSV and TSVRaw hit the same path when the only row reaches EOF without a trailing newline.
printf '1\t2' | ${CLICKHOUSE_LOCAL} --query 'SELECT * FROM table' --structure 'a String' --input-format TSV 2>&1 | grep_diagnostic_lines

printf '1\t2' | ${CLICKHOUSE_LOCAL} --query 'SELECT * FROM table' --structure 'a String' --input-format TSVRaw 2>&1 | grep_diagnostic_lines

# CustomSeparatedIgnoreSpaces reaches EOF while skipping trailing spaces during header detection.
printf '1,2,3\n   ' | ${CLICKHOUSE_LOCAL} --query 'SELECT * FROM table' --structure 'a String, b UInt64' --input-format CustomSeparatedIgnoreSpaces --format_custom_escaping_rule CSV --format_custom_field_delimiter ',' 2>&1 | grep_diagnostic_lines

# An error on a later row must keep printing both the previous and the current row.
printf '1\n2,3\n' | ${CLICKHOUSE_LOCAL} --query 'SELECT * FROM table' --structure 'a String' --input-format CSV 2>&1 | grep_diagnostic_lines

# A bad row that is the first row of a new read buffer: the previous row fell out of the buffer,
# but the bad row itself is still in it, so its own diagnostic must be printed. With 8-byte rows
# and an 8 KiB buffer, row 1025 starts exactly at the second buffer.
BAD_ROW_FILE="${CLICKHOUSE_TMP}/data_first_row_of_new_buffer.tsv"
{ for _ in $(seq 1024); do printf '1234567\n'; done; printf 'abcdefg\n'; } > "${BAD_ROW_FILE}"
${CLICKHOUSE_LOCAL} --query "SELECT * FROM file('${BAD_ROW_FILE}', TSV, 'a UInt64')" \
    --input_format_parallel_parsing=0 --max_read_buffer_size=8192 --storage_file_read_method=pread 2>&1 | grep_diagnostic_lines

# The bad row is the last row and the input has no trailing newline
# (https://github.com/ClickHouse/ClickHouse/issues/116872).
printf 'x\tAlice\t2020-01-02' | ${CLICKHOUSE_LOCAL} --query 'SELECT * FROM table' --structure 'id UInt32, name String, d Date' --input-format TSV 2>&1 | grep_diagnostic_lines
