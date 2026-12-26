#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

grep_diagnostic_lines() {
    grep -E '^(Row [0-9]+:|Column [0-9]+,|ERROR: |: Could not print diagnostic info because two last rows)' || true
}

# A single-row CSV whose row has more columns than the schema, with header detection enabled.
# Header detection reads the row up to EOF and rolls back, but the first row must still get
# the column-level diagnostic instead of the "two last rows aren't in buffer" fallback.
printf '1,2\n' | ${CLICKHOUSE_LOCAL} --query 'SELECT * FROM table' --structure 'a String' --input-format CSV 2>&1 | grep_diagnostic_lines

printf '1,2' | ${CLICKHOUSE_LOCAL} --query 'SELECT * FROM table' --structure 'a String' --input-format CSV 2>&1 | grep_diagnostic_lines

# TSV and TSVRaw hit the same path when the only row reaches EOF without a trailing newline.
printf '1\t2' | ${CLICKHOUSE_LOCAL} --query 'SELECT * FROM table' --structure 'a String' --input-format TSV 2>&1 | grep_diagnostic_lines

printf '1\t2' | ${CLICKHOUSE_LOCAL} --query 'SELECT * FROM table' --structure 'a String' --input-format TSVRaw 2>&1 | grep_diagnostic_lines

# CustomSeparatedIgnoreSpaces reaches EOF while skipping trailing spaces during header detection.
printf '1,2,3\n   ' | ${CLICKHOUSE_LOCAL} --query 'SELECT * FROM table' --structure 'a String, b UInt64' --input-format CustomSeparatedIgnoreSpaces --format_custom_escaping_rule CSV --format_custom_field_delimiter ',' 2>&1 | grep_diagnostic_lines

# An error on a later row must keep printing both the previous and the current row.
printf '1\n2,3\n' | ${CLICKHOUSE_LOCAL} --query 'SELECT * FROM table' --structure 'a String' --input-format CSV 2>&1 | grep_diagnostic_lines
