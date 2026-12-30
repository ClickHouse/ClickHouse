#!/usr/bin/env bash
# Diagnostics of CustomSeparated and Template must not expect a row between delimiter before the
# first data row (https://github.com/ClickHouse/ClickHouse/issues/147698).
# Single-row input with header detection is not covered here, see PR #146664.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Pinned because the randomizer flips it and diagnostics come from the single-threaded parse path.
CS=(--input-format CustomSeparated --input_format_parallel_parsing 0 --input_format_custom_detect_header 0
    --format_custom_escaping_rule CSV --format_custom_field_delimiter ',' --format_custom_row_between_delimiter ';')

grep_diagnostic_lines() {
    grep -E '^(Row [0-9]+:|Column [0-9]+,|ERROR: |Maybe it.s not possible|Suffix does not match|There is some data after suffix|Trying to parse next row|Using format string)' || true
}

# 1. Single bad first row: no preceding delimiter, diagnostics reach the failing column.
printf 'x\n' | ${CLICKHOUSE_LOCAL} "${CS[@]}" --structure 'a UInt64' -q 'SELECT * FROM table' 2>&1 | grep_diagnostic_lines

# 2. Second row is bad: row 1 is replayed without a preceding delimiter, row 2 with one.
printf '1\n;x\n' | ${CLICKHOUSE_LOCAL} "${CS[@]}" --structure 'a UInt64' -q 'SELECT * FROM table' 2>&1 | grep_diagnostic_lines

# 3. Header detected: the first data row still expects the delimiter after the header.
printf 'a\n;1\n;x\n' | ${CLICKHOUSE_LOCAL} --input-format CustomSeparated --input_format_parallel_parsing 0 \
    --format_custom_escaping_rule CSV --format_custom_field_delimiter ',' --format_custom_row_between_delimiter ';' \
    --structure 'a UInt64' -q 'SELECT * FROM table' 2>&1 | grep_diagnostic_lines

# 4. Third row is bad: later rows are replayed as before.
printf '1\n;2\n;x\n' | ${CLICKHOUSE_LOCAL} "${CS[@]}" --structure 'a UInt64' -q 'SELECT * FROM table' 2>&1 | grep_diagnostic_lines

# 5. Template has no header, so row 1 never expects the delimiter.
ROW=$CLICKHOUSE_TMP/${CLICKHOUSE_TEST_UNIQUE_NAME}_row.tpl
RESULTSET=$CLICKHOUSE_TMP/${CLICKHOUSE_TEST_UNIQUE_NAME}_resultset.tpl
ERROR_ROW=$CLICKHOUSE_TMP/${CLICKHOUSE_TEST_UNIQUE_NAME}_error_row.tpl
ERRORS_FILE=$CLICKHOUSE_TMP/${CLICKHOUSE_TEST_UNIQUE_NAME}_errors.csv
trap 'rm -f "$ROW" "$RESULTSET" "$ERROR_ROW" "$ERRORS_FILE"' EXIT
# shellcheck disable=SC2016
printf '%s\n' '${a:CSV}' > "$ROW"
# shellcheck disable=SC2016
printf '%s' '${data}' > "$RESULTSET"

printf 'x\n' | ${CLICKHOUSE_LOCAL} --input-format Template --input_format_parallel_parsing 0 \
    --structure 'a UInt64' --format_template_row "$ROW" --format_template_resultset "$RESULTSET" \
    --format_template_rows_between_delimiter ';' -q 'SELECT * FROM table' 2>&1 | grep_diagnostic_lines

# 6. Recording the error must preserve the previous delimiter handling for row 1: the replay of a malformed
# first row moves the cursor, and skipping the delimiter there makes syncAfterError miss the next valid row.
# shellcheck disable=SC2016
printf '%s' '${a:CSV},${b:CSV}' > "$ERROR_ROW"
for errors_file in '' "$ERRORS_FILE"
do
    rm -f "$ERRORS_FILE"
    printf '\n\n2,2\n3,3\n' | ${CLICKHOUSE_LOCAL} --input-format Template --input_format_parallel_parsing 0 \
        --structure 'a UInt64, b UInt64' --format_template_row "$ERROR_ROW" \
        --input_format_allow_errors_num 10 \
        --input_format_record_errors_file_path "$errors_file" -q 'SELECT * FROM table'
done
