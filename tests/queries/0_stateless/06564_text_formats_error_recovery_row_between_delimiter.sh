#!/usr/bin/env bash
# Error recovery in `CustomSeparated` and `Template` must not expect the row-between delimiter twice,
# and diagnostics of a row after a tolerated error must replay the valid previous row without
# expecting its already-consumed delimiter.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

grep_diagnostic_lines() {
    grep -E '^(Row [0-9]+:|Column [0-9]+,|ERROR: There is no delimiter|Maybe it.s not possible)' || true
}

ROW=$CLICKHOUSE_TMP/${CLICKHOUSE_TEST_UNIQUE_NAME}_row.tpl
ERRORS=$CLICKHOUSE_TMP/${CLICKHOUSE_TEST_UNIQUE_NAME}_errors.csv
trap 'rm -f "$ROW" "$ERRORS"' EXIT

# 1. `CustomSeparated`: after the bad first row, `syncAfterError` has already consumed the `;`
# row-between delimiter, so the next valid rows must be returned instead of being skipped.
printf 'x,1\n;2,2\n;3,3\n' | ${CLICKHOUSE_LOCAL} --input-format CustomSeparated \
    --input_format_parallel_parsing 0 --input_format_custom_detect_header 0 \
    --input_format_allow_errors_num 10 \
    --format_custom_escaping_rule CSV --format_custom_field_delimiter ',' \
    --format_custom_row_after_delimiter $'\n' --format_custom_row_between_delimiter ';' \
    --structure 'a UInt64, b UInt64' -q 'SELECT * FROM table'

# 2. `Template`: diagnostics of a bad row after a tolerated error must parse the valid previous
# row and reach the failing column of the bad row instead of reporting a missing delimiter.
# shellcheck disable=SC2016
printf '%s' '${a:CSV},${b:CSV}' > "$ROW"
printf 'x,1\n2,2\ny,3\n' | ${CLICKHOUSE_LOCAL} --input-format Template \
    --input_format_parallel_parsing 0 --input_format_allow_errors_num 1 \
    --structure 'a UInt64, b UInt64' --format_template_row "$ROW" \
    -q 'SELECT * FROM table' 2>&1 | grep_diagnostic_lines

# 3. `CustomSeparated`: diagnostics of a bad row after a tolerated error must replay the valid
# previous row without expecting its already-consumed delimiter.
printf 'x,1\n;2,2\n;y,3\n' | ${CLICKHOUSE_LOCAL} --input-format CustomSeparated \
    --input_format_parallel_parsing 0 --input_format_custom_detect_header 0 \
    --input_format_allow_errors_num 1 \
    --format_custom_escaping_rule CSV --format_custom_field_delimiter ',' \
    --format_custom_row_after_delimiter $'\n' --format_custom_row_between_delimiter ';' \
    --structure 'a UInt64, b UInt64' -q 'SELECT * FROM table' 2>&1 | grep_diagnostic_lines

# 4. Recording errors after a tolerated error must replay the next row without expecting the
# delimiter already consumed by `syncAfterError`, so the recorded error reports the failing column.
rm -f "$ERRORS"
printf 'x,1\n;y,2\n;3,3\n' | ${CLICKHOUSE_LOCAL} --input-format CustomSeparated \
    --input_format_parallel_parsing 0 --input_format_custom_detect_header 0 \
    --input_format_allow_errors_num 10 \
    --format_custom_escaping_rule CSV --format_custom_field_delimiter ',' \
    --format_custom_row_after_delimiter $'\n' --format_custom_row_between_delimiter ';' \
    --structure 'a UInt64, b UInt64' \
    --input_format_record_errors_file_path "$ERRORS" -q 'SELECT * FROM table'
grep -c '^"' "$ERRORS"
grep -c 'is not like UInt64' "$ERRORS"
grep -c 'There is no delimiter between rows' "$ERRORS" || true

# 5. `CustomSeparatedWithNames`: a bad first data row after the header must not drop the valid
# following rows, and the recorded error must report the failing column.
rm -f "$ERRORS"
printf 'a,b\n;x,2\n;3,3\n;4,4\n' | ${CLICKHOUSE_LOCAL} --input-format CustomSeparatedWithNames \
    --input_format_parallel_parsing 0 --input_format_allow_errors_num 10 \
    --format_custom_escaping_rule CSV --format_custom_field_delimiter ',' \
    --format_custom_row_after_delimiter $'\n' --format_custom_row_between_delimiter ';' \
    --structure 'a UInt64, b UInt64' \
    --input_format_record_errors_file_path "$ERRORS" -q 'SELECT * FROM table'
grep -c '^"' "$ERRORS"
grep -m1 -o 'is not like UInt64' "$ERRORS"

# 6. `CustomSeparatedIgnoreSpaces`: recovery must consume the row-between delimiter once and
# keep valid rows, including rows with leading spaces after a tolerated error.
printf 'x,2\n; 1,1\n; 3,3\n' | ${CLICKHOUSE_LOCAL} --input-format CustomSeparatedIgnoreSpaces \
    --input_format_parallel_parsing 0 --input_format_custom_detect_header 0 \
    --input_format_allow_errors_num 10 \
    --format_custom_escaping_rule CSV --format_custom_field_delimiter ',' \
    --format_custom_row_after_delimiter $'\n' --format_custom_row_between_delimiter ';' \
    --structure 'a UInt64, b UInt64' -q 'SELECT * FROM table'

# 7. `CustomSeparated`: diagnostics of a bad row after another tolerated bad row must reach the
# bad row's column.
printf 'x,1\n;y,2\n;3,3\n' | ${CLICKHOUSE_LOCAL} --input-format CustomSeparated \
    --input_format_parallel_parsing 0 --input_format_custom_detect_header 0 \
    --input_format_allow_errors_num 1 \
    --format_custom_escaping_rule CSV --format_custom_field_delimiter ',' \
    --format_custom_row_after_delimiter $'\n' --format_custom_row_between_delimiter ';' \
    --structure 'a UInt64, b UInt64' -q 'SELECT * FROM table' 2>&1 | grep_diagnostic_lines

# 8. `Template`: the same with two consecutive malformed rows.
printf 'x,1\ny,2\n3,3\n' | ${CLICKHOUSE_LOCAL} --input-format Template \
    --input_format_parallel_parsing 0 --input_format_allow_errors_num 1 \
    --structure 'a UInt64, b UInt64' --format_template_row "$ROW" \
    -q 'SELECT * FROM table' 2>&1 | grep_diagnostic_lines

# 9. `CSV`: the same for a format without a row-between delimiter (shared diagnostic path).
printf 'x,1\ny,2\n3,3\n' | ${CLICKHOUSE_LOCAL} --input-format CSV \
    --input_format_parallel_parsing 0 --input_format_allow_errors_num 1 \
    --structure 'a UInt64, b UInt64' -q 'SELECT * FROM table' 2>&1 | grep_diagnostic_lines
