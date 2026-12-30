#!/usr/bin/env bash
# Error recovery in `CustomSeparated` and `Template` must not expect the row-between delimiter twice,
# and diagnostics of a row after a tolerated error must replay the valid previous row without
# expecting its already-consumed delimiter.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

ROW=$CLICKHOUSE_TMP/${CLICKHOUSE_TEST_UNIQUE_NAME}_row.tpl
trap 'rm -f "$ROW"' EXIT

# 1. `CustomSeparated`: after the bad first row, `syncAfterError` has already consumed the `;`
# row-between delimiter, so the next valid rows must be returned instead of being skipped.
printf 'x,1\n;2,2\n;3,3\n' | ${CLICKHOUSE_LOCAL} --input-format CustomSeparated \
    --input_format_parallel_parsing 0 --input_format_custom_detect_header 0 \
    --input_format_allow_errors_num 10 \
    --format_custom_escaping_rule CSV --format_custom_field_delimiter ',' \
    --format_custom_row_between_delimiter ';' \
    --structure 'a UInt64, b UInt64' -q 'SELECT * FROM table'

# 2. `Template`: diagnostics of a bad row after a tolerated error must parse the valid previous
# row and reach the failing column of the bad row instead of reporting a missing delimiter.
# shellcheck disable=SC2016
printf '%s' '${a:CSV},${b:CSV}' > "$ROW"
grep_diagnostic_lines() {
    grep -E '^(Row [0-9]+:|Column [0-9]+,|ERROR: There is no delimiter|Maybe it.s not possible)' || true
}
printf 'x,1\n2,2\ny,3\n' | ${CLICKHOUSE_LOCAL} --input-format Template \
    --input_format_parallel_parsing 0 --input_format_allow_errors_num 1 \
    --structure 'a UInt64, b UInt64' --format_template_row "$ROW" \
    -q 'SELECT * FROM table' 2>&1 | grep_diagnostic_lines
