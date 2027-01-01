#!/usr/bin/env bash

# `input_format_record_errors_file_path` must not change which rows are returned.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "${DIR:?}"
mkdir -p "$DIR"
trap 'rm -rf "${DIR:?}"' EXIT

printf '1\n2,2\n3,3\n' > "$DIR/numbers"
printf '1\n        2,2\n3,3\n' > "$DIR/spaces"
printf '1\n:12:34:56:\n3:00:00:01:3\n' > "$DIR/time"
printf '[1,2]\n[1\n[3,4]\n[5,6]\n' > "$DIR/json_compact_each_row"
printf '{"meta":[{"name":"a","type":"UInt64"},{"name":"b","type":"UInt64"}],"data":[[1,2],\n[1\n[3,4],\n[5,6]]}' > "$DIR/json_compact"
printf 'a\r\nb\nc\n' > "$DIR/carriage_return"
printf '1,2,"q\n3,4\n"x\n5,6\n' > "$DIR/variable"
printf '"a\nb,1"x\nc,3\n' > "$DIR/template"
printf '\n\n2,2\n3,3\n' > "$DIR/blank_lines"
printf 'x,1\n' > "$DIR/first_row"
printf 'x,1;2,2;3,3' > "$DIR/first_row_of_many"
printf '{"a":1,"b":2}\n{"a":1,"b":x}\n{"a":3,"b":4}\n' > "$DIR/json_each_row"
printf 'a=1\tb=2\na=1\tb=x\na=3\tb=4\n' > "$DIR/tskv"

# $1 - input file, $2 - format, $3 - structure, $4 - more settings
function add_case()
{
    local buffer_size
    for buffer_size in 8 1048576; do
        # Without the errors file the setting is empty.
        echo "SELECT '$2 $1 $buffer_size', groupArray(tuple(*)) FROM (SELECT * FROM file('$DIR/$1', '$2', '$3'))
            SETTINGS input_format_allow_errors_num = 10, input_format_parallel_parsing = 0,
                input_format_tsv_detect_header = 0, input_format_csv_detect_header = 0, input_format_custom_detect_header = 0,
                storage_file_read_method = 'pread', max_read_buffer_size = $buffer_size,
                input_format_record_errors_file_path = '${ERRORS:+$DIR/errors_$2_$1_$buffer_size}' ${4:+, $4};"
    done
}

function queries()
{
    local ERRORS=$1
    local numbers='a UInt64, b UInt64'
    local csv_rule="format_custom_escaping_rule = 'CSV', format_custom_field_delimiter = ','"

    add_case numbers CustomSeparatedIgnoreSpaces "$numbers" "$csv_rule"
    # With the small buffer the diagnostics of the bad row reach the end of the buffer.
    add_case spaces CustomSeparatedIgnoreSpaces "$numbers" "$csv_rule"
    add_case time CustomSeparatedIgnoreSpaces 'a UInt64, b Time, c UInt64' "format_custom_escaping_rule = 'Escaped', format_custom_field_delimiter = ':'"
    add_case json_compact_each_row JSONCompactEachRow "$numbers"
    add_case json_compact JSONCompact "$numbers"
    add_case carriage_return TSV 'x String'
    add_case carriage_return TSVRaw 'x String'
    add_case variable CSV "$numbers" 'input_format_csv_allow_variable_number_of_columns = 1'
    add_case variable CustomSeparated "$numbers" "$csv_rule, input_format_custom_allow_variable_number_of_columns = 1"
    add_case template Template 'a String, b UInt64' "format_template_row_format = '\${a:CSV},\${b:CSV}', format_template_rows_between_delimiter = '\\n'"
    add_case blank_lines Template "$numbers" "format_template_row_format = '\${a:CSV},\${b:CSV}'"
    add_case first_row CustomSeparated "$numbers" "$csv_rule, format_custom_row_between_delimiter = ';'"
    add_case first_row_of_many Template "$numbers" "format_template_row_format = '\${a:CSV},\${b:CSV}', format_template_rows_between_delimiter = ';'"
    add_case json_each_row JSONEachRow "$numbers"
    add_case tskv TSKV "$numbers"
}

$CLICKHOUSE_LOCAL -q "$(queries '')" | tee "$DIR/without_errors_file"
$CLICKHOUSE_LOCAL -q "$(queries 1)" > "$DIR/with_errors_file"

echo 'Difference with the errors file:'
diff "$DIR/without_errors_file" "$DIR/with_errors_file"

echo 'Recorded rows:'
$CLICKHOUSE_LOCAL -q "SELECT replaceOne(_file, 'errors_', ''), groupArray(raw_data), countIf(reason LIKE 'Cannot get diagnostic%')
    FROM file('$DIR/errors_*', CSV, 'time DateTime, database Nullable(String), table Nullable(String), offset UInt32, reason String, raw_data String')
    GROUP BY _file ORDER BY _file SETTINGS input_format_csv_detect_header = 0, max_threads = 1"
grep '^Column 0' "$DIR/errors_CustomSeparatedIgnoreSpaces_numbers_8"
# The recorded reason of a bad first row is the bad value, not a missing delimiter between rows.
grep -hE '^(ERROR|Column 0,)' "$DIR"/errors_*_first_row*

echo 'Diagnostics without the errors file:'
# The read buffer is refilled while the diagnostics read the field.
printf '\n1.5\n   ' > "$DIR/refill"
# Nothing is refilled at the end of the input.
printf '\n1.5' > "$DIR/end_of_input"
for input in refill end_of_input; do
    $CLICKHOUSE_LOCAL -q "SELECT * FROM file('$DIR/$input', CustomSeparatedIgnoreSpaces, 'a Float64')
        SETTINGS format_custom_escaping_rule = 'CSV', format_custom_field_delimiter = ',', input_format_parallel_parsing = 0,
            storage_file_read_method = 'pread', max_read_buffer_size = 4" 2>&1 | grep '^Column 0'
done

# The same refill in a `Template` input that starts with a blank line. The query must fail only with the parsing error.
printf '\n12,abc\n' > "$DIR/blank_line"
printf 'PRE:\n123,abc\n' > "$DIR/blank_line_after_prefix"
function template_error()
{
    $CLICKHOUSE_LOCAL -q "SELECT * FROM file('$DIR/$1', Template, 'a UInt8, b String')
        SETTINGS format_template_row_format = '\${a:CSV},\${b:CSV}', format_template_resultset_format = '$2', input_format_parallel_parsing = 0,
            storage_file_read_method = 'pread', max_read_buffer_size = $3" 2>&1 | grep -oE 'Cannot get verbose diagnostic|CANNOT_PARSE_INPUT_ASSERTION_FAILED'
}
template_error blank_line '' 3
template_error blank_line_after_prefix "PRE:\${data}" 4
