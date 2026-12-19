#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# count() of CustomSeparated text with TabSeparated settings frames rows by line feeds, as TabSeparated count() does;
# other settings skip each row field by field.

DATA="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
trap 'rm -f "${DATA}"_*' EXIT

function count_rows()
{
    local name=$1 format=$2 structure=$3 settings=${4:-}
    local result
    result=$(${CLICKHOUSE_LOCAL} --query "SELECT count() FROM file('${DATA}_${name}', '${format}', '${structure}') SETTINGS use_cache_for_count_from_files = 0${settings:+, ${settings}}" 2>&1)
    if [[ "$result" =~ ^[0-9]+$ ]]; then
        echo "${name} ${format}: ${result}"
    else
        echo "${name} ${format}: $(echo "$result" | grep -oE 'CANNOT_PARSE_[A-Z_]+' | head -1)"
    fi
}

function check()
{
    local name=$1 data=$2
    shift 2
    printf '%b' "$data" > "${DATA}_${name}"
    count_rows "$name" "$@"
}

structure='s String, a Array(String), m Map(String, String)'
for format in CustomSeparated CustomSeparatedWithNames CustomSeparatedWithNamesAndTypes; do
    ${CLICKHOUSE_LOCAL} --query "SELECT * FROM values('${structure}', ('x\ty\nz\\\\', ['p\nq', 'r\\\\'], map('k\t', 'v\n''w')), ('', [], map()), ('''a\"', ['\t'], map('', '\\\\'))) FORMAT ${format}" > "${DATA}_written"
    count_rows written "$format" "$structure"
done

${CLICKHOUSE_LOCAL} --query "SELECT * FROM values('${structure}', ('a\\\\b', ['c'], map('k', 'v')), ('', [], map()), ('d', ['e\\\\f'], map('g', 'h'))) FORMAT CustomSeparated SETTINGS format_custom_escaping_rule = 'Raw'" > "${DATA}_written_raw"
count_rows written_raw CustomSeparated "$structure" "format_custom_escaping_rule = 'Raw'"

check escaped_backslash_lf 'a\\\nb\n' CustomSeparated 'x String'
check raw_backslash_lf 'a\\\nb\n' CustomSeparated 'x String' "format_custom_escaping_rule = 'Raw'"
check crlf 'a\tb\r\nc\td\r\n' CustomSeparated 'a String, b String'
check trailing_empty_lines '1\t2\n\n\n' CustomSeparated 'a UInt8, b UInt8' 'input_format_custom_skip_trailing_empty_lines = 1'
check no_final_line_feed '1\t2\n3\t4' CustomSeparated 'a UInt8, b UInt8'

check short_row '1\t2\n3\n4\t5\n' CustomSeparated 'a UInt8, b UInt8'
count_rows short_row TabSeparated 'a UInt8, b UInt8'
check empty_line '1\t2\n\n4\t5\n' CustomSeparated 'a UInt8, b UInt8'
count_rows empty_line TabSeparated 'a UInt8, b UInt8'
check raw_short_row '1\t2\n3\n4\t5\n' CustomSeparated 'a UInt8, b UInt8' "format_custom_escaping_rule = 'Raw'"
check with_names_short_row 'a\tb\n1\t2\n3\n' CustomSeparatedWithNames 'a UInt8, b UInt8'

check field_delimiter '1\t|2\n3\n4\t|5\n' CustomSeparated 'a UInt8, b UInt8' "format_custom_field_delimiter = '\t|'"
check ignore_spaces '1\t2\n3\n4\t5\n' CustomSeparatedIgnoreSpaces 'a UInt8, b UInt8' 'input_format_custom_detect_header = 0'
check csv_rule '1\t2\n3\n4\t5\n' CustomSeparated 'a UInt8, b UInt8' "format_custom_escaping_rule = 'CSV', format_custom_field_delimiter = '\t'"
check row_before '<1\t2\n<3\n<4\t5\n' CustomSeparated 'a UInt8, b UInt8' "format_custom_row_before_delimiter = '<'"
check row_between '1\t2\n;3\n;4\t5\n' CustomSeparated 'a UInt8, b UInt8' "format_custom_row_between_delimiter = ';'"
check row_after '1\t2\n\n3\n\n4\t5\n\n' CustomSeparated 'a UInt8, b UInt8' "format_custom_row_after_delimiter = '\n\n'"
