#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `CustomSeparated` writes the literal delimiters of the `format_custom_*` settings verbatim,
# whatever the escaping rule, and the `*WithNames*` variants write the column names of the header
# the same way; neither is UTF-8 validated. Settings and header alone therefore decide whether the
# output is textual, which is what the raw-bytes checker registered next to the format in
# src/Processors/Formats/Impl/CustomSeparatedRowOutputFormat.cpp answers.
#
# The `JSONEachPacketString` framing embeds the output bytes into a JSON string, so it refuses an
# output format that may produce bytes which are not valid UTF-8 text with `BAD_ARGUMENTS` and
# points at `JSONEachPacketBase64` instead; a textual one is streamed as `data` packets (see
# `createFramingFormatIfApplicable` in src/Interpreters/executeQuery.cpp and the payload contract in
# src/Processors/Formats/Framing/IFramingFormat.h). That verdict is what each probe below reads.
#
# Which names the header of a `*WithNames*` variant carries is documented with
# `output_format_csv_header_serialize_tuple_into_separate_columns` in
# src/Core/FormatFactorySettings.h: a bare `Tuple` column is flattened into its dotted leaf names,
# and for `CustomSeparated*` that happens "only when `format_custom_escaping_rule = 'CSV'` and
# `format_custom_field_delimiter` is a single character equal to `format_csv_delimiter`". With a
# `Tuple` element name that is a single 0xFF byte - a byte >= 0x80 is never valid UTF-8 on its own -
# the header is non-textual exactly while it is flattened; every documented way of switching the
# flattening off keeps the single top-level name `t` and leaves the header textual.
#
# `http_wait_end_of_query`, `http_response_buffer_size` and `output_format_parallel_formatting` are
# pinned because tests/clickhouse-test randomizes them and they change how the response is written.
# Every setting value is percent-encoded in the URL, so the server sees exactly these bytes.

URL="${CLICKHOUSE_URL}&http_wait_end_of_query=0&http_response_buffer_size=0&output_format_parallel_formatting=0"
URL="${URL}&framing_output_format=JSONEachPacketString&format_custom_escaping_rule=CSV"

BAD=$'\xff'
NAMED="SELECT CAST((1, 2), 'Tuple(\`${BAD}\` Int8, b Int8)') AS t FORMAT CustomSeparatedWithNames"
PLAIN='SELECT 1 AS a FORMAT CustomSeparated'

# Prints "<label> rejected" when the framing refused the output format (asserting the error code
# name), and "<label> accepted" when the query streamed at least one `data` packet instead.
probe() {
    local response
    response=$(${CLICKHOUSE_CURL} -sS "${URL}$3" -d "$2")
    if echo "${response}" | grep -q '(BAD_ARGUMENTS)'; then
        echo "$1 rejected"
    elif [ "$(echo "${response}" | grep -c '"packet":"data"')" -ge 1 ]; then
        echo "$1 accepted"
    else
        echo "$1 UNEXPECTED"
    fi
}

echo '--- the header of CustomSeparatedWithNames, Tuple element name 0xFF'
# `,` is the default `format_csv_delimiter`, so this is the one combination that flattens.
probe 'flattened into the leaf names' "$NAMED" '&format_custom_field_delimiter=%2C'
probe 'output_format_csv_serialize_tuple_into_separate_columns=0' "$NAMED" \
    '&format_custom_field_delimiter=%2C&output_format_csv_serialize_tuple_into_separate_columns=0'
probe 'output_format_csv_header_serialize_tuple_into_separate_columns=0' "$NAMED" \
    '&format_custom_field_delimiter=%2C&output_format_csv_header_serialize_tuple_into_separate_columns=0'
probe 'format_custom_field_delimiter is two characters' "$NAMED" '&format_custom_field_delimiter=%2C%2C'
probe 'format_custom_field_delimiter is not format_csv_delimiter' "$NAMED" '&format_custom_field_delimiter=%7C'

echo '--- the literal delimiters of CustomSeparated, one 0xFF byte each'
probe 'format_custom_result_before_delimiter' "$PLAIN" '&format_custom_result_before_delimiter=%FF'
probe 'format_custom_result_after_delimiter' "$PLAIN" '&format_custom_result_after_delimiter=%FF'
probe 'format_custom_row_before_delimiter' "$PLAIN" '&format_custom_row_before_delimiter=%FF'
probe 'format_custom_row_after_delimiter' "$PLAIN" '&format_custom_row_after_delimiter=%FF'
probe 'format_custom_row_between_delimiter' "$PLAIN" '&format_custom_row_between_delimiter=%FF'
probe 'format_custom_field_delimiter' "$PLAIN" '&format_custom_field_delimiter=%FF'

echo '--- the NULL literal that the CSV escaping rule writes verbatim'
probe 'format_csv_null_representation' "$PLAIN" '&format_csv_null_representation=%FF'

echo '--- control: every delimiter and literal is valid UTF-8 text'
probe 'defaults' "$PLAIN" ''
