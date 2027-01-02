#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The `MsgPack` input format checks each nested value against the type of the column as soon as its header is read,
# so a wrong value deep in an endless stream is refused at once. A string that does not fit the column is refused by
# its header, not buffered. Schema inference applies the same checks to the extensions as reading, also in values whose type
# it does not use.

DATA="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.msgpack"

function error_code()
{
    grep -o -m1 -E '\([A-Z_]+\)$'
}

echo '-- endless nested arrays for an array of numbers'
tr '\0' '\221' < /dev/zero | $CLICKHOUSE_LOCAL --input-format MsgPack --structure 'x Array(UInt8)' -q "SELECT * FROM table" 2>&1 | error_code
tr '\0' '\221' < /dev/zero | $CLICKHOUSE_LOCAL --input-format MsgPack --structure 'x Array(Array(Array(UInt8)))' -q "SELECT * FROM table" 2>&1 | error_code
tr '\0' '\221' < /dev/zero | $CLICKHOUSE_LOCAL --input-format MsgPack --structure 'x Tuple(Array(UInt8))' -q "SELECT * FROM table" 2>&1 | error_code
(printf '\x81\x01'; tr '\0' '\221' < /dev/zero) | $CLICKHOUSE_LOCAL --input-format MsgPack --structure 'x Map(UInt8, Array(UInt8))' -q "SELECT * FROM table" 2>&1 | error_code
(printf '\x81'; tr '\0' '\221' < /dev/zero) | $CLICKHOUSE_LOCAL --input-format MsgPack --structure 'x Map(UInt8, UInt8)' -q "SELECT * FROM table" 2>&1 | error_code

echo '-- strings, binaries and extensions of 16 MiB that do not fit the column, and an endless array for a string'
(printf '\xdb\x01\x00\x00\x00'; tr '\0' 'a' < /dev/zero) | $CLICKHOUSE_LOCAL --input-format MsgPack --structure 'x UInt8' -q "SELECT * FROM table" 2>&1 | error_code
(printf '\xc6\x01\x00\x00\x00'; tr '\0' 'a' < /dev/zero) | $CLICKHOUSE_LOCAL --input-format MsgPack --structure 'x Int128' -q "SELECT * FROM table" 2>&1 | error_code
(printf '\xc6\x01\x00\x00\x00'; tr '\0' 'a' < /dev/zero) | $CLICKHOUSE_LOCAL --input-format MsgPack --structure 'x Nullable(UInt64)' -q "SELECT * FROM table" 2>&1 | error_code
(printf '\xc9\x01\x00\x00\x00\x02'; tr '\0' 'a' < /dev/zero) | $CLICKHOUSE_LOCAL --input-format MsgPack --structure 'x UUID' -q "SELECT * FROM table" 2>&1 | error_code
(printf '\xc9\x01\x00\x00\x00\x02'; tr '\0' 'a' < /dev/zero) | $CLICKHOUSE_LOCAL --input-format MsgPack --structure 'x String' -q "SELECT * FROM table" 2>&1 | error_code
(printf '\xc9\x01\x00\x00\x00\x05'; tr '\0' 'a' < /dev/zero) | $CLICKHOUSE_LOCAL --input-format MsgPack --structure 'x UUID' -q "SELECT * FROM table" 2>&1 | error_code
(printf '\x91\xdb\x01\x00\x00\x00'; tr '\0' 'a' < /dev/zero) | $CLICKHOUSE_LOCAL --input-format MsgPack --structure 'x Array(FixedString(1))' -q "SELECT * FROM table" 2>&1 | error_code
(printf '\x91\xdb\x01\x00\x00\x00'; tr '\0' 'a' < /dev/zero) | $CLICKHOUSE_LOCAL --input-format MsgPack --structure 'x Array(UUID)' -q "SELECT * FROM table" 2>&1 | error_code
(printf '\xc6\x01\x00\x00\x00'; tr '\0' 'a' < /dev/zero) | $CLICKHOUSE_LOCAL --input-format MsgPack --structure 'x LowCardinality(Nullable(UUID))' -q "SELECT * FROM table" 2>&1 | error_code
(printf '\xdd\xff\xff\xff\xff'; tr '\0' '\001' < /dev/zero) | $CLICKHOUSE_LOCAL --input-format MsgPack --structure 'x String' -q "SELECT * FROM table" 2>&1 | error_code

echo '-- nested values that match the type'
printf '\xc4\x02ab\xa3abc\xc4\x10aaaaaaaaaaaaaaaa\xd8\x02aaaaaaaaaaaaaaaa' | $CLICKHOUSE_LOCAL --input-format MsgPack --structure 'a LowCardinality(Nullable(String)), b FixedString(3), c Int128, d LowCardinality(UUID)' -q "SELECT * FROM table"
$CLICKHOUSE_LOCAL -q "SELECT [[1, 2], [], [3]]::Array(Array(UInt8)) AS a, (1, 'x', [2])::Tuple(UInt8, String, Array(UInt8)) AS t, map(1, [2, 3], 4, [])::Map(UInt8, Array(UInt8)) AS m FORMAT MsgPack" \
    | $CLICKHOUSE_LOCAL --input-format MsgPack --structure 'a Array(Array(UInt8)), t Tuple(UInt8, String, Array(UInt8)), m Map(UInt8, Array(UInt8))' -q "SELECT * FROM table"

function infer()
{
    $CLICKHOUSE_LOCAL -q "DESC format(MsgPack, unhex('$1')) SETTINGS input_format_msgpack_number_of_columns = 1 FORMAT TSV" 2>"$DATA.err"
    grep -o -E '\([A-Z_]+\)' "$DATA.err" | grep -v -F 'CANNOT_EXTRACT_TABLE_STRUCTURE' | head -n1
}

echo '-- the UUID extension in schema inference'
for data in '8201d802' "8201d802$(printf '00%.0s' {1..16})02d40200" "8201d802$(printf '00%.0s' {1..16})02d40500" '92c0d40200' '92c0d40500' "91d802$(printf '00%.0s' {1..16})"; do
    infer "$data"
done

# An unsupported extension is refused by its header, before its endless payload.
(printf '\x91\xc9\xff\xff\xff\xff\x05'; tr '\0' 'a' < /dev/zero) | $CLICKHOUSE_LOCAL --input-format MsgPack --input_format_msgpack_number_of_columns 1 -q "DESC table" 2>&1 | grep -o -E '\([A-Z_]+\)' | grep -v -F 'CANNOT_EXTRACT_TABLE_STRUCTURE' | head -n1

echo '-- every value deeper than max_parser_depth is refused in schema inference, also where its type is not used'
A19="$(printf '91%.0s' {1..19})"
for data in "${A19}01" "91${A19}01" "92c0${A19}01" "81c0${A19}01" '81c001' "8101${A19}c0"; do
    $CLICKHOUSE_LOCAL -q "DESC format(MsgPack, unhex('$data')) SETTINGS input_format_msgpack_number_of_columns = 1, max_parser_depth = 20 FORMAT TSV" 2>"$DATA.err"
    grep -o -E '\([A-Z_]+\)' "$DATA.err" | grep -v -F 'CANNOT_EXTRACT_TABLE_STRUCTURE' | head -n1
done

# A non-empty array at the limit, with its first element in the next read buffer.
(printf '\x91%.0s' {1..19}; printf '\xdd\xff\xff\xff\xff\x01') > "$DATA"
$CLICKHOUSE_LOCAL -q "DESC file('$DATA', MsgPack) SETTINGS input_format_msgpack_number_of_columns = 1, max_parser_depth = 20, storage_file_read_method = 'pread', max_read_buffer_size = 24 FORMAT TSV" 2>"$DATA.err"
grep -o -E '\([A-Z_]+\)' "$DATA.err" | grep -v -F 'CANNOT_EXTRACT_TABLE_STRUCTURE' | head -n1

echo '-- the type of an array is folded element by element'
for data in '93010101' '9301a17801' '930101a178' '9301c001' '93c0c0c0' "dd000f4240$(printf '01%.0s' {1..20})"; do
    infer "$data"
done
$CLICKHOUSE_LOCAL -q "SELECT count(), toTypeName(any(c1)), length(any(c1)), countEqual(any(c1), 1) FROM format(MsgPack, unhex('dd000f4240') || repeat(unhex('01'), 1000000)) SETTINGS input_format_msgpack_number_of_columns = 1"
$CLICKHOUSE_LOCAL -q "SELECT toTypeName(tupleElement(c1, 1)), tupleElement(c1, 999), tupleElement(c1, 1000) FROM format(MsgPack, unhex('dc03e8') || repeat(unhex('01'), 999) || unhex('a178')) SETTINGS input_format_msgpack_number_of_columns = 1"
