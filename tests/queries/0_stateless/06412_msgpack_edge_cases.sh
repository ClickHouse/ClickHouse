#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Edge cases of the `MsgPack` formats: every encoding of integers, values that cross the end of the read buffer,
# the UUID extension, malformed and truncated input, and the depth limit of schema inference.

DATA="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.msgpack"

function read_file()
{
    $CLICKHOUSE_LOCAL -q "SELECT * FROM file('$DATA', MsgPack, '$1') SETTINGS input_format_parallel_parsing = 0 FORMAT TSV" 2>"$DATA.err"
    grep -o -m1 -E '\([A-Z_]+\)$' "$DATA.err"
}

echo '-- the shortest encoding of integers at the boundaries'
for v in -9223372036854775808 -2147483649 -2147483648 -32769 -32768 -129 -128 -33 -32 -1 0 127 128 255 256 65535 65536 4294967295 4294967296 9223372036854775807; do
    echo "$v $($CLICKHOUSE_LOCAL -q "SELECT toInt64('$v') FORMAT MsgPack" | od -An -tx1 | tr -d ' \n')"
done
echo "18446744073709551615 $($CLICKHOUSE_LOCAL -q "SELECT toUInt64('18446744073709551615') FORMAT MsgPack" | od -An -tx1 | tr -d ' \n')"

echo '-- every integer encoding is read'
printf '\x05\xff\xcc\xc8\xcd\x01\x2c\xce\x00\x01\x11\x70\xcf\x00\x00\x00\x01\x00\x00\x00\x00\xd0\x80\xd1\x80\x00\xd2\x80\x00\x00\x00\xd3\x80\x00\x00\x00\x00\x00\x00\x00\xd0\x05\xc2\xc3' > "$DATA"
read_file 'x Int64'

echo '-- strings and arrays that cross the end of the read buffer'
$CLICKHOUSE_LOCAL -q "SELECT repeat(toString(number), number % 50) AS s, range(number % 20) AS a, map(toString(number), number) AS m FROM numbers(300) FORMAT MsgPack" > "$DATA"
for size in 1 7 100 4096; do
    $CLICKHOUSE_LOCAL -q "SELECT count(), sum(length(s)), sum(length(a)), sum(arraySum(mapValues(m))) FROM file('$DATA', MsgPack, 's String, a Array(UInt64), m Map(String, UInt64)') SETTINGS input_format_parallel_parsing = 0, storage_file_read_method = 'pread', max_read_buffer_size = $size, optimize_count_from_files = 0"
    $CLICKHOUSE_LOCAL -q "SELECT count() FROM file('$DATA', MsgPack, 's String, a Array(UInt64), m Map(String, UInt64)') SETTINGS storage_file_read_method = 'pread', max_read_buffer_size = $size, optimize_count_from_files = 1, use_cache_for_count_from_files = 0"
done
# An array of 16 elements for a `UInt8` column, with its header split between two buffers.
printf '\x01\xdc\x00\x10\x01\x01\x01\x01\x01\x01\x01\x01\x01\x01\x01\x01\x01\x01\x01\x01' > "$DATA"
$CLICKHOUSE_LOCAL -q "SELECT * FROM file('$DATA', MsgPack, 'x UInt8') SETTINGS input_format_parallel_parsing = 0, storage_file_read_method = 'pread', max_read_buffer_size = 2" 2>&1 | grep -o -m1 -E '\([A-Z_]+\)$|^[0-9]+$'


echo '-- empty arrays and maps with 16 and 32-bit sizes, followed by more values'
printf '\xdc\x00\x00\x92\x01\x02\xdd\x00\x00\x00\x00\x91\x03' > "$DATA"
read_file 'x Array(UInt8)'
printf '\xde\x00\x00\x81\x01\x02\xdf\x00\x00\x00\x00' > "$DATA"
read_file 'x Map(UInt8, UInt8)'
$CLICKHOUSE_LOCAL -q "SELECT count() FROM file('$DATA', MsgPack, 'x UInt8') SETTINGS optimize_count_from_files = 1, use_cache_for_count_from_files = 0"

echo '-- the UUID extension'
printf '\xd8\x02\x61\xf0\xc4\x04\x5c\xb3\x11\xe7\x90\x7b\xa6\x00\x6a\xd3\xdb\xa0' > "$DATA"
read_file 'x UUID'
printf '\xc7\x12\x02\x61\xf0\xc4\x04\x5c\xb3\x11\xe7\x90\x7b\xa6\x00\x6a\xd3\xdb\xa0\xff\xff' > "$DATA"
read_file 'x UUID'
printf '\xd7\x02\x61\xf0\xc4\x04\x5c\xb3\x11\xe7' > "$DATA"
read_file 'x UUID'
printf '\xd4\x05\x00' > "$DATA"
read_file 'x UUID'
$CLICKHOUSE_LOCAL -q "DESC file('$DATA', MsgPack) SETTINGS input_format_msgpack_number_of_columns = 1" 2>&1 | grep -o -m1 'BAD_ARGUMENTS'
printf '\xd4\x02\x00' > "$DATA"
$CLICKHOUSE_LOCAL -q "DESC file('$DATA', MsgPack) SETTINGS input_format_msgpack_number_of_columns = 1" 2>&1 | grep -o -m1 'INCORRECT_DATA'
# Payloads longer than a UUID are refused.
printf '\xc7\x11\x02\x61\xf0\xc4\x04\x5c\xb3\x11\xe7\x90\x7b\xa6\x00\x6a\xd3\xdb\xa0\xff' > "$DATA"
read_file 'x UUID'
printf '\xc4\x11\x61\xf0\xc4\x04\x5c\xb3\x11\xe7\x90\x7b\xa6\x00\x6a\xd3\xdb\xa0\xff' > "$DATA"
read_file 'x UUID'
printf '\xd9\x2561f0c404-5cb3-11e7-907b-a6006ad3dba0x' > "$DATA"
read_file 'x UUID'
printf '\xd9\x2461f0c404-5cb3-11e7-907b-a6006ad3dba0' > "$DATA"
read_file 'x UUID'

echo '-- malformed and truncated input'
printf '\x92\x01\xc1' > "$DATA"
read_file 'x Array(UInt8)'
printf '\x93\x01\x02' > "$DATA"
read_file 'x Array(UInt8)'
printf '\xdb\xff\xff\xff\xff' > "$DATA"
read_file 'x String'
printf '\x01\x02\x03' > "$DATA"
read_file 'x UInt8, y UInt8'
# A deeply nested value for a column that is not an array: the memory to find its end does not depend on the depth.
python3 -c "import sys; sys.stdout.buffer.write(b'\x91' * 1000000 + b'\x01')" > "$DATA"
read_file 'x UInt8'

echo '-- schema inference'
printf '\x92\x01\xc1' > "$DATA"
$CLICKHOUSE_LOCAL -q "DESC file('$DATA', MsgPack) SETTINGS input_format_msgpack_number_of_columns = 1" 2>&1 | grep -o -m1 'INCORRECT_DATA'
# Arrays nested too deep after a nil, where the type is already decided, are refused too.
python3 -c "import sys; sys.stdout.buffer.write(b'\x92\xc0' + b'\x91' * 200 + b'\x01')" > "$DATA"
$CLICKHOUSE_LOCAL -q "DESC file('$DATA', MsgPack) SETTINGS input_format_msgpack_number_of_columns = 1, max_parser_depth = 100" 2>&1 | grep -o -m1 'TOO_DEEP_RECURSION'
printf '\x82\xa1\x61\x91\x01\xa1\x62\xc0\x93\x01\xa1\x73\xcb\x3f\xf8\x00\x00\x00\x00\x00\x00' > "$DATA"
$CLICKHOUSE_LOCAL -q "DESC file('$DATA', MsgPack) SETTINGS input_format_msgpack_number_of_columns = 2"
$CLICKHOUSE_LOCAL -q "SELECT * FROM file('$DATA', MsgPack) SETTINGS input_format_msgpack_number_of_columns = 2"

rm -f "$DATA" "$DATA.err"
