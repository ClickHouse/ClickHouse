#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: the `ArrowStream` format needs Arrow, which is not built in the fast test.

# A subcolumn of the elements of an array (`t.s.size`, the sizes of the strings of `t.s Array(String)`, or `t.s.null`,
# the null maps of the elements of `t.s Array(Nullable(String))`) is bound to the array field, not to a field of the
# same struct that differs from it only by case (`t.S.size`), so a parent projection that converts the raw bytes
# (`t Tuple(s Array(IPv6))`) does not change it.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

dir="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "$dir"
mkdir -p "$dir"
cd "$dir" || exit 1

for format in ArrowStream Arrow
do
    echo "-- $format"
    $CLICKHOUSE_LOCAL <<EOF2
SET input_format_arrow_case_insensitive_column_matching = 1;
SELECT tuple(['abcdefghijklmnop'], [toUInt64(999)])::Tuple(s Array(String), \`S.size\` Array(UInt64)) AS t
INTO OUTFILE 'array_size.bin' TRUNCATE FORMAT $format;
SELECT * FROM file('array_size.bin', $format, '\`t.s.size\` Array(UInt64)');
SELECT * FROM file('array_size.bin', $format, 't Tuple(s Array(IPv6)), \`t.s.size\` Array(UInt64)');
SELECT * FROM file('array_size.bin', $format, '\`t.s.size\` Array(UInt64), t Tuple(s Array(IPv6))');
SELECT * FROM file('array_size.bin', $format, 't Tuple(s Array(IPv6)), \`t.S.size\` Array(UInt64)');

SELECT tuple(['abcdefghijklmnop', NULL], [toUInt8(7), 7])::Tuple(s Array(Nullable(String)), \`S.null\` Array(UInt8)) AS t
INTO OUTFILE 'array_null.bin' TRUNCATE FORMAT $format;
SELECT * FROM file('array_null.bin', $format, '\`t.s.null\` Array(UInt8)');
SELECT * FROM file('array_null.bin', $format, 't Tuple(s Array(Nullable(IPv6))), \`t.s.null\` Array(UInt8)');
SELECT * FROM file('array_null.bin', $format, '\`t.s.null\` Array(UInt8), t Tuple(s Array(Nullable(IPv6)))');
SELECT * FROM file('array_null.bin', $format, 't Tuple(s Array(Nullable(IPv6))), \`t.S.null\` Array(UInt8)');
EOF2
done

rm -rf "$dir"
