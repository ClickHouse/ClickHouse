#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: the `ArrowStream` format needs Arrow, which is not built in the fast test.

# A requested subcolumn is bound to a field followed by a derived subcolumn only when that subcolumn exists in full
# (`size1` of a one-dimensional array and `size.foo` of a string do not), so a field that differs from the name only
# by case is bound instead, and a parent projection that converts the raw bytes (`IPv6`) does not change it.
# A nullable struct field keeps its own null map when a longer field name that is a prefix of the requested name
# (`u.NULL` for `u.NULL.s`) does not resolve the rest of it.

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

SELECT tuple([toUInt8(5)], 'abcdefghijklmnop')::Tuple(s Array(UInt8), \`S.size1\` String) AS t
INTO OUTFILE 'size1.bin' TRUNCATE FORMAT $format;
SELECT * FROM file('size1.bin', $format, '\`t.s.size1\` String');
SELECT * FROM file('size1.bin', $format, 't Tuple(\`S.size1\` IPv6), \`t.s.size1\` String');
SELECT * FROM file('size1.bin', $format, '\`t.s.size1\` String, t Tuple(\`S.size1\` IPv6)');
SELECT * FROM file('size1.bin', $format, 't Tuple(\`S.size1\` IPv6), \`t.s.size0\` UInt64');

SELECT tuple([['abcdefghijklmnop', 'qrstuvwxyz012345']], [toUInt64(999)])::Tuple(s Array(Array(String)), \`S.size1\` Array(UInt64)) AS t
INTO OUTFILE 'size1_2d.bin' TRUNCATE FORMAT $format;
SELECT * FROM file('size1_2d.bin', $format, '\`t.s.size1\` Array(UInt64)');
SELECT * FROM file('size1_2d.bin', $format, 't Tuple(s Array(Array(IPv6))), \`t.s.size1\` Array(UInt64)');
SELECT * FROM file('size1_2d.bin', $format, 't Tuple(s Array(Array(IPv6))), \`t.S.size1\` Array(UInt64)');

SELECT tuple('abcdefghijklmnop', 'qrstuvwxyz012345')::Tuple(s String, \`S.size.foo\` String) AS t
INTO OUTFILE 'size_foo.bin' TRUNCATE FORMAT $format;
SELECT * FROM file('size_foo.bin', $format, '\`t.s.size.foo\` String');
SELECT * FROM file('size_foo.bin', $format, 't Tuple(\`S.size.foo\` IPv6), \`t.s.size.foo\` String');
SELECT * FROM file('size_foo.bin', $format, '\`t.s.size.foo\` String, t Tuple(\`S.size.foo\` IPv6)');
EOF2

    $CLICKHOUSE_LOCAL <<EOF2
SET enable_nullable_tuple_type = 1;
SELECT tuple(toUInt8(9), tuple(tuple(if(number = 1, NULL, tuple('visible')))))
    ::Tuple(\`u.NULL\` UInt8, u Tuple(\`NULL\` Tuple(s Nullable(Tuple(v String))))) AS t
FROM numbers(2)
INTO OUTFILE 'overlapping_null.bin' TRUNCATE FORMAT $format;
SET enable_nullable_tuple_type = 0;
SELECT isNull(\`t.u.NULL.s\`) FROM file('overlapping_null.bin', $format, '\`t.u.NULL.s\` Nullable(String)');
SELECT isNull(\`t.u.NULL.s\`) FROM file('overlapping_null.bin', $format, 't String, \`t.u.NULL.s\` Nullable(String)');
SELECT isNull(\`t.u.NULL.s\`) FROM file('overlapping_null.bin', $format, '\`t.u.NULL.s\` Nullable(String), t String');
SELECT \`t.u.NULL\` FROM file('overlapping_null.bin', $format, '\`t.u.NULL\` UInt8');
EOF2
done

rm -rf "$dir"
