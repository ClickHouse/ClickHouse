#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: the `ArrowStream` format needs Arrow, which is not built in the fast test.

# 1. A subcolumn spelled exactly as a derived subcolumn of a field (`t.s.size`, the size of the string field `t.s`)
#    is bound to that field, not to a field of the same struct that differs from it only by case (`t.S.size`), so a
#    parent projection that converts the raw bytes (`t Tuple(s IPv6)`) does not change it.
# 2. A nullable struct field named `NULL` in the keys of a map (`t.keys.NULL`), requested as `Nullable` without
#    nullable tuples next to the whole map, keeps its own nulls.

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
SELECT tuple('abcdefghijklmnop', toUInt64(999))::Tuple(s String, \`S.size\` UInt64) AS t
INTO OUTFILE 'same_root.bin' TRUNCATE FORMAT $format;
SELECT * FROM file('same_root.bin', $format, '\`t.s.size\` UInt64');
SELECT * FROM file('same_root.bin', $format, 't Tuple(s IPv6), \`t.s.size\` UInt64');
SELECT * FROM file('same_root.bin', $format, '\`t.s.size\` UInt64, t Tuple(s IPv6)');
SELECT * FROM file('same_root.bin', $format, 't Tuple(s IPv6), \`t.S.size\` UInt64');

SELECT map(tuple(if(number = 1, NULL, tuple('visible'))), toUInt8(7))::Map(Tuple(\`NULL\` Nullable(Tuple(s String))), UInt8) AS t
FROM numbers(2)
INTO OUTFILE 'key_null.bin' TRUNCATE FORMAT $format
SETTINGS enable_nullable_tuple_type = 1;
SELECT arrayMap(x -> isNull(x), \`t.keys.NULL\`)
FROM file('key_null.bin', $format, '\`t.keys.NULL\` Array(Nullable(String))')
SETTINGS enable_nullable_tuple_type = 0;
SELECT t, arrayMap(x -> isNull(x), \`t.keys.NULL\`)
FROM file('key_null.bin', $format, 't Map(Tuple(\`NULL\` Nullable(String)), UInt8), \`t.keys.NULL\` Array(Nullable(String))')
SETTINGS enable_nullable_tuple_type = 0;
SELECT arrayMap(x -> isNull(x), \`t.keys.NULL\`), t
FROM file('key_null.bin', $format, '\`t.keys.NULL\` Array(Nullable(String)), t Map(Tuple(\`NULL\` Nullable(String)), UInt8)')
SETTINGS enable_nullable_tuple_type = 0;
EOF2
done

rm -rf "$dir"
