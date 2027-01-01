#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: the `ArrowStream` format needs Arrow, which is not built in the fast test.

# A requested subcolumn is bound to the source extraction takes it from, so a parent projection that converts the raw
# bytes (`IPv6`) does not change it: a declared subcolumn of a field that differs from the name only by case
# (`M.key_a.size`) is taken before a key lookup of a map (`m` with key `a.size`), and a nullable struct has no null
# map subcolumn with `enable_nullable_tuple_type = 0`, so `t.s.null` is the field `S.null`. A nullable struct field
# keeps its own null map when an earlier nested field and a later dotted field declare the same subcolumn name
# (`a`.`NULL` and `a.NULL`), as the first declared one is taken.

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

SELECT tuple(map('a.size', toUInt8(7)), 'abcdefghijklmnop')::Tuple(m Map(String, UInt8), \`M.key_a\` String) AS t
INTO OUTFILE 'size.bin' TRUNCATE FORMAT $format;
SELECT * FROM file('size.bin', $format, '\`t.m.key_a.size\` UInt64');
SELECT * FROM file('size.bin', $format, 't Tuple(\`M.key_a\` IPv6), \`t.m.key_a.size\` UInt64');
SELECT * FROM file('size.bin', $format, '\`t.m.key_a.size\` UInt64, t Tuple(\`M.key_a\` IPv6)');

SELECT tuple(tuple(toUInt8(1)), 'abcdefghijklmnop')::Tuple(s Nullable(Tuple(x UInt8)), \`S.null\` String) AS t
INTO OUTFILE 'null.bin' TRUNCATE FORMAT $format SETTINGS enable_nullable_tuple_type = 1;
SET enable_nullable_tuple_type = 0;
SELECT * FROM file('null.bin', $format, '\`t.s.null\` String');
SELECT * FROM file('null.bin', $format, 't Tuple(\`S.null\` IPv6), \`t.s.null\` String');
SELECT * FROM file('null.bin', $format, '\`t.s.null\` String, t Tuple(\`S.null\` IPv6)');
SET enable_nullable_tuple_type = 1;

SET input_format_arrow_case_insensitive_column_matching = 0;
SELECT tuple(tuple(if(number = 1, NULL, tuple('visible'))), toUInt8(9))::Tuple(a Tuple(\`NULL\` Nullable(Tuple(v String))), \`a.NULL\` UInt8) AS t
FROM numbers(2) INTO OUTFILE 'overlap.bin' TRUNCATE FORMAT $format;
SET enable_nullable_tuple_type = 0;
SELECT isNull(\`t.a.NULL\`) FROM file('overlap.bin', $format, '\`t.a.NULL\` Nullable(String)');
SELECT isNull(\`t.a.NULL\`), t FROM file('overlap.bin', $format, '\`t.a.NULL\` Nullable(String), t String');
SELECT isNull(\`t.a.NULL\`), t FROM file('overlap.bin', $format, 't String, \`t.a.NULL\` Nullable(String)');
EOF2
done

rm -rf "$dir"
