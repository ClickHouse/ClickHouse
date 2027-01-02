#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: the `ArrowStream` format needs Arrow, which is not built in the fast test.

# A requested subcolumn that looks like a key lookup of a map (`m.key_a`) is bound to a field that differs from it
# only by case (`M.key_a`), as extraction takes a declared subcolumn before a key lookup, and a noncanonical array
# size (`size00`) names no derived subcolumn, so a parent projection that converts the raw bytes (`IPv6`) does not
# change these strings. A nullable struct field keeps its own null map when several fields differ from a prefix of
# the requested name only by case (`aa` and `AA` for `aA.NULL`) and only one of them resolves the rest.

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

SELECT tuple(map('a', toUInt8(7)), 'abcdefghijklmnop')::Tuple(m Map(String, UInt8), \`M.key_a\` String) AS t
INTO OUTFILE 'key.bin' TRUNCATE FORMAT $format;
SELECT * FROM file('key.bin', $format, '\`t.m.key_a\` String');
SELECT * FROM file('key.bin', $format, 't Tuple(\`M.key_a\` IPv6), \`t.m.key_a\` String');
SELECT * FROM file('key.bin', $format, '\`t.m.key_a\` String, t Tuple(\`M.key_a\` IPv6)');
SELECT * FROM file('key.bin', $format, 't Tuple(\`M.key_a\` IPv6), \`t.m.keys\` Array(String)');

SELECT tuple([toUInt8(5)], 'abcdefghijklmnop')::Tuple(s Array(UInt8), \`S.size00\` String) AS t
INTO OUTFILE 'size00.bin' TRUNCATE FORMAT $format;
SELECT * FROM file('size00.bin', $format, '\`t.s.size00\` String');
SELECT * FROM file('size00.bin', $format, 't Tuple(\`S.size00\` IPv6), \`t.s.size00\` String');
SELECT * FROM file('size00.bin', $format, '\`t.s.size00\` String, t Tuple(\`S.size00\` IPv6)');
SELECT * FROM file('size00.bin', $format, 't Tuple(\`S.size00\` IPv6), \`t.s.size0\` UInt64');

SELECT tuple(tuple(if(number = 1, NULL, tuple('visible'))), toUInt8(9))::Tuple(aa Tuple(\`NULL\` Nullable(Tuple(s String))), AA UInt8) AS t
FROM numbers(2) INTO OUTFILE 'folded.bin' TRUNCATE FORMAT $format SETTINGS enable_nullable_tuple_type = 1;
SET enable_nullable_tuple_type = 0;
SELECT isNull(\`t.aA.NULL\`) FROM file('folded.bin', $format, '\`t.aA.NULL\` Nullable(String)');
SELECT isNull(\`t.aA.NULL\`), t FROM file('folded.bin', $format, '\`t.aA.NULL\` Nullable(String), t String');
SELECT isNull(\`t.aA.NULL\`), t FROM file('folded.bin', $format, 't String, \`t.aA.NULL\` Nullable(String)');
EOF2
done

rm -rf "$dir"
