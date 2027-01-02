#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: the `ArrowStream` format needs Arrow, which is not built in the fast test.

# A requested subcolumn is bound to the source extraction takes it from, so a parent projection that converts the raw
# bytes (`IPv6`) does not change it: of several fields that differ from a prefix of the name only by case (`aa` and
# `AA` for `t.aA.size`), the one with a declared subcolumn for the rest of the name (`aa.size`) is taken. A nullable
# struct field keeps its own null map when its complete name is spelled exactly (`a.NULL`), even when an earlier
# field `a` has a field `Null` that differs from the rest of the name only by case.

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

SELECT tuple('abcdefghijklmnop', toUInt8(9))::Tuple(aa String, AA UInt8) AS t
INTO OUTFILE 'folded.bin' TRUNCATE FORMAT $format;
SELECT * FROM file('folded.bin', $format, '\`t.aA.size\` UInt64');
SELECT * FROM file('folded.bin', $format, 't Tuple(aa IPv6), \`t.aA.size\` UInt64');
SELECT * FROM file('folded.bin', $format, '\`t.aA.size\` UInt64, t Tuple(aa IPv6)');

SELECT tuple(tuple(toUInt8(9)), if(number = 1, NULL, tuple('visible')))::Tuple(a Tuple(Null UInt8), \`a.NULL\` Nullable(Tuple(v String))) AS t
FROM numbers(2) INTO OUTFILE 'exact.bin' TRUNCATE FORMAT $format SETTINGS enable_nullable_tuple_type = 1;
SET enable_nullable_tuple_type = 0;
SELECT isNull(\`t.a.NULL\`) FROM file('exact.bin', $format, '\`t.a.NULL\` Nullable(String)');
SELECT isNull(\`t.a.NULL\`), t FROM file('exact.bin', $format, '\`t.a.NULL\` Nullable(String), t String');
SELECT isNull(\`t.a.NULL\`), t FROM file('exact.bin', $format, 't String, \`t.a.NULL\` Nullable(String)');
EOF2
done

rm -rf "$dir"
