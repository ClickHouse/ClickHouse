#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: the \`ArrowStream\` format needs Arrow, which is not built in the fast test.

# 1. A subcolumn bound through a top-level field \`t\` (\`T.S.SIZE\` of the field \`t.S\`) is bound to the fields below
#    \`t\` only, not to the fields of a separate top-level field \`t.s\` with an overlapping path (\`t.s.size\`), so a
#    parent projection that converts the raw bytes (\`t Tuple(S IPv6)\`) does not change it.
# 2. A nullable struct field named \`NULL\` below an unnamed tuple (\`t.1.NULL\`) or in the values of a map
#    (\`t.values.NULL\`), requested as \`Nullable\` without nullable tuples, keeps its own nulls.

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
SELECT tuple('abcdefghijklmnop')::Tuple(S String) AS t, tuple(toUInt64(999))::Tuple(size UInt64) AS \`t.s\`
INTO OUTFILE 'source_root.bin' TRUNCATE FORMAT $format;
SELECT * FROM file('source_root.bin', $format, '\`T.S.SIZE\` UInt64');
SELECT * FROM file('source_root.bin', $format, 't Tuple(S IPv6), \`T.S.SIZE\` UInt64');
SELECT * FROM file('source_root.bin', $format, '\`T.S.SIZE\` UInt64, t Tuple(S IPv6)');

SET input_format_arrow_case_insensitive_column_matching = 0;
SELECT CAST(tuple(tuple(if(number = 1, NULL, tuple('visible')))) AS Tuple(Tuple(\`NULL\` Nullable(Tuple(s String))))) AS t
FROM numbers(2) INTO OUTFILE 'positional.bin' TRUNCATE FORMAT $format SETTINGS enable_nullable_tuple_type = 1;
SELECT isNull(\`t.1.NULL\`) FROM file('positional.bin', $format, '\`t.1.NULL\` Nullable(String)')
SETTINGS enable_nullable_tuple_type = 0;

SELECT map(1, tuple(if(number = 1, NULL, tuple('visible'))))::Map(UInt8, Tuple(\`NULL\` Nullable(Tuple(s String)))) AS t
FROM numbers(2) INTO OUTFILE 'map.bin' TRUNCATE FORMAT $format SETTINGS enable_nullable_tuple_type = 1;
SELECT * FROM file('map.bin', $format, '\`t.values.NULL\` Array(Nullable(String))')
SETTINGS enable_nullable_tuple_type = 0;
SELECT * FROM file('map.bin', $format, 't Map(UInt8, Tuple(\`NULL\` Nullable(String))), \`t.values.NULL\` Array(Nullable(String))')
SETTINGS enable_nullable_tuple_type = 0;
SELECT * FROM file('map.bin', $format, '\`t.values.NULL\` Array(Nullable(String)), t Map(UInt8, Tuple(\`NULL\` Nullable(String)))')
SETTINGS enable_nullable_tuple_type = 0;
EOF2
done

rm -rf "$dir"
