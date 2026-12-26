#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: the `ArrowStream` and `Arrow` formats need Arrow, which is not built in the fast test.

# A struct column requested as `String` (`t String`) reads the null rows of the structs nested in it as the
# values decoded for them, as when it is requested alone, even when another requested column taken from the
# same field asks for the null maps of these structs (`T Tuple(u Tuple(s IPv6))`), also below arrays and maps.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

dir="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "$dir"
mkdir -p "$dir"
cd "$dir" || exit 1

for format in ArrowStream Arrow
do
    echo "$format"
    $CLICKHOUSE_LOCAL <<EOF
SET enable_nullable_tuple_type = 1;
SELECT tuple(if(number = 1, NULL, tuple('abcdefghijklmnop')))::Tuple(u Nullable(Tuple(s String))) AS t
FROM numbers(2) INTO OUTFILE 'nested.arrow' TRUNCATE FORMAT $format;
SELECT tuple([if(number = 1, NULL, tuple('abcdefghijklmnop'))])::Tuple(a Array(Nullable(Tuple(s String)))) AS t
FROM numbers(2) INTO OUTFILE 'array.arrow' TRUNCATE FORMAT $format;
SELECT tuple(map(1, if(number = 1, NULL, tuple('abcdefghijklmnop'))))::Tuple(m Map(UInt8, Nullable(Tuple(s String)))) AS t
FROM numbers(2) INTO OUTFILE 'map.arrow' TRUNCATE FORMAT $format;

SET enable_nullable_tuple_type = 0;
SET input_format_arrow_case_insensitive_column_matching = 1;

SELECT 'nested struct';
SELECT * FROM file('nested.arrow', $format, 't String');
SELECT * FROM file('nested.arrow', $format, 't String, T Tuple(u Tuple(s IPv6))');
SELECT * FROM file('nested.arrow', $format, 'T Tuple(u Tuple(s IPv6)), t String');
SELECT * FROM file('nested.arrow', $format, 't String, T Tuple(u Tuple(s String))');

SELECT 'struct in an array';
SELECT * FROM file('array.arrow', $format, 't String');
SELECT * FROM file('array.arrow', $format, 't String, T Tuple(a Array(Tuple(s IPv6)))');
SELECT * FROM file('array.arrow', $format, 'T Tuple(a Array(Tuple(s IPv6))), t String');

SELECT 'struct in a map';
SELECT * FROM file('map.arrow', $format, 't String');
SELECT * FROM file('map.arrow', $format, 't String, T Tuple(m Map(UInt8, Tuple(s IPv6)))');
SELECT * FROM file('map.arrow', $format, 'T Tuple(m Map(UInt8, Tuple(s IPv6))), t String');
EOF
done

rm -rf "$dir"
