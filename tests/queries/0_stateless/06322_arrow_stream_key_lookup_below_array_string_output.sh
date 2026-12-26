#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: the `ArrowStream` format needs Arrow, which is not built in the fast test.

# A key lookup below an array (`t.key_...` for `t Array(Map(...))`) parses its key in the requested type of the
# keys also when the lookup is requested as a type other than an `Array` (`String`), to which the extracted
# array is cast. The looked-up values keep their decoded type then, not the one another column requests for them.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

dir="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "$dir"
mkdir -p "$dir"
cd "$dir" || exit 1

$CLICKHOUSE_LOCAL <<'EOF2'
SELECT [map('abcdefghijklmnop', toUInt8(7))] AS t
INTO OUTFILE 'array_keys.arrows' TRUNCATE FORMAT ArrowStream;

SELECT 'String output';
SELECT * FROM file('array_keys.arrows', ArrowStream,
    't Array(Map(IPv6, UInt8)), `t.key_6162:6364:6566:6768:696a:6b6c:6d6e:6f70` String');
SELECT * FROM file('array_keys.arrows', ArrowStream,
    '`t.key_6162:6364:6566:6768:696a:6b6c:6d6e:6f70` String, t Array(Map(IPv6, UInt8))');
SELECT 'Array output';
SELECT * FROM file('array_keys.arrows', ArrowStream,
    't Array(Map(IPv6, UInt8)), `t.key_6162:6364:6566:6768:696a:6b6c:6d6e:6f70` Array(UInt8)');
SELECT 'missing key';
SELECT * FROM file('array_keys.arrows', ArrowStream,
    't Array(Map(IPv6, UInt8)), `t.key_::1` String');

SELECT [map('abcdefghijklmnop', toUInt8(7))] AS t
INTO OUTFILE 'array_keys.arrow' TRUNCATE FORMAT Arrow;

SELECT 'Arrow';
SELECT * FROM file('array_keys.arrow', Arrow,
    't Array(Map(IPv6, UInt8)), `t.key_6162:6364:6566:6768:696a:6b6c:6d6e:6f70` String');

SELECT map(toUInt8(1), map('abcdefghijklmnop', toUInt8(7))) AS t
INTO OUTFILE 'map_of_maps.arrows' TRUNCATE FORMAT ArrowStream;

SELECT 'map of maps';
SELECT * FROM file('map_of_maps.arrows', ArrowStream,
    't Map(UInt8, Map(IPv6, UInt8)), `t.values.key_6162:6364:6566:6768:696a:6b6c:6d6e:6f70` String');

SELECT [map(toUInt8(1), 'abcdefghijklmnop')] AS t
INTO OUTFILE 'array_values.arrows' TRUNCATE FORMAT ArrowStream;

SELECT 'values requested by another column';
SELECT * FROM file('array_values.arrows', ArrowStream, '`t.key_1` String');
SELECT * FROM file('array_values.arrows', ArrowStream, 't Array(Map(UInt8, IPv6)), `t.key_1` String');
SELECT * FROM file('array_values.arrows', ArrowStream, '`t.key_1` String, t Array(Map(UInt8, IPv6))');
SELECT * FROM file('array_values.arrows', ArrowStream, 't Array(Map(UInt8, IPv6)), `t.key_1` Array(String)');
SELECT * FROM file('array_values.arrows', ArrowStream, 't Array(Map(UInt8, IPv6)), `t.key_2` String');
EOF2

rm -rf "$dir"
