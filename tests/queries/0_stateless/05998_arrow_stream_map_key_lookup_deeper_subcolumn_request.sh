#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: the `ArrowStream` format needs Arrow, which is not built in the fast test.

# A key lookup (`t.key_...`) parses its key in the type of the keys. When the keys, or a part of them, are
# requested by a subcolumn (`t.keys.s Array(IPv6)`), that request takes precedence over the one for an enclosing
# column (`t Map(Tuple(s String), UInt8)` or `t.keys Array(Tuple(s String))`), so the lookup finds the same key
# whether or not the enclosing column is requested too.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

dir="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "$dir"
mkdir -p "$dir"
cd "$dir" || exit 1

$CLICKHOUSE_LOCAL <<'EOF'
SELECT CAST(map(tuple('abcdefghijklmnop'), toUInt8(7)) AS Map(Tuple(s String), UInt8)) AS t
INTO OUTFILE 'data.arrows' TRUNCATE FORMAT ArrowStream;

SELECT 'a part of the keys alone';
SELECT * FROM file('data.arrows', 'ArrowStream',
    '`t.keys.s` Array(IPv6), `t.key_(''6162:6364:6566:6768:696a:6b6c:6d6e:6f70'')` UInt8');

SELECT 'with the whole map';
SELECT * FROM file('data.arrows', 'ArrowStream',
    't Map(Tuple(s String), UInt8), `t.keys.s` Array(IPv6), `t.key_(''6162:6364:6566:6768:696a:6b6c:6d6e:6f70'')` UInt8');
SELECT * FROM file('data.arrows', 'ArrowStream',
    '`t.key_(''6162:6364:6566:6768:696a:6b6c:6d6e:6f70'')` UInt8, `t.keys.s` Array(IPv6), t Map(Tuple(s String), UInt8)');

SELECT 'with the keys';
SELECT * FROM file('data.arrows', 'ArrowStream',
    '`t.keys` Array(Tuple(s String)), `t.keys.s` Array(IPv6), `t.key_(''6162:6364:6566:6768:696a:6b6c:6d6e:6f70'')` UInt8');

SELECT 'the whole map alone';
SELECT * FROM file('data.arrows', 'ArrowStream',
    't Map(Tuple(s String), UInt8), `t.key_(''abcdefghijklmnop'')` UInt8');

SELECT 'the keys with the whole map';
SELECT * FROM file('data.arrows', 'ArrowStream',
    't Map(Tuple(s String), UInt8), `t.keys` Array(Tuple(s IPv6)), `t.key_(''6162:6364:6566:6768:696a:6b6c:6d6e:6f70'')` UInt8');

SELECT CAST(tuple(map('abcdefghijklmnop', toUInt8(7))) AS Tuple(m Map(String, UInt8))) AS t
INTO OUTFILE 'struct.arrows' TRUNCATE FORMAT ArrowStream;

SELECT 'a map below a struct, with the struct';
SELECT * FROM file('struct.arrows', 'ArrowStream',
    '`t.m` Map(IPv6, UInt8), `t.m.key_6162:6364:6566:6768:696a:6b6c:6d6e:6f70` UInt8');
SELECT * FROM file('struct.arrows', 'ArrowStream',
    't Tuple(m Map(String, UInt8)), `t.m` Map(IPv6, UInt8), `t.m.key_6162:6364:6566:6768:696a:6b6c:6d6e:6f70` UInt8');
EOF

rm -rf "$dir"
