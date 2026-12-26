#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: the `ArrowStream` format needs Arrow, which is not built in the fast test.

# The keys of a map can be requested as an array of a `Nullable` type next to a key lookup: the nullability is
# added to the output only, and the keys of the map are not `Nullable`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

dir="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "$dir"
mkdir -p "$dir"
cd "$dir" || exit 1

$CLICKHOUSE_LOCAL <<'EOF'
SELECT map('a', toUInt8(7)) AS t INTO OUTFILE 'data.arrows' TRUNCATE FORMAT ArrowStream;
SELECT map('a', toUInt8(7)) AS t INTO OUTFILE 'data.arrow' TRUNCATE FORMAT Arrow;

SELECT * FROM file('data.arrows', 'ArrowStream', '`t.keys` Array(Nullable(String)), `t.key_a` UInt8');
SELECT * FROM file('data.arrows', 'ArrowStream', '`t.key_a` UInt8, `t.keys` Array(Nullable(String))');
SELECT * FROM file('data.arrows', 'ArrowStream', '`t.keys` Array(LowCardinality(Nullable(String))), `t.key_a` UInt8');
SELECT * FROM file('data.arrows', 'ArrowStream', '`t.keys` Array(Nullable(String)), `t.key_a` UInt8, t Map(String, UInt8)');
SELECT * FROM file('data.arrows', 'ArrowStream', '`t.keys` Array(Nullable(String)), `t.values` Array(UInt16), `t.key_a` UInt8');
SELECT * FROM file('data.arrow', 'Arrow', '`t.keys` Array(Nullable(String)), `t.key_a` UInt8');

SELECT map(toFixedString(IPv6StringToNum('::1'), 16), toUInt8(7)) AS t INTO OUTFILE 'data.arrows' TRUNCATE FORMAT ArrowStream;
SELECT * FROM file('data.arrows', 'ArrowStream', '`t.keys` Array(Nullable(IPv6)), `t.key_::1` UInt8');
SELECT * FROM file('data.arrows', 'ArrowStream', '`t.key_::1` UInt8, `t.keys` Array(Nullable(IPv6))');
EOF

rm -rf "$dir"
