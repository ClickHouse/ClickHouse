#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: the `ArrowStream` format needs Arrow, which is not built in the fast test.

# When several elements of a tuple are prefixes of a map key lookup (`u` and `u.key_a` for `t.u.key_a.key_...`),
# the lookup is taken from the most specific one, as in a `SELECT`, whatever the order of the elements, and the
# keys of that map are converted to the requested type before the lookup.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

dir="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "$dir"
mkdir -p "$dir"
cd "$dir" || exit 1

$CLICKHOUSE_LOCAL <<'EOF'
SELECT CAST(tuple(map('unused', toUInt8(99)), map('abcdefghijklmnop', toUInt8(7)))
    AS Tuple(u Map(String, UInt8), `u.key_a` Map(String, UInt8))) AS t
INTO OUTFILE 'data.arrows' TRUNCATE FORMAT ArrowStream;

SELECT * FROM file('data.arrows', 'ArrowStream',
    't Tuple(u Map(String, UInt8), `u.key_a` Map(IPv6, UInt8)), `t.u.key_a.key_6162:6364:6566:6768:696a:6b6c:6d6e:6f70` UInt8');
SELECT * FROM file('data.arrows', 'ArrowStream',
    '`t.u.key_a.key_6162:6364:6566:6768:696a:6b6c:6d6e:6f70` UInt8, t Tuple(u Map(String, UInt8), `u.key_a` Map(IPv6, UInt8))');
SELECT * FROM file('data.arrows', 'ArrowStream', '`t.u.key_a.keys` Array(IPv6), `t.u.key_a.key_6162:6364:6566:6768:696a:6b6c:6d6e:6f70` UInt8');

SELECT CAST(tuple(map('abcdefghijklmnop', toUInt8(7)), map('unused', toUInt8(99)))
    AS Tuple(`u.key_a` Map(String, UInt8), u Map(String, UInt8))) AS t
INTO OUTFILE 'data.arrows' TRUNCATE FORMAT ArrowStream;

SELECT * FROM file('data.arrows', 'ArrowStream',
    't Tuple(`u.key_a` Map(IPv6, UInt8), u Map(String, UInt8)), `t.u.key_a.key_6162:6364:6566:6768:696a:6b6c:6d6e:6f70` UInt8');

EOF

rm -rf "$dir"
