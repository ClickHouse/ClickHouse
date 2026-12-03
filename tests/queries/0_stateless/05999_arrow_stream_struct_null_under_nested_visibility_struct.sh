#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: the `ArrowStream` format needs Arrow, which is not built in the fast test.

# Without nullable tuples, an inner struct can keep its null map only for the post-decode conversion, while the
# outer struct keeps its null map for another requested column (`T Tuple(u String)` next to `t String`). Neither
# null map may change what `t.null` is: the field `NULL` of the struct (matched case-insensitively), as when `T`
# is not requested.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

dir="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "$dir"
mkdir -p "$dir"
cd "$dir" || exit 1

$CLICKHOUSE_LOCAL <<'EOF'
SET enable_nullable_tuple_type = 0;
SET input_format_arrow_case_insensitive_column_matching = 1;

SELECT CAST(if(number = 1, NULL, tuple(toUInt8(7), if(number = 2, NULL, tuple('abcdefghijklmnop'))))
    AS Nullable(Tuple(`NULL` UInt8, u Nullable(Tuple(s String))))) AS t
FROM numbers(2) INTO OUTFILE 'data.arrows' TRUNCATE FORMAT ArrowStream SETTINGS enable_nullable_tuple_type = 1;

SELECT 'ArrowStream';
SELECT * FROM file('data.arrows', 'ArrowStream', 't String, `t.null` UInt8');
SELECT * FROM file('data.arrows', 'ArrowStream', 't String, T Tuple(u String), `t.null` UInt8');
SELECT * FROM file('data.arrows', 'ArrowStream', '`t.null` UInt8, T Tuple(u String), t String');
SELECT * FROM file('data.arrows', 'ArrowStream', 't String, T Tuple(u String), `t.null` Nullable(UInt8)');
SELECT * FROM file('data.arrows', 'ArrowStream', 't String, T Tuple(u String), `t.null` IPv4');
SELECT * FROM file('data.arrows', 'ArrowStream', 't String, T Tuple(u Tuple(s IPv6)), `t.null` UInt8');

SELECT CAST(if(number = 1, NULL, tuple(toUInt8(7), if(number = 2, NULL, tuple('abcdefghijklmnop'))))
    AS Nullable(Tuple(`NULL` UInt8, u Nullable(Tuple(s String))))) AS t
FROM numbers(2) INTO OUTFILE 'data.arrow' TRUNCATE FORMAT Arrow SETTINGS enable_nullable_tuple_type = 1;

SELECT 'Arrow';
SELECT * FROM file('data.arrow', 'Arrow', 't String, T Tuple(u String), `t.null` UInt8');
SELECT * FROM file('data.arrow', 'Arrow', '`t.null` UInt8, T Tuple(u String), t String');
EOF

rm -rf "$dir"
