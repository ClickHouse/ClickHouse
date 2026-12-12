#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: the `ArrowStream` and `Arrow` formats need Arrow, which is not built in the fast test.

# The subcolumn `size` of a string field is one more column taken from the decoded field. When the field itself
# is requested with a type that reads its raw bytes (`t IPv6` with `t.size`), the field must keep its bytes while
# decoding, so that the length is the one of the stored string, as when `t` is not requested.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

dir="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "$dir"
mkdir -p "$dir"
cd "$dir" || exit 1

$CLICKHOUSE_LOCAL <<'EOF'
SET input_format_arrow_allow_missing_columns = 0;

SELECT 'a top-level string';
SELECT if(number = 1, NULL, 'abcdefghijklmnop')::Nullable(String) AS t FROM numbers(2) INTO OUTFILE 'data.arrows' TRUNCATE FORMAT ArrowStream;
SELECT if(number = 1, NULL, 'abcdefghijklmnop')::Nullable(String) AS t FROM numbers(2) INTO OUTFILE 'data.arrow' TRUNCATE FORMAT Arrow;
SELECT * FROM file('data.arrows', 'ArrowStream', '`t.size` UInt64');
SELECT * FROM file('data.arrows', 'ArrowStream', 't Nullable(IPv6), `t.size` UInt64');
SELECT * FROM file('data.arrows', 'ArrowStream', '`t.size` UInt64, t Nullable(IPv6)');
SELECT * FROM file('data.arrows', 'ArrowStream', 't Nullable(UInt128), `t.size` UInt64, `t.null` UInt8');
SELECT * FROM file('data.arrow', 'Arrow', 't Nullable(IPv6), `t.size` UInt64');

SELECT 'a string in a struct';
SELECT CAST(if(number = 1, NULL, tuple('abcdefghijklmnop')) AS Nullable(Tuple(s String))) AS t FROM numbers(2) INTO OUTFILE 'data.arrows' TRUNCATE FORMAT ArrowStream SETTINGS enable_nullable_tuple_type = 1;
SELECT CAST(if(number = 1, NULL, tuple('abcdefghijklmnop')) AS Nullable(Tuple(s String))) AS t FROM numbers(2) INTO OUTFILE 'data.arrow' TRUNCATE FORMAT Arrow SETTINGS enable_nullable_tuple_type = 1;
SET enable_nullable_tuple_type = 0;
SELECT * FROM file('data.arrows', 'ArrowStream', '`t.s.size` UInt64');
SELECT * FROM file('data.arrows', 'ArrowStream', '`t.s` IPv6, `t.s.size` UInt64');
SELECT * FROM file('data.arrows', 'ArrowStream', '`t.s.size` UInt64, `t.s` IPv6');
SELECT * FROM file('data.arrows', 'ArrowStream', 't Tuple(s IPv6), `t.s.size` UInt64');
SELECT * FROM file('data.arrows', 'ArrowStream', 't Tuple(s IPv6), `t.s.size` UInt64, `t.s` String');
SELECT * FROM file('data.arrow', 'Arrow', '`t.s` IPv6, `t.s.size` UInt64');
SELECT * FROM file('data.arrow', 'Arrow', 't Tuple(s IPv6), `t.s.size` UInt64');

SELECT 'strings in an array';
SELECT ['abcdefghijklmnop', 'ponmlkjihgfedcba'] AS t INTO OUTFILE 'data.arrows' TRUNCATE FORMAT ArrowStream;
SELECT * FROM file('data.arrows', 'ArrowStream', 't Array(IPv6), `t.size0` UInt64, `t.size` Array(UInt64)');
EOF

rm -rf "$dir"
