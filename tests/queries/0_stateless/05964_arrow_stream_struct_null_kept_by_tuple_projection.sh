#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: the `ArrowStream` format needs Arrow, which is not built in the fast test.

# Without nullable tuples, a nullable struct is decoded with its null map when another requested column asks for
# it (`T Tuple(s String)` next to `t String`). This null map must not change what a subcolumn is: `t.null` is the
# field `NULL` of the struct (matched case-insensitively) or a missing column, and `t.s.null` is the null map of
# the field `s.NULL`, as when `T` is not requested.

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

SELECT 'a field named NULL';
SELECT CAST(if(number = 1, NULL, tuple(toUInt8(7), 'abcdefghijklmnop')) AS Nullable(Tuple(`NULL` UInt8, s String))) AS t FROM numbers(2) INTO OUTFILE 'data.arrows' TRUNCATE FORMAT ArrowStream SETTINGS enable_nullable_tuple_type = 1;
SELECT * FROM file('data.arrows', 'ArrowStream', 't String, `t.null` UInt8');
SELECT * FROM file('data.arrows', 'ArrowStream', 't String, T Tuple(s String), `t.null` UInt8');
SELECT * FROM file('data.arrows', 'ArrowStream', '`t.null` UInt8, T Tuple(s String), t String');
SELECT * FROM file('data.arrows', 'ArrowStream', 't String, T Tuple(s IPv6), `t.null` UInt8');
SELECT * FROM file('data.arrows', 'ArrowStream', 'T Tuple(s String), `t.null` Nullable(UInt8)');
SELECT * FROM file('data.arrows', 'ArrowStream', 'T Tuple(s String), `t.null` IPv4');
SELECT * FROM file('data.arrows', 'ArrowStream', 'T Tuple(s String), `t.s` String');

SELECT 'a field named s.NULL';
SELECT CAST(if(number = 1, NULL, tuple(toUInt8(3), toUInt8(7))) AS Nullable(Tuple(s UInt8, `s.NULL` UInt8))) AS t FROM numbers(2) INTO OUTFILE 'data.arrows' TRUNCATE FORMAT ArrowStream SETTINGS enable_nullable_tuple_type = 1;
SELECT * FROM file('data.arrows', 'ArrowStream', 't String, `t.s.null` UInt8');
SELECT * FROM file('data.arrows', 'ArrowStream', 't String, T Tuple(s UInt8), `t.s.null` UInt8');

SELECT 'no such field';
SELECT CAST(if(number = 1, NULL, tuple('abcdefghijklmnop')) AS Nullable(Tuple(s String))) AS t FROM numbers(2) INTO OUTFILE 'data.arrows' TRUNCATE FORMAT ArrowStream SETTINGS enable_nullable_tuple_type = 1;
SELECT * FROM file('data.arrows', 'ArrowStream', 't String, `t.null` UInt8') SETTINGS input_format_arrow_allow_missing_columns = 0; -- { serverError THERE_IS_NO_COLUMN }
SELECT * FROM file('data.arrows', 'ArrowStream', 't String, T Tuple(s String), `t.null` UInt8') SETTINGS input_format_arrow_allow_missing_columns = 0; -- { serverError THERE_IS_NO_COLUMN }
SELECT * FROM file('data.arrows', 'ArrowStream', 't String, T Tuple(s String), `t.null` UInt8') SETTINGS input_format_arrow_allow_missing_columns = 1;
EOF

rm -rf "$dir"
