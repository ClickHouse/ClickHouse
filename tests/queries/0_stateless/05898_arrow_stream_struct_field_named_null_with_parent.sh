#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: the `ArrowStream` format needs Arrow, which is not built in the fast test.

# A nullable struct requested as a whole column and as a subcolumn that reads raw bytes (`t String` with
# `t.s IPv6`) is decoded with its null map, which only tells the hidden rows to the conversion of `t.s`.
# This null map must not change what the other subcolumns are: `t.null` is the field `NULL` of the struct
# (matched case-insensitively) or a missing column, as when `t.s` is not requested, and not the null map.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

dir="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "$dir"
mkdir -p "$dir"
cd "$dir" || exit 1

$CLICKHOUSE_LOCAL <<'EOF'
SET enable_nullable_tuple_type = 0;

SELECT 'a field named NULL';
SELECT CAST(if(number = 1, NULL, tuple(toUInt8(7), 'abcdefghijklmnop')) AS Nullable(Tuple(`NULL` UInt8, s String))) AS t FROM numbers(2) INTO OUTFILE 'data.arrows' TRUNCATE FORMAT ArrowStream SETTINGS enable_nullable_tuple_type = 1;
SELECT * FROM file('data.arrows', 'ArrowStream', 't String, `t.null` UInt8') SETTINGS input_format_arrow_case_insensitive_column_matching = 1;
SELECT * FROM file('data.arrows', 'ArrowStream', 't String, `t.null` UInt8, `t.s` IPv6') SETTINGS input_format_arrow_case_insensitive_column_matching = 1;
SELECT * FROM file('data.arrows', 'ArrowStream', '`t.s` IPv6, `t.null` UInt8, t String') SETTINGS input_format_arrow_case_insensitive_column_matching = 1;
SELECT * FROM file('data.arrows', 'ArrowStream', 't String, `t.NULL` UInt8, `t.s` IPv6');

SELECT 'a field named NULL that reads raw bytes';
SELECT CAST(if(number = 1, NULL, tuple('ponmlkjihgfedcba', 'abcdefghijklmnop')) AS Nullable(Tuple(`NULL` String, s String))) AS t FROM numbers(2) INTO OUTFILE 'data.arrows' TRUNCATE FORMAT ArrowStream SETTINGS enable_nullable_tuple_type = 1;
SELECT * FROM file('data.arrows', 'ArrowStream', 't String, `t.null` IPv6') SETTINGS input_format_arrow_case_insensitive_column_matching = 1;
SELECT * FROM file('data.arrows', 'ArrowStream', 't String, `t.null` IPv6, `t.s` IPv6') SETTINGS input_format_arrow_case_insensitive_column_matching = 1;
SELECT * FROM file('data.arrows', 'ArrowStream', 't String, `t.NULL` IPv6, `t.s` IPv6');

SELECT 'no field named null';
SELECT CAST(if(number = 1, NULL, tuple(toUInt8(7), 'abcdefghijklmnop')) AS Nullable(Tuple(c UInt8, s String))) AS t FROM numbers(2) INTO OUTFILE 'data.arrows' TRUNCATE FORMAT ArrowStream SETTINGS enable_nullable_tuple_type = 1;
SELECT * FROM file('data.arrows', 'ArrowStream', 't String, `t.null` UInt8');
SELECT * FROM file('data.arrows', 'ArrowStream', 't String, `t.null` UInt8, `t.s` IPv6');
SELECT * FROM file('data.arrows', 'ArrowStream', 't String, `t.null` UInt8') SETTINGS input_format_arrow_allow_missing_columns = 0; -- { serverError THERE_IS_NO_COLUMN }
SELECT * FROM file('data.arrows', 'ArrowStream', 't String, `t.null` UInt8, `t.s` IPv6') SETTINGS input_format_arrow_allow_missing_columns = 0; -- { serverError THERE_IS_NO_COLUMN }
SELECT * FROM file('data.arrows', 'ArrowStream', 't String, `t.s.null` UInt8, `t.s` IPv6') SETTINGS input_format_arrow_allow_missing_columns = 0; -- { serverError THERE_IS_NO_COLUMN }

SELECT 'a nullable field of the struct keeps its own null map';
SELECT CAST(if(number = 1, NULL, tuple(if(number = 2, NULL, 'abcdefghijklmnop'))) AS Nullable(Tuple(s Nullable(String)))) AS t FROM numbers(3) INTO OUTFILE 'data.arrows' TRUNCATE FORMAT ArrowStream SETTINGS enable_nullable_tuple_type = 1;
SELECT * FROM file('data.arrows', 'ArrowStream', 't String, `t.s.null` UInt8');
SELECT * FROM file('data.arrows', 'ArrowStream', 't String, `t.s.null` UInt8, `t.s` Nullable(IPv6)');
EOF

rm -rf "$dir"
