#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: the `ArrowStream` format needs Arrow, which is not built in the fast test.

# 1. A subcolumn of a top-level field with a dot in its name (`T.U.S` of the field `t.u`), requested together with
#    the field itself as a type that converts the raw bytes (`t.u Tuple(s IPv6)`), keeps its own raw bytes.
# 2. A nullable struct field named `NULL`, requested as `Nullable(String)` without nullable tuples, keeps its nulls.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

dir="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "$dir"
mkdir -p "$dir"
cd "$dir" || exit 1

$CLICKHOUSE_LOCAL <<'EOF2'
SET input_format_arrow_case_insensitive_column_matching = 1;

SELECT 'dotted top-level field';
SELECT tuple('abcdefghijklmnop')::Tuple(s String) AS `t.u` INTO OUTFILE 'dotted.arrows' TRUNCATE FORMAT ArrowStream;
SELECT * FROM file('dotted.arrows', ArrowStream, '`T.U.S` String');
SELECT * FROM file('dotted.arrows', ArrowStream, '`t.u` Tuple(s IPv6), `T.U.S` String');
SELECT * FROM file('dotted.arrows', ArrowStream, '`T.U.S` String, `t.u` Tuple(s IPv6)');
SELECT * FROM file('dotted.arrows', ArrowStream, '`t.u` Tuple(s String), `T.U.S` IPv6');
SELECT * FROM file('dotted.arrows', ArrowStream, '`T.U.S` IPv6, `t.u` Tuple(s String)');

SELECT 'nullable struct field named NULL';
SELECT tuple(if(number = 1, NULL, tuple('visible')))::Tuple(`NULL` Nullable(Tuple(s String))) AS t FROM numbers(2)
    INTO OUTFILE 'nullable_field.arrows' TRUNCATE FORMAT ArrowStream SETTINGS enable_nullable_tuple_type = 1;
SELECT `t.NULL`, isNull(`t.NULL`) FROM file('nullable_field.arrows', ArrowStream, '`t.NULL` Nullable(String)') SETTINGS enable_nullable_tuple_type = 0;
SELECT `t.NULL`, isNull(`t.NULL`) FROM file('nullable_field.arrows', ArrowStream, '`t.NULL` String') SETTINGS enable_nullable_tuple_type = 0;
SELECT `t.null`, isNull(`t.null`) FROM file('nullable_field.arrows', ArrowStream, '`t.null` Nullable(String)') SETTINGS enable_nullable_tuple_type = 0;
SELECT `t.NULL`, isNull(`t.NULL`) FROM file('nullable_field.arrows', ArrowStream, 't String, `t.NULL` Nullable(String)') SETTINGS enable_nullable_tuple_type = 0;
EOF2

rm -rf "$dir"
