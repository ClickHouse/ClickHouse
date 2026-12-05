#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: the `ArrowStream` format needs Arrow, which is not built in the fast test.

# A nullable struct requested as a whole column and as a subcolumn that reads raw bytes (`t String` with
# `t.raw IPv6`) is decoded with its null map, which only tells the hidden rows to the conversion of `t.raw`.
# This null map must not change what the other subcolumns are, also one level below the struct: `t.s.null` is
# the field `s.NULL` of the struct (matched case-insensitively), or the null map the field `s` has in the file,
# or a missing column, as when `t.raw` is not requested, and not the null map of the struct.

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

SELECT 'a field named as the null map of another field';
SELECT CAST(if(number = 1, NULL, tuple(toUInt8(3), toUInt8(7), 'abcdefghijklmnop')) AS Nullable(Tuple(s UInt8, `s.NULL` UInt8, raw String))) AS t FROM numbers(2) INTO OUTFILE 'data.arrows' TRUNCATE FORMAT ArrowStream SETTINGS enable_nullable_tuple_type = 1;
SELECT * FROM file('data.arrows', 'ArrowStream', 't String, `t.s.null` UInt8');
SELECT * FROM file('data.arrows', 'ArrowStream', 't String, `t.s.null` UInt8, `t.raw` IPv6');
SELECT * FROM file('data.arrows', 'ArrowStream', '`t.raw` IPv6, `t.s.null` UInt8, t String');

SELECT 'such a field that reads raw bytes';
SELECT CAST(if(number = 1, NULL, tuple('ponmlkjihgfedcba', 'abcdefghijklmnop', 'abcdefghijklmnop')) AS Nullable(Tuple(s String, `s.NULL` String, raw String))) AS t FROM numbers(2) INTO OUTFILE 'data.arrows' TRUNCATE FORMAT ArrowStream SETTINGS enable_nullable_tuple_type = 1;
SELECT * FROM file('data.arrows', 'ArrowStream', 't String, `t.s.null` IPv6');
SELECT * FROM file('data.arrows', 'ArrowStream', 't String, `t.s.null` IPv6, `t.raw` IPv6');
SELECT * FROM file('data.arrows', 'ArrowStream', 't String, `t.s.null` IPv6, `t.s` IPv6');

SELECT 'a field spelled exactly as the null map of another field';
SELECT CAST(if(number = 1, NULL, tuple('ponmlkjihgfedcba', 'abcdefghijklmnop')) AS Nullable(Tuple(s String, `s.null` String))) AS t FROM numbers(2) INTO OUTFILE 'data.arrows' TRUNCATE FORMAT ArrowStream SETTINGS enable_nullable_tuple_type = 1;
SELECT * FROM file('data.arrows', 'ArrowStream', 't String, `t.s.null` String');
SELECT * FROM file('data.arrows', 'ArrowStream', 't String, `t.s.null` String, `t.s` IPv6');

SELECT 'the size of a string field';
SELECT * FROM file('data.arrows', 'ArrowStream', 't String, `t.s.size` UInt64');
SELECT * FROM file('data.arrows', 'ArrowStream', 't String, `t.s.size` UInt64, `t.s` IPv6');
EOF

echo 'null struct row with a valid nullable child'
# Written by PyArrow: a nullable `struct<s: binary>` whose second row is null while the child slot below it is valid.
echo "/////5gAAAAQAAAAAAAKAAwABgAFAAgACgAAAAABBAAMAAAACAAIAAAABAAIAAAABAAAAAEAAAAEAAAA2P///wAAAQ0UAAAAGAAAAAQAAAABAAAAIAAAAAEAAAB0AAAAzP///xAAFAAIAAYABwAMAAAAEAAQAAAAAAABBBAAAAAYAAAABAAAAAAAAAABAAAAcwAAAAQABAAEAAAAAAAAAP////+4AAAAFAAAAAAAAAAMABYABgAFAAgADAAMAAAAAAMEABgAAAA4AAAAAAAAAAAACgAYAAwABAAIAAoAAABcAAAAEAAAAAIAAAAAAAAAAAAAAAQAAAAAAAAAAAAAAAEAAAAAAAAACAAAAAAAAAAAAAAAAAAAAAgAAAAAAAAADAAAAAAAAAAYAAAAAAAAACAAAAAAAAAAAAAAAAIAAAACAAAAAAAAAAEAAAAAAAAAAgAAAAAAAAAAAAAAAAAAAAEAAAAAAAAAAAAAABAAAAAgAAAAAAAAAGFiY2RlZmdoaWprbG1ub3BhYmNkZWZnaGlqa2xtbm9w/////wAAAAA=" | base64 -d > data.arrows

$CLICKHOUSE_LOCAL <<'EOF'
SET enable_nullable_tuple_type = 0;
SELECT * FROM file('data.arrows', 'ArrowStream', 't String, `t.s.null` UInt8');
SELECT * FROM file('data.arrows', 'ArrowStream', 't String, `t.s.null` UInt8, `t.s` IPv6');
SELECT * FROM file('data.arrows', 'ArrowStream', '`t.s` Nullable(IPv6), `t.s.null` UInt8, t String');
EOF

rm -rf "$dir"
