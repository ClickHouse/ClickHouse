#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: the `ArrowStream` format needs Arrow, which is not built in the fast test.

# A record batch whose decoded columns are all constants (a struct with only null-typed children) is sliced by
# `max_block_size`. The slices must be handled as the whole batch is: the null map that a struct requested as a
# whole column and as a subcolumn reading raw bytes (`t String` with `t.s Nullable(IPv6)`) is decoded with must
# not become its subcolumn `t.null`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

dir="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "$dir"
mkdir -p "$dir"
cd "$dir" || exit 1

# Written by PyArrow: three rows of `t struct<NULL: null, s: null>`:
#   pa.StructArray.from_arrays([pa.nulls(3), pa.nulls(3)], names=['NULL', 's'])
echo "/////8AAAAAQAAAAAAAKAAwABgAFAAgACgAAAAABBAAMAAAACAAIAAAABAAIAAAABAAAAAEAAAAEAAAAsP///wAAAQ0YAAAAHAAAAAQAAAACAAAASAAAABAAAAABAAAAdAAAAKT////c////AAABARAAAAAUAAAABAAAAAAAAAABAAAAcwAAAMj///8QABQACAAGAAcADAAAABAAEAAAAAAAAQEQAAAAHAAAAAQAAAAAAAAABAAAAE5VTEwAAAAABAAEAAQAAAD/////kAAAABQAAAAAAAAAAAAKAA4ABgAFAAgACgAAAAADBAAQAAAAAAAKABgADAAEAAgACgAAACwAAAAQAAAAAwAAAAAAAAAAAAAAAQAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAwAAAAMAAAAAAAAAAAAAAAAAAAADAAAAAAAAAAMAAAAAAAAAAwAAAAAAAAADAAAAAAAAAP////8AAAAA" | base64 -d > null_field.arrows
# Three rows of `t struct<s: null>`:
#   pa.StructArray.from_arrays([pa.nulls(3)], names=['s'])
echo "/////5gAAAAQAAAAAAAKAAwABgAFAAgACgAAAAABBAAMAAAACAAIAAAABAAIAAAABAAAAAEAAAAEAAAA2P///wAAAQ0UAAAAGAAAAAQAAAABAAAAIAAAAAEAAAB0AAAAzP///xAAFAAIAAYABwAMAAAAEAAQAAAAAAABARAAAAAYAAAABAAAAAAAAAABAAAAcwAAAAQABAAEAAAAAAAAAP////+AAAAAFAAAAAAAAAAAAAoADgAGAAUACAAKAAAAAAMEABAAAAAAAAoAGAAMAAQACAAKAAAALAAAABAAAAADAAAAAAAAAAAAAAABAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAACAAAAAwAAAAAAAAAAAAAAAAAAAAMAAAAAAAAAAwAAAAAAAAD/////AAAAAA==" | base64 -d > no_null_field.arrows

for max_block_size in 10 1
do
    echo "max_block_size = $max_block_size"
    $CLICKHOUSE_LOCAL --max_block_size "$max_block_size" <<'EOF'
SET enable_nullable_tuple_type = 0;
SET input_format_arrow_case_insensitive_column_matching = 1;
SELECT 'a field named NULL';
SELECT * FROM file('null_field.arrows', 'ArrowStream', 't String, `t.null` Nullable(UInt8), `t.s` Nullable(IPv6)');
SELECT 'no such field';
SELECT * FROM file('no_null_field.arrows', 'ArrowStream', 't String, `t.null` Nullable(UInt8), `t.s` Nullable(IPv6)') SETTINGS input_format_arrow_allow_missing_columns = 0; -- { serverError THERE_IS_NO_COLUMN }
SELECT * FROM file('no_null_field.arrows', 'ArrowStream', 't String, `t.null` Nullable(UInt8), `t.s` Nullable(IPv6)');
EOF
done

rm -rf "$dir"
