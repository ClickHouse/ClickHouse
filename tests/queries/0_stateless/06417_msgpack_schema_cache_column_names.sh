#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The schema cache of the `MsgPack` format depends on `column_names_for_schema_inference`.

DATA="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.msgpack"
printf '\x01\x02' > "$DATA"
# The cache is not used for a file modified in the current second.
touch -d '2020-01-01' "$DATA"

$CLICKHOUSE_LOCAL -m -q "
SET input_format_msgpack_number_of_columns = 2, schema_inference_use_cache_for_file = 1;
DESC file('$DATA', MsgPack) SETTINGS column_names_for_schema_inference = 'a,b';
DESC file('$DATA', MsgPack) SETTINGS column_names_for_schema_inference = 'x,y';
DESC file('$DATA', MsgPack);
"

# The column names and `schema_inference_hints` are both free text: they must not combine into the key of other settings.
# The second query must not get the 12 columns cached by the first one.
printf '\001%.0s' {1..12} > "$DATA"
touch -d '2020-01-01' "$DATA"
common=', max_rows_to_read_for_schema_inference=25000, max_bytes_to_read_for_schema_inference=33554432, schema_inference_make_columns_nullable=3, schema_inference_allow_nullable_tuple_type=true, date_time_input_format=BestEffort, input_format_try_infer_variants=false, max_parser_depth=1000, input_format_skip_duplicated_fields=false, input_format_column_name_matching_mode=AUTO'
$CLICKHOUSE_LOCAL -m -q "
SET schema_inference_use_cache_for_file = 1;
DESC file('$DATA', MsgPack) SETTINGS input_format_msgpack_number_of_columns = 12, schema_inference_hints = 'x UInt8 --',
    column_names_for_schema_inference = 'a$common, number_of_columns=1, column_names_for_schema_inference=x' FORMAT Null;
DESC file('$DATA', MsgPack) SETTINGS input_format_msgpack_number_of_columns = 1,
    schema_inference_hints = 'x UInt8 --$common, number_of_columns=12, column_names_for_schema_inference=a', column_names_for_schema_inference = 'x';
"
