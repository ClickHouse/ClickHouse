#!/usr/bin/env bash

# As 06134_json_functions_json_type_document, with the settings that change the document: skipped `NULL` typed paths and
# the format settings of the spelling of scalars, each on the whole document and on the paths of the values it changes.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh
# shellcheck source=./json_functions_json_type_document.lib
. "$CURDIR"/json_functions_json_type_document.lib

create_tables

run "type_json_skip_null_typed_paths = 1" "type_json_skip_null_typed_paths = 1" t_typed SKIP_NULL_TYPED_TABLE_CALLS 115
run "type_json_skip_null_typed_paths = 1" "type_json_skip_null_typed_paths = 1" t_dup DUP_CALLS 80
run_scalars "quote_64bit_integers" "output_format_json_quote_64bit_integers = 1" 100 \
    ", 'i8'|, 'i8'" ", 'u64'|, 'u64'" ", 'i128'|, 'i128'" ", 'u256'|, 'u256'" ", 'big'|, 'big'" ", 'ni'|, 'ni'" ", 'arr'|, 'arr'" \
    ", 'tu'|, 'tu'" ", 'm'|, 'm'" ", 'dyn'|, 'dyn'"
run_scalars "quote_64bit_floats" "output_format_json_quote_64bit_floats = 1" 70 \
    ", 'f64'|, 'f64'" ", 'f32'|, 'f32'" ", 'flt'|, 'flt'" ", 'arr2'|, 'arr2'"
run_scalars "quote_decimals" "output_format_json_quote_decimals = 1" 60 ", 'd4'|, 'd4'" ", 'd38'|, 'd38'" ", 'd0'|, 'd0'"
run_scalars "quote_denormals" "output_format_json_quote_denormals = 1" 60 ", 'f64'|, 'f64'" ", 'f32'|, 'f32'"
run_scalars "decimal_trailing_zeros" "output_format_decimal_trailing_zeros = 1" 55 ", 'd4'|, 'd4'" ", 'd38'|, 'd38'" ", 'd0'|, 'd0'"
run_scalars "named_tuples_as_objects = 0" "output_format_json_named_tuples_as_objects = 0" 60 \
    ", 'tn'|, 'tn'" ", 'tu'|, 'tu'" ", 'tn', 1|, 'tn', 1"
run_scalars "skip_null_value_in_named_tuples" "output_format_json_skip_null_value_in_named_tuples = 1" 55 \
    ", 'tn'|, 'tn'" ", 'tn', 'b'|, 'tn', 'b'"
run_scalars "map_as_array_of_tuples" "output_format_json_map_as_array_of_tuples = 1" 50 ", 'm'|, 'm'" ", 'm', -1|, 'm', -1"
run_scalars "date_time_output_format = iso" "date_time_output_format = 'iso'" 55 ", 'dt'|, 'dt'" ", 'dt64'|, 'dt64'" ", 'date'|, 'date'"
run_scalars "date_time_output_format = unix_timestamp" "date_time_output_format = 'unix_timestamp'" 60 \
    ", 'dt'|, 'dt'" ", 'dtm'|, 'dtm'" ", 'dt64'|, 'dt64'" ", 'date'|, 'date'" ", 'time'|, 'time'"
run_scalars "session_timezone" "session_timezone = 'Asia/Kolkata'" 55 ", 'dt'|, 'dt'" ", 'dt64'|, 'dt64'" ", 'date'|, 'date'"
run_scalars "trim_fixed_string" "output_format_trim_fixed_string = 1" 45 ", 'fs'|, 'fs'"

drop_tables
