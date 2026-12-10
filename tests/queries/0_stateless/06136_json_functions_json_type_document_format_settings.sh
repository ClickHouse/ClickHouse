#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: the RapidJSON parser is not built in the Fast test

# As 06134_json_functions_json_type_document, with the settings that change the document: skipped `NULL` typed paths and
# the format settings of the spelling of scalars, also with RapidJSON.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh
# shellcheck source=./json_functions_json_type_document.lib
. "$CURDIR"/json_functions_json_type_document.lib

create_tables

run "type_json_skip_null_typed_paths = 1" "type_json_skip_null_typed_paths = 1" "t_typed t_dup"
run "quote_64bit_integers" "output_format_json_quote_64bit_integers = 1" t_typed
run "quote_64bit_floats" "output_format_json_quote_64bit_floats = 1" t_typed
run "quote_decimals" "output_format_json_quote_decimals = 1" t_typed
run "quote_denormals" "output_format_json_quote_denormals = 1" t_typed
run "decimal_trailing_zeros" "output_format_decimal_trailing_zeros = 1" t_typed
run "named_tuples_as_objects = 0" "output_format_json_named_tuples_as_objects = 0" t_typed
run "skip_null_value_in_named_tuples" "output_format_json_skip_null_value_in_named_tuples = 1" t_typed
run "map_as_array_of_tuples" "output_format_json_map_as_array_of_tuples = 1" t_typed
run "date_time_output_format = iso" "date_time_output_format = 'iso'" t_typed
run "session_timezone" "session_timezone = 'Asia/Kolkata'" t_typed
run "trim_fixed_string" "output_format_trim_fixed_string = 1" t_typed
run "rapidjson with quoting" "allow_simdjson = 0, output_format_json_quote_64bit_integers = 1, output_format_json_quote_denormals = 1" t_typed

$CLICKHOUSE_CLIENT -n -q "
DROP TABLE t_typed;
DROP TABLE t_shared;
DROP TABLE t_dup;
DROP TABLE t_nullable;
"
