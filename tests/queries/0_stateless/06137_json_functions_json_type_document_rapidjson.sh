#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: the RapidJSON parser is not built in the Fast test

# As 06134_json_functions_json_type_document, with the RapidJSON parser (`allow_simdjson = 0`): it types, finds and compares
# keys differently from simdjson.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh
# shellcheck source=./json_functions_json_type_document.lib
. "$CURDIR"/json_functions_json_type_document.lib

create_tables

run "allow_simdjson = 0" "allow_simdjson = 0" t_typed RAPIDJSON_TYPED_TABLE_CALLS 260
run "allow_simdjson = 0" "allow_simdjson = 0" t_dup DUP_CALLS 75
run_scalars "rapidjson with quoting" "allow_simdjson = 0, output_format_json_quote_64bit_integers = 1, output_format_json_quote_denormals = 1" 100 \
    ", 'i8'|, 'i8'" ", 'u64'|, 'u64'" ", 'i128'|, 'i128'" ", 'u256'|, 'u256'" ", 'big'|, 'big'" ", 'f64'|, 'f64'" ", 'f32'|, 'f32'" \
    ", 'ni'|, 'ni'" ", 'dyn'|, 'dyn'"

drop_tables
