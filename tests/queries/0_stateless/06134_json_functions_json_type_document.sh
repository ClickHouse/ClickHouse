#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: the RapidJSON parser is not built in the Fast test

# Every function of the `JSONExtract*` family on a `JSON` value `j` gives the result it gives on its document `j::String`,
# with the keys of the path split at dots on the `String` side (`json_type_escape_dots_in_keys = 0`).
# The values of the allowed differences are not here, see 06135_json_functions_json_type_differences.
# The format settings that change the spelling of scalars are in 06136_json_functions_json_type_document_format_settings.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh
# shellcheck source=./json_functions_json_type_document.lib
. "$CURDIR"/json_functions_json_type_document.lib

create_tables

run "defaults" "allow_simdjson = 1"
run "allow_simdjson = 0" "allow_simdjson = 0" "t_typed t_dup"
run "json_type_escape_dots_in_keys = 1" "json_type_escape_dots_in_keys = 1" "t_dup"

$CLICKHOUSE_CLIENT -n -q "
DROP TABLE t_typed;
DROP TABLE t_shared;
DROP TABLE t_dup;
DROP TABLE t_nullable;
"
