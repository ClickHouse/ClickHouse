#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: the RapidJSON parser is not built in the Fast test

# Every function of the `JSONExtract*` family on a `JSON` value `j` gives the result it gives on its document `j::String`,
# with the keys of the path split at dots on the `String` side (`json_type_escape_dots_in_keys = 0`).
# The values of the allowed differences are not here, see 06135_json_functions_json_type_differences.
# The settings that change the document are in 06136_json_functions_json_type_document_format_settings, RapidJSON is in
# 06137_json_functions_json_type_document_rapidjson, the shared data and duplicated keys are in
# 06138_json_functions_json_type_document_shared_data.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh
# shellcheck source=./json_functions_json_type_document.lib
. "$CURDIR"/json_functions_json_type_document.lib

create_tables

run "defaults" "allow_simdjson = 1" t_typed TYPED_TABLE_CALLS 300
run "defaults" "allow_simdjson = 1" t_nullable NULLABLE_CALLS 35

drop_tables
