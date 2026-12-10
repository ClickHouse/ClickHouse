#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: the RapidJSON parser is not built in the Fast test

# As 06134_json_functions_json_type_document, on values in the shared data and the shared variant, and on a value and a
# sub-object at the same path, also with `json_type_escape_dots_in_keys = 1`, where a key with a dot is one key.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh
# shellcheck source=./json_functions_json_type_document.lib
. "$CURDIR"/json_functions_json_type_document.lib

create_tables

run "defaults" "allow_simdjson = 1" t_shared SHARED_CALLS 105
run "defaults" "allow_simdjson = 1" t_dup DUP_CALLS 75
run "json_type_escape_dots_in_keys = 1" "json_type_escape_dots_in_keys = 1" t_dup DUP_WHOLE_KEY_CALLS 75

drop_tables
