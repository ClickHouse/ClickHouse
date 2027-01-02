#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

TMP_DIR="$CLICKHOUSE_TMP/${CLICKHOUSE_TEST_UNIQUE_NAME}_mcap"
trap 'rm -rf "$TMP_DIR"' EXIT
python3 "$CUR_DIR/data_mcap/generate.py" "$TMP_DIR"

FILE="$TMP_DIR/messages/schemas.mcap"

$CLICKHOUSE_LOCAL --print_pretty_type_names 0 -q "
SELECT '=== a bad schema does not stop the other topics ===';
SELECT topic, message FROM file('$FILE', MCAP) WHERE topic != '/empty_elements' ORDER BY log_time;

SELECT '=== the messages of a bad schema have the type JSON also with the setting ===';
SELECT toTypeName(message), message, length(_data) FROM file('$FILE', MCAP) SETTINGS input_format_mcap_topic = '/no_definition';
SELECT toTypeName(message), message FROM file('$FILE', MCAP) SETTINGS input_format_mcap_topic = '/repeated_definition';

SELECT '=== an array whose elements take no bytes ===';
SELECT message FROM file('$FILE', MCAP) WHERE topic = '/empty_elements'; -- { serverError INCORRECT_DATA }
"

echo "=== the reason is in the error for a structure with fields ==="
for topic in no_definition inside_of_itself repeated_field array_size too_deep; do
    $CLICKHOUSE_LOCAL -q "SELECT message FROM file('$FILE', MCAP, 'topic String, message Tuple(x Int32)') WHERE topic = '/$topic'" 2>&1 \
        | grep -o -m1 "The messages of the topic.*" | sed 's/: While .*//; s/\. (BAD_ARGUMENTS).*//'
done

echo "=== a few fields of a schema with too many of them ==="
$CLICKHOUSE_LOCAL -q "
SELECT toTypeName(message) FROM file('$FILE', MCAP) SETTINGS input_format_mcap_topic = '/too_many_fields';
SELECT message FROM file('$FILE', MCAP, 'message Tuple(x1 Int32, x10000 Int32)') SETTINGS input_format_mcap_topic = '/too_many_fields'"
