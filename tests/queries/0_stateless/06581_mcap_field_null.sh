#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

TMP_DIR="$CLICKHOUSE_TMP/${CLICKHOUSE_TEST_UNIQUE_NAME}_mcap"
trap 'rm -rf "$TMP_DIR"' EXIT
python3 "$CUR_DIR/data_mcap/generate.py" "$TMP_DIR"

FILE="$TMP_DIR/messages/field_null.mcap"

# A message can have a field `null`, but a tuple cannot.
$CLICKHOUSE_LOCAL --print_pretty_type_names 0 -q "
SELECT '=== the type JSON has the field ===';
SELECT topic, message FROM file('$FILE', MCAP) ORDER BY topic;
SELECT message, \`message.id\`, \`message.part\` FROM file('$FILE', MCAP, 'message JSON, \`message.id\` Int32, \`message.part\` Tuple(x Int32)') SETTINGS input_format_mcap_topic = '/fields';

SELECT '=== the type of a topic does not ===';
SELECT toTypeName(message), message FROM file('$FILE', MCAP) SETTINGS input_format_mcap_topic = '/fields';
SELECT toTypeName(message), message FROM file('$FILE', MCAP) SETTINGS input_format_mcap_topic = '/only_null';

SELECT '=== a tuple without names, a query that needs the name ===';
SELECT message FROM file('$FILE', MCAP, 'message Tuple(Int32, Int32, Tuple(Int32, Int32), Array(Tuple(Int32, Int32)))') SETTINGS input_format_mcap_topic = '/fields';
SELECT * FROM file('$FILE', MCAP, '\`message.null\` Int32') SETTINGS input_format_mcap_topic = '/fields'; -- { serverError BAD_ARGUMENTS }
SELECT * FROM file('$FILE', MCAP, '\`message.part\` String, \`message.part.x\` Int32') SETTINGS input_format_mcap_topic = '/fields'; -- { serverError BAD_ARGUMENTS }
"
