#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: the decoding of Protobuf messages needs the Protobuf library

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

TMP_DIR="$CLICKHOUSE_TMP/${CLICKHOUSE_TEST_UNIQUE_NAME}_mcap"
trap 'rm -rf "$TMP_DIR"' EXIT
python3 "$CUR_DIR/data_mcap/generate.py" "$TMP_DIR"

FILE="$TMP_DIR/messages/protobuf_field_null.mcap"

# A message can have a field `null`, but a tuple cannot.
$CLICKHOUSE_LOCAL --print_pretty_type_names 0 -q "
SELECT '=== the type JSON has the field, but not of a nested message with a field that is left out ===';
SELECT topic, message FROM file('$FILE', MCAP) ORDER BY topic;
SELECT message, \`message.id\`, \`message.named\` FROM file('$FILE', MCAP, 'message JSON, \`message.id\` Int32, \`message.named\` Map(String, Tuple(x Int32))') SETTINGS input_format_mcap_topic = '/fields';

SELECT '=== the type of a topic does not ===';
SELECT toTypeName(message), message FROM file('$FILE', MCAP) SETTINGS input_format_mcap_topic = '/fields';
SELECT toTypeName(message), message FROM file('$FILE', MCAP) SETTINGS input_format_mcap_topic = '/node';
SELECT message FROM file('$FILE', MCAP, 'message Tuple(id Int32, root Tuple(child Tuple(id Nullable(Int32))))') SETTINGS input_format_mcap_topic = '/tree';

SELECT '=== the keys and the values of a map ===';
SELECT * FROM file('$TMP_DIR/messages/protobuf.mcap', MCAP, '\`message.named.keys\` Array(String), \`message.named.values.x\` Array(Float64), \`message.numbers\` Map(Int32, Int32)') LIMIT 1 SETTINGS input_format_mcap_topic = '/state';
SELECT * FROM file('$TMP_DIR/messages/protobuf.mcap', MCAP, '\`message.named.keys\` Array(String)') LIMIT 1 SETTINGS input_format_mcap_topic = '/state';
"
