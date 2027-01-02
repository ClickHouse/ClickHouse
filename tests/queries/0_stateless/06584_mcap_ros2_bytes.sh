#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

TMP_DIR="$CLICKHOUSE_TMP/${CLICKHOUSE_TEST_UNIQUE_NAME}_mcap"
trap 'rm -rf "$TMP_DIR"' EXIT
python3 "$CUR_DIR/data_mcap/generate.py" "$TMP_DIR"

FILE="$TMP_DIR/messages/bytes.mcap"

# An array of bytes of ROS 2 is a String if it has no fixed size.
$CLICKHOUSE_LOCAL --print_pretty_type_names 0 -q "
SELECT '=== the type of a topic ===';
SELECT toTypeName(message) FROM file('$FILE', MCAP) LIMIT 1 SETTINGS input_format_mcap_topic = '/bytes';
SELECT hex(message.image), base64Encode(message.image), message.raw, message.text, message.rgb, message.flags, message.last
FROM file('$FILE', MCAP) ORDER BY sequence SETTINGS input_format_mcap_topic = '/bytes';

SELECT '=== the fields before the last one are skipped ===';
SELECT message.last FROM file('$FILE', MCAP) ORDER BY sequence SETTINGS input_format_mcap_topic = '/bytes';

SELECT '=== the type JSON ===';
SELECT JSONAllPathsWithTypes(message), hex(message.image::String), message.rgb, message.last FROM file('$FILE', MCAP) ORDER BY sequence;

SELECT '=== bytes to numbers and numbers to bytes ===';
SELECT reinterpret(message.image, 'Array(UInt8)'), hex(reinterpret(message.rgb, 'String'))
FROM file('$FILE', MCAP) ORDER BY sequence SETTINGS input_format_mcap_topic = '/bytes';

SELECT message FROM file('$TMP_DIR/messages/damaged_bytes.mcap', MCAP); -- { serverError INCORRECT_DATA }
"
