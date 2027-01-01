#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: the decoding of Protobuf messages needs the Protobuf library

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DATA_DIR="$CUR_DIR/data_mcap"
TMP_DIR="$CLICKHOUSE_TMP/${CLICKHOUSE_TEST_UNIQUE_NAME}_mcap"
trap 'rm -rf "$TMP_DIR"' EXIT
python3 "$CUR_DIR/data_mcap/generate.py" "$TMP_DIR"

$CLICKHOUSE_LOCAL --session_timezone UTC -q "
SELECT '=== Protobuf messages of the reference encoder ===';
SELECT message FROM file('$DATA_DIR/protobuf.mcap', MCAP) WHERE sequence < 2 ORDER BY sequence FORMAT TSVRaw;
SELECT path_and_type.1 AS path, groupUniqArray(path_and_type.2)
FROM (SELECT arrayJoin(JSONAllPathsWithTypes(message)) AS path_and_type FROM file('$DATA_DIR/protobuf.mcap', MCAP))
GROUP BY path ORDER BY path FORMAT TSVRaw;
SELECT sequence, message.origin.x, message.labels.k0, message.note, message.text, message.code, message.value, length(message.data::String)
FROM file('$DATA_DIR/protobuf.mcap', MCAP) ORDER BY sequence;

SELECT '=== all the fields with two entries of some keys of maps, one field, an unknown enum number ===';
SELECT message FROM file('$TMP_DIR/messages/protobuf.mcap', MCAP) WHERE topic = '/state' ORDER BY sequence FORMAT JSONEachRow;

SELECT '=== a group is left out, a message without its required field, a schema with too many levels ===';
SELECT topic, message, message IS NULL FROM file('$TMP_DIR/messages/protobuf.mcap', MCAP) WHERE topic != '/state' ORDER BY log_time"

echo "=== a key of a map with a dot ==="
for escape_dots in 0 1; do
    $CLICKHOUSE_LOCAL --json_type_escape_dots_in_keys "$escape_dots" -q "
        SELECT arrayFilter(path -> path LIKE 'named.%', JSONAllPaths(message)) FROM file('$TMP_DIR/messages/protobuf.mcap', MCAP) WHERE topic = '/state' LIMIT 1"
done
