#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: the decoding of Protobuf messages needs the Protobuf library

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

TMP_DIR="$CLICKHOUSE_TMP/${CLICKHOUSE_TEST_UNIQUE_NAME}_mcap"
trap 'rm -rf "$TMP_DIR"' EXIT
python3 "$CUR_DIR/data_mcap/generate.py" "$TMP_DIR"

FILE="$TMP_DIR/messages/protobuf_map_keys.mcap"

# The paths are the same as in the type JSON that is parsed from a text.
for escape_dots in 0 1; do
    echo "=== json_type_escape_dots_in_keys = $escape_dots ==="
    $CLICKHOUSE_LOCAL --json_type_escape_dots_in_keys "$escape_dots" -q "
        SELECT message, JSONAllPaths(message) AS paths, paths = JSONAllPaths(toString(message)::JSON) FROM file('$FILE', MCAP) ORDER BY sequence FORMAT TSVRaw"
done

echo "=== the type of a topic ==="
$CLICKHOUSE_LOCAL -q "SELECT message FROM file('$FILE', MCAP) ORDER BY sequence SETTINGS input_format_mcap_topic = '/keys'"
