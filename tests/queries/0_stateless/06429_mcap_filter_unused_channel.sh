#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

TMP_DIR="$CLICKHOUSE_TMP/${CLICKHOUSE_TEST_UNIQUE_NAME}_mcap"
trap 'rm -rf "$TMP_DIR"' EXIT
python3 "$CUR_DIR/data_mcap/generate.py" "$TMP_DIR"

FILE="$TMP_DIR/messages/unused_channel.mcap"

# The condition throws an exception for the channel /unused, which has no messages.
for allow_seeks in 1 0; do
    echo "=== a channel without messages, input_format_allow_seeks = $allow_seeks ==="
    $CLICKHOUSE_LOCAL --input_format_allow_seeks "$allow_seeks" -q "
        SELECT count(data) FROM file('$FILE', MCAP) WHERE throwIf(topic = '/unused') = 0;
        SELECT count(data) FROM file('$FILE', MCAP) WHERE topic LIKE '/%' AND throwIf(topic = '/unused') = 0"
done

echo "=== the channel of a message ==="
$CLICKHOUSE_LOCAL -q "SELECT count(data) FROM file('$FILE', MCAP) WHERE throwIf(topic = '/used') = 0 -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }"
