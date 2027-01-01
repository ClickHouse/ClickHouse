#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

TMP_DIR="$CLICKHOUSE_TMP/${CLICKHOUSE_TEST_UNIQUE_NAME}_mcap"
trap 'rm -rf "$TMP_DIR"' EXIT
python3 "$CUR_DIR/data_mcap/generate.py" "$TMP_DIR"

FILE="$TMP_DIR/messages/late_schema.mcap"
TRUNCATED_FILE="$TMP_DIR/truncated.mcap"

# Without its last bytes the file has no summary.
head -c -8 "$FILE" > "$TRUNCATED_FILE"

# The second schema of the topic starts after the first message of the topic.
function check()
{
    echo "=== $1 ==="
    $CLICKHOUSE_LOCAL "${@:3}" --input_format_mcap_topic /mixed --input_format_mcap_prefer_block_bytes 1 -q "
        SELECT toTypeName(message), schema_name, message.x FROM file('$2', MCAP) ORDER BY log_time"
}

check "with the summary" "$FILE"
check "without seeks" "$FILE" --input_format_allow_seeks 0
check "without the summary" "$TRUNCATED_FILE" --input_format_mcap_allow_truncated_file 1
