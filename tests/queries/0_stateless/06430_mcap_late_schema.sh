#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

FILE="$CUR_DIR/data_mcap/late_schema.mcap"
TRUNCATED_FILE="$CLICKHOUSE_TMP/${CLICKHOUSE_TEST_UNIQUE_NAME}.mcap"
trap 'rm -f "$TRUNCATED_FILE"' EXIT

# Without its last bytes the file has no summary.
head -c "$(($(wc -c < "$FILE") - 8))" "$FILE" > "$TRUNCATED_FILE"

# The second schema of the topic starts after the first message of the topic.
function check()
{
    echo "=== $1 ==="
    $CLICKHOUSE_LOCAL "${@:3}" --input_format_mcap_topic /mixed -q "
        SELECT toTypeName(message), schema_name, message.x FROM file('$2', MCAP) ORDER BY log_time"
}

check "with the summary" "$FILE"
check "without seeks" "$FILE" --input_format_allow_seeks 0
check "without the summary" "$TRUNCATED_FILE" --input_format_mcap_allow_truncated_file 1
