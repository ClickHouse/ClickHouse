#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

TMP_DIR="$CLICKHOUSE_TMP/${CLICKHOUSE_TEST_UNIQUE_NAME}_mcap"
trap 'rm -rf "$TMP_DIR"' EXIT
python3 "$CUR_DIR/data_mcap/generate.py" "$TMP_DIR"

# The messages of the second file do not have the fields `speed` and `wheels`.
FILES="file('$TMP_DIR/messages/versions/{1,2}.mcap', MCAP)"

$CLICKHOUSE_LOCAL --max_threads 1 -q "
SELECT '=== a field that a recording does not have is NULL ===';
SELECT avg(message.speed), count(message.speed), count() FROM $FILES SETTINGS input_format_mcap_topic = '/state';
SELECT avg(message.speed::Nullable(Float64)) FROM $FILES;
SELECT _file, message FROM $FILES ORDER BY _file SETTINGS input_format_mcap_topic = '/state';

SELECT '=== the default value of the type of the query ===';
SELECT message FROM file('$TMP_DIR/messages/versions/2.mcap', MCAP, 'message Tuple(id Int32, speed Float64, name Nullable(String))') SETTINGS input_format_mcap_topic = '/state';
"

echo "=== no recording has the topic ==="
$CLICKHOUSE_LOCAL -q "DESCRIBE $FILES SETTINGS input_format_mcap_topic = '/stat'" 2>&1 | grep -o -m1 "MCAP file has no topic.*'"
$CLICKHOUSE_LOCAL -q "DESCRIBE $FILES SETTINGS input_format_mcap_topic = 'something else'" 2>&1 | grep -o -m1 "MCAP file has no topic.*'"
