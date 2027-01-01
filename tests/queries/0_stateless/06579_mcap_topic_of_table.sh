#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

FILE="$CUR_DIR/data_mcap/zstd.mcap"
TMP_FILE="$CLICKHOUSE_TMP/${CLICKHOUSE_TEST_UNIQUE_NAME}.mcap"
trap 'rm -f "$TMP_FILE"' EXIT
# The number of rows of a file is not cached if the file was changed a moment ago.
cp "$FILE" "$TMP_FILE"
touch -d '2026-01-01 00:00:00' "$TMP_FILE"

$CLICKHOUSE_LOCAL -q "
CREATE TABLE all_topics ENGINE = File(MCAP, '$TMP_FILE');
CREATE TABLE pose ENGINE = File(MCAP, '$TMP_FILE') SETTINGS input_format_mcap_topic = '/pose';

SELECT '=== the setting of the table ===';
SELECT count(), uniqExact(topic) FROM all_topics;
SELECT count(), any(topic), sum(message.x) FROM pose;

SELECT '=== another topic in the query ===';
SELECT count(data) FROM all_topics SETTINGS input_format_mcap_topic = '/pose'; -- { serverError BAD_ARGUMENTS }
SELECT count(data) FROM pose SETTINGS input_format_mcap_topic = '/imu'; -- { serverError BAD_ARGUMENTS }
SELECT count(data) FROM pose SETTINGS input_format_mcap_topic = '/pose';

SELECT '=== the number of rows is in the cache ===';
SELECT count() FROM all_topics;
SELECT count() FROM all_topics SETTINGS input_format_mcap_topic = '/pose'; -- { serverError BAD_ARGUMENTS }
SELECT count() FROM pose;
SELECT count() FROM pose SETTINGS input_format_mcap_topic = '/pose';

SELECT '=== a table and a table function in one query ===';
SELECT (SELECT count(data) FROM all_topics), (SELECT count(data) FROM file('$TMP_FILE', MCAP) SETTINGS input_format_mcap_topic = '/imu');
SELECT count() FROM all_topics AS l JOIN (SELECT log_time, data FROM file('$TMP_FILE', MCAP) SETTINGS input_format_mcap_topic = '/imu') AS r USING (log_time);
SET input_format_mcap_topic = '/imu';
SELECT count(data) FROM file('$TMP_FILE', MCAP);
SELECT count(data) FROM all_topics SETTINGS input_format_mcap_topic = '';
"
