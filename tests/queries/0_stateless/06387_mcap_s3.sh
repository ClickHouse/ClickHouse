#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: needs S3

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The reads go through the distributed cache by default where it is enabled, but the test checks the reads of this server.
CLICKHOUSE_CLIENT="${CLICKHOUSE_CLIENT} --table_engine_read_through_distributed_cache 0"

TMP_DIR="$CLICKHOUSE_TMP/${CLICKHOUSE_TEST_UNIQUE_NAME}_mcap"
trap 'rm -rf "$TMP_DIR"' EXIT
python3 "$CUR_DIR/data_mcap/generate.py" "$TMP_DIR"

function upload()
{
    $CLICKHOUSE_CLIENT -q "INSERT INTO FUNCTION s3(s3_conn, filename = '${CLICKHOUSE_TEST_UNIQUE_NAME}_$1.mcap', format = 'RawBLOB') SETTINGS s3_truncate_on_insert = 1 FORMAT RawBLOB" < "$2"
}

function s3_file()
{
    echo "s3(s3_conn, filename = '${CLICKHOUSE_TEST_UNIQUE_NAME}_$1.mcap', format = 'MCAP')"
}

upload zstd "$CUR_DIR/data_mcap/zstd.mcap"
upload long "$TMP_DIR/valid/long.mcap"

echo "=== all the messages, a part of them, the messages of a topic ==="
$CLICKHOUSE_CLIENT --session_timezone UTC --max_threads 1 --max_parsing_threads 4 -q "
SELECT count(), sum(cityHash64(topic, log_time, sequence, data)) FROM $(s3_file zstd);
SELECT count(), sum(length(data)), min(log_time), max(log_time) FROM $(s3_file long);
SELECT count(data), min(log_time), max(log_time) FROM $(s3_file long) WHERE log_time BETWEEN '2026-01-01 00:00:00.000000100' AND '2026-01-01 00:00:00.000000900' SETTINGS log_comment = '${CLICKHOUSE_TEST_UNIQUE_NAME}_part', enable_parallel_replicas = 0;
SELECT sum(message.x), sum(message.z) FROM $(s3_file zstd) SETTINGS input_format_mcap_topic = '/pose';
SELECT count(), max(sequence) FROM s3(s3_conn, filename = '${CLICKHOUSE_TEST_UNIQUE_NAME}_zstd.mcap', format = 'MCAP', structure = 'sequence UInt32') WHERE sequence > 5 SETTINGS log_comment = '${CLICKHOUSE_TEST_UNIQUE_NAME}_small', enable_parallel_replicas = 0"

echo "=== a table takes the topic only from its definition ==="
$CLICKHOUSE_CLIENT -q "
CREATE TABLE pose ENGINE = S3(s3_conn, filename = '${CLICKHOUSE_TEST_UNIQUE_NAME}_zstd.mcap', format = 'MCAP') SETTINGS input_format_mcap_topic = '/pose';
SELECT count(data), any(topic) FROM pose;
SELECT count(data) FROM pose SETTINGS input_format_mcap_topic = '/imu'; -- { serverError BAD_ARGUMENTS }
DROP TABLE pose"

$CLICKHOUSE_CLIENT -q "
SYSTEM FLUSH LOGS query_log;
SELECT 'chunks read', ProfileEvents['MCAPReadChunks'], 'pruned', ProfileEvents['MCAPPrunedChunks']
FROM system.query_log
WHERE current_database = currentDatabase() AND log_comment = '${CLICKHOUSE_TEST_UNIQUE_NAME}_part' AND type = 'QueryFinish' AND event_date >= yesterday();
SELECT 'requests for a small file', ProfileEvents['S3GetObject'] - ProfileEvents['ReadBufferFromS3RequestsErrors']
FROM system.query_log
WHERE current_database = currentDatabase() AND log_comment = '${CLICKHOUSE_TEST_UNIQUE_NAME}_small' AND type = 'QueryFinish' AND event_date >= yesterday()"
