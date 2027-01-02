#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: needs S3

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The reads go through the distributed cache by default where it is enabled, but the test checks the reads of this server.
CLICKHOUSE_CLIENT="${CLICKHOUSE_CLIENT} --table_engine_read_through_distributed_cache 0"

DATA_DIR="$CUR_DIR/data_mcap"
TMP_DIR="$CLICKHOUSE_TMP/${CLICKHOUSE_TEST_UNIQUE_NAME}_mcap"
PREFIX="${CLICKHOUSE_TEST_UNIQUE_NAME}_"
trap 'rm -rf "$TMP_DIR"' EXIT
python3 "$DATA_DIR/generate.py" "$TMP_DIR"

function upload()
{
    $CLICKHOUSE_CLIENT -q "INSERT INTO FUNCTION s3(s3_conn, filename = '$PREFIX$1.mcap', format = 'RawBLOB') SETTINGS s3_truncate_on_insert = 1 FORMAT RawBLOB"
}

upload attachments < "$DATA_DIR/attachments.mcap"
upload long < "$TMP_DIR/valid/long.mcap"

echo "=== one row per file ==="
$CLICKHOUSE_CLIENT -q "
SELECT replaceOne(_file, '$PREFIX', '') AS file, profile, library, num_messages, channels.topic, length(chunks), attachments.name, metadata
FROM s3(s3_conn, filename = '$PREFIX*.mcap', format = 'MCAPMetadata')
ORDER BY file"

echo "=== the requests of a column, and whether they read less than 300 KB ==="
function read_column()
{
    $CLICKHOUSE_CLIENT -q "
    SELECT $2
    FROM s3(s3_conn, filename = '$PREFIX$1.mcap', format = 'MCAPMetadata')
    FORMAT Null
    SETTINGS log_comment = '$PREFIX$1 $2', enable_parallel_replicas = 0"
}
read_column attachments num_messages
read_column attachments library
read_column long num_messages
read_column long chunks
read_column long library
read_column long metadata

$CLICKHOUSE_CLIENT -q "
SYSTEM FLUSH LOGS query_log;
SELECT replaceOne(log_comment, '$PREFIX', ''),
    ProfileEvents['S3GetObject'] - ProfileEvents['ReadBufferFromS3RequestsErrors'],
    ProfileEvents['ReadBufferFromS3Bytes'] < 300000
FROM system.query_log
WHERE current_database = currentDatabase() AND startsWith(log_comment, '$PREFIX') AND type = 'QueryFinish' AND event_date >= yesterday()
ORDER BY event_time_microseconds"
