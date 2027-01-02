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

# The file has 1.5 MiB of attachments between small chunks. The end of the file, 256 KiB, is always read.
FILE="$TMP_DIR/messages/attachments_between_chunks.mcap"

echo "=== a local file ==="
$CLICKHOUSE_LOCAL --storage_file_read_method pread -q "
SELECT groupArray(sequence) FROM file('$FILE', MCAP);
SELECT 'chunks', sumIf(value, event = 'MCAPReadChunks'), 'without the attachments', sumIf(value, event = 'ReadBufferFromFileDescriptorReadBytes') < 400000
FROM system.events"

echo "=== a remote file ==="
$CLICKHOUSE_CLIENT -q "INSERT INTO FUNCTION s3(s3_conn, filename = '${CLICKHOUSE_TEST_UNIQUE_NAME}.mcap', format = 'RawBLOB') SETTINGS s3_truncate_on_insert = 1 FORMAT RawBLOB" < "$FILE"
# A part of the file takes no more bytes than these settings tell, so it does not go on through an attachment to the next chunk.
$CLICKHOUSE_CLIENT -q "
SELECT arraySort(groupArray(sequence)) FROM s3(s3_conn, filename = '${CLICKHOUSE_TEST_UNIQUE_NAME}.mcap', format = 'MCAP', structure = 'sequence UInt32')
SETTINGS log_comment = '${CLICKHOUSE_TEST_UNIQUE_NAME}', input_format_mcap_prefer_block_bytes = 1000, remote_read_min_bytes_for_seek = 1000, enable_parallel_replicas = 0;
SYSTEM FLUSH LOGS query_log;
SELECT 'chunks', ProfileEvents['MCAPReadChunks'], 'without the attachments', ProfileEvents['ReadBufferFromS3Bytes'] < 400000
FROM system.query_log
WHERE current_database = currentDatabase() AND log_comment = '${CLICKHOUSE_TEST_UNIQUE_NAME}' AND type = 'QueryFinish' AND event_date >= yesterday()"
