#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database, no-random-detach
# Tag no-fasttest: depends on S3
# Tag no-replicated-database: every replica would create the queue on the same Keeper path
# no-random-detach: `system.s3queue_metadata_cache` is in-memory state of the queue table, lost on reattach

# The catalog of recordings from the documentation of the format, which an `S3Queue` table fills.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

TMP_DIR="$CLICKHOUSE_TMP/${CLICKHOUSE_TEST_UNIQUE_NAME}_mcap"
S3_PATH="${CLICKHOUSE_DATABASE}_mcap_queue"
KEEPER_PATH="/clickhouse/${CLICKHOUSE_DATABASE}/mcap_queue"
trap 'rm -rf "$TMP_DIR"' EXIT
python3 "$CUR_DIR/data_mcap/generate.py" "$TMP_DIR"

for name in valid/no_messages valid/no_summary valid/unused_channel malformed/record_size; do
    $CLICKHOUSE_CLIENT -q "
    INSERT INTO FUNCTION s3(s3_conn, filename = '$S3_PATH/$(basename "$name").mcap', format = 'RawBLOB')
    SETTINGS s3_truncate_on_insert = 1 FORMAT RawBLOB" < "$TMP_DIR/$name.mcap"
done

$CLICKHOUSE_CLIENT -q "
CREATE TABLE recordings
(
    file String,
    topic String,
    schema_name String,
    num_messages Nullable(UInt64),
    start_time Nullable(DateTime64(9, 'UTC')),
    end_time Nullable(DateTime64(9, 'UTC'))
)
ENGINE = MergeTree ORDER BY (schema_name, topic);

CREATE TABLE recordings_queue
(
    channels Array(Tuple(topic String, schema_name String, num_messages Nullable(UInt64))),
    message_start_time Nullable(DateTime64(9)),
    message_end_time Nullable(DateTime64(9))
)
ENGINE = S3Queue(s3_conn, filename = '$S3_PATH/*.mcap', format = 'MCAPMetadata')
SETTINGS mode = 'unordered', tracked_files_limit = 1000000, loading_retries = 0, keeper_path = '$KEEPER_PATH';

CREATE MATERIALIZED VIEW recordings_view TO recordings AS
SELECT
    _file AS file,
    channel.topic AS topic,
    channel.schema_name AS schema_name,
    channel.num_messages AS num_messages,
    message_start_time AS start_time,
    message_end_time AS end_time
FROM recordings_queue
LEFT ARRAY JOIN channels AS channel;
"

for _ in {1..600}; do
    [ "$($CLICKHOUSE_CLIENT -q "
        SELECT count() FROM system.s3queue_metadata_cache
        WHERE zookeeper_path LIKE '%$KEEPER_PATH%' AND status IN ('Processed', 'Failed')")" -eq 4 ] && break
    sleep 0.2
done

$CLICKHOUSE_CLIENT -q "
SELECT * FROM recordings ORDER BY file, topic;
SELECT file_name, status FROM system.s3queue_metadata_cache WHERE zookeeper_path LIKE '%$KEEPER_PATH%' ORDER BY file_name;
DROP TABLE recordings_view SYNC;
DROP TABLE recordings_queue SYNC;
DROP TABLE recordings;
"
