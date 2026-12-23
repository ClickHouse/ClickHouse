#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: requires S3

# The S3 server occasionally answers a request with a transient 500 error, which the S3 client retries, but the
# `<Error> AWSClient: Response status: 500` log line would still reach stderr.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A BACKUP that copies files to S3 through buffers reads the body of every upload request into memory before it sends
# the request: a part of a multipart upload, or a whole file that is uploaded with one request. The memory of a body
# must be allocated with a check of the memory limit, so that the backup fails at the limit. Otherwise the memory
# tracker only counts the bodies, and a backup, which has hundreds of them in memory at once, grows past the limit.
#
# The memory limit of the backups below is less than one body, so no body can be allocated, while everything else of
# such a small backup fits in the limit.
# The tables are on the local disk, so that their files are copied through buffers. One value makes one data file.

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE one_request (s String) ENGINE = MergeTree ORDER BY tuple() SETTINGS storage_policy = 'default';
    CREATE TABLE multipart (s String) ENGINE = MergeTree ORDER BY tuple() SETTINGS storage_policy = 'default';
    INSERT INTO one_request SELECT randomString(20 * 1024 * 1024);
    INSERT INTO multipart SELECT randomString(40 * 1024 * 1024);
"

prefix="backups/$CLICKHOUSE_DATABASE"

function backup_at_memory_limit()
{
    local table=$1
    local backup_id="${CLICKHOUSE_TEST_UNIQUE_NAME}_$table"

    $CLICKHOUSE_CLIENT --query_id "$backup_id" --max_memory_usage 8M \
        --s3_max_single_part_upload_size 33554432 --s3_min_upload_part_size 16777216 \
        -q "BACKUP TABLE $table TO S3(s3_conn, '$prefix/$table') SETTINGS id = '$backup_id'" >/dev/null 2>&1

    $CLICKHOUSE_CLIENT -q "
        SYSTEM FLUSH LOGS query_log;

        SELECT status, error LIKE '%MEMORY_LIMIT_EXCEEDED%' FROM system.backups WHERE id = '$backup_id';

        -- The body is refused, not counted: the backup has never had one in memory.
        SELECT count(), max(memory_usage) < 16 * 1024 * 1024 FROM system.query_log
        WHERE event_date >= yesterday() AND current_database = currentDatabase() AND query_id = '$backup_id' AND type != 'QueryStart';

        -- The files of the failed backup are removed, its lock file too.
        SELECT count() FROM s3(s3_conn, filename = '$prefix/$table/**', format = 'One');
    "
}

# The 20 MiB file is uploaded with one request, whose body is allocated by a thread of the backup.
backup_at_memory_limit one_request

# The 40 MiB file is uploaded in parts of 16 MiB, whose bodies are allocated by the threads of the IO pool of backups.
backup_at_memory_limit multipart

# The multipart upload, which was created before its first part did not fit in the memory, is aborted.
$CLICKHOUSE_CLIENT -q "
    SYSTEM FLUSH LOGS blob_storage_log;

    SELECT
        countIf(event_type = 'MultiPartUploadCreate' AND error_code = 0),
        countIf(event_type = 'MultiPartUploadAbort' AND error_code = 0),
        countIf(event_type = 'MultiPartUploadComplete')
    FROM system.blob_storage_log
    WHERE event_date >= yesterday() AND remote_path LIKE '$prefix/multipart/%';

    DROP TABLE one_request;
    DROP TABLE multipart;
"
