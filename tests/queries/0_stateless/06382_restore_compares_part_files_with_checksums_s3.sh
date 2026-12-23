#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: needs S3.

# RESTORE of an S3 backup onto an S3 disk copies the files on the server side, without the bytes passing through
# RESTORE, so a damaged file is compared with the part's `checksums.txt` only when the files are read back.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

backup="backups/${CLICKHOUSE_TEST_UNIQUE_NAME}"
archive="${backup}/data/${CLICKHOUSE_DATABASE}/t/all_1_1_0/data.packed"

$CLICKHOUSE_CLIENT -m -q "
    CREATE TABLE t (x UInt64, s String CODEC(NONE)) ENGINE = MergeTree ORDER BY x
    SETTINGS disk = 's3_disk', min_bytes_for_wide_part = '1G', min_bytes_for_full_part_storage = '1G';
    INSERT INTO t SELECT number, 'MARKER' FROM numbers(5);
    SELECT part_storage_type FROM system.parts WHERE database = currentDatabase() AND table = 't' AND active;
    BACKUP TABLE t TO S3(s3_conn, '${backup}') FORMAT Null;
    RESTORE TABLE t AS untouched FROM S3(s3_conn, '${backup}') FORMAT Null;
    RESTORE TABLE t AS untouched_read_back FROM S3(s3_conn, '${backup}') SETTINGS check_parts_by_reading_back = 1 FORMAT Null;
    SELECT count(), sum(x) FROM untouched;
    SELECT count(), sum(x) FROM untouched_read_back;

    SET s3_truncate_on_insert = 1;
    INSERT INTO FUNCTION s3(s3_conn, filename = '${backup}_copy', format = 'RawBLOB')
        SELECT replaceOne(raw_blob, 'MARKER', 'MARKEX') FROM s3(s3_conn, filename = '${archive}', format = 'RawBLOB');
    INSERT INTO FUNCTION s3(s3_conn, filename = '${archive}', format = 'RawBLOB')
        SELECT * FROM s3(s3_conn, filename = '${backup}_copy', format = 'RawBLOB');
"

$CLICKHOUSE_CLIENT -q "RESTORE TABLE t AS damaged FROM S3(s3_conn, '${backup}') SETTINGS check_parts_by_reading_back = 1" 2>&1 \
    | grep -o -e 'Checksum mismatch for file data.bin' -e 'BACKUP_DAMAGED' | sort -u

$CLICKHOUSE_CLIENT -m -q "
    DROP TABLE IF EXISTS damaged;
    DROP TABLE untouched_read_back;
    DROP TABLE untouched;
    DROP TABLE t;
"
