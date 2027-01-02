#!/usr/bin/env bash
# Tags: no-replicated-database
# Tag no-replicated-database: every replica would create the disk over the same absolute path, so dropping the table on one replica removes the blobs of another.
# `system.remote_data_paths` reports real `last_modified` for a read-only `plain_rewritable` disk, the same as for a writable one,
# also when the disk is wrapped by an `encrypted` disk.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

disk_path="${CLICKHOUSE_DISKS_FILES}/06502_plain_rewritable_${CLICKHOUSE_DATABASE}/"
writer_disk="06502_writer_${CLICKHOUSE_DATABASE}"
reader_disk="06502_reader_${CLICKHOUSE_DATABASE}"
encrypted_disk_path="${CLICKHOUSE_DISKS_FILES}/06502_encrypted_plain_rewritable_${CLICKHOUSE_DATABASE}/"
encrypted_writer_disk="06502_encrypted_writer_${CLICKHOUSE_DATABASE}"
encrypted_reader_disk="06502_encrypted_reader_${CLICKHOUSE_DATABASE}"

${CLICKHOUSE_CLIENT} --multiline -q "
CREATE TABLE writer (a Int32) ENGINE = MergeTree ORDER BY a
SETTINGS disk = disk(
    name = '${writer_disk}',
    type = 'object_storage',
    object_storage_type = 'local',
    metadata_type = 'plain_rewritable',
    metadata_snapshot_write_delay_ms = 0, -- the reader sees the snapshot of the state right after every commit
    path = '${disk_path}');

INSERT INTO writer VALUES (1), (2), (3);

CREATE TABLE reader (a Int32) ENGINE = MergeTree ORDER BY a
SETTINGS disk = disk(
    name = '${reader_disk}',
    type = 'object_storage',
    object_storage_type = 'local',
    metadata_type = 'plain_rewritable',
    readonly = 1,
    path = '${disk_path}');

SELECT disk_name = '${reader_disk}' AS is_reader, count() > 0 AS has_files, countIf(toUnixTimestamp(last_modified) > 0) = count() AS has_timestamps
FROM system.remote_data_paths
WHERE disk_name IN ('${writer_disk}', '${reader_disk}')
GROUP BY disk_name
ORDER BY is_reader;

CREATE TABLE encrypted_writer (a Int32) ENGINE = MergeTree ORDER BY a
SETTINGS disk = disk(
    name = '${encrypted_writer_disk}',
    type = 'encrypted',
    key = '1234567812345678',
    disk = disk(
        name = '${encrypted_writer_disk}_plain',
        type = 'object_storage',
        object_storage_type = 'local',
        metadata_type = 'plain_rewritable',
        metadata_snapshot_write_delay_ms = 0,
        path = '${encrypted_disk_path}'));

INSERT INTO encrypted_writer VALUES (1), (2), (3);

CREATE TABLE encrypted_reader (a Int32) ENGINE = MergeTree ORDER BY a
SETTINGS disk = disk(
    name = '${encrypted_reader_disk}',
    type = 'encrypted',
    key = '1234567812345678',
    disk = disk(
        name = '${encrypted_reader_disk}_plain',
        type = 'object_storage',
        object_storage_type = 'local',
        metadata_type = 'plain_rewritable',
        readonly = 1,
        path = '${encrypted_disk_path}'));

SELECT disk_name = '${encrypted_reader_disk}' AS is_reader, count() > 0 AS has_files, countIf(toUnixTimestamp(last_modified) > 0) = count() AS has_timestamps
FROM system.remote_data_paths
WHERE disk_name IN ('${encrypted_writer_disk}', '${encrypted_reader_disk}')
GROUP BY disk_name
ORDER BY is_reader;
"

${CLICKHOUSE_CLIENT} --multiline -q "
DROP TABLE reader SYNC;
DROP TABLE writer SYNC;
DROP TABLE encrypted_reader SYNC;
DROP TABLE encrypted_writer SYNC;
"
