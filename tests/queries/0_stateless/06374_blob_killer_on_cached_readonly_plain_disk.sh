#!/usr/bin/env bash
# Tags: no-replicated-database
# Tag no-replicated-database: every replica would create the disk over the same absolute path, so dropping the table on one replica removes the blobs of another.
# A cache disk over a read-only `plain_rewritable` disk never has blobs to clean up, so it runs no background cleanup task.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

disk_path="${CLICKHOUSE_DISKS_FILES}/06374_plain_rewritable_${CLICKHOUSE_DATABASE}/"
cache_disk="06374_cache_${CLICKHOUSE_DATABASE}"

${CLICKHOUSE_CLIENT} --multiline -q "
CREATE TABLE writer (a Int32) ENGINE = MergeTree ORDER BY a
SETTINGS table_disk = 1, disk = disk(
    name = '06374_writer_${CLICKHOUSE_DATABASE}',
    type = 'object_storage',
    object_storage_type = 'local',
    metadata_type = 'plain_rewritable',
    metadata_snapshot_write_delay_ms = 0, -- the reader sees the snapshot of the state right after every commit
    path = '${disk_path}');

INSERT INTO writer VALUES (1), (2), (3);

CREATE TABLE reader (a Int32) ENGINE = MergeTree ORDER BY a
SETTINGS table_disk = 1, disk = disk(
    name = '${cache_disk}',
    type = 'cache',
    max_size = '1Mi',
    max_file_segment_size = '256Ki',
    boundary_alignment = '256Ki',
    path = '${cache_disk}/',
    disk = disk(
        name = '06374_reader_${CLICKHOUSE_DATABASE}',
        type = 'object_storage',
        object_storage_type = 'local',
        metadata_type = 'plain_rewritable',
        readonly = 1,
        path = '${disk_path}'));

SELECT sum(a) FROM reader;

SYSTEM WAIT BLOBS CLEANUP '${cache_disk}';

SELECT count() FROM system.background_schedule_pool WHERE log_name = '${cache_disk}::BlobKillerThread';
"

${CLICKHOUSE_CLIENT} --multiline -q "
DROP TABLE reader SYNC;
DROP TABLE writer SYNC;
"
