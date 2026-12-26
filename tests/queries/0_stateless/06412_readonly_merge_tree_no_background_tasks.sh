#!/usr/bin/env bash
# Tags: no-replicated-database, no-shared-merge-tree
# Tag no-replicated-database: every replica would create the disks over the same absolute path, so dropping the table on one replica removes the blobs of another.
# Tag no-shared-merge-tree: the test lists the background tasks of the `MergeTree` engine.
# A `MergeTree` table that starts read-only schedules no background task of its own except the refresh of its parts, when
# `refresh_parts_interval` is set, and `BackgroundJobsAssignee:Streaming`, which every table runs for `SELECT ... STREAM`.
# No task named after one of its read-only disks, such as `BlobKillerThread`, is scheduled either. The own threads of a
# `cache` disk, which every cache runs, are not checked.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

disk_path="${CLICKHOUSE_DISKS_FILES}/06412_plain_rewritable_${CLICKHOUSE_DATABASE}/"
# Every read-only disk of the test has this prefix, so that the tasks of these disks are found by name.
ro="06412_ro_${CLICKHOUSE_DATABASE}_"

list_tasks()
{
    for table in "$@"; do
        ${CLICKHOUSE_CLIENT} -q "SELECT '${table}', arraySort(groupArray(pool || ':' || log_name))
            FROM system.background_schedule_pool WHERE database = currentDatabase() AND table = '${table}'"
    done
    ${CLICKHOUSE_CLIENT} -q "SELECT 'tasks named after the read-only disks', arraySort(groupArray(pool || ':' || log_name))
        FROM system.background_schedule_pool WHERE position(log_name, '${ro}') > 0"
}

${CLICKHOUSE_CLIENT} --multiline -q "
CREATE TABLE writer (a Int32) ENGINE = MergeTree ORDER BY a
SETTINGS table_disk = 1, disk = disk(
    name = '06412_rw_${CLICKHOUSE_DATABASE}',
    type = 'object_storage',
    object_storage_type = 'local',
    metadata_type = 'plain_rewritable',
    metadata_snapshot_write_delay_ms = 0, -- the readers see the snapshot of the state right after every commit
    path = '${disk_path}');

INSERT INTO writer VALUES (1), (2), (3);

CREATE TABLE t_readonly (a Int32) ENGINE = MergeTree ORDER BY a SETTINGS table_readonly = 1;

CREATE TABLE reader (a Int32) ENGINE = MergeTree ORDER BY a
SETTINGS table_disk = 1, refresh_parts_interval = 0, disk = disk(
    name = '${ro}plain',
    type = 'object_storage',
    object_storage_type = 'local',
    metadata_type = 'plain_rewritable',
    readonly = 1,
    path = '${disk_path}');

CREATE TABLE reader_refresh (a Int32) ENGINE = MergeTree ORDER BY a
SETTINGS table_disk = 1, refresh_parts_interval = 1, disk = disk(
    name = '${ro}refresh',
    type = 'object_storage',
    object_storage_type = 'local',
    metadata_type = 'plain_rewritable',
    readonly = 1,
    path = '${disk_path}');

CREATE TABLE reader_cached (a Int32) ENGINE = MergeTree ORDER BY a
SETTINGS table_disk = 1, refresh_parts_interval = 0, disk = disk(
    name = '${ro}cache',
    type = 'cache',
    max_size = '1Mi',
    max_file_segment_size = '256Ki',
    boundary_alignment = '256Ki',
    path = '${ro}cache/',
    disk = disk(
        name = '${ro}cached_plain',
        type = 'object_storage',
        object_storage_type = 'local',
        metadata_type = 'plain_rewritable',
        readonly = 1,
        path = '${disk_path}'));

SELECT sum(a) FROM reader;
SELECT sum(a) FROM reader_refresh;
SELECT sum(a) FROM reader_cached;
"

echo 'created'
list_tasks t_readonly reader reader_refresh reader_cached

# The server attaches its tables at startup, and a table can be switched to read-only after it was written to.
${CLICKHOUSE_CLIENT} --multiline -q "
CREATE TABLE t_attached (a Int32) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_attached VALUES (1);
ALTER TABLE t_attached MODIFY SETTING table_readonly = 1;
DETACH TABLE t_attached;
ATTACH TABLE t_attached;
DETACH TABLE t_readonly;
ATTACH TABLE t_readonly;
DETACH TABLE reader;
ATTACH TABLE reader;
DETACH TABLE reader_refresh;
ATTACH TABLE reader_refresh;
DETACH TABLE reader_cached;
ATTACH TABLE reader_cached;

SELECT sum(a) FROM t_attached;
SELECT sum(a) FROM reader;
SELECT sum(a) FROM reader_refresh;
SELECT sum(a) FROM reader_cached;
"

echo 'attached'
list_tasks t_attached t_readonly reader reader_refresh reader_cached

${CLICKHOUSE_CLIENT} --multiline -q "
DROP TABLE reader_cached SYNC;
DROP TABLE reader_refresh SYNC;
DROP TABLE reader SYNC;
DROP TABLE t_readonly SYNC;
DROP TABLE t_attached SYNC;
DROP TABLE writer SYNC;
"
