#!/usr/bin/env bash
# Tags: no-replicated-database
# Tag no-replicated-database: every replica would create the disk over the same absolute path, so dropping the table on one replica removes the blobs of another.
# `SYSTEM WAIT BLOBS CLEANUP` returns on a cache disk over a `plain_rewritable` disk, where blobs are removed
# right away and nothing is left to clean up in background.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

cache_disk="05161_cache_over_plain_rewritable_${CLICKHOUSE_DATABASE}"
plain_disk="05161_plain_rewritable_under_cache_${CLICKHOUSE_DATABASE}"

${CLICKHOUSE_CLIENT} --multiline -q "
CREATE TABLE t_cached_plain_rewritable (a Int32) ENGINE = MergeTree ORDER BY a
SETTINGS disk = disk(
    name = '${cache_disk}',
    type = 'cache',
    max_size = '1Mi',
    max_file_segment_size = '256Ki',
    boundary_alignment = '256Ki',
    path = '${cache_disk}/',
    disk = disk(
        name = '${plain_disk}',
        type = 'object_storage',
        object_storage_type = 'local',
        metadata_type = 'plain_rewritable',
        path = '${CLICKHOUSE_DISKS_FILES}/${plain_disk}/'));

INSERT INTO t_cached_plain_rewritable VALUES (1);
SELECT * FROM t_cached_plain_rewritable;
DROP TABLE t_cached_plain_rewritable SYNC;

SYSTEM WAIT BLOBS CLEANUP '${cache_disk}';
SYSTEM WAIT BLOBS CLEANUP '${plain_disk}';
"
