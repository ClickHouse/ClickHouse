#!/usr/bin/env bash
# Tags: no-replicated-database
# Tag no-replicated-database: every replica would create the disk over the same absolute path, so dropping the table on one replica removes the blobs of another.
# A cached disk keeps a queue of dead blobs of its own: every commit moves the blobs that the wrapped
# storage removed into it, so that `BlobKillerThread` drops the stale cache entries for them. So the killer
# of the cache layer has to run even when the disk it wraps removes its blobs synchronously and needs no
# killer of its own.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A disk logs the start of its blob killer once, when it is registered, so every run needs disks of its own.
run="${CLICKHOUSE_DATABASE}_$(random_str 8)"
cache_disk="05161_cache_over_plain_rewritable_${run}"
plain_disk="05161_plain_rewritable_under_cache_${run}"

# The lines are read from the server logs sent to this client.
logs="${CLICKHOUSE_TMP}/05161_${run}_server_logs.log"
: > "$logs"
trap 'rm -f "$logs"' EXIT

${CLICKHOUSE_CLIENT} --multiline --send_logs_level=information --server_logs_file="$logs" -q "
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

-- The queue of the cache layer is drained, and nothing is deferred on the disk under it.
-- This is done while the table exists: an inline disk is unregistered together with its last table.
SYSTEM WAIT BLOBS CLEANUP '${cache_disk}';

-- Both disks are registered under the names given above, so that the loggers below are the right ones.
SELECT 'disks', count() FROM system.disks
WHERE name IN ('${cache_disk}', '${plain_disk}');

-- The blobs removed by the drop are not lost: the shutdown of the released disk drains its queue.
DROP TABLE t_cached_plain_rewritable SYNC;
"

started=$(grep -c -F "<Information> ${cache_disk}::BlobKillerThread: Execution started" "$logs")
printf 'cache layer, blob killer started\t%d\n' $(( started > 0 ))
printf 'disk under the cache, blob killer started\t%d\n' \
    "$(grep -c -F "<Information> ${plain_disk}::BlobKillerThread: Execution started" "$logs")"
