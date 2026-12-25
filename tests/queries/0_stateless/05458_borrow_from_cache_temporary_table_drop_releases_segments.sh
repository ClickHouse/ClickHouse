#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database

# A temporary table of an engine that takes a disk directly keeps its files on that disk. When it is dropped,
# the files must be removed from that disk too, otherwise on a `borrow_from_cache` disk their segments stay
# borrowed from the cache until the server restarts.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Caches and disks are server-wide, so name them after the database of the test: concurrent runs of the test
# must not count the segments of each other.
cache_name="05458_cache_${CLICKHOUSE_DATABASE}"
disk_name="05458_borrowed_disk_${CLICKHOUSE_DATABASE}"

$CLICKHOUSE_CLIENT -q "
DROP TABLE IF EXISTS cache_creator;
DROP TABLE IF EXISTS borrowed;
DROP TABLE IF EXISTS baseline;

CREATE TABLE cache_creator (x UInt64)
ENGINE = MergeTree() ORDER BY x
SETTINGS disk = disk(
    type = cache,
    disk = 'local_disk',
    name = '${cache_name}',
    path = '${cache_name}/',
    max_size = '100Mi',
    load_metadata_asynchronously = 0
);

-- Registers the disk; the table itself stays empty.
CREATE TABLE borrowed (k UInt64)
ENGINE = MergeTree() ORDER BY k
SETTINGS disk = disk(
    type = object_storage,
    object_storage_type = 'borrow_from_cache',
    metadata_type = 'memory',
    cache_name = '${cache_name}',
    name = '${disk_name}'
);

-- The borrowed \`MergeTree\` table keeps a few files of its own on the disk, and the \`cache_creator\` table
-- uses the same cache, so remember the segments that exist now and count only the other ones. Do not compare
-- the total count with the baseline: background activity of these tables can remove a segment of the baseline.
CREATE TABLE baseline ENGINE = Memory AS SELECT key, file_segment_range_begin FROM system.filesystem_cache WHERE cache_name = '${cache_name}';

"

# The blobs (and their cache segments) are removed by the blob killer in the background after the transaction.
# Wait until the segments of the dropped table are gone.
function count_new_segments()
{
    $CLICKHOUSE_CLIENT -q "SELECT count() FROM system.filesystem_cache WHERE cache_name = '${cache_name}' AND (key, file_segment_range_begin) NOT IN (SELECT key, file_segment_range_begin FROM baseline)"
}

function wait_for_no_new_segments()
{
    local count
    for _ in {1..600}
    do
        count=$(count_new_segments)
        [ "$count" = 0 ] && break
        sleep 0.1
    done
    echo "$count"
}

# A temporary table exists only in the session that created it, so each one is created, filled and dropped
# by a single client invocation.
for engine in 'StripeLog' 'Set' 'Join(ANY, LEFT, k)'
do
    echo "${engine%%(*}"
    $CLICKHOUSE_CLIENT -q "
    CREATE TEMPORARY TABLE t (k UInt64, v String) ENGINE = ${engine} SETTINGS disk = '${disk_name}';
    INSERT INTO t VALUES (1, 'a'), (2, 'b');
    SELECT count() > 0 FROM system.filesystem_cache WHERE cache_name = '${cache_name}' AND (key, file_segment_range_begin) NOT IN (SELECT key, file_segment_range_begin FROM baseline);
    DROP TABLE t;
    "
    wait_for_no_new_segments
done

$CLICKHOUSE_CLIENT -q "
DROP TABLE baseline;
DROP TABLE borrowed;
DROP TABLE cache_creator;
"
