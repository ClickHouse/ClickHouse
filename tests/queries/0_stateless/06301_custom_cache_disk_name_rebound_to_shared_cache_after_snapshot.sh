#!/usr/bin/env bash
# Tags: no-object-storage, no-replicated-database, no-shared-merge-tree
# no-shared-merge-tree: custom disk

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

CLIENT="${CLICKHOUSE_CLIENT} --database_atomic_wait_for_drop_and_detach_synchronously 1 --multiline"

# A `cache` disk defined inline with `disk(...)` is released while a query reading `system.filesystem_cache` still uses
# its cache, then defined again with the path of the cache of another disk. While the old cache is in use, the name cannot
# be bound to the other cache, so the definition is refused. Once it is not used anymore, the name must be bound to the
# shared cache, not left with the old one: the introspection and `SYSTEM CLEAR FILESYSTEM CACHE` use the cache of the disk.
# Whether the second definition happens while the query is still running depends on timing, so the result is the same either way.
base_disk="${CLICKHOUSE_TEST_UNIQUE_NAME}_base"
first_disk="${CLICKHOUSE_TEST_UNIQUE_NAME}_c"
second_disk="${CLICKHOUSE_TEST_UNIQUE_NAME}_d"
query_id="${CLICKHOUSE_TEST_UNIQUE_NAME}_snapshot"

cache_disk()
{
    echo "disk(name = '$1', type = cache, disk = '$base_disk', path = '${CLICKHOUSE_TEST_UNIQUE_NAME}_$2/', max_size = '10Mi', max_file_segment_size = '256Ki', boundary_alignment = '256Ki', cache_on_write_operations = 1)"
}

$CLIENT -q "
DROP TABLE IF EXISTS base_holder SYNC;
DROP TABLE IF EXISTS a SYNC;
DROP TABLE IF EXISTS b SYNC;
DROP TABLE IF EXISTS a2 SYNC;
CREATE TABLE base_holder (x UInt64) ENGINE = MergeTree ORDER BY x
SETTINGS disk = disk(name = '$base_disk', type = local_blob_storage, path = '${CLICKHOUSE_DISKS_FILES}/$base_disk/');
CREATE TABLE a (x UInt64) ENGINE = MergeTree ORDER BY x SETTINGS disk = $(cache_disk "$first_disk" p1);
CREATE TABLE b (x UInt64) ENGINE = MergeTree ORDER BY x SETTINGS disk = $(cache_disk "$second_disk" p2);
SET enable_filesystem_cache_on_write_operations = 1;
INSERT INTO b SELECT number FROM numbers(1000);
"

$CLIENT --query_id "$query_id" -q "SELECT sleep(3), count() > -1 FROM system.filesystem_cache FORMAT Null" &

for _ in {1..300}; do
    [ "$($CLIENT -q "SELECT count() FROM system.processes WHERE query_id = '$query_id'")" = 1 ] && break
    sleep 0.1
done

$CLIENT -q "DROP TABLE a SYNC; SYSTEM WAIT BLOBS CLEANUP $first_disk;"

# Either succeeds, or is refused because the old cache is still in use.
output=$($CLIENT -q "CREATE TABLE a2 (x UInt64) ENGINE = MergeTree ORDER BY x SETTINGS disk = $(cache_disk "$first_disk" p2)" 2>&1)
grep -q -F "of a released disk with a different path is still in use" <<< "$output" || echo -n "$output"

wait

# Other queries reading `system.filesystem_cache` (e.g. of tests running in parallel) may also keep the old cache in use
# for a while, so the definition is retried while it is refused for that reason.
for _ in {1..600}; do
    output=$($CLIENT -q "CREATE TABLE IF NOT EXISTS a2 (x UInt64) ENGINE = MergeTree ORDER BY x SETTINGS disk = $(cache_disk "$first_disk" p2)" 2>&1) && break
    grep -q -F "of a released disk with a different path is still in use" <<< "$output" || { echo -n "$output"; break; }
    sleep 0.1
done

$CLIENT -q "
SELECT 'same cache path', countDistinct(cache_path), count() FROM system.disks WHERE name IN ('$first_disk', '$second_disk');
SYSTEM CLEAR FILESYSTEM CACHE '$first_disk';
SELECT 'entries of the shared cache after clearing it by the first name', count() FROM system.filesystem_cache WHERE cache_name = '$second_disk';
DROP TABLE a2 SYNC;
DROP TABLE b SYNC;
DROP TABLE base_holder SYNC;
"
