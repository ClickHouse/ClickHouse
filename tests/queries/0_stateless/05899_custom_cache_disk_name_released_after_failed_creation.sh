#!/usr/bin/env bash
# Tags: no-object-storage, no-replicated-database, no-shared-merge-tree
# no-shared-merge-tree: custom disk

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

CLIENT="${CLICKHOUSE_CLIENT} --database_atomic_wait_for_drop_and_detach_synchronously 1 --multiline"

# The creation of a `cache` disk defined inline with `disk(...)` may fail after its filesystem cache has been registered under
# the name of the disk, e.g. because the wrapped disk cannot be cached. No disk owns that cache, so the name is released,
# and a corrected definition with another cache path can use it.
cache_disk="${CLICKHOUSE_TEST_UNIQUE_NAME}_cache_disk"
inner_disk="${CLICKHOUSE_TEST_UNIQUE_NAME}_inner_disk"

$CLIENT -q "
DROP TABLE IF EXISTS test_base SYNC;
DROP TABLE IF EXISTS test_bad SYNC;
DROP TABLE IF EXISTS test_corrected SYNC;

CREATE TABLE test_base (a Int32) ENGINE = MergeTree() ORDER BY tuple()
SETTINGS disk = disk(name = '$inner_disk', type = 'local_blob_storage', path = '${CLICKHOUSE_DISKS_FILES}/$inner_disk/');
"

$CLIENT -q "
CREATE TABLE test_bad (a Int32) ENGINE = MergeTree() ORDER BY tuple()
SETTINGS disk = disk(name = '$cache_disk', type = cache, disk = 'default', path = '${cache_disk}_first/',
                     max_size = '1Mi', max_file_segment_size = '256Ki', boundary_alignment = '256Ki');
" 2>&1 | grep -q -F 'BAD_ARGUMENTS' && echo 'failed creation is rejected'

# A query of another test reading `system.filesystem_cache` at the same time may still use the cache, and then
# its name is removed only after that query is finished.
for _ in {1..600}; do
    [ "$($CLIENT -q "SELECT count() FROM system.filesystem_cache_settings WHERE cache_name = '$cache_disk'")" = 0 ] && break
    sleep 0.1
done
$CLIENT -q "SELECT 'caches named as the failed disk', count() FROM system.filesystem_cache_settings WHERE cache_name = '$cache_disk'"

$CLIENT -q "
CREATE TABLE test_corrected (a Int32) ENGINE = MergeTree() ORDER BY tuple()
SETTINGS disk = disk(name = '$cache_disk', type = cache, disk = '$inner_disk', path = '${cache_disk}_second/',
                     max_size = '1Mi', max_file_segment_size = '256Ki', boundary_alignment = '256Ki');
INSERT INTO test_corrected SELECT number FROM numbers(6);
SELECT 'rows with the corrected definition', count() FROM test_corrected;
SELECT 'cache path', path LIKE '%${cache_disk}_second/' FROM system.filesystem_cache_settings WHERE cache_name = '$cache_disk';
DROP TABLE test_corrected SYNC;
DROP TABLE test_base SYNC;
"
