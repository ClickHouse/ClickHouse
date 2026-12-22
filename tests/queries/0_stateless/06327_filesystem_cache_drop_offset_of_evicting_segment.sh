#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel, no-object-storage, no-random-settings
# no-fasttest: needs the object storage disk s3_disk.
# no-parallel: arms a failpoint that pauses every filesystem cache eviction of the server, and waits on it.
# no-random-settings: randomized read settings choose whether the read reserves cache space at all.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

disk_name="${CLICKHOUSE_TEST_UNIQUE_NAME}"
reader_id="${CLICKHOUSE_TEST_UNIQUE_NAME}_reader"

trap '${CLICKHOUSE_CLIENT} -q "SYSTEM DISABLE FAILPOINT file_cache_pause_eviction_with_locked_key" > /dev/null 2>&1 || true' EXIT

small_columns=$(for i in $(seq 1 30); do printf "c%d String, " "$i"; done)
small_values=$(for i in $(seq 1 30); do printf "randomPrintableASCII(1500), "; done)
empty_values=$(for i in $(seq 1 30); do printf "'', "; done)

# Partition 1 fills the 64Ki cache with many small segments; reading partition 2 must evict them.
# min_bytes_for_full_part_storage = 0: every file of a part is its own object, so its own key (no packed storage).
${CLICKHOUSE_CLIENT} -m --query "
DROP TABLE IF EXISTS t_evict SYNC;
CREATE TABLE t_evict (p UInt8, ${small_columns} s String) ENGINE = MergeTree PARTITION BY p ORDER BY tuple()
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0,
disk = disk(name = '$disk_name', type = cache, max_size = '64Ki', max_file_segment_size = '64Ki', boundary_alignment = '4Ki',
            path = '$disk_name', disk = 's3_disk', cache_policy = 'LRU',
            keep_free_space_size_ratio = 0, keep_free_space_elements_ratio = 0, background_download_threads = 0);
INSERT INTO t_evict SELECT 1, ${small_values} '';
INSERT INTO t_evict SELECT 2, ${empty_values} randomPrintableASCII(200000);
SYSTEM DROP FILESYSTEM CACHE '$disk_name';
SELECT * FROM t_evict WHERE p = 1 FORMAT Null SETTINGS enable_filesystem_cache = 1;"

# Listed before the failpoint is armed: system.filesystem_cache locks every key, including the one the paused evictor holds.
segments=$(${CLICKHOUSE_CLIENT} --query "SELECT key, file_segment_range_begin FROM system.filesystem_cache WHERE cache_name = '$disk_name' FORMAT TSV")

${CLICKHOUSE_CLIENT} --query "SYSTEM ENABLE FAILPOINT file_cache_pause_eviction_with_locked_key"

# The asynchronous IO pool read makes the eviction pause on an IO thread, not inside a pipeline executor thread.
${CLICKHOUSE_CLIENT} --query_id "$reader_id" --query "
SELECT s FROM t_evict WHERE p = 2 FORMAT Null
SETTINGS enable_filesystem_cache = 1, max_threads = 1,
         allow_asynchronous_read_from_io_pool_for_merge_tree = 1, max_streams_for_merge_tree_reading = 2" &
reader=$!

${CLICKHOUSE_CLIENT} --query "SYSTEM WAIT FAILPOINT file_cache_pause_eviction_with_locked_key PAUSE"

# The paused eviction must be the reader's, not a background eviction of another cache of the server.
evicting=0
for _ in $(seq 1 600); do
    evicting=$(${CLICKHOUSE_CLIENT} --query "SELECT ProfileEvents['FilesystemCacheEvictionTries'] > 0 FROM system.processes WHERE query_id = '$reader_id'")
    [ "$evicting" = "1" ] && break
    kill -0 "$reader" 2>/dev/null || break
    sleep 0.1
done
echo "reader is evicting: ${evicting:-0}"

# Drop every segment while the reader holds them as eviction candidates. Each key has one segment, and only
# the drop of the key the paused evictor has locked waits for the failpoint, so all others finish first.
# Drop errors (segment already gone) are expected.
done_file="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.dropped"
: > "$done_file"
drop_one()
{
    ${CLICKHOUSE_CLIENT} --query "SYSTEM DROP FILESYSTEM CACHE '$disk_name' KEY $1 OFFSET $2" > /dev/null 2>&1
    echo >> "$done_file"
}
export -f drop_one
export disk_name done_file
echo "$segments" | xargs -P 16 -n 2 bash -c 'drop_one "$@"' _ &
drops=$!

total=$(echo "$segments" | wc -l)
for _ in $(seq 1 600); do
    [ "$(wc -l < "$done_file")" -ge $((total - 1)) ] && break
    sleep 0.1
done

${CLICKHOUSE_CLIENT} --query "SYSTEM DISABLE FAILPOINT file_cache_pause_eviction_with_locked_key"

wait $drops
wait $reader
echo "reader: $?"
rm -f "$done_file"

${CLICKHOUSE_CLIENT} --query "SELECT count() FROM t_evict WHERE p = 2 AND s != '' SETTINGS enable_filesystem_cache = 1"

${CLICKHOUSE_CLIENT} --query "DROP TABLE t_evict SYNC"
